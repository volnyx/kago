package conn

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/wire"
)

// fakeBroker is a scripted broker on one side of a net.Pipe.
type fakeBroker struct {
	nc  net.Conn
	mu  sync.Mutex
	err error
}

// next reads one request frame and returns its header.
func (f *fakeBroker) next() (wire.RequestHeader, error) {
	var h [4]byte
	if _, err := io.ReadFull(f.nc, h[:]); err != nil {
		return wire.RequestHeader{}, err
	}
	body := make([]byte, binary.BigEndian.Uint32(h[:]))
	if _, err := io.ReadFull(f.nc, body); err != nil {
		return wire.RequestHeader{}, err
	}
	return wire.DecodeRequestHeader(wire.NewDecoder(body)), nil
}

func (f *fakeBroker) reply(corr int32, m wire.Message) error {
	e := wire.NewEncoder(nil)
	wire.AppendResponseFrame(e, corr, m)
	_, err := f.nc.Write(e.Bytes())
	return err
}

func pipe(t *testing.T, opts Options) (*Conn, *fakeBroker) {
	t.Helper()
	a, b := net.Pipe()
	if opts.RequestTimeout == 0 {
		opts.RequestTimeout = 2 * time.Second
	}
	c := New(a, "pipe", opts)
	t.Cleanup(func() { c.Close(); b.Close() })
	return c, &fakeBroker{nc: b}
}

func hb() *wire.HeartbeatRequest { return &wire.HeartbeatRequest{GroupID: "g", MemberID: "m"} }

func TestPipelinedOrdered(t *testing.T) {
	c, f := pipe(t, Options{})
	go func() {
		var hs []wire.RequestHeader
		for i := 0; i < 3; i++ {
			h, err := f.next()
			if err != nil {
				return
			}
			hs = append(hs, h)
		}
		for _, h := range hs { // answer in order, encoding the corr ID into the throttle field
			f.reply(h.CorrID, &wire.HeartbeatResponse{ThrottleTime: h.CorrID})
		}
	}()
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var r wire.HeartbeatResponse
			errs <- c.Do(context.Background(), hb(), &r)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if !c.Alive() {
		t.Fatal("connection should survive")
	}
}

func TestCorrelationMismatchClosesConn(t *testing.T) {
	c, f := pipe(t, Options{})
	go func() {
		h, _ := f.next()
		f.reply(h.CorrID+100, &wire.HeartbeatResponse{})
	}()
	var r wire.HeartbeatResponse
	err := c.Do(context.Background(), hb(), &r)
	if !errors.Is(err, ErrConnClosed) || !errors.Is(err, ErrDesync) {
		t.Fatalf("want desync, got %v", err)
	}
	<-c.Done()
}

func TestOversizedFrameClosesConn(t *testing.T) {
	c, f := pipe(t, Options{MaxResponseSize: 1 << 20})
	go func() {
		f.next()
		f.nc.Write([]byte("HTTP/1.1 400")) // "HTTP" = 1.13 GiB as an int32
	}()
	var r wire.HeartbeatResponse
	err := c.Do(context.Background(), hb(), &r)
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("want frame too large, got %v", err)
	}
}

func TestResponseNeverArrivesClosesConn(t *testing.T) {
	c, f := pipe(t, Options{RequestTimeout: 100 * time.Millisecond})
	go f.next() // read the request, never answer
	var r wire.HeartbeatResponse
	start := time.Now()
	err := c.Do(context.Background(), hb(), &r)
	if !errors.Is(err, ErrRequestTimeout) || !errors.Is(err, ErrConnClosed) {
		t.Fatalf("want timeout, got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("timeout too slow")
	}
	if c.Alive() {
		t.Fatal("conn must be closed after a timeout")
	}
}

func TestCtxCancelReleasesCallerConnSurvives(t *testing.T) {
	c, f := pipe(t, Options{})
	release := make(chan struct{})
	go func() {
		h1, _ := f.next()
		<-release
		f.reply(h1.CorrID, &wire.HeartbeatResponse{}) // late answer, dropped by the client
		h2, _ := f.next()
		f.reply(h2.CorrID, &wire.HeartbeatResponse{ErrorCode: wire.RebalanceInProgress})
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var r wire.HeartbeatResponse
	if err := c.Do(ctx, hb(), &r); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want ctx error, got %v", err)
	}
	close(release)
	var r2 wire.HeartbeatResponse
	if err := c.Do(context.Background(), hb(), &r2); err != nil {
		t.Fatal(err)
	}
	if r2.ErrorCode != wire.RebalanceInProgress {
		t.Fatal("second response must match second request")
	}
}

func TestCloseFailsAllPendingAndIsIdempotent(t *testing.T) {
	c, f := pipe(t, Options{})
	go func() {
		for {
			if _, err := f.next(); err != nil {
				return
			}
		}
	}()
	errs := make(chan error, 3)
	for i := 0; i < 3; i++ {
		go func() {
			var r wire.HeartbeatResponse
			errs <- c.Do(context.Background(), hb(), &r)
		}()
	}
	time.Sleep(50 * time.Millisecond)
	c.Close()
	c.Close()
	for i := 0; i < 3; i++ {
		if err := <-errs; !errors.Is(err, ErrConnClosed) {
			t.Fatalf("want ErrConnClosed, got %v", err)
		}
	}
	var r wire.HeartbeatResponse
	if err := c.Do(context.Background(), hb(), &r); !errors.Is(err, ErrConnClosed) {
		t.Fatalf("Do after close: %v", err)
	}
}

func TestPeerCloseFailsPending(t *testing.T) {
	c, f := pipe(t, Options{})
	go func() { f.next(); f.nc.Close() }()
	var r wire.HeartbeatResponse
	if err := c.Do(context.Background(), hb(), &r); !errors.Is(err, ErrConnClosed) {
		t.Fatalf("want ErrConnClosed, got %v", err)
	}
}

func TestMaxInFlightBackpressure(t *testing.T) {
	c, f := pipe(t, Options{MaxInFlight: 2})
	got := make(chan wire.RequestHeader, 10)
	go func() {
		for {
			h, err := f.next()
			if err != nil {
				return
			}
			got <- h
		}
	}()
	for i := 0; i < 3; i++ {
		go func() {
			var r wire.HeartbeatResponse
			c.Do(context.Background(), hb(), &r)
		}()
	}
	time.Sleep(100 * time.Millisecond)
	if n := len(got); n != 2 {
		t.Fatalf("broker saw %d requests in flight, want 2", n)
	}
}

func TestHandshakeUnsupportedVersion(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	f := &fakeBroker{nc: b}
	go func() {
		h, _ := f.next()
		var apis []wire.ApiVersionRange
		for k, v := range wire.Pins {
			max := v
			if k == wire.KeyFetch {
				max = 10 // too old for Fetch v11
			}
			apis = append(apis, wire.ApiVersionRange{Key: k, Min: 0, Max: max})
		}
		f.reply(h.CorrID, &wire.ApiVersionsResponse{APIs: apis})
	}()
	_, err := Dial(context.Background(), "x", Options{Dial: func(context.Context, string, string) (net.Conn, error) { return a, nil }})
	if !errors.Is(err, &kt.Error{Code: int16(wire.UnsupportedVersion)}) {
		t.Fatalf("want UNSUPPORTED_VERSION, got %v", err)
	}
}

func TestHandshakeOK(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	f := &fakeBroker{nc: b}
	go func() {
		h, _ := f.next()
		var apis []wire.ApiVersionRange
		for k, v := range wire.Pins {
			apis = append(apis, wire.ApiVersionRange{Key: k, Min: 0, Max: v + 3})
		}
		f.reply(h.CorrID, &wire.ApiVersionsResponse{APIs: apis})
	}()
	c, err := Dial(context.Background(), "x", Options{Dial: func(context.Context, string, string) (net.Conn, error) { return a, nil }})
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
}
