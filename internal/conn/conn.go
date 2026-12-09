// Package conn is one pipelined, full-duplex Kafka connection: one writer
// goroutine, one reader goroutine and a FIFO of in-flight calls matched by
// correlation ID.
package conn

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/volnyx/kago/internal/wire"
)

// ErrConnClosed is returned for every failure that kills a connection. It is
// retriable: the next Do on a fresh connection may succeed.
var ErrConnClosed = errors.New("kago: connection closed")

// Causes wrapped together with ErrConnClosed.
var (
	ErrRequestTimeout = errors.New("request timed out")
	ErrDesync         = errors.New("correlation ID mismatch")
	ErrFrameTooLarge  = errors.New("response frame too large")
)

// DialFunc dials a TCP (or TLS) connection; it must resolve the host on every call.
type DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// Options configure a connection.
type Options struct {
	ClientID        string
	MaxInFlight     int           // default 5
	MaxResponseSize int32         // default 128 MiB
	RequestTimeout  time.Duration // default 30 s
	Dial            DialFunc      // default net.Dialer with 15 s keepalive
	SkipHandshake   bool          // tests only
}

const (
	DefaultMaxInFlight     = 5
	DefaultMaxResponseSize = 128 << 20
	DefaultRequestTimeout  = 30 * time.Second
)

func (o *Options) defaults() {
	if o.MaxInFlight <= 0 {
		o.MaxInFlight = DefaultMaxInFlight
	}
	if o.MaxResponseSize <= 0 {
		o.MaxResponseSize = DefaultMaxResponseSize
	}
	if o.RequestTimeout <= 0 {
		o.RequestTimeout = DefaultRequestTimeout
	}
	if o.Dial == nil {
		d := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 15 * time.Second}
		o.Dial = d.DialContext
	}
}

type result struct {
	body []byte
	err  error
}

type call struct {
	corrID   int32
	frame    *[]byte
	deadline time.Time
	done     chan result // buffered(1): the reader never blocks on a caller that left
}

// Conn is one broker connection.
type Conn struct {
	addr string
	nc   net.Conn
	opts Options

	send chan *call
	sem  chan struct{} // MaxInFlight slots

	mu    sync.Mutex
	queue []*call // in-flight FIFO, in write order

	nextID atomic.Int32
	closed chan struct{}
	once   sync.Once
	err    error
	wg     sync.WaitGroup
}

var framePool = sync.Pool{New: func() any { b := make([]byte, 0, 4096); return &b }}

// Dial opens a connection and, unless SkipHandshake, checks every pinned API
// version against the broker's ApiVersions response.
func Dial(ctx context.Context, addr string, opts Options) (*Conn, error) {
	opts.defaults()
	nc, err := opts.Dial(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("%w: dial %s: %v", ErrConnClosed, addr, err)
	}
	c := New(nc, addr, opts)
	if !opts.SkipHandshake {
		if err := c.handshake(ctx); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

// New wraps an established net.Conn without a handshake.
func New(nc net.Conn, addr string, opts Options) *Conn {
	opts.defaults()
	c := &Conn{
		addr:   addr,
		nc:     nc,
		opts:   opts,
		send:   make(chan *call, opts.MaxInFlight),
		sem:    make(chan struct{}, opts.MaxInFlight),
		closed: make(chan struct{}),
	}
	c.wg.Add(2)
	go c.writeLoop()
	go c.readLoop()
	return c
}

func (c *Conn) handshake(ctx context.Context) error {
	var resp wire.ApiVersionsResponse
	if err := c.Do(ctx, &wire.ApiVersionsRequest{}, &resp); err != nil {
		return err
	}
	if resp.ErrorCode != wire.None {
		return wire.Fatal(resp.ErrorCode, "ApiVersions", c.addr)
	}
	have := map[int16]wire.ApiVersionRange{}
	for _, a := range resp.APIs {
		have[a.Key] = a
	}
	for key, v := range wire.Pins {
		r, ok := have[key]
		if !ok || v < r.Min || v > r.Max {
			return wire.Fatal(wire.UnsupportedVersion, "ApiVersions",
				fmt.Sprintf("broker %s supports %s v%d-v%d, kago needs v%d", c.addr, wire.APIName(key), r.Min, r.Max, v))
		}
	}
	return nil
}

// Addr is the address this connection was dialled with.
func (c *Conn) Addr() string { return c.addr }

// Done is closed when the connection dies.
func (c *Conn) Done() <-chan struct{} { return c.closed }

// Err returns why the connection died, or nil while it is alive.
func (c *Conn) Err() error {
	select {
	case <-c.closed:
		return c.err
	default:
		return nil
	}
}

// Alive reports whether the connection is still usable.
func (c *Conn) Alive() bool { return c.Err() == nil }

// Close closes the connection; every pending call fails with ErrConnClosed.
// It is idempotent and returns after both loops exit.
func (c *Conn) Close() error {
	c.fail(fmt.Errorf("%w: closed by client", ErrConnClosed))
	c.wg.Wait()
	return nil
}

func (c *Conn) fail(err error) {
	c.once.Do(func() {
		c.err = err
		close(c.closed)
		c.nc.Close()
		c.mu.Lock()
		q := c.queue
		c.queue = nil
		c.mu.Unlock()
		for _, cl := range q {
			cl.done <- result{err: err}
		}
	})
}

// Do sends req and decodes the response into resp.
func (c *Conn) Do(ctx context.Context, req wire.Request, resp wire.Message) error {
	return c.DoTimeout(ctx, req, resp, 0)
}

// DoTimeout is Do with extra time added to the request timeout (FetchMaxWait
// for fetches, the rebalance timeout for JoinGroup). Cancelling ctx releases
// the caller at once; the response is still read and then dropped.
func (c *Conn) DoTimeout(ctx context.Context, req wire.Request, resp wire.Message, extra time.Duration) error {
	if err := c.Err(); err != nil {
		return err
	}
	select {
	case c.sem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.closed:
		return c.err
	}
	id := c.nextID.Add(1)
	buf := framePool.Get().(*[]byte)
	e := wire.NewEncoder(*buf)
	wire.AppendRequestFrame(e, id, c.opts.ClientID, req)
	*buf = e.Bytes()
	cl := &call{corrID: id, frame: buf, deadline: time.Now().Add(c.opts.RequestTimeout + extra), done: make(chan result, 1)}
	select {
	case c.send <- cl:
	case <-ctx.Done():
		<-c.sem
		framePool.Put(buf)
		return ctx.Err()
	case <-c.closed:
		return c.err
	}
	var r result
	select {
	case r = <-cl.done:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.closed:
		select {
		case r = <-cl.done:
		default:
			return c.err
		}
	}
	if r.err != nil {
		return r.err
	}
	d := wire.NewDecoder(r.body)
	resp.Decode(d)
	if err := d.Err(); err != nil {
		err = fmt.Errorf("%w: malformed %s response: %v", ErrConnClosed, wire.APIName(req.Key()), err)
		c.fail(err)
		return err
	}
	return nil
}

func (c *Conn) writeLoop() {
	defer c.wg.Done()
	bw := bufio.NewWriterSize(c.nc, 64<<10)
	for {
		var cl *call
		select {
		case cl = <-c.send:
		case <-c.closed:
			return
		}
		c.mu.Lock()
		select {
		case <-c.closed:
			c.mu.Unlock()
			cl.done <- result{err: c.err}
			return
		default:
		}
		c.queue = append(c.queue, cl)
		if len(c.queue) == 1 {
			c.nc.SetReadDeadline(cl.deadline)
		}
		c.mu.Unlock()
		c.nc.SetWriteDeadline(time.Now().Add(c.opts.RequestTimeout))
		_, err := bw.Write(*cl.frame)
		framePool.Put(cl.frame)
		if err == nil && len(c.send) == 0 {
			err = bw.Flush()
		}
		if err != nil {
			c.fail(fmt.Errorf("%w: write %s: %v", ErrConnClosed, c.addr, err))
			return
		}
	}
}

func (c *Conn) readLoop() {
	defer c.wg.Done()
	br := bufio.NewReaderSize(c.nc, 64<<10)
	var hdr [4]byte
	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			c.fail(c.readErr(err))
			return
		}
		size := int32(binary.BigEndian.Uint32(hdr[:]))
		if size < 4 || size > c.opts.MaxResponseSize {
			c.fail(fmt.Errorf("%w: %w: %d bytes from %s", ErrConnClosed, ErrFrameTooLarge, size, c.addr))
			return
		}
		body := make([]byte, size)
		if _, err := io.ReadFull(br, body); err != nil {
			c.fail(c.readErr(err))
			return
		}
		c.mu.Lock()
		if len(c.queue) == 0 {
			c.mu.Unlock()
			c.fail(fmt.Errorf("%w: %w: unsolicited response from %s", ErrConnClosed, ErrDesync, c.addr))
			return
		}
		head := c.queue[0]
		c.queue[0] = nil
		c.queue = c.queue[1:]
		if len(c.queue) > 0 {
			c.nc.SetReadDeadline(c.queue[0].deadline)
		} else {
			c.nc.SetReadDeadline(time.Time{})
		}
		c.mu.Unlock()
		<-c.sem
		corr := int32(binary.BigEndian.Uint32(body[:4]))
		if corr != head.corrID {
			err := fmt.Errorf("%w: %w: got %d want %d from %s", ErrConnClosed, ErrDesync, corr, head.corrID, c.addr)
			head.done <- result{err: err}
			c.fail(err)
			return
		}
		head.done <- result{body: body[4:]}
	}
}

func (c *Conn) readErr(err error) error {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return fmt.Errorf("%w: %w on %s", ErrConnClosed, ErrRequestTimeout, c.addr)
	}
	return fmt.Errorf("%w: read %s: %v", ErrConnClosed, c.addr, err)
}
