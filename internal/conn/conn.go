// Package conn is one pipelined, full-duplex Kafka connection: one writer
// goroutine, one reader goroutine and a FIFO of in-flight calls matched by
// correlation ID. Dial runs the handshake in the design's order: TLS (when
// configured), ApiVersions, then SASL (when configured), and re-authenticates
// between requests before a KIP-368 session lifetime runs out.
package conn

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/volnyx/kago/internal/kt"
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
	TLS             *tls.Config   // nil = plaintext; applied on top of Dial
	SASL            kt.SASL       // nil = no authentication
	// ReauthFraction is the share of a KIP-368 session lifetime after which
	// the connection re-authenticates (default 0.85).
	ReauthFraction float64
	SkipHandshake  bool // tests only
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
	if o.ReauthFraction <= 0 || o.ReauthFraction >= 1 {
		o.ReauthFraction = 0.85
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

	// gate lets requests share the connection (read lock) and makes a
	// re-authentication exclusive (write lock), so no request is in flight
	// while the SASL exchange runs.
	gate     sync.RWMutex
	reauthAt atomic.Int64 // unix nanos; 0 = no session lifetime
	reauths  atomic.Int64

	closed chan struct{}
	once   sync.Once
	err    error
	wg     sync.WaitGroup
}

var framePool = sync.Pool{New: func() any { b := make([]byte, 0, 4096); return &b }}

// Dial opens a connection and, unless SkipHandshake, runs the handshake: TLS
// when configured, ApiVersions (every pinned version must be supported), then
// SASL when configured.
func Dial(ctx context.Context, addr string, opts Options) (*Conn, error) {
	opts.defaults()
	nc, err := opts.Dial(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("%w: dial %s: %w", ErrConnClosed, addr, err)
	}
	if opts.TLS != nil {
		if nc, err = clientTLS(ctx, nc, addr, opts); err != nil {
			return nil, err
		}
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

// clientTLS wraps nc in TLS. The expected server name is the host of the
// address being dialled, set per broker on every dial: broker addresses come
// from metadata, so one name for the whole cluster would fail certificate
// checks on every broker but the seed. An explicit ServerName is kept.
func clientTLS(ctx context.Context, nc net.Conn, addr string, opts Options) (net.Conn, error) {
	cfg := opts.TLS.Clone()
	if cfg.ServerName == "" {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			host = addr
		}
		cfg.ServerName = host
	}
	tc := tls.Client(nc, cfg)
	hctx, cancel := context.WithTimeout(ctx, opts.RequestTimeout)
	defer cancel()
	if err := tc.HandshakeContext(hctx); err != nil {
		nc.Close()
		return nil, fmt.Errorf("%w: TLS handshake with %s: %w", ErrConnClosed, addr, err)
	}
	return tc, nil
}

func isSASLKey(k int16) bool { return k == wire.KeySaslHandshake || k == wire.KeySaslAuth }

func (c *Conn) handshake(ctx context.Context) error {
	var resp wire.ApiVersionsResponse
	if err := c.do(ctx, &wire.ApiVersionsRequest{}, &resp, 0); err != nil {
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
		if isSASLKey(key) && c.opts.SASL == nil {
			continue // only needed when SASL is configured
		}
		r, ok := have[key]
		if !ok || v < r.Min || v > r.Max {
			return wire.Fatal(wire.UnsupportedVersion, "ApiVersions",
				fmt.Sprintf("broker %s supports %s v%d-v%d, kago needs v%d", c.addr, wire.APIName(key), r.Min, r.Max, v))
		}
	}
	if c.opts.SASL != nil {
		return c.authenticate(ctx)
	}
	return nil
}

// authenticate runs one SASL exchange: SaslHandshake names the mechanism, then
// SaslAuthenticate rounds carry the mechanism's tokens. Any failure is fatal
// (SASL_AUTHENTICATION_FAILED or UNSUPPORTED_SASL_MECHANISM): retrying with
// the same credentials cannot succeed.
func (c *Conn) authenticate(ctx context.Context) error {
	mech := c.opts.SASL.Mechanism()
	sess, err := c.opts.SASL.Begin(ctx)
	if err != nil {
		return wire.Fatal(wire.SaslAuthenticationFailed, "SASL "+mech, err.Error())
	}
	var hs wire.SaslHandshakeResponse
	if err := c.do(ctx, &wire.SaslHandshakeRequest{Mechanism: mech}, &hs, 0); err != nil {
		return err
	}
	if hs.ErrorCode != wire.None {
		return wire.Fatal(hs.ErrorCode, "SaslHandshake", fmt.Sprintf("broker %s enables %v, kago asked for %s", c.addr, hs.Mechanisms, mech))
	}
	var challenge []byte
	var lifetime int64
	for round := 0; ; round++ {
		if round > 16 {
			return wire.Fatal(wire.IllegalSaslState, "SASL "+mech, "exchange did not finish")
		}
		tok, done, err := sess.Step(challenge)
		if err != nil {
			return wire.Fatal(wire.SaslAuthenticationFailed, "SASL "+mech, err.Error())
		}
		if done && tok == nil {
			break
		}
		var ar wire.SaslAuthenticateResponse
		if err := c.do(ctx, &wire.SaslAuthenticateRequest{AuthBytes: tok}, &ar, 0); err != nil {
			return err
		}
		if ar.ErrorCode != wire.None {
			msg := c.addr
			if ar.ErrorMessage != nil {
				msg = *ar.ErrorMessage
			}
			return wire.Fatal(ar.ErrorCode, "SaslAuthenticate", msg)
		}
		challenge, lifetime = ar.AuthBytes, ar.SessionLifetimeMs
		if done {
			break
		}
	}
	if lifetime > 0 {
		d := time.Duration(float64(time.Duration(lifetime)*time.Millisecond) * c.opts.ReauthFraction)
		c.reauthAt.Store(time.Now().Add(d).UnixNano())
	} else {
		c.reauthAt.Store(0)
	}
	return nil
}

func (c *Conn) reauthDue() bool {
	at := c.reauthAt.Load()
	return at != 0 && time.Now().UnixNano() >= at
}

// Reauths reports how many KIP-368 re-authentications this connection ran.
func (c *Conn) Reauths() int64 { return c.reauths.Load() }

// reauth re-runs the SASL exchange with no request in flight. A failure closes
// the connection like any other I/O error; an authentication failure is also
// returned as fatal.
func (c *Conn) reauth(ctx context.Context) error {
	c.gate.Lock()
	defer c.gate.Unlock()
	if !c.reauthDue() {
		return nil // another caller already did it
	}
	// Wait for every in-flight request to finish by holding all slots.
	held := 0
	release := func() {
		for ; held > 0; held-- {
			<-c.sem
		}
	}
	for held < c.opts.MaxInFlight {
		select {
		case c.sem <- struct{}{}:
			held++
		case <-c.closed:
			release()
			return c.err
		case <-ctx.Done():
			release()
			return ctx.Err()
		}
	}
	release()
	// The exchange must finish even if this caller gives up, or the stream
	// would be left mid-authentication.
	actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.opts.RequestTimeout)
	defer cancel()
	if err := c.authenticate(actx); err != nil {
		c.fail(fmt.Errorf("%w: re-authentication with %s failed: %v", ErrConnClosed, c.addr, err))
		return err
	}
	c.reauths.Add(1)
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
// the caller at once; the response is still read and then dropped. When the
// SASL session is due for renewal, the re-authentication runs first.
func (c *Conn) DoTimeout(ctx context.Context, req wire.Request, resp wire.Message, extra time.Duration) error {
	if err := c.Err(); err != nil {
		return err
	}
	if c.reauthDue() {
		if err := c.reauth(ctx); err != nil {
			return err
		}
	}
	c.gate.RLock()
	defer c.gate.RUnlock()
	return c.do(ctx, req, resp, extra)
}

// do sends one request without the re-authentication gate (the handshake and
// the re-authentication itself use it).
func (c *Conn) do(ctx context.Context, req wire.Request, resp wire.Message, extra time.Duration) error {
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
