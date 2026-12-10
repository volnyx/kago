// Package cluster keeps an immutable metadata snapshot (swapped through
// atomic.Pointer), a lazily dialled broker pool, and one refresher goroutine
// that coalesces refresh requests.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/volnyx/kago/internal/backoff"
	"github.com/volnyx/kago/internal/conn"
	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/wire"
)

// Leader is a partition's leader and leader epoch. ID -1 means no leader.
type Leader struct {
	ID    int32
	Epoch int32
}

// Snapshot is one immutable view of cluster metadata.
type Snapshot struct {
	Version    uint64
	Brokers    map[int32]string             // node ID -> host:port
	Leaders    map[kt.TopicPartition]Leader // subscribed partitions
	Partitions map[string]int32             // topic -> partition count (0 = unknown topic)
}

// Options configure a Cluster.
type Options struct {
	Seeds       []string
	Topics      []string
	Conn        conn.Options
	MaxAge      time.Duration // periodic refresh (default 5 min)
	MinInterval time.Duration // minimum gap between refreshes (default 100 ms)
	BackoffMin  time.Duration
	BackoffMax  time.Duration
	Logger      *slog.Logger

	// OnUnreachable is called once per broker address when bootstrap worked
	// but dialling a broker's advertised address fails in a way that points
	// at a misconfigured advertised.listeners (DNS failure, refused, no route).
	OnUnreachable func(id int32, addr string, err error)
}

// Cluster is the metadata snapshot plus the broker pool.
type Cluster struct {
	opts Options

	snap    atomic.Pointer[Snapshot]
	mu      sync.Mutex
	brokers map[int32]*Broker
	version uint64

	kick     chan struct{}  // buffered(1): coalesced refresh requests
	updates  chan *Snapshot // buffered(1): latest snapshot wins
	fatal    chan error     // buffered(1)
	ready    chan struct{}
	readyOne sync.Once
	metaConn atomic.Pointer[func() *conn.Conn]

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New returns a Cluster; call Start to begin bootstrapping.
func New(opts Options) *Cluster {
	if opts.MaxAge <= 0 {
		opts.MaxAge = 5 * time.Minute
	}
	if opts.MinInterval <= 0 {
		opts.MinInterval = 100 * time.Millisecond
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Cluster{
		opts:    opts,
		brokers: map[int32]*Broker{},
		kick:    make(chan struct{}, 1),
		updates: make(chan *Snapshot, 1),
		fatal:   make(chan error, 1),
		ready:   make(chan struct{}),
	}
}

// Start launches the refresher, which bootstraps from the seeds.
func (c *Cluster) Start(ctx context.Context) {
	ctx, c.cancel = context.WithCancel(ctx)
	c.wg.Add(1)
	go c.refresher(ctx)
}

// Close stops the refresher and closes every broker connection.
func (c *Cluster) Close() {
	if c.cancel != nil {
		c.cancel()
	}
	c.wg.Wait()
	c.mu.Lock()
	bs := c.brokers
	c.brokers = map[int32]*Broker{}
	c.mu.Unlock()
	for _, b := range bs {
		b.Close()
	}
}

// Ready is closed once the first snapshot exists.
func (c *Cluster) Ready() <-chan struct{} { return c.ready }

// Snapshot returns the current snapshot (nil before Ready).
func (c *Cluster) Snapshot() *Snapshot { return c.snap.Load() }

// Updates delivers new snapshots; only the latest is kept.
func (c *Cluster) Updates() <-chan *Snapshot { return c.updates }

// Fatal delivers a non-retriable metadata error (e.g. TOPIC_AUTHORIZATION_FAILED).
func (c *Cluster) Fatal() <-chan error { return c.fatal }

// Invalidate requests a refresh. It never blocks; concurrent requests coalesce.
func (c *Cluster) Invalidate() {
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

// SetMetadataConn installs the preferred connection for metadata (the
// coordinator connection, which never holds a long poll).
func (c *Cluster) SetMetadataConn(f func() *conn.Conn) { c.metaConn.Store(&f) }

// Broker returns the pooled broker for id, or nil if it is not in the snapshot.
func (c *Cluster) Broker(id int32) *Broker {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.brokers[id]
}

func (c *Cluster) refresher(ctx context.Context) {
	defer c.wg.Done()
	bo := backoff.New(c.opts.BackoffMin, c.opts.BackoffMax)
	timer := time.NewTimer(0)
	defer timer.Stop()
	<-timer.C
	var last time.Time
	for {
		// enforce the minimum interval between refreshes
		if d := c.opts.MinInterval - time.Since(last); d > 0 {
			if backoff.Sleep(ctx, d) != nil {
				return
			}
		}
		// drain a pending kick: this refresh covers it
		select {
		case <-c.kick:
		default:
		}
		for {
			err := c.refreshOnce(ctx)
			last = time.Now()
			if err == nil {
				bo.Reset()
				break
			}
			if ctx.Err() != nil {
				return
			}
			var fe *kt.Error
			if errors.As(err, &fe) {
				select {
				case c.fatal <- err:
				default:
				}
			}
			c.opts.Logger.Debug("kago: metadata refresh failed, retrying", "err", err)
			if backoff.Sleep(ctx, bo.Next()) != nil {
				return
			}
		}
		timer.Reset(c.opts.MaxAge)
		select {
		case <-ctx.Done():
			return
		case <-c.kick:
		case <-timer.C:
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}
}

func (c *Cluster) refreshOnce(ctx context.Context) error {
	var resp wire.MetadataResponse
	req := &wire.MetadataRequest{Topics: append([]string{}, c.opts.Topics...)}
	if err := c.Do(ctx, req, &resp); err != nil {
		return err
	}
	s := &Snapshot{Brokers: map[int32]string{}, Leaders: map[kt.TopicPartition]Leader{}, Partitions: map[string]int32{}}
	for _, b := range resp.Brokers {
		s.Brokers[b.NodeID] = net.JoinHostPort(b.Host, strconv.Itoa(int(b.Port)))
	}
	if len(s.Brokers) == 0 {
		return fmt.Errorf("kago: metadata lists no brokers")
	}
	for _, t := range resp.Topics {
		switch t.ErrorCode.Class() {
		case wire.ClassNone:
		case wire.ClassFatal:
			return wire.Fatal(t.ErrorCode, "Metadata", t.Name)
		default:
			s.Partitions[t.Name] = 0
			continue
		}
		s.Partitions[t.Name] = int32(len(t.Partitions))
		for _, p := range t.Partitions {
			l := Leader{ID: p.Leader, Epoch: p.LeaderEpoch}
			if p.ErrorCode != wire.None && p.ErrorCode != wire.LeaderNotAvailable {
				l.ID = -1
			}
			if _, ok := s.Brokers[l.ID]; !ok {
				l.ID = -1
			}
			s.Leaders[kt.TopicPartition{Topic: t.Name, Partition: p.Partition}] = l
		}
	}
	c.mu.Lock()
	c.version++
	s.Version = c.version
	for id, addr := range s.Brokers {
		if b, ok := c.brokers[id]; ok {
			b.setAddr(addr)
		} else {
			c.brokers[id] = newBroker(id, addr, c.opts)
		}
	}
	var gone []*Broker
	for id, b := range c.brokers {
		if _, ok := s.Brokers[id]; !ok {
			gone = append(gone, b)
			delete(c.brokers, id)
		}
	}
	c.snap.Store(s)
	c.mu.Unlock()
	for _, b := range gone {
		b.Close()
	}
	select {
	case <-c.updates:
	default:
	}
	c.updates <- s
	c.readyOne.Do(func() { close(c.ready) })
	return nil
}

// Do sends a request to any reachable broker: the preferred metadata
// connection first, then open broker connections, then known brokers that are
// not backing off, then the seeds (on a temporary connection).
func (c *Cluster) Do(ctx context.Context, req wire.Request, resp wire.Message) error {
	var lastErr error = errors.New("kago: no broker reachable")
	try := func(cc *conn.Conn) (bool, error) {
		err := cc.Do(ctx, req, resp)
		if err == nil {
			return true, nil
		}
		lastErr = err
		return false, ctx.Err()
	}
	if f := c.metaConn.Load(); f != nil {
		if cc := (*f)(); cc != nil && cc.Alive() {
			if ok, err := try(cc); ok || err != nil {
				return err
			}
		}
	}
	c.mu.Lock()
	bs := make([]*Broker, 0, len(c.brokers))
	for _, b := range c.brokers {
		bs = append(bs, b)
	}
	c.mu.Unlock()
	rand.Shuffle(len(bs), func(i, j int) { bs[i], bs[j] = bs[j], bs[i] })
	for _, b := range bs {
		if cc := b.Current(); cc != nil {
			if ok, err := try(cc); ok || err != nil {
				return err
			}
		}
	}
	for _, b := range bs {
		cc, err := b.TryConn(ctx)
		if err != nil {
			var fe *kt.Error
			if errors.As(err, &fe) {
				return err
			}
			lastErr = err
			continue
		}
		if ok, err := try(cc); ok || err != nil {
			return err
		}
	}
	seeds := append([]string{}, c.opts.Seeds...)
	rand.Shuffle(len(seeds), func(i, j int) { seeds[i], seeds[j] = seeds[j], seeds[i] })
	for _, s := range seeds {
		cc, err := conn.Dial(ctx, s, c.opts.Conn)
		if err != nil {
			var fe *kt.Error
			if errors.As(err, &fe) {
				return err
			}
			lastErr = err
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		ok, err := try(cc)
		cc.Close() // bootstrap connection closes once broker IDs are known
		if ok || err != nil {
			return err
		}
	}
	return lastErr
}

// Broker is one pooled broker: a lazily dialled connection with backoff.
type Broker struct {
	ID int32

	opts   conn.Options
	dialMu sync.Mutex

	onUnreachable func(id int32, addr string, err error)
	reportedAddr  string // address already reported unreachable

	mu       sync.Mutex
	addr     string
	c        *conn.Conn
	nextDial time.Time
	bo       *backoff.Backoff
	closed   bool
}

func newBroker(id int32, addr string, o Options) *Broker {
	b := &Broker{ID: id, addr: addr, opts: o.Conn, bo: backoff.New(o.BackoffMin, o.BackoffMax)}
	if o.OnUnreachable != nil && !isSeed(addr, o.Seeds) {
		b.onUnreachable = o.OnUnreachable
	}
	return b
}

func isSeed(addr string, seeds []string) bool {
	for _, s := range seeds {
		if s == addr {
			return true
		}
	}
	return false
}

// advertisedProblem reports dial errors that usually mean the broker
// advertises an address this client cannot reach: the name does not resolve,
// nothing listens there, or there is no route. A timeout or reset is more
// often a real outage, so it is not reported here.
func advertisedProblem(err error) bool {
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	return errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EHOSTUNREACH) || errors.Is(err, syscall.ENETUNREACH)
}

// Addr returns the broker's current address.
func (b *Broker) Addr() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.addr
}

func (b *Broker) setAddr(addr string) {
	b.mu.Lock()
	var old *conn.Conn
	if addr != b.addr {
		b.addr = addr
		old, b.c = b.c, nil
	}
	b.mu.Unlock()
	if old != nil {
		old.Close()
	}
}

// Current returns the open connection, if any, without dialling.
func (b *Broker) Current() *conn.Conn {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.c != nil && b.c.Alive() {
		return b.c
	}
	return nil
}

// Conn returns the broker's connection, dialling if needed. A broker that
// failed recently is re-dialled only after its backoff delay.
func (b *Broker) Conn(ctx context.Context) (*conn.Conn, error) { return b.conn(ctx, true) }

// TryConn is Conn without waiting out a backoff delay.
func (b *Broker) TryConn(ctx context.Context) (*conn.Conn, error) { return b.conn(ctx, false) }

func (b *Broker) conn(ctx context.Context, wait bool) (*conn.Conn, error) {
	b.dialMu.Lock()
	defer b.dialMu.Unlock()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, fmt.Errorf("%w: broker %d removed", conn.ErrConnClosed, b.ID)
	}
	if b.c != nil && b.c.Alive() {
		c := b.c
		b.mu.Unlock()
		return c, nil
	}
	delay := time.Until(b.nextDial)
	addr := b.addr
	b.mu.Unlock()
	if delay > 0 {
		if !wait {
			return nil, fmt.Errorf("%w: broker %d backing off", conn.ErrConnClosed, b.ID)
		}
		if err := backoff.Sleep(ctx, delay); err != nil {
			return nil, err
		}
	}
	c, err := conn.Dial(ctx, addr, b.opts) // resolves the host on every dial
	b.mu.Lock()
	defer b.mu.Unlock()
	if err != nil {
		if ctx.Err() == nil {
			b.nextDial = time.Now().Add(b.bo.Next())
			if b.onUnreachable != nil && b.reportedAddr != addr && advertisedProblem(err) {
				b.reportedAddr = addr
				go b.onUnreachable(b.ID, addr, err)
			}
		}
		return nil, err
	}
	b.bo.Reset()
	b.nextDial = time.Time{}
	if b.closed {
		c.Close()
		return nil, fmt.Errorf("%w: broker %d removed", conn.ErrConnClosed, b.ID)
	}
	b.c = c
	return c, nil
}

// BackoffAttempt reports the broker's current backoff step (0 after a successful dial).
func (b *Broker) BackoffAttempt() int { return b.bo.Attempt() }

// Close closes the broker's connection and stops future dials.
func (b *Broker) Close() {
	b.mu.Lock()
	b.closed = true
	c := b.c
	b.c = nil
	b.mu.Unlock()
	if c != nil {
		c.Close()
	}
}
