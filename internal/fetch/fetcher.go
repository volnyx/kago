package fetch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/volnyx/kago/internal/cluster"
	"github.com/volnyx/kago/internal/conn"
	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/obs"
	"github.com/volnyx/kago/internal/wire"
)

// Partition is one partition owned by a fetcher, with its fetch position.
type Partition struct {
	TP     kt.TopicPartition
	Offset int64 // next offset to fetch; -1 = resolve with ListOffsets
	Epoch  int32 // current leader epoch, sent for KIP-320 fencing
	Queue  *Queue
	Gen    int32 // assignment generation, tagged on every batch
}

// ReportKind says what a fetcher is telling the manager.
type ReportKind int

const (
	HandBack    ReportKind = iota + 1 // partitions returned with positions (routing error or lost connection)
	BrokerDown                        // the connection failed
	BrokerUp                          // a fetch succeeded
	OffsetReset                       // OFFSET_OUT_OF_RANGE reset a partition
	FatalError                        // non-retriable error
	Exited                            // the fetcher goroutine ended on its own
)

// Report is one message from a fetcher to the manager.
type Report struct {
	Kind    ReportKind
	Fetcher *Fetcher
	Broker  int32
	Parts   []Partition
	Err     error
}

// Mailbox is an unbounded report queue: fetchers never block on the manager.
type Mailbox struct {
	mu   sync.Mutex
	list []Report
	sig  chan struct{}
}

// NewMailbox returns an empty mailbox.
func NewMailbox() *Mailbox { return &Mailbox{sig: make(chan struct{}, 1)} }

// Put adds a report.
func (m *Mailbox) Put(r Report) {
	m.mu.Lock()
	m.list = append(m.list, r)
	m.mu.Unlock()
	select {
	case m.sig <- struct{}{}:
	default:
	}
}

// C is signalled when reports are waiting.
func (m *Mailbox) C() <-chan struct{} { return m.sig }

// Drain returns and clears every waiting report.
func (m *Mailbox) Drain() []Report {
	m.mu.Lock()
	defer m.mu.Unlock()
	l := m.list
	m.list = nil
	return l
}

// Options configure every fetcher.
type Options struct {
	MaxWait           time.Duration
	MinBytes          int32
	MaxBytes          int32
	PartitionMaxBytes int32
	PerPartitionCap   int64
	// MaxBatchBytes is how many record bytes one partition's decode holds at
	// a time; past it, decoding stops at a record boundary and the next Fetch
	// continues from the following offset (0 = 32 MiB).
	MaxBatchBytes  int64
	ResetTimestamp int64 // wire.TimestampEarliest or wire.TimestampLatest
	Budget         *Budget
	Mailbox        *Mailbox
	Logger         *slog.Logger
	Now            func() time.Time
	// HighWatermark, when set, receives each partition's high watermark from
	// every successful fetch response (for lag).
	HighWatermark func(tp kt.TopicPartition, hw int64)
	Metrics       *obs.Instruments // nil = no-op
}

type cmdKind int

const (
	cmdAssign cmdKind = iota
	cmdRevoke
)

type cmd struct {
	kind  cmdKind
	parts []Partition
	tps   []kt.TopicPartition
	reply chan []Partition
}

// Fetcher fetches every partition one broker serves, in one request per round.
type Fetcher struct {
	broker *cluster.Broker
	opts   Options

	ctx    context.Context
	cancel context.CancelFunc
	cmds   chan cmd
	wake   chan struct{}
	done   chan struct{}

	// owned by the fetcher goroutine
	parts         map[kt.TopicPartition]*Partition
	order         []kt.TopicPartition
	throttleUntil time.Time
	up            bool

	final []Partition // set before done closes when stopped
}

// Start launches a fetcher for one broker.
func Start(ctx context.Context, b *cluster.Broker, opts Options) *Fetcher {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if opts.Metrics == nil {
		opts.Metrics = obs.New(nil, "", "")
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	ctx, cancel := context.WithCancel(ctx)
	f := &Fetcher{
		broker: b, opts: opts, ctx: ctx, cancel: cancel,
		cmds: make(chan cmd), wake: make(chan struct{}, 1), done: make(chan struct{}),
		parts: map[kt.TopicPartition]*Partition{},
	}
	go f.loop()
	return f
}

// Broker returns the broker ID this fetcher reads from.
func (f *Fetcher) Broker() int32 { return f.broker.ID }

// Done is closed when the fetcher goroutine has exited.
func (f *Fetcher) Done() <-chan struct{} { return f.done }

// Assign adds partitions (or updates the epoch and generation of owned ones).
// It returns false if the fetcher has already exited.
func (f *Fetcher) Assign(parts []Partition) bool {
	r := make(chan []Partition, 1)
	select {
	case f.cmds <- cmd{kind: cmdAssign, parts: parts, reply: r}:
		<-r
		return true
	case <-f.done:
		return false
	}
}

// Revoke removes partitions and returns them with their fetch positions. An
// in-flight request is abandoned so the move takes effect at once.
func (f *Fetcher) Revoke(tps []kt.TopicPartition) []Partition {
	r := make(chan []Partition, 1)
	select {
	case f.cmds <- cmd{kind: cmdRevoke, tps: tps, reply: r}:
		return <-r
	case <-f.done:
		return nil
	}
}

// Stop ends the fetcher and returns every partition it still owned.
func (f *Fetcher) Stop() []Partition {
	f.cancel()
	<-f.done
	return f.final
}

func (f *Fetcher) loop() {
	defer close(f.done)
	defer func() {
		for _, tp := range f.order {
			f.final = append(f.final, *f.parts[tp])
		}
	}()
	for {
		if f.ctx.Err() != nil {
			return
		}
		if len(f.parts) == 0 {
			select {
			case c := <-f.cmds:
				f.apply(c)
			case <-f.ctx.Done():
				return
			}
			continue
		}
		if d := f.throttleUntil.Sub(f.opts.Now()); d > 0 {
			if !f.sleep(d) {
				continue
			}
		}
		var cc *conn.Conn
		err, c := f.interruptible(func(ctx context.Context) error {
			var err error
			cc, err = f.broker.Conn(ctx)
			return err
		})
		if c != nil {
			// A routing command interrupted the dial, which cancels it: apply
			// the command and dial again. A real failure shows up on the retry;
			// reporting the cancellation would be a false BrokerDown.
			f.apply(*c)
			continue
		}
		if err != nil {
			if f.ctx.Err() != nil {
				return
			}
			f.lost(err)
			return
		}
		if !f.resolveOffsets(cc) {
			return
		}
		eligible := f.eligible()
		if len(eligible) == 0 {
			select {
			case <-f.wake:
			case c := <-f.cmds:
				f.apply(c)
			case <-f.ctx.Done():
				return
			case <-time.After(100 * time.Millisecond): // re-check queue space
			}
			continue
		}
		want := int64(f.opts.PartitionMaxBytes) * int64(len(eligible))
		if want > int64(f.opts.MaxBytes) {
			want = int64(f.opts.MaxBytes)
		}
		var got int64
		err, c = f.interruptible(func(ctx context.Context) error {
			var err error
			got, err = f.opts.Budget.Acquire(ctx, want)
			return err
		})
		if c != nil {
			f.opts.Budget.Release(got)
			f.apply(*c)
			continue
		}
		if err != nil {
			return
		}
		req := f.request(eligible, got)
		var resp wire.FetchResponse
		began := f.opts.Now()
		err, c = f.interruptible(func(ctx context.Context) error {
			return cc.DoTimeout(ctx, req, &resp, f.opts.MaxWait)
		})
		switch {
		case err == nil:
			f.opts.Metrics.Operation.Record(f.opts.Now().Sub(began).Seconds(), f.opts.Metrics.FetchAttrs())
			if !f.process(cc, &resp, got) {
				return
			}
		case c != nil && errors.Is(err, context.Canceled):
			f.opts.Budget.Release(got)
		default:
			f.opts.Budget.Release(got)
			if c != nil {
				f.apply(*c) // answer the command before handing everything back
			}
			if f.ctx.Err() != nil {
				return
			}
			f.lost(err)
			return
		}
		if c != nil {
			f.apply(*c)
		}
	}
}

// interruptible runs fn, abandoning it if a command arrives or the fetcher
// stops. It always waits for fn to return; a command that interrupted it is
// returned for the caller to apply after handling fn's result.
func (f *Fetcher) interruptible(fn func(ctx context.Context) error) (error, *cmd) {
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	errc := make(chan error, 1)
	go func() { errc <- fn(ctx) }()
	select {
	case err := <-errc:
		return err, nil
	case c := <-f.cmds:
		cancel()
		return <-errc, &c
	case <-f.ctx.Done():
		cancel()
		return <-errc, nil
	}
}

// sleep waits d; false if interrupted by a command (applied) or stop.
func (f *Fetcher) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case c := <-f.cmds:
		f.apply(c)
		return false
	case <-f.ctx.Done():
		return false
	}
}

func (f *Fetcher) apply(c cmd) {
	switch c.kind {
	case cmdAssign:
		for _, p := range c.parts {
			if cur, ok := f.parts[p.TP]; ok {
				cur.Epoch, cur.Gen = p.Epoch, p.Gen
				continue
			}
			np := p
			f.parts[p.TP] = &np
			f.order = append(f.order, p.TP)
			p.Queue.SetOnPop(f.poke)
		}
		c.reply <- nil
	case cmdRevoke:
		c.reply <- f.remove(c.tps)
	}
}

func (f *Fetcher) poke() {
	select {
	case f.wake <- struct{}{}:
	default:
	}
}

func (f *Fetcher) remove(tps []kt.TopicPartition) []Partition {
	var out []Partition
	for _, tp := range tps {
		if p, ok := f.parts[tp]; ok {
			out = append(out, *p)
			delete(f.parts, tp)
		}
	}
	kept := f.order[:0]
	for _, tp := range f.order {
		if _, ok := f.parts[tp]; ok {
			kept = append(kept, tp)
		}
	}
	f.order = kept
	return out
}

func (f *Fetcher) all() []kt.TopicPartition { return append([]kt.TopicPartition{}, f.order...) }

// lost hands every partition back after a connection failure.
func (f *Fetcher) lost(err error) {
	f.up = false
	f.opts.Mailbox.Put(Report{Kind: BrokerDown, Fetcher: f, Broker: f.broker.ID, Err: err})
	f.opts.Mailbox.Put(Report{Kind: HandBack, Fetcher: f, Broker: f.broker.ID, Parts: f.remove(f.all()), Err: err})
	f.opts.Mailbox.Put(Report{Kind: Exited, Fetcher: f, Broker: f.broker.ID})
}

func (f *Fetcher) eligible() []*Partition {
	if len(f.order) > 1 { // rotate so tail partitions are not starved
		f.order = append(f.order[1:], f.order[0])
	}
	var out []*Partition
	for _, tp := range f.order {
		p := f.parts[tp]
		if p.Offset >= 0 && p.Queue.Bytes() < f.opts.PerPartitionCap {
			out = append(out, p)
		}
	}
	return out
}

func (f *Fetcher) request(ps []*Partition, maxBytes int64) *wire.FetchRequest {
	req := &wire.FetchRequest{
		ReplicaID: -1, MaxWaitMs: int32(f.opts.MaxWait / time.Millisecond), MinBytes: f.opts.MinBytes,
		MaxBytes: int32(maxBytes), SessionID: 0, SessionEpoch: -1,
	}
	idx := map[string]int{}
	for _, p := range ps {
		i, ok := idx[p.TP.Topic]
		if !ok {
			i = len(req.Topics)
			idx[p.TP.Topic] = i
			req.Topics = append(req.Topics, wire.FetchTopic{Name: p.TP.Topic})
		}
		req.Topics[i].Partitions = append(req.Topics[i].Partitions, wire.FetchPartition{
			Partition: p.TP.Partition, CurrentLeaderEpoch: p.Epoch, FetchOffset: p.Offset, LogStartOffset: -1,
			PartitionMaxBytes: f.opts.PartitionMaxBytes,
		})
	}
	return req
}

// process applies one Fetch response. It returns false if the fetcher must exit.
func (f *Fetcher) process(cc *conn.Conn, resp *wire.FetchResponse, reserved int64) bool {
	if resp.ThrottleTime > 0 {
		f.throttleUntil = f.opts.Now().Add(time.Duration(resp.ThrottleTime) * time.Millisecond)
	}
	if !f.up {
		f.up = true
		f.opts.Mailbox.Put(Report{Kind: BrokerUp, Fetcher: f, Broker: f.broker.ID})
	}
	var pushed int64
	var back, reset []kt.TopicPartition
	var backErr error
	for _, t := range resp.Topics {
		for _, pr := range t.Partitions {
			tp := kt.TopicPartition{Topic: t.Name, Partition: pr.Partition}
			p, ok := f.parts[tp]
			if !ok {
				continue
			}
			switch pr.ErrorCode.Class() {
			case wire.ClassNone:
				if f.opts.HighWatermark != nil && pr.HighWatermark >= 0 {
					f.opts.HighWatermark(tp, pr.HighWatermark)
				}
				if len(pr.Records) == 0 {
					continue
				}
				res, err := wire.DecodeRecords(pr.Records, tp.Topic, tp.Partition, p.Offset,
					wire.Limits{MaxBatchBytes: f.opts.MaxBatchBytes, MaxRecordBytes: f.opts.Budget.Cap()})
				if errors.Is(err, wire.ErrRecordTooLarge) {
					err = fmt.Errorf("kago: %s: a single record is larger than MaxBufferedBytes (%d bytes) and cannot be delivered within it; raise MaxBufferedBytes: %w",
						tp, f.opts.Budget.Cap(), err)
				}
				if err != nil {
					f.opts.Mailbox.Put(Report{Kind: FatalError, Fetcher: f, Broker: f.broker.ID, Err: err, Parts: f.remove([]kt.TopicPartition{tp})})
					continue
				}
				if len(res.Records) > 0 {
					pushed += res.Retained
					p.Queue.Push(Batch{Gen: p.Gen, Records: res.Records, Epochs: res.Epochs, Bytes: res.Retained})
				}
				p.Offset = res.Next
			case wire.ClassOffset:
				reset = append(reset, tp)
			case wire.ClassRouting:
				back = append(back, tp)
				backErr = &wire.KafkaError{Code: pr.ErrorCode, Op: "Fetch " + tp.String()}
			case wire.ClassFatal:
				f.opts.Mailbox.Put(Report{Kind: FatalError, Fetcher: f, Broker: f.broker.ID,
					Err: wire.Fatal(pr.ErrorCode, "Fetch", tp.String()), Parts: f.remove([]kt.TopicPartition{tp})})
			default:
				f.opts.Logger.Debug("kago: fetch error, retrying", "partition", tp.String(), "err", pr.ErrorCode.String())
			}
		}
	}
	if pushed > reserved {
		f.opts.Budget.Force(pushed - reserved)
	} else {
		f.opts.Budget.Release(reserved - pushed)
	}
	if len(back) > 0 {
		f.opts.Mailbox.Put(Report{Kind: HandBack, Fetcher: f, Broker: f.broker.ID, Parts: f.remove(back), Err: backErr})
	}
	if len(reset) > 0 {
		for _, tp := range reset {
			f.parts[tp].Offset = -1
		}
		if !f.resolveOffsets(cc) {
			return false
		}
		f.opts.Mailbox.Put(Report{Kind: OffsetReset, Fetcher: f, Broker: f.broker.ID, Err: errors.New("OFFSET_OUT_OF_RANGE: position reset"),
			Parts: f.snapshot(reset)})
	}
	if resp.ErrorCode != wire.None {
		f.opts.Logger.Debug("kago: fetch request error, retrying", "broker", f.broker.ID, "err", resp.ErrorCode.String())
		f.sleep(100 * time.Millisecond)
	}
	return true
}

func (f *Fetcher) snapshot(tps []kt.TopicPartition) []Partition {
	var out []Partition
	for _, tp := range tps {
		if p, ok := f.parts[tp]; ok {
			out = append(out, *p)
		}
	}
	return out
}

// resolveOffsets resolves every partition at Offset -1 with ListOffsets on
// this broker. It returns false if the fetcher must exit.
func (f *Fetcher) resolveOffsets(cc *conn.Conn) bool {
	var need []*Partition
	for _, tp := range f.order {
		if p := f.parts[tp]; p.Offset < 0 {
			need = append(need, p)
		}
	}
	if len(need) == 0 {
		return true
	}
	req := &wire.ListOffsetsRequest{ReplicaID: -1}
	idx := map[string]int{}
	for _, p := range need {
		i, ok := idx[p.TP.Topic]
		if !ok {
			i = len(req.Topics)
			idx[p.TP.Topic] = i
			req.Topics = append(req.Topics, wire.ListOffsetsTopic{Name: p.TP.Topic})
		}
		req.Topics[i].Partitions = append(req.Topics[i].Partitions, wire.ListOffsetsPartition{
			Partition: p.TP.Partition, CurrentLeaderEpoch: p.Epoch, Timestamp: f.opts.ResetTimestamp})
	}
	var resp wire.ListOffsetsResponse
	err, c := f.interruptible(func(ctx context.Context) error { return cc.Do(ctx, req, &resp) })
	if c != nil {
		f.apply(*c)
		if err != nil {
			return true // retried next round
		}
	}
	if err != nil {
		if f.ctx.Err() != nil {
			return false
		}
		f.lost(err)
		return false
	}
	var back []kt.TopicPartition
	var backErr error
	for _, t := range resp.Topics {
		for _, pr := range t.Partitions {
			tp := kt.TopicPartition{Topic: t.Name, Partition: pr.Partition}
			p, ok := f.parts[tp]
			if !ok {
				continue
			}
			switch pr.ErrorCode.Class() {
			case wire.ClassNone:
				p.Offset = pr.Offset
			case wire.ClassFatal:
				f.opts.Mailbox.Put(Report{Kind: FatalError, Fetcher: f, Broker: f.broker.ID,
					Err: wire.Fatal(pr.ErrorCode, "ListOffsets", tp.String()), Parts: f.remove([]kt.TopicPartition{tp})})
			case wire.ClassRouting:
				back = append(back, tp)
				backErr = &wire.KafkaError{Code: pr.ErrorCode, Op: "ListOffsets " + tp.String()}
			}
		}
	}
	if len(back) > 0 {
		f.opts.Mailbox.Put(Report{Kind: HandBack, Fetcher: f, Broker: f.broker.ID, Parts: f.remove(back), Err: backErr})
	}
	return true
}
