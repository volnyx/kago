// Package work runs the application's handler: one worker per assigned
// partition at a time (capped by MaxWorkers), strict order within a
// partition, a fair time-sliced scheduler when workers are fewer than
// partitions, commit points, panic recovery and revocation that waits for
// in-flight calls.
package work

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/volnyx/kago/internal/backoff"
	"github.com/volnyx/kago/internal/fetch"
	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/obs"
)

// Handler processes one record.
type Handler func(ctx context.Context, r kt.Record) error

// CommitPoint tracks which offset of a partition is safe to save. Model A
// (one worker per partition) completes records in order, so the point is
// last finished + 1; a future per-key mode could swap in an out-of-order tracker.
type CommitPoint interface {
	Done(offset int64, leaderEpoch int32)
	Next() int64  // -1 = nothing known yet
	Epoch() int32 // leader epoch of the last finished record (-1 = unknown)
}

type contiguous struct {
	next  atomic.Int64
	epoch atomic.Int32
}

func newContiguous(start int64) *contiguous {
	c := &contiguous{}
	c.next.Store(start)
	c.epoch.Store(-1)
	return c
}

func (c *contiguous) Done(off int64, epoch int32) { c.epoch.Store(epoch); c.next.Store(off + 1) }
func (c *contiguous) Next() int64                 { return c.next.Load() }
func (c *contiguous) Epoch() int32                { return c.epoch.Load() }

// ErrRevokeTimeout is returned when in-flight handlers did not return in time.
var ErrRevokeTimeout = errors.New("kago: in-flight handlers did not return before the rebalance timeout")

// PanicError is a recovered handler panic.
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("kago: handler panic: %v\n%s", e.Value, e.Stack)
}

// Options configure a Pool.
type Options struct {
	MaxWorkers  int           // 0 = one per assigned partition
	Quantum     int           // records per turn when workers are shared (default 100)
	QuantumTime time.Duration // time per turn (default 10 ms)
	Budget      *fetch.Budget // bytes are released as batches reach a worker
	// RetryAttempts is how many times a failed Handle is retried; values below
	// 1 mean 1, so a wrong or forgotten setting never turns retries off.
	RetryAttempts int
	// Backoff is the wait before retry n (from 1); nil retries immediately.
	Backoff func(retry int) time.Duration
	// OnHandlerError runs after the last retry. Returning nil drops the record
	// and moves on; returning an error (or a nil hook) stops the partition.
	OnHandlerError func(ctx context.Context, r kt.Record, err error) error
	// OnError reports a handler failure that stops the partition (not an abort
	// caused by revocation).
	OnError func(tp kt.TopicPartition, offset int64, err error)
	Logger  *slog.Logger
	Now     func() time.Time

	// AtMostOnce makes a record committable when it is handed out, before
	// Handle runs, and turns retries off.
	AtMostOnce bool
	// Instant, when set, saves one partition's commit point synchronously on
	// that partition's worker (CommitMode Instant): after a batch's handlers
	// finish (at-least-once), or before a batch is handed out (at-most-once).
	// Failures are retried with backoff until they succeed, the partition is
	// revoked, or IsFatal reports the error fatal.
	Instant    func(ctx context.Context, tp kt.TopicPartition, next int64, epoch int32) error
	IsFatal    func(error) bool
	BackoffMin time.Duration
	BackoffMax time.Duration
	// Metrics records consumed records, handler durations and record age.
	Metrics *obs.Instruments
}

// PartitionSpec is one partition handed to the pool.
type PartitionSpec struct {
	TP    kt.TopicPartition
	Queue *fetch.Queue
	Gen   int32
	Start int64 // initial commit point (-1 = unknown until a record completes)
}

type pstate struct {
	tp     kt.TopicPartition
	q      *fetch.Queue
	gen    int32
	ctx    context.Context
	cancel context.CancelFunc
	commit CommitPoint
	attrs  obs.Attrs // metric attributes, built once

	// guarded by Pool.mu
	scheduled bool // in the ready list or held by a worker
	running   bool // held by a worker
	failed    bool
	revoked   bool

	// owned by the worker holding the partition
	cur       []kt.Record
	curEpochs []int32

	callStart atomic.Int64 // unix nanos of the in-flight Handle call; 0 if none
}

// Pool runs the handler over partition queues.
type Pool struct {
	h    Handler
	opts Options
	base context.Context

	mu      sync.Mutex
	cond    *sync.Cond
	parts   map[kt.TopicPartition]*pstate
	ready   []*pstate
	want    int
	running int // worker goroutines
	busy    int // workers inside process()
	closed  bool
	wg      sync.WaitGroup

	stopping atomic.Bool // shutdown phase 1: finish in-flight records, start no new ones
}

// StopTaking makes workers finish the record they are on and start no new
// ones, without cancelling handler contexts (shutdown phase 1).
func (p *Pool) StopTaking() {
	p.stopping.Store(true)
	p.mu.Lock()
	p.cond.Broadcast()
	p.mu.Unlock()
}

// NewPool returns a pool. Handler contexts derive from ctx, so cancelling it
// asks in-flight handlers to stop.
func NewPool(ctx context.Context, h Handler, opts Options) *Pool {
	if opts.Quantum <= 0 {
		opts.Quantum = 100
	}
	if opts.QuantumTime <= 0 {
		opts.QuantumTime = 10 * time.Millisecond
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.RetryAttempts < 1 {
		opts.RetryAttempts = 1
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if opts.Metrics == nil {
		opts.Metrics = obs.New(nil, "", "")
	}
	if opts.IsFatal == nil {
		opts.IsFatal = func(error) bool { return false }
	}
	p := &Pool{h: h, opts: opts, base: ctx, parts: map[kt.TopicPartition]*pstate{}}
	p.cond = sync.NewCond(&p.mu)
	return p
}

// Assign adds partitions and starts workers up to min(MaxWorkers, partitions).
func (p *Pool) Assign(specs []PartitionSpec) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range specs {
		ctx, cancel := context.WithCancel(p.base)
		ps := &pstate{tp: s.TP, q: s.Queue, gen: s.Gen, ctx: ctx, cancel: cancel, commit: newContiguous(s.Start), attrs: p.opts.Metrics.PartitionAttrs(s.TP)}
		p.parts[s.TP] = ps
		s.Queue.SetNotify(func() { p.notify(ps) })
		if s.Queue.Len() > 0 {
			p.scheduleLocked(ps)
		}
	}
	p.resizeLocked()
}

// Workers returns the number of worker goroutines.
func (p *Pool) Workers() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.running
}

func (p *Pool) resizeLocked() {
	p.want = len(p.parts)
	if p.opts.MaxWorkers > 0 && p.opts.MaxWorkers < p.want {
		p.want = p.opts.MaxWorkers
	}
	for p.running < p.want && !p.closed {
		p.running++
		p.wg.Add(1)
		go p.worker()
	}
	p.cond.Broadcast() // surplus workers notice and exit
}

func (p *Pool) notify(ps *pstate) {
	p.mu.Lock()
	if p.parts[ps.tp] == ps {
		p.scheduleLocked(ps)
	}
	p.mu.Unlock()
}

func (p *Pool) scheduleLocked(ps *pstate) {
	if ps.scheduled || ps.failed || ps.revoked {
		return
	}
	ps.scheduled = true
	p.ready = append(p.ready, ps)
	p.cond.Signal()
}

func (p *Pool) worker() {
	defer p.wg.Done()
	p.mu.Lock()
	for {
		for len(p.ready) == 0 && !p.closed && p.running <= p.want {
			p.cond.Wait()
		}
		if p.closed || p.running > p.want {
			p.running--
			p.cond.Broadcast()
			p.mu.Unlock()
			return
		}
		ps := p.ready[0]
		p.ready[0] = nil
		p.ready = p.ready[1:]
		ps.running = true
		p.busy++
		p.mu.Unlock()

		p.process(ps)

		p.mu.Lock()
		ps.running = false
		p.busy--
		switch {
		case ps.revoked || ps.failed || p.parts[ps.tp] != ps || ps.ctx.Err() != nil || p.stopping.Load():
			ps.scheduled = false
		case len(ps.cur) > 0 || ps.q.Len() > 0:
			p.ready = append(p.ready, ps) // back of the line: fair turns
		default:
			ps.scheduled = false
		}
		p.cond.Broadcast()
	}
}

// process runs one turn on a partition: up to Quantum records or QuantumTime.
func (p *Pool) process(ps *pstate) {
	start := p.opts.Now()
	for n := 0; n < p.opts.Quantum && (n == 0 || p.opts.Now().Sub(start) < p.opts.QuantumTime); {
		if ps.ctx.Err() != nil || p.stopping.Load() {
			return
		}
		if len(ps.cur) == 0 {
			b, ok := ps.q.Pop()
			if !ok {
				return
			}
			if p.opts.Budget != nil {
				p.opts.Budget.Release(b.Bytes)
			}
			if b.Gen != ps.gen {
				continue // fetched under an older assignment: fenced
			}
			ps.cur, ps.curEpochs = b.Records, b.Epochs
			if len(ps.curEpochs) != len(ps.cur) {
				ps.curEpochs = nil
			}
			if p.opts.AtMostOnce && p.opts.Instant != nil && len(ps.cur) > 0 {
				// At-most-once, Instant: the batch's end is saved before any of
				// its records is handed out; a crash loses at most this batch.
				last := len(ps.cur) - 1
				epoch := int32(-1)
				if ps.curEpochs != nil {
					epoch = ps.curEpochs[last]
				}
				if !p.saveNow(ps, ps.cur[last].Offset+1, epoch) {
					return
				}
				ps.commit.Done(ps.cur[last].Offset, epoch)
			}
			continue
		}
		rec := ps.cur[0]
		epoch := int32(-1)
		if len(ps.curEpochs) > 0 {
			epoch = ps.curEpochs[0]
		}
		if p.opts.AtMostOnce {
			ps.commit.Done(rec.Offset, epoch) // committable on handoff
		}
		now := p.opts.Now()
		p.opts.Metrics.Handed(&rec, ps.attrs, now)
		err := p.handle(ps, rec)
		p.opts.Metrics.Process.Record(p.opts.Now().Sub(now).Seconds(), ps.attrs)
		if err != nil {
			if ps.ctx.Err() != nil {
				return // aborted by revocation or shutdown: not a failure, not committed
			}
			p.mu.Lock()
			ps.failed = true
			p.mu.Unlock()
			if p.opts.OnError != nil {
				p.opts.OnError(ps.tp, rec.Offset, err)
			}
			return
		}
		if len(ps.curEpochs) > 0 {
			ps.curEpochs = ps.curEpochs[1:]
		}
		if !p.opts.AtMostOnce {
			ps.commit.Done(rec.Offset, epoch)
		}
		ps.cur[0] = kt.Record{}
		ps.cur = ps.cur[1:]
		n++
		if len(ps.cur) == 0 && !p.opts.AtMostOnce && p.opts.Instant != nil {
			// At-least-once, Instant: save before the partition takes its
			// next batch; a crash redelivers at most one batch.
			if !p.saveNow(ps, ps.commit.Next(), ps.commit.Epoch()) {
				return
			}
		}
	}
}

// saveNow runs the Instant save for one partition on its own worker, retrying
// with backoff. It blocks only this partition. It returns false when the
// partition was revoked meanwhile or the error is fatal (reported through
// OnError, which stops Run).
func (p *Pool) saveNow(ps *pstate, next int64, epoch int32) bool {
	bo := backoff.New(p.opts.BackoffMin, p.opts.BackoffMax)
	for try := 1; ; try++ {
		err := p.opts.Instant(ps.ctx, ps.tp, next, epoch)
		if err == nil {
			return true
		}
		if ps.ctx.Err() != nil {
			return false
		}
		if p.opts.IsFatal(err) {
			p.mu.Lock()
			ps.failed = true
			p.mu.Unlock()
			if p.opts.OnError != nil {
				p.opts.OnError(ps.tp, next, err)
			}
			return false
		}
		level := slog.LevelDebug
		if try == 1 {
			level = slog.LevelWarn
		}
		p.opts.Logger.Log(ps.ctx, level, "kago: instant offset save failed; retrying, this partition waits", "partition", ps.tp.String(), "offset", next, "try", try, "err", err)
		if backoff.Sleep(ps.ctx, bo.Next()) != nil {
			return false
		}
	}
}

// handle runs one record under the retry policy: up to RetryAttempts retries,
// waiting Backoff(n) before retry n, every failed try logged at warning level.
// When the retries run out, OnHandlerError decides. It returns nil when the
// record is done (handled, or dropped by the hook). Waits end at once when the
// partition is revoked or the pool closes; the liveness clock covers each
// Handle call, not the waits between them.
func (p *Pool) handle(ps *pstate, rec kt.Record) error {
	err := p.call(ps, rec)
	for try := 1; err != nil && !p.opts.AtMostOnce; try++ {
		if ps.ctx.Err() != nil {
			return err
		}
		p.opts.Logger.Warn("kago: handler failed", "partition", ps.tp.String(), "offset", rec.Offset, "try", try, "err", err)
		if try > p.opts.RetryAttempts {
			break
		}
		if p.opts.Backoff != nil {
			if d := p.opts.Backoff(try); d > 0 {
				t := time.NewTimer(d)
				select {
				case <-t.C:
				case <-ps.ctx.Done():
					t.Stop()
					return err
				}
			}
		}
		err = p.call(ps, rec)
	}
	if err == nil {
		return nil
	}
	if p.opts.OnHandlerError != nil {
		herr := p.hook(ps, rec, err)
		if herr == nil {
			return nil // dropped: the record counts as done
		}
		err = herr
	}
	if ps.ctx.Err() == nil {
		p.opts.Logger.Error("kago: handler failed after retries, stopping", "partition", ps.tp.String(), "offset", rec.Offset, "err", err)
	}
	return err
}

// hook runs OnHandlerError, recovering a panic as an error.
func (p *Pool) hook(ps *pstate, rec kt.Record, cause error) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = &PanicError{Value: v, Stack: debug.Stack()}
		}
	}()
	return p.opts.OnHandlerError(ps.ctx, rec, cause)
}

func (p *Pool) call(ps *pstate, rec kt.Record) (err error) {
	ps.callStart.Store(p.opts.Now().UnixNano())
	defer ps.callStart.Store(0)
	defer func() {
		if v := recover(); v != nil {
			err = &PanicError{Value: v, Stack: debug.Stack()}
		}
	}()
	return p.h(ps.ctx, rec)
}

// Revoke cancels the partitions' handler contexts, waits (until ctx is done)
// for their in-flight calls, discards their queues and returns their commit
// points. A handler can never finish, or be committed, for a partition the
// pool no longer owns.
func (p *Pool) Revoke(ctx context.Context, tps []kt.TopicPartition) (map[kt.TopicPartition]int64, error) {
	points, _, err := p.RevokeWithEpochs(ctx, tps)
	return points, err
}

// RevokeWithEpochs is Revoke that also returns each partition's commit-point
// leader epoch (sent as committed_leader_epoch).
func (p *Pool) RevokeWithEpochs(ctx context.Context, tps []kt.TopicPartition) (map[kt.TopicPartition]int64, map[kt.TopicPartition]int32, error) {
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			p.mu.Lock()
			p.cond.Broadcast()
			p.mu.Unlock()
		case <-stop:
		}
	}()
	p.mu.Lock()
	defer p.mu.Unlock()
	var mine []*pstate
	for _, tp := range tps {
		ps := p.parts[tp]
		if ps == nil {
			continue
		}
		ps.revoked = true
		ps.cancel()
		mine = append(mine, ps)
	}
	kept := p.ready[:0]
	for _, ps := range p.ready {
		if ps.revoked {
			ps.scheduled = false
			continue
		}
		kept = append(kept, ps)
	}
	p.ready = kept
	var err error
	for {
		busy := false
		for _, ps := range mine {
			if ps.running {
				busy = true
			}
		}
		if !busy {
			break
		}
		if ctx.Err() != nil {
			err = ErrRevokeTimeout
			break
		}
		p.cond.Wait()
	}
	points := map[kt.TopicPartition]int64{}
	epochs := map[kt.TopicPartition]int32{}
	for _, ps := range mine {
		points[ps.tp] = ps.commit.Next()
		epochs[ps.tp] = ps.commit.Epoch()
		ps.q.SetNotify(nil)
		n := ps.q.Drain()
		if p.opts.Budget != nil {
			p.opts.Budget.Release(n)
		}
		delete(p.parts, ps.tp)
	}
	p.resizeLocked()
	return points, epochs, err
}

// Owned returns the partitions the pool currently holds.
func (p *Pool) Owned() []kt.TopicPartition {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]kt.TopicPartition, 0, len(p.parts))
	for tp := range p.parts {
		out = append(out, tp)
	}
	return out
}

// CommitPoints returns each owned partition's commit point (known ones only).
func (p *Pool) CommitPoints() map[kt.TopicPartition]int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := map[kt.TopicPartition]int64{}
	for tp, ps := range p.parts {
		if n := ps.commit.Next(); n >= 0 {
			out[tp] = n
		}
	}
	return out
}

// CommitEpochs returns the leader epoch of each owned partition's commit point.
func (p *Pool) CommitEpochs() map[kt.TopicPartition]int32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := map[kt.TopicPartition]int32{}
	for tp, ps := range p.parts {
		out[tp] = ps.commit.Epoch()
	}
	return out
}

// Stuck returns partitions whose in-flight Handle call has run longer than limit.
func (p *Pool) Stuck(limit time.Duration) []kt.TopicPartition {
	now := p.opts.Now().UnixNano()
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []kt.TopicPartition
	for tp, ps := range p.parts {
		if s := ps.callStart.Load(); s != 0 && time.Duration(now-s) > limit {
			out = append(out, tp)
		}
	}
	return out
}

// WaitIdle blocks until no worker is inside a handler turn, or ctx is done.
func (p *Pool) WaitIdle(ctx context.Context) error {
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			p.mu.Lock()
			p.cond.Broadcast()
			p.mu.Unlock()
		case <-stop:
		}
	}()
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.busy > 0 {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		p.cond.Wait()
	}
	return nil
}

// Close stops every worker and waits for them (until ctx is done).
func (p *Pool) Close(ctx context.Context) error {
	p.mu.Lock()
	p.closed = true
	for _, ps := range p.parts {
		ps.cancel()
	}
	p.cond.Broadcast()
	p.mu.Unlock()
	done := make(chan struct{})
	go func() { p.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
