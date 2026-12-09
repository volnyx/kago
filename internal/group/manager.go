package group

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/volnyx/kago/internal/backoff"
	"github.com/volnyx/kago/internal/cluster"
	"github.com/volnyx/kago/internal/conn"
	"github.com/volnyx/kago/internal/fetch"
	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/status"
	"github.com/volnyx/kago/internal/wire"
	"github.com/volnyx/kago/internal/work"
)

// Options configure a Manager.
type Options struct {
	GroupID  string
	Topics   []string
	Assignor Assignor // default Range

	SessionTimeout    time.Duration
	RebalanceTimeout  time.Duration
	HeartbeatInterval time.Duration
	CommitInterval    time.Duration
	MaxUnavailable    time.Duration
	ResetTimestamp    int64
	SkipRevokeCommit  bool

	Store      kt.OffsetStore // nil = broker store
	OnAssigned func(ctx context.Context, tps []kt.TopicPartition)
	OnRevoked  func(ctx context.Context, tps []kt.TopicPartition)

	Conn  conn.Options
	Fetch fetch.Options // Budget and Mailbox are filled in
	Work  work.Options  // Budget and OnError are filled in

	BackoffMin, BackoffMax time.Duration
	LivenessCheck          time.Duration // how often to check handler and availability clocks (default 1 s)
	ShutdownTimeout        time.Duration // bound on save + leave at shutdown (default 30 s)
	Logger                 *slog.Logger
}

// Manager owns the group state machine. All of its fields below are touched
// only by the goroutine running Run.
type Manager struct {
	opts    Options
	cl      *cluster.Cluster
	st      *status.Tracker
	handler work.Handler
	log     *slog.Logger

	coord  *coordinator
	store  kt.OffsetStore
	pool   *work.Pool
	budget *fetch.Budget
	mb     *fetch.Mailbox
	bo     *backoff.Backoff

	memberID   string
	generation int32
	assignGen  int32
	owned      map[kt.TopicPartition]*owned
	fetchers   map[int32]*fetch.Fetcher
	counts     map[string]int32 // partition counts at assignment time
	lastSaved  map[kt.TopicPartition]int64

	handlerErr chan error
	hbResults  chan error
	hbCancel   context.CancelFunc
	hbDone     chan struct{}
	saveDone   chan saveResult
	saving     bool
	saveWG     sync.WaitGroup
}

type owned struct {
	tp          kt.TopicPartition
	queue       *fetch.Queue
	broker      int32 // fetcher's broker, -1 = not in a fetcher
	offset      int64 // position while not in a fetcher
	waitVersion uint64
}

type saveResult struct {
	offsets map[kt.TopicPartition]int64
	err     error
}

// New returns a manager over a started-or-not cluster.
func New(cl *cluster.Cluster, st *status.Tracker, h work.Handler, opts Options) *Manager {
	if opts.Assignor == nil {
		opts.Assignor = Range{}
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if opts.LivenessCheck <= 0 {
		opts.LivenessCheck = time.Second
	}
	if opts.ShutdownTimeout <= 0 {
		opts.ShutdownTimeout = 30 * time.Second
	}
	m := &Manager{
		opts: opts, cl: cl, st: st, handler: h, log: opts.Logger,
		budget:     opts.Fetch.Budget,
		mb:         fetch.NewMailbox(),
		bo:         backoff.New(opts.BackoffMin, opts.BackoffMax),
		owned:      map[kt.TopicPartition]*owned{},
		fetchers:   map[int32]*fetch.Fetcher{},
		lastSaved:  map[kt.TopicPartition]int64{},
		handlerErr: make(chan error, 1),
		hbResults:  make(chan error, 16),
		saveDone:   make(chan saveResult, 1),
	}
	m.coord = &coordinator{cl: cl, group: opts.GroupID, opts: opts.Conn}
	m.store = opts.Store
	if m.store == nil {
		m.store = &brokerStore{k: m.coord}
	}
	if m.budget == nil {
		m.budget = fetch.NewBudget(64 << 20)
	}
	m.opts.Fetch.Budget = m.budget
	m.opts.Fetch.Mailbox = m.mb
	if m.opts.Fetch.Logger == nil {
		m.opts.Fetch.Logger = opts.Logger
	}
	return m
}

// HandlerError wraps a handler failure with where it happened.
type HandlerError struct {
	TP     kt.TopicPartition
	Offset int64
	Err    error
}

func (e *HandlerError) Error() string {
	return fmt.Sprintf("kago: handler failed on %s at offset %d: %v", e.TP, e.Offset, e.Err)
}
func (e *HandlerError) Unwrap() error { return e.Err }

// errRejoin asks the loop to revoke and rejoin.
type errRejoin struct {
	resetMember bool
	leave       bool // liveness: leave the group, wait for handlers, then rejoin
	stuck       []kt.TopicPartition
	reason      error
}

func (e *errRejoin) Error() string { return "rejoin: " + fmt.Sprint(e.reason) }

// Run joins the group and consumes until ctx is cancelled (returns nil after a
// clean leave) or a terminal error: a handler error, a fatal Kafka error, or
// kt.ErrUnavailable.
func (m *Manager) Run(ctx context.Context) error {
	wopts := m.opts.Work
	wopts.Budget = m.budget
	wopts.OnError = func(tp kt.TopicPartition, off int64, err error) {
		select {
		case m.handlerErr <- &HandlerError{TP: tp, Offset: off, Err: err}:
		default:
		}
	}
	m.pool = work.NewPool(ctx, m.handler, wopts)
	m.cl.SetMetadataConn(m.coord.Current)
	m.cl.Start(ctx)

	if err := m.waitReady(ctx); err != nil {
		return m.shutdown(ctx, err)
	}
	for {
		tps, err := m.joinAndSync(ctx)
		if err != nil {
			return m.shutdown(ctx, err)
		}
		if err := m.assign(ctx, tps); err != nil {
			return m.shutdown(ctx, err)
		}
		err = m.stable(ctx)
		var rj *errRejoin
		if !errors.As(err, &rj) {
			return m.shutdown(ctx, err)
		}
		m.log.Info("kago: rejoining group", "reason", rj.reason)
		if err := m.revoke(ctx, rj); err != nil {
			return m.shutdown(ctx, err)
		}
	}
}

func (m *Manager) terminal(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func (m *Manager) unavailable() bool {
	return m.opts.MaxUnavailable > 0 && m.st.UnavailableFor() >= m.opts.MaxUnavailable
}

func (m *Manager) waitReady(ctx context.Context) error {
	t := time.NewTicker(m.opts.LivenessCheck)
	defer t.Stop()
	for {
		select {
		case <-m.cl.Ready():
			return nil
		case <-ctx.Done():
			return nil
		case err := <-m.cl.Fatal():
			return err
		case <-t.C:
			if m.unavailable() {
				return kt.ErrUnavailable
			}
		}
	}
}

// sleep waits a backoff step; false if ctx is done.
func (m *Manager) sleep(ctx context.Context) bool {
	return backoff.Sleep(ctx, m.bo.Next()) == nil
}

func isFatal(err error) bool {
	var fe *kt.Error
	return errors.As(err, &fe)
}

// joinAndSync runs JoinGroup and SyncGroup until this member has an
// assignment, retrying every retriable error. A nil slice and nil error means
// ctx was cancelled.
func (m *Manager) joinAndSync(ctx context.Context) ([]kt.TopicPartition, error) {
	meta := wire.Subscription{Topics: m.opts.Topics}.Encode()
	for {
		if ctx.Err() != nil {
			return nil, nil
		}
		select {
		case err := <-m.cl.Fatal():
			return nil, err
		default:
		}
		if m.unavailable() {
			return nil, kt.ErrUnavailable
		}
		cc, err := m.coord.Conn(ctx)
		if err != nil {
			if isFatal(err) {
				return nil, err
			}
			m.st.SetCoordinator(false, err)
			if !m.sleep(ctx) {
				return nil, nil
			}
			continue
		}
		m.st.SetCoordinator(true, nil)
		join := &wire.JoinGroupRequest{
			GroupID: m.opts.GroupID, SessionTimeoutMs: ms(m.opts.SessionTimeout), RebalanceTimeoutMs: ms(m.opts.RebalanceTimeout),
			MemberID: m.memberID, ProtocolType: "consumer",
			Protocols: []wire.JoinGroupProtocol{{Name: m.opts.Assignor.Name(), Metadata: meta}},
		}
		var jr wire.JoinGroupResponse
		if err := cc.DoTimeout(ctx, join, &jr, m.opts.RebalanceTimeout); err != nil {
			if ctx.Err() != nil {
				return nil, nil
			}
			m.coord.Invalidate(cc)
			m.st.SetCoordinator(false, err)
			if !m.sleep(ctx) {
				return nil, nil
			}
			continue
		}
		switch jr.ErrorCode {
		case wire.None:
		case wire.MemberIDRequired:
			m.memberID = jr.MemberID
			continue
		case wire.UnknownMemberID:
			m.memberID = ""
			continue
		case wire.NotCoordinator, wire.CoordinatorNotAvailable:
			m.coord.Invalidate(cc)
			m.st.SetCoordinator(false, &wire.KafkaError{Code: jr.ErrorCode, Op: "JoinGroup"})
			if !m.sleep(ctx) {
				return nil, nil
			}
			continue
		default:
			if jr.ErrorCode.Class() == wire.ClassFatal {
				return nil, wire.Fatal(jr.ErrorCode, "JoinGroup", m.opts.GroupID)
			}
			if !m.sleep(ctx) {
				return nil, nil
			}
			continue
		}
		m.memberID, m.generation = jr.MemberID, jr.GenerationID
		var assignments []wire.SyncGroupAssignment
		if jr.Leader == m.memberID {
			assignments = m.leaderAssign(jr.Members)
		}
		sync := &wire.SyncGroupRequest{GroupID: m.opts.GroupID, GenerationID: m.generation, MemberID: m.memberID, Assignments: assignments}
		var sr wire.SyncGroupResponse
		if err := cc.DoTimeout(ctx, sync, &sr, m.opts.RebalanceTimeout); err != nil {
			if ctx.Err() != nil {
				return nil, nil
			}
			m.coord.Invalidate(cc)
			m.st.SetCoordinator(false, err)
			if !m.sleep(ctx) {
				return nil, nil
			}
			continue
		}
		switch sr.ErrorCode {
		case wire.None:
		case wire.UnknownMemberID:
			m.memberID = ""
			continue
		case wire.RebalanceInProgress, wire.IllegalGeneration:
			continue
		case wire.NotCoordinator, wire.CoordinatorNotAvailable:
			m.coord.Invalidate(cc)
			if !m.sleep(ctx) {
				return nil, nil
			}
			continue
		default:
			if sr.ErrorCode.Class() == wire.ClassFatal {
				return nil, wire.Fatal(sr.ErrorCode, "SyncGroup", m.opts.GroupID)
			}
			if !m.sleep(ctx) {
				return nil, nil
			}
			continue
		}
		a, err := wire.DecodeAssignment(sr.Assignment)
		if err != nil {
			m.log.Warn("kago: undecodable assignment, rejoining", "err", err)
			continue
		}
		var tps []kt.TopicPartition
		for t, ps := range a.Topics {
			for _, p := range ps {
				tps = append(tps, kt.TopicPartition{Topic: t, Partition: p})
			}
		}
		sortTPs(tps)
		m.bo.Reset()
		return tps, nil
	}
}

func ms(d time.Duration) int32 { return int32(d / time.Millisecond) }

func (m *Manager) leaderAssign(members []wire.JoinGroupMember) []wire.SyncGroupAssignment {
	var ms []Member
	for _, jm := range members {
		s, err := wire.DecodeSubscription(jm.Metadata)
		if err != nil {
			m.log.Warn("kago: undecodable subscription", "member", jm.MemberID, "err", err)
		}
		ms = append(ms, Member{ID: jm.MemberID, Topics: s.Topics})
	}
	counts := map[string]int32{}
	if s := m.cl.Snapshot(); s != nil {
		for t, n := range s.Partitions {
			counts[t] = n
		}
	}
	plan := m.opts.Assignor.Assign(ms, counts)
	var out []wire.SyncGroupAssignment
	for _, mem := range ms {
		out = append(out, wire.SyncGroupAssignment{MemberID: mem.ID, Assignment: wire.Assignment{Topics: plan[mem.ID]}.Encode()})
	}
	return out
}

// assign loads start offsets, hands the partitions to the pool, routes them to
// fetchers and starts heartbeating.
func (m *Manager) assign(ctx context.Context, tps []kt.TopicPartition) error {
	if ctx.Err() != nil {
		return nil
	}
	m.assignGen++
	var loaded map[kt.TopicPartition]int64
	for len(tps) > 0 {
		var err error
		loaded, err = m.store.Load(ctx, tps)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return nil
		}
		if isFatal(err) {
			return err
		}
		if m.unavailable() {
			return kt.ErrUnavailable
		}
		m.log.Warn("kago: loading offsets failed, retrying", "err", err)
		if !m.sleep(ctx) {
			return nil
		}
	}
	m.bo.Reset()
	m.lastSaved = map[kt.TopicPartition]int64{}
	var specs []work.PartitionSpec
	for _, tp := range tps {
		start := int64(-1)
		if off, ok := loaded[tp]; ok {
			start = off
			m.lastSaved[tp] = off
		}
		q := fetch.NewQueue()
		m.owned[tp] = &owned{tp: tp, queue: q, broker: -1, offset: start}
		specs = append(specs, work.PartitionSpec{TP: tp, Queue: q, Gen: m.assignGen, Start: start})
	}
	m.counts = map[string]int32{}
	if s := m.cl.Snapshot(); s != nil {
		for _, t := range m.opts.Topics {
			m.counts[t] = s.Partitions[t]
		}
	}
	m.pool.Assign(specs)
	if m.opts.OnAssigned != nil {
		m.opts.OnAssigned(ctx, tps)
	}
	m.st.SetJoined(true)
	m.st.Emit(kt.Rebalanced, tps, nil)
	m.reroute()
	hctx, cancel := context.WithCancel(ctx)
	m.hbCancel = cancel
	m.hbDone = make(chan struct{})
	go m.heartbeat(hctx, m.generation, m.memberID, m.hbDone)
	return nil
}

func (m *Manager) heartbeat(ctx context.Context, gen int32, member string, done chan struct{}) {
	defer close(done)
	t := time.NewTicker(m.opts.HeartbeatInterval)
	defer t.Stop()
	send := func(err error) {
		select {
		case m.hbResults <- err:
		case <-ctx.Done():
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		var resp wire.HeartbeatResponse
		err := m.coord.do(ctx, &wire.HeartbeatRequest{GroupID: m.opts.GroupID, GenerationID: gen, MemberID: member}, &resp,
			func() wire.ErrorCode { return resp.ErrorCode })
		if ctx.Err() != nil {
			return
		}
		if err == nil && resp.ErrorCode != wire.None {
			err = codeErr(resp.ErrorCode, "Heartbeat")
		}
		send(err)
	}
}

// stable is the event loop while the member owns an assignment.
func (m *Manager) stable(ctx context.Context) error {
	commit := time.NewTicker(m.opts.CommitInterval)
	defer commit.Stop()
	live := time.NewTicker(m.opts.LivenessCheck)
	defer live.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-m.handlerErr:
			return err
		case err := <-m.cl.Fatal():
			return err
		case s := <-m.cl.Updates():
			if m.countsChanged(s) {
				return &errRejoin{reason: errors.New("subscribed topic partition count changed")}
			}
			m.reroute()
		case <-m.mb.C():
			for _, r := range m.mb.Drain() {
				if err := m.onReport(r); err != nil {
					return err
				}
			}
		case err := <-m.hbResults:
			if rj := m.onHeartbeat(err); rj != nil {
				return rj
			}
		case <-commit.C:
			m.saveAsync(ctx)
		case r := <-m.saveDone:
			m.saving = false
			if err := m.onSaved(r); err != nil {
				return err
			}
		case <-live.C:
			if stuck := m.pool.Stuck(m.opts.RebalanceTimeout); len(stuck) > 0 {
				m.st.Emit(kt.HandlerTimeout, stuck, fmt.Errorf("kago: Handle running longer than RebalanceTimeout (%v)", m.opts.RebalanceTimeout))
				return &errRejoin{leave: true, resetMember: true, stuck: stuck, reason: errors.New("handler exceeded RebalanceTimeout")}
			}
			if m.unavailable() {
				return kt.ErrUnavailable
			}
			if len(m.st.Health().Parked) > 0 {
				m.cl.Invalidate() // keep looking for leaders while partitions are parked
			}
		}
	}
}

func (m *Manager) countsChanged(s *cluster.Snapshot) bool {
	for _, t := range m.opts.Topics {
		if n, ok := s.Partitions[t]; ok && n != m.counts[t] {
			return true
		}
	}
	return false
}

func (m *Manager) onHeartbeat(err error) *errRejoin {
	if err == nil {
		m.st.SetCoordinator(true, nil)
		return nil
	}
	switch c := wire.CodeOf(err); {
	case c == wire.RebalanceInProgress, c == wire.IllegalGeneration:
		return &errRejoin{reason: err}
	case c == wire.UnknownMemberID:
		return &errRejoin{resetMember: true, reason: err}
	case c == wire.CoordinatorLoadInProgress:
		return nil // the new coordinator is loading the group; keep heartbeating
	case isFatal(err):
		return &errRejoin{reason: err} // e.g. authorization: surfaces again on JoinGroup
	default:
		m.st.SetCoordinator(false, err) // connection or coordinator moved: fetching continues
		return nil
	}
}

func (m *Manager) onReport(r fetch.Report) error {
	switch r.Kind {
	case fetch.BrokerUp:
		m.st.SetBroker(r.Broker, true, nil)
	case fetch.BrokerDown:
		m.st.SetBroker(r.Broker, false, r.Err)
	case fetch.Exited:
		if m.fetchers[r.Broker] == r.Fetcher {
			delete(m.fetchers, r.Broker)
		}
	case fetch.HandBack:
		v := uint64(0)
		if s := m.cl.Snapshot(); s != nil {
			v = s.Version
		}
		for _, p := range r.Parts {
			if o := m.owned[p.TP]; o != nil && o.broker == r.Broker {
				o.broker, o.offset, o.waitVersion = -1, p.Offset, v
			}
		}
		m.log.Info("kago: partitions handed back", "broker", r.Broker, "count", len(r.Parts), "err", r.Err)
		m.cl.Invalidate()
		m.updateRouting()
	case fetch.OffsetReset:
		m.log.Warn("kago: offset out of range, position reset; records were skipped", "partitions", fmt.Sprint(tpsOf(r.Parts)))
		m.st.Emit(kt.OffsetReset, tpsOf(r.Parts), r.Err)
	case fetch.FatalError:
		return r.Err
	}
	return nil
}

func tpsOf(ps []fetch.Partition) []kt.TopicPartition {
	out := make([]kt.TopicPartition, len(ps))
	for i, p := range ps {
		out[i] = p.TP
	}
	return out
}

// reroute applies route() to the current snapshot and diffs it against the
// running fetchers: moved partitions are revoked from their old fetcher (with
// their positions) and assigned to the new one; parked partitions wait.
func (m *Manager) reroute() {
	s := m.cl.Snapshot()
	if s == nil || len(m.owned) == 0 {
		m.updateRouting()
		return
	}
	var tps []kt.TopicPartition
	for tp := range m.owned {
		tps = append(tps, tp)
	}
	byBroker, _ := route(tps, s)
	want := map[kt.TopicPartition]int32{}
	for id, ps := range byBroker {
		for _, tp := range ps {
			want[tp] = id
		}
	}
	// pull partitions whose read broker changed (or vanished) out of their fetcher
	moves := map[int32][]kt.TopicPartition{}
	for tp, o := range m.owned {
		if o.broker < 0 {
			continue
		}
		if id, ok := want[tp]; !ok || id != o.broker {
			moves[o.broker] = append(moves[o.broker], tp)
		}
	}
	for id, list := range moves {
		f := m.fetchers[id]
		if f == nil {
			continue
		}
		for _, p := range f.Revoke(list) {
			if o := m.owned[p.TP]; o != nil {
				o.broker, o.offset = -1, p.Offset
			}
		}
		for _, tp := range list { // a fetcher that already exited: its hand-back report carries the position
			if o := m.owned[tp]; o != nil && o.broker == id {
				o.waitVersion = s.Version // not placed until the hand-back arrives
			}
		}
	}
	// place unrouted partitions and refresh epochs of routed ones
	add := map[int32][]fetch.Partition{}
	for tp, o := range m.owned {
		id, ok := want[tp]
		if !ok {
			continue
		}
		l := s.Leaders[tp]
		switch {
		case o.broker == id:
			add[id] = append(add[id], fetch.Partition{TP: tp, Epoch: l.Epoch, Queue: o.queue, Gen: m.assignGen})
		case o.broker < 0 && s.Version > o.waitVersion:
			add[id] = append(add[id], fetch.Partition{TP: tp, Offset: o.offset, Epoch: l.Epoch, Queue: o.queue, Gen: m.assignGen})
			o.broker = id
		}
	}
	for id, parts := range add {
		f := m.fetchers[id]
		if f == nil || !f.Assign(parts) {
			b := m.cl.Broker(id)
			if b == nil {
				for _, p := range parts {
					m.owned[p.TP].broker = -1
				}
				continue
			}
			f = fetch.Start(context.Background(), b, m.opts.Fetch)
			m.fetchers[id] = f
			f.Assign(parts)
		}
	}
	// stop fetchers that no longer own anything
	inUse := map[int32]bool{}
	for _, o := range m.owned {
		if o.broker >= 0 {
			inUse[o.broker] = true
		}
	}
	for id, f := range m.fetchers {
		if !inUse[id] {
			f.Stop()
			delete(m.fetchers, id)
		}
	}
	m.updateRouting()
}

func (m *Manager) updateRouting() {
	byBroker := map[int32][]kt.TopicPartition{}
	var parked []kt.TopicPartition
	for tp, o := range m.owned {
		if o.broker >= 0 {
			byBroker[o.broker] = append(byBroker[o.broker], tp)
		} else {
			parked = append(parked, tp)
		}
	}
	sortTPs(parked)
	m.st.SetRouting(byBroker, parked)
}

// changedPoints returns commit points that moved since the last save.
func (m *Manager) changedPoints(points map[kt.TopicPartition]int64) map[kt.TopicPartition]int64 {
	out := map[kt.TopicPartition]int64{}
	for tp, off := range points {
		if prev, ok := m.lastSaved[tp]; off < 0 || (ok && prev == off) {
			continue
		}
		out[tp] = off
	}
	return out
}

func (m *Manager) gen() kt.Generation { return kt.Generation{ID: m.generation, MemberID: m.memberID} }

// saveAsync saves moved commit points off the manager goroutine, one save at a time.
func (m *Manager) saveAsync(ctx context.Context) {
	if m.saving {
		return
	}
	changed := m.changedPoints(m.pool.CommitPoints())
	if len(changed) == 0 {
		return // nothing moved: idle consumers send nothing
	}
	m.saving = true
	gen := m.gen()
	m.saveWG.Add(1)
	go func() {
		defer m.saveWG.Done()
		err := m.store.Save(ctx, gen, changed)
		m.saveDone <- saveResult{offsets: changed, err: err}
	}()
}

func (m *Manager) onSaved(r saveResult) error {
	if r.err == nil {
		for tp, off := range r.offsets {
			m.lastSaved[tp] = off
		}
		return nil
	}
	if isFatal(r.err) {
		return r.err
	}
	m.log.Warn("kago: saving offsets failed; retrying at the next interval", "err", r.err)
	return nil
}

// waitSave waits for an in-flight async save and applies its result.
func (m *Manager) waitSave() {
	m.saveWG.Wait()
	select {
	case r := <-m.saveDone:
		m.saving = false
		m.onSaved(r)
	default:
	}
	m.saving = false
}

func (m *Manager) stopHeartbeat() {
	if m.hbCancel != nil {
		m.hbCancel()
		<-m.hbDone
		m.hbCancel = nil
	}
	for {
		select {
		case <-m.hbResults:
		default:
			return
		}
	}
}

func (m *Manager) stopFetchers() {
	for id, f := range m.fetchers {
		f.Stop()
		delete(m.fetchers, id)
	}
	m.mb.Drain()
}

func (m *Manager) ownedTPs() []kt.TopicPartition {
	var out []kt.TopicPartition
	for tp := range m.owned {
		out = append(out, tp)
	}
	sortTPs(out)
	return out
}

// release revokes every owned partition from the pool (waiting for in-flight
// handlers up to wait), then saves their commit points unless skipped.
func (m *Manager) release(ctx context.Context, wait time.Duration, save bool) (map[kt.TopicPartition]int64, error) {
	m.assignGen++ // fence anything still buffered under the old assignment
	m.stopFetchers()
	m.waitSave()
	tps := m.ownedTPs()
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), wait)
	points, err := m.pool.Revoke(rctx, tps)
	cancel()
	if save && !m.opts.SkipRevokeCommit && m.memberID != "" {
		changed := m.changedPoints(points)
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.opts.ShutdownTimeout)
		if serr := m.store.Save(sctx, m.gen(), changed); serr != nil {
			m.log.Warn("kago: saving offsets on revoke failed", "err", serr)
		} else {
			for tp, off := range changed {
				m.lastSaved[tp] = off
			}
		}
		cancel()
	}
	if m.opts.OnRevoked != nil && len(tps) > 0 {
		m.opts.OnRevoked(context.WithoutCancel(ctx), tps)
	}
	m.owned = map[kt.TopicPartition]*owned{}
	m.st.SetJoined(false)
	m.updateRouting()
	return points, err
}

// revoke runs the eager revoke before rejoining.
func (m *Manager) revoke(ctx context.Context, rj *errRejoin) error {
	m.stopHeartbeat()
	wait := m.opts.RebalanceTimeout
	if rj.leave {
		wait = 100 * time.Millisecond // a handler is already known to be stuck
	}
	_, err := m.release(ctx, wait, true)
	if rj.leave || errors.Is(err, work.ErrRevokeTimeout) {
		if errors.Is(err, work.ErrRevokeTimeout) && !rj.leave {
			m.st.Emit(kt.HandlerTimeout, nil, err)
		}
		m.leave(ctx)
		m.memberID = ""
		if err := m.pool.WaitIdle(ctx); err != nil {
			return nil // Run's ctx ended while a handler was stuck
		}
	}
	if rj.resetMember {
		m.memberID = ""
	}
	return nil
}

func (m *Manager) leave(ctx context.Context) {
	if m.memberID == "" {
		return
	}
	lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	var resp wire.LeaveGroupResponse
	err := m.coord.do(lctx, &wire.LeaveGroupRequest{GroupID: m.opts.GroupID, Members: []wire.LeaveGroupMember{{MemberID: m.memberID}}},
		&resp, func() wire.ErrorCode { return resp.ErrorCode })
	if err != nil {
		m.log.Warn("kago: LeaveGroup failed", "err", err)
	}
}

// shutdown drains handlers, saves offsets, leaves the group and closes
// everything. It returns the terminal error (nil after a clean ctx cancel).
func (m *Manager) shutdown(ctx context.Context, reason error) error {
	m.stopHeartbeat()
	if m.pool != nil {
		m.release(ctx, m.opts.ShutdownTimeout, !errors.Is(reason, kt.ErrUnavailable))
	} else {
		m.stopFetchers()
	}
	if !errors.Is(reason, kt.ErrUnavailable) {
		m.leave(ctx)
	}
	if m.pool != nil {
		cctx, cancel := context.WithTimeout(context.Background(), m.opts.ShutdownTimeout)
		m.pool.Close(cctx)
		cancel()
	}
	m.coord.Close()
	m.cl.Close()
	return m.terminal(ctx, reason)
}

func sortTPs(tps []kt.TopicPartition) {
	sort.Slice(tps, func(i, j int) bool {
		if tps[i].Topic != tps[j].Topic {
			return tps[i].Topic < tps[j].Topic
		}
		return tps[i].Partition < tps[j].Partition
	})
}
