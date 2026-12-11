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
	"github.com/volnyx/kago/internal/obs"
	"github.com/volnyx/kago/internal/status"
	"github.com/volnyx/kago/internal/wire"
	"github.com/volnyx/kago/internal/work"
)

// Options configure a Manager.
type Options struct {
	GroupID  string
	Topics   []string
	Assignor Assignor // default CooperativeSticky; Range runs the eager protocol
	// InstanceID turns on static membership (KIP-345): a restart that rejoins
	// within SessionTimeout keeps its partitions without a rebalance, and
	// shutdown does not send LeaveGroup. Empty = dynamic membership.
	InstanceID string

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
	ShutdownTimeout        time.Duration // bound on the whole shutdown: drain, save, leave (default 20 s)
	Logger                 *slog.Logger

	// Instant saves each partition's commit point on its worker after every
	// batch (CommitMode Instant) instead of every CommitInterval.
	Instant bool
	Metrics *obs.Instruments // nil = no-op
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
	mem    membership
	store  kt.OffsetStore
	pool   *work.Pool
	budget *fetch.Budget
	mb     *fetch.Mailbox
	bo     *backoff.Backoff

	eager      bool // Range: revoke everything before rejoining
	memberID   string
	generation int32
	genMu      sync.Mutex
	genShared  kt.Generation // m.gen() for other goroutines (Instant saves)
	hwMu       sync.Mutex
	hw         map[kt.TopicPartition]int64 // latest high watermark per owned partition
	brokerUp   map[int32]bool              // last value of the broker gauge
	missing    int                         // missing topics last reported
	assignGen  int32
	owned      map[kt.TopicPartition]*owned
	fetchers   map[int32]*fetch.Fetcher
	counts     map[string]int32 // partition counts at assignment time
	lastSaved  map[kt.TopicPartition]int64

	handlerErr chan error
	hbResults  chan error
	poolCancel context.CancelFunc // cancels every handler context
	lastHBOK   time.Time          // last successful heartbeat (or join)

	lastMissingCheck time.Time // last metadata refresh asked for because a topic was missing
	saveFailures     int       // consecutive failed periodic saves
	shutdownBy       time.Time // set when shutdown starts: the hard deadline
	hbCancel         context.CancelFunc
	hbDone           chan struct{}
	saveDone         chan saveResult
	saving           bool
	saveWG           sync.WaitGroup
}

type owned struct {
	tp          kt.TopicPartition
	queue       *fetch.Queue
	gen         int32 // assignment generation its batches are tagged with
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
		opts.Assignor = CooperativeSticky{}
	}
	if opts.Metrics == nil {
		opts.Metrics = obs.New(nil, "", opts.GroupID)
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if opts.LivenessCheck <= 0 {
		opts.LivenessCheck = time.Second
	}
	if opts.ShutdownTimeout <= 0 {
		opts.ShutdownTimeout = 20 * time.Second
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
		eager:      IsEager(opts.Assignor),
		hw:         map[kt.TopicPartition]int64{},
		brokerUp:   map[int32]bool{},
	}
	m.coord = &coordinator{cl: cl, group: opts.GroupID, opts: opts.Conn}
	m.mem = &classic{m: m}
	m.store = opts.Store
	if m.store == nil {
		m.store = &brokerStore{k: m.coord, instanceID: m.instanceID()}
	}
	if m.budget == nil {
		m.budget = fetch.NewBudget(64 << 20)
	}
	m.opts.Fetch.Budget = m.budget
	m.opts.Fetch.Mailbox = m.mb
	m.opts.Fetch.HighWatermark = m.setHW
	m.opts.Fetch.Metrics = opts.Metrics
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
	noSave      bool // membership already lost: a commit would only be fenced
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
	// Handler contexts are detached from Run's ctx: shutdown first lets
	// in-flight handlers finish, and cancels them only when the grace runs out.
	wopts.Metrics = m.opts.Metrics
	if m.opts.Instant {
		wopts.Instant = m.saveInstant
		wopts.IsFatal = isFatal
		wopts.BackoffMin, wopts.BackoffMax = m.opts.BackoffMin, m.opts.BackoffMax
	}
	pctx, pcancel := context.WithCancel(context.WithoutCancel(ctx))
	m.poolCancel = pcancel
	defer pcancel()
	m.pool = work.NewPool(pctx, m.handler, wopts)
	m.cl.SetMetadataConn(m.coord.Current)
	m.cl.Start(ctx)

	if err := m.waitReady(ctx); err != nil {
		return m.shutdown(ctx, err)
	}
	for {
		m.stopHeartbeat()
		a, err := m.mem.Join(ctx)
		if err != nil {
			return m.shutdown(ctx, err)
		}
		if ctx.Err() != nil {
			return m.shutdown(ctx, nil)
		}
		added, revoked := a.Partitions, []kt.TopicPartition(nil)
		if !m.eager {
			added, revoked = m.diff(a.Partitions)
		}
		if len(revoked) > 0 {
			// Cooperative round one: give up only what moves, then rejoin
			// so the second round hands it to its new owner.
			if err := m.releaseSome(ctx, revoked); err != nil {
				m.st.Emit(kt.HandlerTimeout, revoked, err)
				if err := m.revoke(ctx, &errRejoin{leave: true, resetMember: true, reason: err}); err != nil {
					return m.shutdown(ctx, err)
				}
				continue
			}
		}
		if err := m.assign(ctx, added); err != nil {
			return m.shutdown(ctx, err)
		}
		if len(revoked) > 0 {
			m.log.Info("kago: revoked partitions that move; rejoining for the second round", "revoked", len(revoked))
			continue
		}
		err = m.stable(ctx)
		var rj *errRejoin
		if !errors.As(err, &rj) {
			return m.shutdown(ctx, err)
		}
		m.log.Info("kago: rejoining group", "reason", rj.reason)
		if !m.eager && !rj.resetMember && !rj.noSave && !rj.leave {
			// Cooperative: keep processing everything owned while rejoining.
			m.waitSave()
			continue
		}
		if err := m.revoke(ctx, rj); err != nil {
			return m.shutdown(ctx, err)
		}
	}
}

// diff splits a new assignment into partitions to add and owned partitions
// it no longer contains.
func (m *Manager) diff(tps []kt.TopicPartition) (added, revoked []kt.TopicPartition) {
	in := map[kt.TopicPartition]bool{}
	for _, tp := range tps {
		in[tp] = true
		if m.owned[tp] == nil {
			added = append(added, tp)
		}
	}
	for tp := range m.owned {
		if !in[tp] {
			revoked = append(revoked, tp)
		}
	}
	sortTPs(revoked)
	return added, revoked
}

func (m *Manager) setHW(tp kt.TopicPartition, hw int64) {
	m.hwMu.Lock()
	m.hw[tp] = hw
	m.hwMu.Unlock()
}

// sample records the gauges: lag (per partition when the partition attribute
// is on, otherwise the total) and buffered bytes.
func (m *Manager) sample() {
	in := m.opts.Metrics
	in.Buffer.Set(float64(m.budget.Used()), in.Base())
	points := m.pool.CommitPoints()
	m.hwMu.Lock()
	defer m.hwMu.Unlock()
	var total int64
	for tp, next := range points {
		hw, ok := m.hw[tp]
		if !ok {
			continue
		}
		lag := max(hw-next, 0)
		total += lag
		if in.PerPartition() {
			in.Lag.Set(float64(lag), in.PartitionAttrs(tp))
		}
	}
	if !in.PerPartition() {
		in.Lag.Set(float64(total), in.Base())
	}
}

func (m *Manager) setBrokerGauge(id int32, up bool) {
	if prev, ok := m.brokerUp[id]; ok && prev == up {
		return
	}
	m.brokerUp[id] = up
	v := 0.0
	if up {
		v = 1
	}
	m.opts.Metrics.Broker.Set(v, m.opts.Metrics.BrokerAttrs(id))
}

// saveInstant is CommitMode Instant: one partition's save, on its worker.
func (m *Manager) saveInstant(ctx context.Context, tp kt.TopicPartition, next int64, epoch int32) error {
	m.genMu.Lock()
	gen := m.genShared
	m.genMu.Unlock()
	if gen.MemberID == "" {
		return errors.New("kago: not a group member right now")
	}
	return m.save(ctx, gen, map[kt.TopicPartition]int64{tp: next}, map[kt.TopicPartition]int32{tp: epoch})
}

// publishGen makes the current generation visible to Instant saves.
func (m *Manager) publishGen() {
	m.genMu.Lock()
	m.genShared = m.gen()
	m.genMu.Unlock()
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
	for {
		if ctx.Err() != nil {
			return nil, nil
		}
		if len(m.owned) > 0 && time.Since(m.lastHBOK) > m.opts.SessionTimeout {
			// Cooperative members keep processing while they rejoin; past
			// SessionTimeout without contact the coordinator has expired
			// this member, so stop processing (self-fencing).
			err := fmt.Errorf("kago: could not rejoin for %v (SessionTimeout %v); membership assumed lost", time.Since(m.lastHBOK).Round(time.Millisecond), m.opts.SessionTimeout)
			m.log.Warn(err.Error())
			m.st.Emit(kt.MembershipLost, m.ownedTPs(), err)
			m.release(ctx, 100*time.Millisecond, false)
			m.memberID = ""
			m.publishGen()
		}
		meta := m.subscription()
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
			MemberID: m.memberID, GroupInstanceID: m.instanceID(), ProtocolType: "consumer",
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
		m.lastHBOK = time.Now() // a completed JoinGroup proves the membership alive
		var assignments []wire.SyncGroupAssignment
		if jr.Leader == m.memberID {
			assignments = m.leaderAssign(ctx, jr.Members)
		}
		sync := &wire.SyncGroupRequest{GroupID: m.opts.GroupID, GenerationID: m.generation, MemberID: m.memberID, GroupInstanceID: m.instanceID(), Assignments: assignments}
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
		m.publishGen()
		m.opts.Metrics.Rebalances.Add(1, m.opts.Metrics.Base())
		return tps, nil
	}
}

// subscription is this member's JoinGroup metadata: version 1, with the
// partitions it owns (empty under the eager protocol, which revoked them).
func (m *Manager) subscription() []byte {
	s := wire.Subscription{Version: 1, Topics: m.opts.Topics, Owned: map[string][]int32{}}
	for _, tp := range m.ownedTPs() {
		s.Owned[tp.Topic] = append(s.Owned[tp.Topic], tp.Partition)
	}
	return s.Encode()
}

func ms(d time.Duration) int32 { return int32(d / time.Millisecond) }

// instanceID is the group_instance_id to send: nil for dynamic members.
func (m *Manager) instanceID() *string {
	if m.opts.InstanceID == "" {
		return nil
	}
	id := m.opts.InstanceID
	return &id
}

func (m *Manager) leaderAssign(ctx context.Context, members []wire.JoinGroupMember) []wire.SyncGroupAssignment {
	var ms []Member
	want := map[string]bool{}
	for _, jm := range members {
		s, err := wire.DecodeSubscription(jm.Metadata)
		if err != nil {
			m.log.Warn("kago: undecodable subscription", "member", jm.MemberID, "err", err)
		}
		mem := Member{ID: jm.MemberID, Topics: s.Topics}
		if jm.GroupInstanceID != nil {
			mem.InstanceID = *jm.GroupInstanceID
		}
		for t, ps := range s.Owned {
			for _, p := range ps {
				mem.Owned = append(mem.Owned, kt.TopicPartition{Topic: t, Partition: p})
			}
		}
		sortTPs(mem.Owned)
		ms = append(ms, mem)
		for _, t := range s.Topics {
			want[t] = true
		}
	}
	counts := m.partitionCounts(ctx, want)
	plan := m.opts.Assignor.Assign(ms, counts)
	if err := validPlan(ms, counts, plan); err != nil {
		var fb Assignor = CooperativeSticky{}
		if m.eager {
			fb = Range{}
		}
		m.log.Error("kago: assignor returned an invalid plan; using the built-in one for this generation", "assignor", m.opts.Assignor.Name(), "fallback", fb.Name(), "err", err)
		plan = fb.Assign(ms, counts)
	}
	if !m.eager {
		var held int
		plan, held = withhold(ms, plan)
		if held > 0 {
			m.log.Info("kago: cooperative rebalance: partitions move after their owners revoke them", "moving", held)
		}
	}
	var out []wire.SyncGroupAssignment
	for _, mem := range ms {
		topics := map[string][]int32{}
		for _, tp := range plan[mem.ID] {
			topics[tp.Topic] = append(topics[tp.Topic], tp.Partition)
		}
		out = append(out, wire.SyncGroupAssignment{MemberID: mem.ID, Assignment: wire.Assignment{Topics: topics}.Encode()})
	}
	return out
}

// partitionCounts returns the partition count of every topic any member
// subscribes to. The cluster snapshot only covers this member's own topics, so
// the leader looks up the rest with one Metadata request; without that, a
// group whose members subscribe to different topics would leave partitions
// unassigned.
func (m *Manager) partitionCounts(ctx context.Context, topics map[string]bool) map[string]int32 {
	out := map[string]int32{}
	var missing []string
	snap := m.cl.Snapshot()
	for t := range topics {
		if snap != nil {
			if n, ok := snap.Partitions[t]; ok && n > 0 {
				out[t] = n
				continue
			}
		}
		missing = append(missing, t)
	}
	if len(missing) == 0 {
		return out
	}
	sort.Strings(missing)
	mctx, cancel := context.WithTimeout(ctx, m.opts.RebalanceTimeout/2)
	defer cancel()
	var resp wire.MetadataResponse
	if err := m.cl.Do(mctx, &wire.MetadataRequest{Topics: missing}, &resp); err != nil {
		m.log.Warn("kago: leader could not look up other members' topics; they get no partitions this generation", "topics", missing, "err", err)
		return out
	}
	for _, t := range resp.Topics {
		if t.ErrorCode == wire.None && len(t.Partitions) > 0 {
			out[t.Name] = int32(len(t.Partitions))
		}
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
		m.log.Debug("kago: loading offsets failed, retrying", "err", err)
		if wire.CodeOf(err) != wire.CoordinatorLoadInProgress {
			// The coordinator is unreachable: say so, so a full outage
			// during the load becomes Unavailable and ends in ErrUnavailable.
			m.st.SetCoordinator(false, err)
		}
		if !m.sleep(ctx) {
			return nil
		}
	}
	m.bo.Reset()
	if len(tps) > 0 {
		m.st.SetCoordinator(true, nil)
	}
	var specs []work.PartitionSpec
	for _, tp := range tps {
		start := int64(-1)
		if off, ok := loaded[tp]; ok {
			start = off
			m.lastSaved[tp] = off
		}
		q := fetch.NewQueue()
		m.owned[tp] = &owned{tp: tp, queue: q, gen: m.assignGen, broker: -1, offset: start}
		specs = append(specs, work.PartitionSpec{TP: tp, Queue: q, Gen: m.assignGen, Start: start})
	}
	m.counts = map[string]int32{}
	if s := m.cl.Snapshot(); s != nil {
		for _, t := range m.opts.Topics {
			m.counts[t] = s.Partitions[t]
		}
		m.checkMissing(s)
	}
	m.pool.Assign(specs)
	if m.opts.OnAssigned != nil && len(tps) > 0 {
		m.opts.OnAssigned(ctx, tps)
	}
	m.st.SetJoined(true)
	m.st.Emit(kt.Rebalanced, m.ownedTPs(), nil)
	m.reroute()
	// Heartbeats are stopped explicitly (stopHeartbeat), not by Run's ctx,
	// so they keep the membership alive while shutdown drains handlers.
	hctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	m.hbCancel = cancel
	m.hbDone = make(chan struct{})
	m.lastHBOK = time.Now()
	go m.heartbeat(hctx, m.hbDone)
	return nil
}

// heartbeat calls membership.Heartbeat every HeartbeatInterval and reports
// each result to the manager goroutine.
func (m *Manager) heartbeat(ctx context.Context, done chan struct{}) {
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
		err := m.mem.Heartbeat(ctx)
		if ctx.Err() != nil {
			return
		}
		send(err)
	}
}

// stable is the event loop while the member owns an assignment.
func (m *Manager) stable(ctx context.Context) error {
	commit := time.NewTicker(m.opts.CommitInterval)
	defer commit.Stop()
	commitC := commit.C
	if m.opts.Instant {
		commitC = nil // each worker saves its own partition after every batch
	}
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
			m.checkMissing(s)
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
		case <-commitC:
			m.saveAsync(ctx)
		case r := <-m.saveDone:
			m.saving = false
			if err := m.onSaved(r); err != nil {
				return err
			}
		case <-live.C:
			m.sample()
			if since := time.Since(m.lastHBOK); since > m.opts.SessionTimeout {
				// The coordinator has expired this member by now and handed its
				// partitions to someone else. Stop processing them instead of
				// running in parallel with the new owner (a zombie).
				err := fmt.Errorf("kago: no successful heartbeat for %v (SessionTimeout %v); membership assumed lost", since.Round(time.Millisecond), m.opts.SessionTimeout)
				m.log.Warn(err.Error())
				m.st.Emit(kt.MembershipLost, m.ownedTPs(), err)
				return &errRejoin{resetMember: true, noSave: true, reason: err}
			}
			if expired := m.pool.Expire(m.opts.RebalanceTimeout); len(expired) > 0 {
				// The call fails like any other try: RetryAttempts and
				// OnHandlerError decide, and the member stays in the group.
				err := fmt.Errorf("kago: Handle ran longer than RebalanceTimeout (%v); its context was cancelled", m.opts.RebalanceTimeout)
				m.log.Warn("kago: handler ran past RebalanceTimeout; cancelling it", "partitions", fmt.Sprint(expired), "limit", m.opts.RebalanceTimeout)
				m.st.Emit(kt.HandlerTimeout, expired, err)
			}
			if stuck := m.pool.Stuck(m.opts.RebalanceTimeout + m.opts.SessionTimeout); len(stuck) > 0 {
				// Last resort: the call ignored its cancelled context.
				m.st.Emit(kt.HandlerTimeout, stuck, fmt.Errorf("kago: Handle still running SessionTimeout (%v) after its context was cancelled; leaving the group", m.opts.SessionTimeout))
				return &errRejoin{leave: true, resetMember: true, stuck: stuck, reason: errors.New("handler ignored its cancelled context")}
			}
			if m.unavailable() {
				return kt.ErrUnavailable
			}
			if h := m.st.Health(); len(h.Parked) > 0 {
				m.cl.Invalidate() // keep looking for leaders while partitions are parked
			} else if h.Missing && time.Since(m.lastMissingCheck) >= m.opts.BackoffMax {
				m.lastMissingCheck = time.Now()
				m.cl.Invalidate() // keep looking for subscribed topics that do not exist yet
			}
		}
	}
}

// checkMissing reports subscribed topics the cluster does not have.
func (m *Manager) checkMissing(s *cluster.Snapshot) {
	if s == nil {
		return
	}
	var missing []string
	for _, t := range m.opts.Topics {
		if s.Partitions[t] == 0 {
			missing = append(missing, t)
		}
	}
	if len(missing) > 0 && len(missing) != m.missing {
		m.log.Warn("kago: subscribed topics do not exist; waiting for them", "topics", missing)
	}
	m.missing = len(missing)
	m.st.SetMissingTopics(missing)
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
		m.lastHBOK = time.Now()
		m.st.SetCoordinator(true, nil)
		return nil
	}
	switch c := wire.CodeOf(err); {
	case c == wire.RebalanceInProgress, c == wire.IllegalGeneration:
		return &errRejoin{reason: err}
	case c == wire.UnknownMemberID:
		return &errRejoin{resetMember: true, reason: err}
	case c == wire.CoordinatorLoadInProgress:
		// The new coordinator is loading the group and restarts session
		// timers once loaded: the membership is intact, so this counts as a
		// live heartbeat for self-fencing.
		m.lastHBOK = time.Now()
		return nil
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
		m.setBrokerGauge(r.Broker, true)
	case fetch.BrokerDown:
		m.st.SetBroker(r.Broker, false, r.Err)
		m.setBrokerGauge(r.Broker, false)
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
		m.log.Debug("kago: partitions handed back", "broker", r.Broker, "count", len(r.Parts), "err", r.Err)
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
	type placement struct {
		p     fetch.Partition
		fresh bool // placed now (with its position), not already in the fetcher
	}
	add := map[int32][]placement{}
	for tp, o := range m.owned {
		id, ok := want[tp]
		if !ok {
			continue
		}
		l := s.Leaders[tp]
		switch {
		case o.broker == id:
			add[id] = append(add[id], placement{p: fetch.Partition{TP: tp, Epoch: l.Epoch, Queue: o.queue, Gen: o.gen}})
		case o.broker < 0 && s.Version > o.waitVersion:
			add[id] = append(add[id], placement{p: fetch.Partition{TP: tp, Offset: o.offset, Epoch: l.Epoch, Queue: o.queue, Gen: o.gen}, fresh: true})
			o.broker = id
		}
	}
	for id, pl := range add {
		parts := make([]fetch.Partition, len(pl))
		for i, x := range pl {
			parts[i] = x.p
		}
		if f := m.fetchers[id]; f != nil && f.Assign(parts) {
			continue
		}
		// The fetcher is gone (its exit is still in the mailbox). Partitions
		// it held come back through its hand-back report with their
		// positions; only partitions placed just now go to a new fetcher.
		// Starting the others here would fetch them from offset 0.
		var fresh []fetch.Partition
		for _, x := range pl {
			if x.fresh {
				fresh = append(fresh, x.p)
			}
		}
		if len(fresh) == 0 {
			continue
		}
		b := m.cl.Broker(id)
		if b == nil {
			for _, p := range fresh {
				m.owned[p.TP].broker = -1
			}
			continue
		}
		f := fetch.Start(context.Background(), b, m.opts.Fetch)
		m.fetchers[id] = f
		f.Assign(fresh)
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

// save sends offsets to the store; the broker store also gets leader epochs.
func (m *Manager) save(ctx context.Context, gen kt.Generation, offsets map[kt.TopicPartition]int64, epochs map[kt.TopicPartition]int32) error {
	if len(offsets) == 0 {
		return nil
	}
	start := time.Now()
	defer func() { m.opts.Metrics.Commit.Record(time.Since(start).Seconds(), m.opts.Metrics.Base()) }()
	if bs, ok := m.store.(*brokerStore); ok {
		return bs.SaveEpochs(ctx, gen, offsets, epochs)
	}
	return m.store.Save(ctx, gen, offsets)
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
	epochs := m.pool.CommitEpochs()
	m.saving = true
	gen := m.gen()
	m.saveWG.Add(1)
	go func() {
		defer m.saveWG.Done()
		err := m.save(ctx, gen, changed, epochs)
		m.saveDone <- saveResult{offsets: changed, err: err}
	}()
}

func (m *Manager) onSaved(r saveResult) error {
	if r.err == nil {
		for tp, off := range r.offsets {
			m.lastSaved[tp] = off
		}
		if m.saveFailures > 0 {
			m.log.Info("kago: saving offsets works again", "after_failures", m.saveFailures)
			m.saveFailures = 0
		}
		return nil
	}
	if isFatal(r.err) {
		return r.err
	}
	// First failure in a streak at warn level, the rest at debug: an outage
	// should not log once per CommitInterval.
	m.saveFailures++
	if m.saveFailures == 1 {
		m.log.Warn("kago: saving offsets failed; retrying at each interval", "err", r.err)
	} else {
		m.log.Debug("kago: saving offsets failed again", "failures", m.saveFailures, "err", r.err)
	}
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
	points, epochs, err := m.pool.RevokeWithEpochs(rctx, tps)
	cancel()
	if save && !m.opts.SkipRevokeCommit && m.memberID != "" {
		changed := m.changedPoints(points)
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.opts.ShutdownTimeout)
		if !m.shutdownBy.IsZero() {
			cancel()
			sctx, cancel = context.WithDeadline(context.WithoutCancel(ctx), m.shutdownBy.Add(-m.leaveReserve()))
		}
		if serr := m.save(sctx, m.gen(), changed, epochs); serr != nil {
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
	m.lastSaved = map[kt.TopicPartition]int64{}
	m.hwMu.Lock()
	m.hw = map[kt.TopicPartition]int64{}
	m.hwMu.Unlock()
	m.st.SetJoined(false)
	m.updateRouting()
	return points, err
}

// releaseSome is the cooperative revoke: only tps stop. Their fetchers give
// them up, their handlers are cancelled and awaited (up to
// RebalanceTimeout), their commit points are saved unless skipped, and
// OnRevoked runs; every other partition keeps processing throughout. It
// returns work.ErrRevokeTimeout if a handler did not return in time.
func (m *Manager) releaseSome(ctx context.Context, tps []kt.TopicPartition) error {
	m.waitSave()
	byBroker := map[int32][]kt.TopicPartition{}
	for _, tp := range tps {
		if o := m.owned[tp]; o != nil && o.broker >= 0 {
			byBroker[o.broker] = append(byBroker[o.broker], tp)
		}
	}
	for id, list := range byBroker {
		if f := m.fetchers[id]; f != nil {
			f.Revoke(list)
		}
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.opts.RebalanceTimeout)
	points, epochs, err := m.pool.RevokeWithEpochs(rctx, tps)
	cancel()
	if !m.opts.SkipRevokeCommit && m.memberID != "" {
		changed := m.changedPoints(points)
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.opts.ShutdownTimeout)
		if serr := m.save(sctx, m.gen(), changed, epochs); serr != nil {
			m.log.Warn("kago: saving offsets of revoked partitions failed", "err", serr)
		}
		cancel()
	}
	if m.opts.OnRevoked != nil {
		m.opts.OnRevoked(context.WithoutCancel(ctx), tps)
	}
	m.hwMu.Lock()
	for _, tp := range tps {
		delete(m.owned, tp)
		delete(m.lastSaved, tp)
		delete(m.hw, tp)
	}
	m.hwMu.Unlock()
	m.reroute() // stops fetchers left with nothing
	return err
}

// revoke runs the eager revoke before rejoining.
func (m *Manager) revoke(ctx context.Context, rj *errRejoin) error {
	m.stopHeartbeat()
	wait := m.opts.RebalanceTimeout
	if rj.leave {
		wait = 100 * time.Millisecond // a handler is already known to be stuck
	}
	_, err := m.release(ctx, wait, !rj.noSave)
	if rj.leave || errors.Is(err, work.ErrRevokeTimeout) {
		if errors.Is(err, work.ErrRevokeTimeout) && !rj.leave {
			m.st.Emit(kt.HandlerTimeout, nil, err)
		}
		m.leave(ctx, true)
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

// leave sends LeaveGroup. On a clean shutdown a static member does not leave:
// its slot (and assignment) waits SessionTimeout for the restarted process,
// which is the point of static membership. A stuck handler still leaves
// (force), so its partitions move.
func (m *Manager) leave(ctx context.Context, force bool) {
	if m.memberID == "" {
		return
	}
	if !force && m.opts.InstanceID != "" {
		m.log.Info("kago: static member shutting down without LeaveGroup; its partitions wait SessionTimeout for a restart", "instance", m.opts.InstanceID)
		return
	}
	lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	if !m.shutdownBy.IsZero() {
		cancel()
		lctx, cancel = context.WithDeadline(context.WithoutCancel(ctx), m.shutdownBy)
	}
	defer cancel()
	if err := m.mem.Leave(lctx); err != nil {
		m.log.Warn("kago: LeaveGroup failed", "err", err)
	}
}

// shutdown drains handlers, saves offsets, leaves the group and closes
// everything within ShutdownTimeout. It returns the terminal error (nil after
// a clean ctx cancel).
//
// Phase 1 stops fetching and lets in-flight handlers finish with their
// contexts intact, while heartbeats keep the membership alive. Phase 2, when
// the grace runs out, cancels handler contexts. A reserve at the end is kept
// for saving offsets and leaving the group, so Run returns in time for a
// Kubernetes grace period.
func (m *Manager) shutdown(ctx context.Context, reason error) error {
	m.shutdownBy = time.Now().Add(m.opts.ShutdownTimeout)
	reserve := m.leaveReserve()
	if m.pool != nil {
		m.stopFetchers()
		m.pool.StopTaking()
		gctx, gcancel := context.WithDeadline(context.Background(), m.shutdownBy.Add(-reserve))
		if err := m.pool.WaitIdle(gctx); err != nil {
			m.log.Warn("kago: handlers still running at the shutdown grace deadline; cancelling their contexts", "grace", m.opts.ShutdownTimeout-reserve)
			m.poolCancel()
			hctx, hcancel := context.WithDeadline(context.Background(), m.shutdownBy.Add(-reserve/2))
			m.pool.WaitIdle(hctx)
			hcancel()
		}
		gcancel()
	}
	m.stopHeartbeat()
	if m.pool != nil {
		m.release(ctx, 50*time.Millisecond, !errors.Is(reason, kt.ErrUnavailable))
	} else {
		m.stopFetchers()
	}
	if !errors.Is(reason, kt.ErrUnavailable) {
		m.leave(ctx, false)
	}
	if m.pool != nil {
		m.poolCancel()
		cctx, cancel := context.WithDeadline(context.Background(), m.shutdownBy)
		m.pool.Close(cctx)
		cancel()
	}
	m.coord.Close()
	m.cl.Close()
	return m.terminal(ctx, reason)
}

// leaveReserve is the part of ShutdownTimeout kept for saving offsets and
// leaving the group after handlers drain.
func (m *Manager) leaveReserve() time.Duration {
	return min(m.opts.ShutdownTimeout/4, 5*time.Second)
}

func sortTPs(tps []kt.TopicPartition) {
	sort.Slice(tps, func(i, j int) bool {
		if tps[i].Topic != tps[j].Topic {
			return tps[i].Topic < tps[j].Topic
		}
		return tps[i].Partition < tps[j].Partition
	})
}
