// Package kfake is an in-process fake Kafka cluster for tests. It speaks the
// real wire protocol over localhost TCP for the 13 APIs kago uses, runs a
// classic group coordinator, optionally serves TLS and requires SASL (PLAIN,
// SCRAM-SHA-256/512, with KIP-368 session lifetimes), has a test-only produce
// path, and injects faults: kill/restart brokers, move leaders and
// coordinators, stall or drop connections, throttle, and serve corrupt,
// partial, compacted and control batches in any codec.
package kfake

import (
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sort"
	"sync"
	"time"

	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/sasl"
	"github.com/volnyx/kago/internal/wire"
)

// Config sets up a fake cluster.
type Config struct {
	Brokers       int              // default 3
	Topics        map[string]int32 // topic -> partitions
	JoinDelay     time.Duration    // initial rebalance delay for an empty group (default 30 ms)
	Tick          time.Duration    // session-expiry check interval (default 10 ms)
	CoordinatorID int32            // broker coordinating every group (default 0)
	AdvertiseHost string           // host name put in Metadata/FindCoordinator (default 127.0.0.1)

	// TLS, when set, makes every listener serve TLS with this config.
	TLS *tls.Config
	// Users, when set, makes every request after ApiVersions require SASL
	// authentication with one of Mechanisms; it maps user to password.
	Users map[string]string
	// Mechanisms enabled when Users is set (default PLAIN, SCRAM-SHA-256,
	// SCRAM-SHA-512).
	Mechanisms []string
	// SessionLifetime is returned in SaslAuthenticate (KIP-368). A request on a
	// connection whose session expired closes the connection, as a broker does.
	SessionLifetime time.Duration
}

// Rec is one record to produce.
type Rec struct {
	Key, Value []byte
	Headers    []kt.Header
}

// BatchOpts shapes one produced batch.
type BatchOpts struct {
	Gzip          bool
	Control       bool
	NoTimestamp   bool // producer set no timestamp (-1)
	LogAppendTime bool // the topic uses message.timestamp.type=LogAppendTime
	// Codec stamps another compression codec ID; Compress produces its bytes.
	Codec    int8
	Compress func([]byte) []byte
	// OffsetDeltas places records at these deltas (compaction gaps); the batch
	// spans LastOffsetDelta+1 offsets (default: max delta).
	OffsetDeltas    []int32
	LastOffsetDelta int32
}

type stored struct {
	base, last int64
	data       []byte
}

type partition struct {
	leader          int32
	epoch           int32
	batches         []stored
	hw              int64
	logStart        int64
	corruptNext     bool
	partialTrailing bool
}

type broker struct {
	id       int32
	addr     string
	ln       net.Listener
	alive    bool
	conns    map[net.Conn]struct{}
	throttle time.Duration
	stalled  bool
	fetches  []time.Time
	garbage  []Garbage // corrupt the next responses, one per entry
}

// Garbage is a broken response a broker sends instead of the real one.
type Garbage int

const (
	WrongCorrelation Garbage = iota + 1 // a well-formed frame with the wrong correlation ID
	TruncatedFrame                      // half a frame, then the connection closes
	HugeSize                            // a size prefix of 1.1 GiB ("HTTP"), then close
)

// PendingGarbage returns how many injected broken responses broker id has
// not sent yet.
func (c *Cluster) PendingGarbage(id int32) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.brokers[id].garbage)
}

// InjectGarbage makes broker id answer its next len(g) requests with g.
func (c *Cluster) InjectGarbage(id int32, g ...Garbage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.brokers[id].garbage = append(c.brokers[id].garbage, g...)
}

// Cluster is a running fake cluster.
type Cluster struct {
	mu          sync.Mutex
	cfg         Config
	brokers     []*broker
	topics      map[string][]*partition
	groups      map[string]*group
	changed     chan struct{}
	stop        chan struct{}
	wg          sync.WaitGroup
	requests    map[int16]int
	maxVersions map[int16]int16
	memberSeq   int
	closed      bool

	creds         map[string]map[string]sasl.Credential // mechanism -> user -> credential
	saslAuths     int                                   // completed authentications
	expiredCloses int                                   // connections closed for an expired session
}

// connState is one client connection's SASL state.
type connState struct {
	authed  bool
	mech    string
	scram   *sasl.ScramServer
	expires time.Time
}

// New starts a fake cluster on 127.0.0.1 ephemeral ports.
func New(cfg Config) (*Cluster, error) {
	if cfg.Brokers <= 0 {
		cfg.Brokers = 3
	}
	if cfg.JoinDelay == 0 {
		cfg.JoinDelay = 30 * time.Millisecond
	}
	if cfg.Tick == 0 {
		cfg.Tick = 10 * time.Millisecond
	}
	c := &Cluster{
		cfg:         cfg,
		topics:      map[string][]*partition{},
		groups:      map[string]*group{},
		changed:     make(chan struct{}),
		stop:        make(chan struct{}),
		requests:    map[int16]int{},
		maxVersions: map[int16]int16{},
	}
	if cfg.Users != nil {
		if len(cfg.Mechanisms) == 0 {
			c.cfg.Mechanisms = []string{"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"}
		}
		c.creds = map[string]map[string]sasl.Credential{}
		for _, mech := range c.cfg.Mechanisms {
			if sasl.HashFor(mech) == nil {
				continue
			}
			c.creds[mech] = map[string]sasl.Credential{}
			for u, pw := range cfg.Users {
				cred, err := sasl.NewCredential(mech, pw, []byte("kfake-salt-"+u), sasl.MinIterations)
				if err != nil {
					return nil, err
				}
				c.creds[mech][u] = cred
			}
		}
	}
	for i := 0; i < cfg.Brokers; i++ {
		ln, err := c.listen("127.0.0.1:0")
		if err != nil {
			c.Close()
			return nil, err
		}
		b := &broker{id: int32(i), addr: ln.Addr().String(), ln: ln, alive: true, conns: map[net.Conn]struct{}{}}
		c.brokers = append(c.brokers, b)
		c.wg.Add(1)
		go c.accept(b, ln)
	}
	names := make([]string, 0, len(cfg.Topics))
	for t := range cfg.Topics {
		names = append(names, t)
	}
	sort.Strings(names)
	i := 0
	for _, t := range names {
		for p := int32(0); p < cfg.Topics[t]; p++ {
			c.topics[t] = append(c.topics[t], &partition{leader: int32(i % cfg.Brokers)})
			i++
		}
	}
	c.wg.Add(1)
	go c.ticker()
	return c, nil
}

func (c *Cluster) listen(addr string) (net.Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil || c.cfg.TLS == nil {
		return ln, err
	}
	return tls.NewListener(ln, c.cfg.TLS), nil
}

// SASLAuths returns how many SASL authentications completed (re-authentications included).
func (c *Cluster) SASLAuths() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.saslAuths
}

// ExpiredCloses returns how many connections were closed for an expired SASL session.
func (c *Cluster) ExpiredCloses() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.expiredCloses
}

// Addrs returns every broker's address (alive or not).
func (c *Cluster) Addrs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.brokers))
	for i, b := range c.brokers {
		out[i] = b.addr
	}
	return out
}

// Close stops every broker and waits for all goroutines.
func (c *Cluster) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	close(c.stop)
	for _, b := range c.brokers {
		c.killLocked(b, false)
	}
	c.signalLocked()
	c.mu.Unlock()
	c.wg.Wait()
}

func (c *Cluster) signalLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// ---------- produce (test-only path) ----------

// Produce appends one uncompressed batch and returns its base offset.
func (c *Cluster) Produce(topic string, part int32, recs ...Rec) int64 {
	return c.ProduceBatch(topic, part, BatchOpts{}, recs...)
}

// ProduceBatch appends one batch shaped by opts and returns its base offset.
func (c *Cluster) ProduceBatch(topic string, part int32, opts BatchOpts, recs ...Rec) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.part(topic, part)
	if p == nil {
		panic(fmt.Sprintf("kfake: unknown partition %s-%d", topic, part))
	}
	ts := time.Now().UnixMilli()
	if opts.NoTimestamp {
		ts = -1
	}
	spec := wire.BatchSpec{BaseOffset: p.hw, LeaderEpoch: p.epoch, FirstTimestamp: ts, Control: opts.Control, LastOffsetDelta: opts.LastOffsetDelta,
		LogAppendTime: opts.LogAppendTime}
	if opts.Gzip {
		spec.Compression = wire.CompressionGzip
	}
	if opts.Codec != 0 {
		spec.Compression, spec.Compress = opts.Codec, opts.Compress
	}
	for i, r := range recs {
		d := int32(i)
		if i < len(opts.OffsetDeltas) {
			d = opts.OffsetDeltas[i]
		}
		spec.Records = append(spec.Records, wire.BatchRecord{OffsetDelta: d, Key: r.Key, Value: r.Value, Headers: r.Headers})
	}
	data := wire.AppendBatch(nil, spec)
	last := int64(binary.BigEndian.Uint32(data[23:27])) + p.hw
	base := p.hw
	p.batches = append(p.batches, stored{base: base, last: last, data: data})
	p.hw = last + 1
	c.signalLocked()
	return base
}

func (c *Cluster) part(topic string, part int32) *partition {
	ps := c.topics[topic]
	if part < 0 || int(part) >= len(ps) {
		return nil
	}
	return ps[part]
}

// HighWatermark returns the next offset of a partition.
func (c *Cluster) HighWatermark(topic string, part int32) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.part(topic, part).hw
}

// DeleteRecords moves the log start offset forward, as retention would.
func (c *Cluster) DeleteRecords(topic string, part int32, before int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.part(topic, part)
	p.logStart = before
	kept := p.batches[:0]
	for _, b := range p.batches {
		if b.last >= before {
			kept = append(kept, b)
		}
	}
	p.batches = kept
	c.signalLocked()
}

// AddPartitions grows a topic (creates it if needed).
func (c *Cluster) AddPartitions(topic string, total int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for int32(len(c.topics[topic])) < total {
		c.topics[topic] = append(c.topics[topic], &partition{leader: int32(len(c.topics[topic]) % len(c.brokers))})
	}
	c.signalLocked()
}

// DeleteTopic removes a topic and its data; Metadata then reports
// UNKNOWN_TOPIC_OR_PARTITION for it.
func (c *Cluster) DeleteTopic(topic string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.topics, topic)
	c.signalLocked()
}

// ---------- fault injection ----------

// KillBroker closes a broker's listener and connections. Partitions it led
// become leaderless until ElectLeaders or MoveLeader.
func (c *Cluster) KillBroker(id int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.killLocked(c.brokers[id], true)
	c.signalLocked()
}

func (c *Cluster) killLocked(b *broker, orphan bool) {
	if !b.alive {
		return
	}
	b.alive = false
	b.ln.Close()
	for nc := range b.conns {
		nc.Close()
	}
	if orphan {
		for _, ps := range c.topics {
			for _, p := range ps {
				if p.leader == b.id {
					p.leader = -1
				}
			}
		}
	}
}

// RestartBroker brings a killed broker back on the same address. Groups it
// coordinates reload with fresh session timers.
func (c *Cluster) RestartBroker(id int32) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.brokers[id]
	if b.alive {
		return nil
	}
	var ln net.Listener
	var err error
	for i := 0; i < 50; i++ {
		if ln, err = c.listen(b.addr); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		return err
	}
	b.ln = ln
	b.alive = true
	b.conns = map[net.Conn]struct{}{}
	now := time.Now()
	for _, g := range c.groups {
		if g.coordinator == id {
			for _, m := range g.members {
				m.lastHB = now
			}
		}
	}
	c.wg.Add(1)
	go c.accept(b, ln)
	c.signalLocked()
	return nil
}

// ElectLeaders gives every leaderless partition a live leader (epoch + 1).
func (c *Cluster) ElectLeaders() {
	c.mu.Lock()
	defer c.mu.Unlock()
	var alive []int32
	for _, b := range c.brokers {
		if b.alive {
			alive = append(alive, b.id)
		}
	}
	if len(alive) == 0 {
		return
	}
	i := 0
	for _, t := range sortedKeys(c.topics) {
		for _, p := range c.topics[t] {
			if p.leader < 0 {
				p.leader = alive[i%len(alive)]
				p.epoch++
				i++
			}
		}
	}
	c.signalLocked()
}

// MoveLeader makes broker `to` the leader of a partition (epoch + 1).
func (c *Cluster) MoveLeader(topic string, part int32, to int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.part(topic, part)
	p.leader = to
	p.epoch++
	c.signalLocked()
}

// Leader returns a partition's leader and epoch.
func (c *Cluster) Leader(topic string, part int32) (int32, int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.part(topic, part)
	return p.leader, p.epoch
}

// MoveCoordinator moves a group to another broker. The new coordinator answers
// COORDINATOR_LOAD_IN_PROGRESS for `load`, then serves the same members and
// generation with fresh session timers.
func (c *Cluster) MoveCoordinator(groupID string, to int32, load time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groupLocked(groupID)
	g.coordinator = to
	g.loadingUntil = time.Now().Add(load)
	for _, m := range g.members {
		m.lastHB = g.loadingUntil
	}
	c.signalLocked()
}

// DropConnections closes a broker's open connections; the broker stays up.
func (c *Cluster) DropConnections(id int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for nc := range c.brokers[id].conns {
		nc.Close()
	}
}

// Stall makes a broker hold every response until un-stalled.
func (c *Cluster) Stall(id int32, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.brokers[id].stalled = on
	c.signalLocked()
}

// SetThrottle makes a broker report throttle_time_ms on every Fetch response.
func (c *Cluster) SetThrottle(id int32, d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.brokers[id].throttle = d
}

// FetchTimes returns when a broker received each Fetch request.
func (c *Cluster) FetchTimes(id int32) []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Time(nil), c.brokers[id].fetches...)
}

// CorruptNext flips one byte in the next batch served for a partition.
func (c *Cluster) CorruptNext(topic string, part int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.part(topic, part).corruptNext = true
}

// PartialTrailing makes Fetch responses for a partition end with a cut-off batch.
func (c *Cluster) PartialTrailing(topic string, part int32, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.part(topic, part).partialTrailing = on
}

// SetMaxVersion makes every broker advertise max version v for an API.
func (c *Cluster) SetMaxVersion(key, v int16) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.maxVersions[key] = v
}

// Requests returns how many requests of an API the cluster has served.
func (c *Cluster) Requests(key int16) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.requests[key]
}

// ---------- serving ----------

func (c *Cluster) accept(b *broker, ln net.Listener) {
	defer c.wg.Done()
	for {
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		c.mu.Lock()
		if !b.alive || b.ln != ln {
			c.mu.Unlock()
			nc.Close()
			continue
		}
		b.conns[nc] = struct{}{}
		c.wg.Add(1)
		c.mu.Unlock()
		go c.serve(b, nc)
	}
}

func (c *Cluster) serve(b *broker, nc net.Conn) {
	defer c.wg.Done()
	done := make(chan struct{})
	defer func() {
		close(done)
		nc.Close()
		c.mu.Lock()
		delete(b.conns, nc)
		c.mu.Unlock()
	}()
	var hdr [4]byte
	st := &connState{}
	for {
		if _, err := io.ReadFull(nc, hdr[:]); err != nil {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(hdr[:]))
		if _, err := io.ReadFull(nc, body); err != nil {
			return
		}
		d := wire.NewDecoder(body)
		h := wire.DecodeRequestHeader(d)
		req := wire.NewRequest(h.Key)
		if req == nil || d.Err() != nil {
			return
		}
		req.Decode(d)
		if d.Err() != nil {
			return
		}
		client := ""
		if h.ClientID != nil {
			client = *h.ClientID
		}
		resp := c.authorize(st, req)
		if resp == nil && !c.allowed(st, req) {
			return // a broker disconnects unauthenticated or expired clients
		}
		if resp == nil {
			resp = c.handle(b, req, client, nc)
		}
		if resp == nil {
			return
		}
		if !c.waitUnstalled(b, nc) {
			return
		}
		c.mu.Lock()
		var g Garbage
		if len(b.garbage) > 0 {
			g, b.garbage = b.garbage[0], b.garbage[1:]
		}
		c.mu.Unlock()
		e := wire.NewEncoder(nil)
		switch g {
		case WrongCorrelation:
			wire.AppendResponseFrame(e, h.CorrID+1000, resp)
		default:
			wire.AppendResponseFrame(e, h.CorrID, resp)
		}
		out := e.Bytes()
		switch g {
		case TruncatedFrame:
			nc.Write(out[:len(out)/2])
			return
		case HugeSize:
			nc.Write([]byte("HTTP/1.1 400 Bad Request\r\n"))
			return
		}
		if _, err := nc.Write(out); err != nil {
			return
		}
	}
}

// waitUnstalled blocks while the broker is stalled; false if the conn died.
func (c *Cluster) waitUnstalled(b *broker, nc net.Conn) bool {
	for {
		c.mu.Lock()
		_, open := b.conns[nc]
		stalled := b.stalled && b.alive
		ch := c.changed
		c.mu.Unlock()
		if !open {
			return false
		}
		if !stalled {
			return true
		}
		select {
		case <-ch:
		case <-c.stop:
			return false
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// wait blocks until cond (checked under c.mu) is true, the deadline passes, the
// conn is gone or the cluster stops. It returns cond's last value.
func (c *Cluster) wait(b *broker, nc net.Conn, deadline time.Time, cond func() bool) bool {
	for {
		c.mu.Lock()
		ok := cond()
		_, open := b.conns[nc]
		ch := c.changed
		c.mu.Unlock()
		if ok || !open {
			return ok
		}
		d := time.Until(deadline)
		if d <= 0 {
			return false
		}
		if d > 20*time.Millisecond {
			d = 20 * time.Millisecond
		}
		select {
		case <-ch:
		case <-c.stop:
			return false
		case <-time.After(d):
		}
	}
}

func (c *Cluster) handle(b *broker, req wire.Request, client string, nc net.Conn) wire.Message {
	c.mu.Lock()
	c.requests[req.Key()]++
	c.mu.Unlock()
	switch r := req.(type) {
	case *wire.ApiVersionsRequest:
		return c.apiVersions()
	case *wire.MetadataRequest:
		return c.metadata(r)
	case *wire.FindCoordinatorRequest:
		return c.findCoordinator(r)
	case *wire.JoinGroupRequest:
		return c.joinGroup(b, nc, r, client)
	case *wire.SyncGroupRequest:
		return c.syncGroup(b, nc, r)
	case *wire.HeartbeatRequest:
		return c.heartbeat(b, r)
	case *wire.LeaveGroupRequest:
		return c.leaveGroup(b, r)
	case *wire.OffsetCommitRequest:
		return c.offsetCommit(b, r)
	case *wire.OffsetFetchRequest:
		return c.offsetFetch(b, r)
	case *wire.ListOffsetsRequest:
		return c.listOffsets(b, r)
	case *wire.FetchRequest:
		return c.fetch(b, nc, r)
	}
	return nil
}

// authorize answers the SASL requests on a connection; it returns nil for
// every other request.
func (c *Cluster) authorize(st *connState, req wire.Request) wire.Message {
	switch r := req.(type) {
	case *wire.SaslHandshakeRequest:
		c.mu.Lock()
		c.requests[req.Key()]++
		c.mu.Unlock()
		resp := &wire.SaslHandshakeResponse{Mechanisms: c.cfg.Mechanisms}
		st.mech, st.scram = "", nil
		ok := false
		for _, m := range c.cfg.Mechanisms {
			ok = ok || m == r.Mechanism
		}
		if !ok || c.cfg.Users == nil {
			resp.ErrorCode = wire.UnsupportedSaslMechanism
			return resp
		}
		st.mech = r.Mechanism
		if h := sasl.HashFor(r.Mechanism); h != nil {
			creds := c.creds[r.Mechanism]
			st.scram = &sasl.ScramServer{Hash: h, Lookup: func(u string) (sasl.Credential, bool) { cr, ok := creds[u]; return cr, ok }}
		}
		return resp
	case *wire.SaslAuthenticateRequest:
		c.mu.Lock()
		c.requests[req.Key()]++
		c.mu.Unlock()
		fail := func(msg string) wire.Message {
			st.authed = false
			return &wire.SaslAuthenticateResponse{ErrorCode: wire.SaslAuthenticationFailed, ErrorMessage: &msg}
		}
		if st.mech == "" {
			msg := "SaslAuthenticate before SaslHandshake"
			return &wire.SaslAuthenticateResponse{ErrorCode: wire.IllegalSaslState, ErrorMessage: &msg}
		}
		var reply []byte
		done := false
		if st.scram != nil {
			var err error
			if reply, done, err = st.scram.Step(r.AuthBytes); err != nil {
				return fail("Authentication failed during authentication due to invalid credentials with SASL mechanism " + st.mech)
			}
		} else {
			_, user, pass, err := sasl.ParsePlain(r.AuthBytes)
			if pw, ok := c.cfg.Users[user]; err != nil || !ok || pw != pass {
				return fail("Authentication failed: Invalid username or password")
			}
			done = true
		}
		resp := &wire.SaslAuthenticateResponse{AuthBytes: reply}
		if done {
			st.authed = true
			st.mech = ""
			if c.cfg.SessionLifetime > 0 {
				resp.SessionLifetimeMs = c.cfg.SessionLifetime.Milliseconds()
				st.expires = time.Now().Add(c.cfg.SessionLifetime)
			}
			c.mu.Lock()
			c.saslAuths++
			c.mu.Unlock()
		}
		return resp
	}
	return nil
}

// allowed reports whether a non-SASL request may be served on this connection.
func (c *Cluster) allowed(st *connState, req wire.Request) bool {
	if c.cfg.Users == nil || req.Key() == wire.KeyApiVersions {
		return true
	}
	if !st.authed {
		return false
	}
	if !st.expires.IsZero() && time.Now().After(st.expires) {
		c.mu.Lock()
		c.expiredCloses++
		c.mu.Unlock()
		return false
	}
	return true
}

func (c *Cluster) apiVersions() wire.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := &wire.ApiVersionsResponse{}
	for _, k := range sortedKeys16(wire.Pins) {
		max := wire.Pins[k] + 4
		if v, ok := c.maxVersions[k]; ok {
			max = v
		}
		r.APIs = append(r.APIs, wire.ApiVersionRange{Key: k, Min: 0, Max: max})
	}
	return r
}

func (c *Cluster) hostPort(addr string) (string, int32) {
	h, p, _ := net.SplitHostPort(addr)
	if c.cfg.AdvertiseHost != "" {
		h = c.cfg.AdvertiseHost
	}
	var port int
	fmt.Sscan(p, &port)
	return h, int32(port)
}

func (c *Cluster) metadata(r *wire.MetadataRequest) wire.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	resp := &wire.MetadataResponse{ControllerID: 0}
	for _, b := range c.brokers {
		if b.alive {
			h, p := c.hostPort(b.addr)
			resp.Brokers = append(resp.Brokers, wire.MetadataBroker{NodeID: b.id, Host: h, Port: p})
		}
	}
	names := r.Topics
	if names == nil {
		names = sortedKeys(c.topics)
	}
	for _, t := range names {
		ps, ok := c.topics[t]
		if !ok {
			resp.Topics = append(resp.Topics, wire.MetadataTopic{ErrorCode: wire.UnknownTopicOrPartition, Name: t})
			continue
		}
		mt := wire.MetadataTopic{Name: t}
		for i, p := range ps {
			mp := wire.MetadataPartition{Partition: int32(i), Leader: p.leader, LeaderEpoch: p.epoch, OfflineReplicas: []int32{}}
			for _, b := range c.brokers {
				mp.Replicas = append(mp.Replicas, b.id)
				if b.alive {
					mp.ISR = append(mp.ISR, b.id)
				}
			}
			if p.leader < 0 {
				mp.ErrorCode = wire.LeaderNotAvailable
			}
			mt.Partitions = append(mt.Partitions, mp)
		}
		resp.Topics = append(resp.Topics, mt)
	}
	return resp
}

func (c *Cluster) findCoordinator(r *wire.FindCoordinatorRequest) wire.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groupLocked(r.CoordinatorKey)
	b := c.brokers[g.coordinator]
	if !b.alive {
		return &wire.FindCoordinatorResponse{ErrorCode: wire.CoordinatorNotAvailable, NodeID: -1}
	}
	h, p := c.hostPort(b.addr)
	return &wire.FindCoordinatorResponse{NodeID: b.id, Host: h, Port: p}
}

func (c *Cluster) listOffsets(b *broker, r *wire.ListOffsetsRequest) wire.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	resp := &wire.ListOffsetsResponse{}
	for _, t := range r.Topics {
		rt := wire.ListOffsetsResponseTopic{Name: t.Name}
		for _, rp := range t.Partitions {
			out := wire.ListOffsetsPartitionResponse{Partition: rp.Partition, Timestamp: -1, Offset: -1, LeaderEpoch: -1}
			p := c.part(t.Name, rp.Partition)
			switch {
			case p == nil:
				out.ErrorCode = wire.UnknownTopicOrPartition
			case p.leader != b.id:
				out.ErrorCode = wire.NotLeaderOrFollower
			case rp.CurrentLeaderEpoch >= 0 && rp.CurrentLeaderEpoch < p.epoch:
				out.ErrorCode = wire.FencedLeaderEpoch
			case rp.CurrentLeaderEpoch > p.epoch:
				out.ErrorCode = wire.UnknownLeaderEpoch
			case rp.Timestamp == wire.TimestampEarliest:
				out.Offset, out.LeaderEpoch = p.logStart, p.epoch
			default:
				out.Offset, out.LeaderEpoch = p.hw, p.epoch
			}
			rt.Partitions = append(rt.Partitions, out)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return resp
}

func (c *Cluster) fetch(b *broker, nc net.Conn, r *wire.FetchRequest) wire.Message {
	c.mu.Lock()
	b.fetches = append(b.fetches, time.Now())
	throttle := int32(b.throttle / time.Millisecond)
	c.mu.Unlock()
	deadline := time.Now().Add(time.Duration(r.MaxWaitMs) * time.Millisecond)
	var resp *wire.FetchResponse
	c.wait(b, nc, deadline, func() bool {
		var total int
		var hasErr bool
		resp, total, hasErr = c.buildFetch(b, r)
		return hasErr || total >= int(r.MinBytes)
	})
	if resp == nil {
		c.mu.Lock()
		resp, _, _ = c.buildFetch(b, r)
		c.mu.Unlock()
	}
	resp.ThrottleTime = throttle
	return resp
}

// buildFetch runs under c.mu.
func (c *Cluster) buildFetch(b *broker, r *wire.FetchRequest) (*wire.FetchResponse, int, bool) {
	resp := &wire.FetchResponse{}
	total := 0
	hasErr := false
	for _, t := range r.Topics {
		rt := wire.FetchResponseTopic{Name: t.Name}
		for _, rp := range t.Partitions {
			out := wire.FetchPartitionResponse{Partition: rp.Partition, HighWatermark: -1, LastStableOffset: -1, LogStartOffset: -1, PreferredReadReplica: -1}
			p := c.part(t.Name, rp.Partition)
			switch {
			case p == nil:
				out.ErrorCode = wire.UnknownTopicOrPartition
			case p.leader != b.id:
				out.ErrorCode = wire.NotLeaderOrFollower
			case rp.CurrentLeaderEpoch >= 0 && rp.CurrentLeaderEpoch < p.epoch:
				out.ErrorCode = wire.FencedLeaderEpoch
			case rp.CurrentLeaderEpoch > p.epoch:
				out.ErrorCode = wire.UnknownLeaderEpoch
			case rp.FetchOffset < p.logStart || rp.FetchOffset > p.hw:
				out.ErrorCode = wire.OffsetOutOfRange
			}
			if out.ErrorCode != wire.None {
				hasErr = true
				rt.Partitions = append(rt.Partitions, out)
				continue
			}
			out.HighWatermark, out.LastStableOffset, out.LogStartOffset = p.hw, p.hw, p.logStart
			var data []byte
			next := -1
			for i, sb := range p.batches {
				if sb.last < rp.FetchOffset {
					continue
				}
				first := len(data) == 0
				if !first && (len(data)+len(sb.data) > int(rp.PartitionMaxBytes) || total+len(data)+len(sb.data) > int(r.MaxBytes)) {
					next = i
					break
				}
				if first && total > 0 && total+len(sb.data) > int(r.MaxBytes) {
					next = i
					break
				}
				data = append(data, sb.data...)
			}
			if len(data) > 0 && p.corruptNext {
				data[len(data)-1] ^= 0xff
				p.corruptNext = false
			}
			if p.partialTrailing && len(data) > 0 {
				extra := p.batches[len(p.batches)-1].data
				if next >= 0 {
					extra = p.batches[next].data
				}
				data = append(data, extra[:len(extra)/2]...)
			}
			if len(data) > 0 {
				out.Records = data
			}
			total += len(data)
			rt.Partitions = append(rt.Partitions, out)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return resp, total, hasErr
}

func sortedKeys(m map[string][]*partition) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedKeys16(m map[int16]int16) []int16 {
	out := make([]int16, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// ConnCount returns how many client connections a broker has open.
func (c *Cluster) ConnCount(id int32) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.brokers[id].conns)
}
