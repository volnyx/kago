package kfake

import (
	"fmt"
	"net"
	"sort"
	"time"

	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/wire"
)

type groupState int

const (
	stateEmpty groupState = iota
	statePreparing
	stateCompleting
	stateStable
)

type member struct {
	id               string
	instance         string // static membership: group_instance_id, "" if dynamic
	metadata         []byte
	sessionTimeout   time.Duration
	rebalanceTimeout time.Duration
	lastHB           time.Time
	joining          bool
	joinResp         *wire.JoinGroupResponse
}

type group struct {
	id           string
	coordinator  int32
	loadingUntil time.Time
	state        groupState
	generation   int32
	leader       string
	members      map[string]*member
	pending      map[string]bool // member IDs handed out by MEMBER_ID_REQUIRED
	assignments  map[string][]byte
	prepStart    time.Time
	delayUntil   time.Time
	deadline     time.Time
	offsets      map[kt.TopicPartition]int64
	epochs       map[kt.TopicPartition]int32 // committed_leader_epoch per offset
	static       map[string]string           // group_instance_id -> current member ID
	protocol     string                      // assignor the group agreed on
	rebalances   int                         // completed rebalances (for tests)
	violations   []string                    // cooperative protocol violations (for tests)
}

// checkCooperative models what the cooperative protocol guarantees: a
// partition a member still claims to own (subscription v1) is never handed to
// another member in the same generation. A real broker does not check this
// (the protocol is client-side); the fake records every breach so tests can
// assert none happened.
func (g *group) checkCooperative() {
	claims := map[kt.TopicPartition]string{}
	for id, m := range g.members {
		s, err := wire.DecodeSubscription(m.metadata)
		if err != nil {
			continue
		}
		for t, ps := range s.Owned {
			for _, p := range ps {
				claims[kt.TopicPartition{Topic: t, Partition: p}] = id
			}
		}
	}
	given := map[kt.TopicPartition]string{}
	for id, raw := range g.assignments {
		a, err := wire.DecodeAssignment(raw)
		if err != nil {
			g.violations = append(g.violations, fmt.Sprintf("gen %d: undecodable assignment for %s", g.generation, id))
			continue
		}
		for t, ps := range a.Topics {
			for _, p := range ps {
				tp := kt.TopicPartition{Topic: t, Partition: p}
				if other, ok := given[tp]; ok {
					g.violations = append(g.violations, fmt.Sprintf("gen %d: %v assigned to %s and %s", g.generation, tp, other, id))
				}
				given[tp] = id
				if c, ok := claims[tp]; ok && c != id && g.protocol != "range" {
					g.violations = append(g.violations, fmt.Sprintf("gen %d: %v assigned to %s while %s still owns it", g.generation, tp, id, c))
				}
			}
		}
	}
}

// dropMember removes a member and frees its static instance slot.
func (g *group) dropMember(id string) {
	if m, ok := g.members[id]; ok && m.instance != "" && g.static[m.instance] == id {
		delete(g.static, m.instance)
	}
	delete(g.members, id)
}

// staticErr fences a request from an old incarnation of a static member.
func (g *group) staticErr(inst *string, memberID string) wire.ErrorCode {
	if inst == nil || *inst == "" {
		return wire.None
	}
	if cur, ok := g.static[*inst]; ok && cur != memberID {
		return wire.FencedInstanceID
	}
	return wire.None
}

func (c *Cluster) groupLocked(id string) *group {
	g := c.groups[id]
	if g == nil {
		g = &group{id: id, coordinator: c.cfg.CoordinatorID, members: map[string]*member{}, pending: map[string]bool{},
			offsets: map[kt.TopicPartition]int64{}, epochs: map[kt.TopicPartition]int32{}, static: map[string]string{}}
		c.groups[id] = g
	}
	return g
}

// coordErr checks that b coordinates g and g is loaded.
func (c *Cluster) coordErr(b *broker, g *group) wire.ErrorCode {
	if g.coordinator != b.id {
		return wire.NotCoordinator
	}
	if time.Now().Before(g.loadingUntil) {
		return wire.CoordinatorLoadInProgress
	}
	return wire.None
}

func (g *group) startPreparing(c *Cluster, now time.Time) {
	wasEmpty := g.state == stateEmpty
	g.state = statePreparing
	g.prepStart = now
	g.delayUntil = now
	if wasEmpty {
		g.delayUntil = now.Add(c.cfg.JoinDelay)
	}
	var rt time.Duration
	for _, m := range g.members {
		if m.rebalanceTimeout > rt {
			rt = m.rebalanceTimeout
		}
	}
	g.deadline = now.Add(rt)
	g.assignments = nil
}

func (g *group) allJoined() bool {
	for _, m := range g.members {
		if !m.joining {
			return false
		}
	}
	return true
}

// complete finishes a rebalance: drop members that did not rejoin, bump the
// generation and answer every pending JoinGroup.
func (g *group) complete(c *Cluster, now time.Time) {
	for id, m := range g.members {
		if !m.joining {
			g.dropMember(id)
		}
	}
	g.generation++
	g.rebalances++
	if len(g.members) == 0 {
		g.state = stateEmpty
		g.leader = ""
		g.protocol = ""
		return
	}
	ids := make([]string, 0, len(g.members))
	for id := range g.members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if _, ok := g.members[g.leader]; !ok {
		g.leader = ids[0]
	}
	var all []wire.JoinGroupMember
	for _, id := range ids {
		jm := wire.JoinGroupMember{MemberID: id, Metadata: g.members[id].metadata}
		if inst := g.members[id].instance; inst != "" {
			jm.GroupInstanceID = &inst
		}
		all = append(all, jm)
	}
	for _, id := range ids {
		m := g.members[id]
		resp := &wire.JoinGroupResponse{GenerationID: g.generation, ProtocolName: g.protocol, Leader: g.leader, MemberID: id}
		if id == g.leader {
			resp.Members = all
		}
		m.joinResp = resp
		m.joining = false
		m.lastHB = now
	}
	g.state = stateCompleting
	g.assignments = nil
}

func (c *Cluster) ticker() {
	defer c.wg.Done()
	t := time.NewTicker(c.cfg.Tick)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-t.C:
		}
		c.mu.Lock()
		now := time.Now()
		changed := false
		for _, g := range c.groups {
			if !c.brokers[g.coordinator].alive || now.Before(g.loadingUntil) {
				continue
			}
			switch g.state {
			case statePreparing:
				if (g.allJoined() && !now.Before(g.delayUntil)) || now.After(g.deadline) {
					g.complete(c, now)
					changed = true
				}
			case stateCompleting, stateStable:
				for id, m := range g.members {
					if now.Sub(m.lastHB) > m.sessionTimeout {
						g.dropMember(id)
						changed = true
						if len(g.members) == 0 {
							g.state = stateEmpty
							g.generation++
						} else if g.state != statePreparing {
							g.startPreparing(c, now)
						}
					}
				}
			}
		}
		if changed {
			c.signalLocked()
		}
		c.mu.Unlock()
	}
}

func (c *Cluster) joinGroup(b *broker, nc net.Conn, r *wire.JoinGroupRequest, client string) wire.Message {
	c.mu.Lock()
	g := c.groupLocked(r.GroupID)
	if ec := c.coordErr(b, g); ec != wire.None {
		c.mu.Unlock()
		return &wire.JoinGroupResponse{ErrorCode: ec, GenerationID: -1}
	}
	if r.ProtocolType != "consumer" || len(r.Protocols) == 0 || (g.protocol != "" && len(g.members) > 0 && !hasProtocol(r.Protocols, g.protocol)) {
		c.mu.Unlock()
		return &wire.JoinGroupResponse{ErrorCode: wire.InconsistentGroupProtocol, GenerationID: -1}
	}
	if g.protocol == "" || len(g.members) == 0 {
		g.protocol = r.Protocols[0].Name
	}
	now0 := time.Now()
	if inst := r.GroupInstanceID; inst != nil && *inst != "" {
		if ec := g.staticErr(inst, r.MemberID); r.MemberID != "" && ec != wire.None {
			c.mu.Unlock()
			return &wire.JoinGroupResponse{ErrorCode: ec, GenerationID: -1}
		}
		if r.MemberID == "" { // a static member skips MEMBER_ID_REQUIRED
			c.memberSeq++
			id := fmt.Sprintf("%s-%d", client, c.memberSeq)
			if old, ok := g.members[g.static[*inst]]; ok {
				// A restarted static member replaces its old incarnation and
				// keeps its assignment; a stable group does not rebalance.
				delete(g.members, old.id)
				if g.assignments != nil {
					if a, ok := g.assignments[old.id]; ok {
						g.assignments[id] = a
						delete(g.assignments, old.id)
					}
				}
				if g.leader == old.id {
					g.leader = id
				}
				old.id = id
				old.lastHB = now0
				old.sessionTimeout = time.Duration(r.SessionTimeoutMs) * time.Millisecond
				old.rebalanceTimeout = time.Duration(r.RebalanceTimeoutMs) * time.Millisecond
				g.members[id] = old
				g.static[*inst] = id
				if g.state == stateStable {
					resp := &wire.JoinGroupResponse{GenerationID: g.generation, ProtocolName: g.protocol, Leader: g.leader, MemberID: id}
					c.signalLocked()
					c.mu.Unlock()
					return resp
				}
			} else {
				g.pending[id] = true
				g.static[*inst] = id
			}
			r.MemberID = id
		}
	}
	if r.MemberID == "" {
		c.memberSeq++
		id := fmt.Sprintf("%s-%d", client, c.memberSeq)
		g.pending[id] = true
		c.mu.Unlock()
		return &wire.JoinGroupResponse{ErrorCode: wire.MemberIDRequired, GenerationID: -1, MemberID: id}
	}
	m, known := g.members[r.MemberID]
	if !known && !g.pending[r.MemberID] {
		c.mu.Unlock()
		return &wire.JoinGroupResponse{ErrorCode: wire.UnknownMemberID, GenerationID: -1, MemberID: r.MemberID}
	}
	delete(g.pending, r.MemberID)
	if !known {
		m = &member{id: r.MemberID}
		g.members[r.MemberID] = m
	}
	if r.GroupInstanceID != nil {
		m.instance = *r.GroupInstanceID
	}
	for _, p := range r.Protocols {
		if p.Name == g.protocol {
			m.metadata = p.Metadata
		}
	}
	m.sessionTimeout = time.Duration(r.SessionTimeoutMs) * time.Millisecond
	m.rebalanceTimeout = time.Duration(r.RebalanceTimeoutMs) * time.Millisecond
	m.joining = true
	m.joinResp = nil
	now := time.Now()
	m.lastHB = now
	if g.state != statePreparing {
		g.startPreparing(c, now)
	} else if d := now.Add(m.rebalanceTimeout); d.After(g.deadline) {
		g.deadline = d
	}
	c.signalLocked()
	c.mu.Unlock()

	var resp *wire.JoinGroupResponse
	c.wait(b, nc, now.Add(m.rebalanceTimeout+time.Second), func() bool {
		if cur := g.members[r.MemberID]; cur != m {
			resp = &wire.JoinGroupResponse{ErrorCode: wire.UnknownMemberID, GenerationID: -1}
			return true
		}
		if m.joinResp != nil {
			resp = m.joinResp
			m.joinResp = nil
			return true
		}
		return false
	})
	if resp == nil {
		return &wire.JoinGroupResponse{ErrorCode: wire.RebalanceInProgress, GenerationID: -1}
	}
	return resp
}

func hasProtocol(ps []wire.JoinGroupProtocol, name string) bool {
	for _, p := range ps {
		if p.Name == name {
			return true
		}
	}
	return false
}

func (c *Cluster) memberErr(g *group, id string, gen int32) wire.ErrorCode {
	if _, ok := g.members[id]; !ok {
		return wire.UnknownMemberID
	}
	if gen != g.generation {
		return wire.IllegalGeneration
	}
	return wire.None
}

func (c *Cluster) syncGroup(b *broker, nc net.Conn, r *wire.SyncGroupRequest) wire.Message {
	c.mu.Lock()
	g := c.groupLocked(r.GroupID)
	if ec := c.coordErr(b, g); ec != wire.None {
		c.mu.Unlock()
		return &wire.SyncGroupResponse{ErrorCode: ec}
	}
	if ec := g.staticErr(r.GroupInstanceID, r.MemberID); ec != wire.None {
		c.mu.Unlock()
		return &wire.SyncGroupResponse{ErrorCode: ec}
	}
	if ec := c.memberErr(g, r.MemberID, r.GenerationID); ec != wire.None {
		c.mu.Unlock()
		return &wire.SyncGroupResponse{ErrorCode: ec}
	}
	switch g.state {
	case statePreparing:
		c.mu.Unlock()
		return &wire.SyncGroupResponse{ErrorCode: wire.RebalanceInProgress}
	case stateStable:
		a := g.assignments[r.MemberID]
		c.mu.Unlock()
		return &wire.SyncGroupResponse{Assignment: a}
	}
	gen := g.generation
	if r.MemberID == g.leader {
		g.assignments = map[string][]byte{}
		for _, a := range r.Assignments {
			g.assignments[a.MemberID] = a.Assignment
		}
		g.state = stateStable
		g.checkCooperative()
		a := g.assignments[r.MemberID]
		c.signalLocked()
		c.mu.Unlock()
		return &wire.SyncGroupResponse{Assignment: a}
	}
	c.mu.Unlock()
	var resp *wire.SyncGroupResponse
	c.wait(b, nc, time.Now().Add(time.Minute), func() bool {
		if g.generation != gen || g.state == statePreparing {
			resp = &wire.SyncGroupResponse{ErrorCode: wire.RebalanceInProgress}
			return true
		}
		if g.state == stateStable {
			resp = &wire.SyncGroupResponse{Assignment: g.assignments[r.MemberID]}
			return true
		}
		return false
	})
	if resp == nil {
		return &wire.SyncGroupResponse{ErrorCode: wire.RebalanceInProgress}
	}
	return resp
}

func (c *Cluster) heartbeat(b *broker, r *wire.HeartbeatRequest) wire.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groupLocked(r.GroupID)
	if ec := c.coordErr(b, g); ec != wire.None {
		return &wire.HeartbeatResponse{ErrorCode: ec}
	}
	if ec := g.staticErr(r.GroupInstanceID, r.MemberID); ec != wire.None {
		return &wire.HeartbeatResponse{ErrorCode: ec}
	}
	if ec := c.memberErr(g, r.MemberID, r.GenerationID); ec != wire.None {
		return &wire.HeartbeatResponse{ErrorCode: ec}
	}
	g.members[r.MemberID].lastHB = time.Now()
	if g.state == statePreparing || g.state == stateCompleting {
		return &wire.HeartbeatResponse{ErrorCode: wire.RebalanceInProgress}
	}
	return &wire.HeartbeatResponse{}
}

func (c *Cluster) leaveGroup(b *broker, r *wire.LeaveGroupRequest) wire.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groupLocked(r.GroupID)
	if ec := c.coordErr(b, g); ec != wire.None {
		return &wire.LeaveGroupResponse{ErrorCode: ec}
	}
	resp := &wire.LeaveGroupResponse{}
	left := false
	for _, lm := range r.Members {
		out := wire.LeaveGroupMemberResponse{MemberID: lm.MemberID}
		if _, ok := g.members[lm.MemberID]; !ok {
			out.ErrorCode = wire.UnknownMemberID
		} else if ec := g.staticErr(lm.GroupInstanceID, lm.MemberID); ec != wire.None {
			out.ErrorCode = ec
		} else {
			g.dropMember(lm.MemberID)
			left = true
		}
		resp.Members = append(resp.Members, out)
	}
	if left {
		if len(g.members) == 0 {
			g.state = stateEmpty
			g.generation++
		} else if g.state != statePreparing {
			g.startPreparing(c, time.Now())
		}
		c.signalLocked()
	}
	return resp
}

func (c *Cluster) offsetCommit(b *broker, r *wire.OffsetCommitRequest) wire.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groupLocked(r.GroupID)
	ec := c.coordErr(b, g)
	if ec == wire.None {
		ec = g.staticErr(r.GroupInstanceID, r.MemberID)
	}
	if ec == wire.None && !(r.GenerationID == -1 && r.MemberID == "") {
		ec = c.memberErr(g, r.MemberID, r.GenerationID)
		if ec == wire.None && g.state == stateCompleting {
			ec = wire.RebalanceInProgress
		}
	}
	resp := &wire.OffsetCommitResponse{}
	for _, t := range r.Topics {
		rt := wire.OffsetCommitResponseTopic{Name: t.Name}
		for _, p := range t.Partitions {
			if ec == wire.None {
				g.offsets[kt.TopicPartition{Topic: t.Name, Partition: p.Partition}] = p.Offset
				g.epochs[kt.TopicPartition{Topic: t.Name, Partition: p.Partition}] = p.LeaderEpoch
			}
			rt.Partitions = append(rt.Partitions, wire.OffsetCommitPartitionResponse{Partition: p.Partition, ErrorCode: ec})
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return resp
}

func (c *Cluster) offsetFetch(b *broker, r *wire.OffsetFetchRequest) wire.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groupLocked(r.GroupID)
	if ec := c.coordErr(b, g); ec != wire.None {
		return &wire.OffsetFetchResponse{ErrorCode: ec}
	}
	resp := &wire.OffsetFetchResponse{}
	for _, t := range r.Topics {
		rt := wire.OffsetFetchResponseTopic{Name: t.Name}
		for _, p := range t.Partitions {
			tp := kt.TopicPartition{Topic: t.Name, Partition: p}
			off, ok := g.offsets[tp]
			epoch := int32(-1)
			if !ok {
				off = -1
			} else if e, ok := g.epochs[tp]; ok {
				epoch = e
			}
			rt.Partitions = append(rt.Partitions, wire.OffsetFetchPartition{Partition: p, Offset: off, LeaderEpoch: epoch})
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return resp
}

// ---------- group inspection ----------

// Committed returns a group's committed offset for a partition (-1 if none).
func (c *Cluster) Committed(groupID, topic string, part int32) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groupLocked(groupID)
	if off, ok := g.offsets[kt.TopicPartition{Topic: topic, Partition: part}]; ok {
		return off
	}
	return -1
}

// CommittedEpoch returns the committed_leader_epoch stored with a group's
// committed offset (-1 if none).
func (c *Cluster) CommittedEpoch(groupID, topic string, part int32) int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groupLocked(groupID)
	if e, ok := g.epochs[kt.TopicPartition{Topic: topic, Partition: part}]; ok {
		return e
	}
	return -1
}

// Generation returns a group's current generation.
func (c *Cluster) Generation(groupID string) int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.groupLocked(groupID).generation
}

// Members returns a group's current member IDs.
func (c *Cluster) Members(groupID string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groupLocked(groupID)
	var out []string
	for id := range g.members {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// Stable reports whether a group is stable with n members.
func (c *Cluster) Stable(groupID string, n int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groupLocked(groupID)
	return g.state == stateStable && len(g.members) == n
}

// ExpireMembers drops every member of a group, as session expiry would; the
// next heartbeat from each gets UNKNOWN_MEMBER_ID.
func (c *Cluster) ExpireMembers(groupID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groupLocked(groupID)
	g.members = map[string]*member{}
	g.static = map[string]string{}
	g.state = stateEmpty
	g.generation++
	c.signalLocked()
}

// Violations returns every cooperative-protocol breach seen in a group: a
// partition assigned twice in one generation, or to one member while another
// still claimed it.
func (c *Cluster) Violations(groupID string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.groupLocked(groupID).violations...)
}

// Protocol returns the assignor a group agreed on.
func (c *Cluster) Protocol(groupID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.groupLocked(groupID).protocol
}

// Rebalances returns how many rebalances a group has completed.
func (c *Cluster) Rebalances(groupID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.groupLocked(groupID).rebalances
}
