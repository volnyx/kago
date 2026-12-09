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
}

func (c *Cluster) groupLocked(id string) *group {
	g := c.groups[id]
	if g == nil {
		g = &group{id: id, coordinator: c.cfg.CoordinatorID, members: map[string]*member{}, pending: map[string]bool{},
			offsets: map[kt.TopicPartition]int64{}}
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
			delete(g.members, id)
		}
	}
	g.generation++
	if len(g.members) == 0 {
		g.state = stateEmpty
		g.leader = ""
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
		all = append(all, wire.JoinGroupMember{MemberID: id, Metadata: g.members[id].metadata})
	}
	for _, id := range ids {
		m := g.members[id]
		resp := &wire.JoinGroupResponse{GenerationID: g.generation, ProtocolName: "range", Leader: g.leader, MemberID: id}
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
						delete(g.members, id)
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
	if r.ProtocolType != "consumer" || !hasProtocol(r.Protocols, "range") {
		c.mu.Unlock()
		return &wire.JoinGroupResponse{ErrorCode: wire.InconsistentGroupProtocol, GenerationID: -1}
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
	for _, p := range r.Protocols {
		if p.Name == "range" {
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
		} else {
			delete(g.members, lm.MemberID)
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
			off, ok := g.offsets[kt.TopicPartition{Topic: t.Name, Partition: p}]
			if !ok {
				off = -1
			}
			rt.Partitions = append(rt.Partitions, wire.OffsetFetchPartition{Partition: p, Offset: off, LeaderEpoch: -1})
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
	g.state = stateEmpty
	g.generation++
	c.signalLocked()
}
