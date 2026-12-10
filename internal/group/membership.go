package group

import (
	"context"

	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/wire"
)

// Assignment is what a membership protocol hands the manager after a join:
// the member's generation and its partitions.
type Assignment struct {
	Generation kt.Generation
	Partitions []kt.TopicPartition
}

// membership is how this member joins, stays in, and leaves the group. The
// manager talks only to this interface, so another rebalance protocol
// (cooperative revocation, KIP-848) is a new implementation, not a redesign.
type membership interface {
	Join(ctx context.Context) (Assignment, error) // classic: JoinGroup + SyncGroup
	Heartbeat(ctx context.Context) error          // REBALANCE_IN_PROGRESS -> rejoin
	Leave(ctx context.Context) error
}

// classic is the classic group protocol with eager revocation. Its state (the
// member ID and generation) lives on the Manager: Join runs on the manager
// goroutine while no heartbeat is running, and Heartbeat only reads it.
type classic struct {
	m *Manager
}

// Join runs JoinGroup and SyncGroup until this member has an assignment. An
// empty Assignment and nil error means ctx was cancelled.
func (c *classic) Join(ctx context.Context) (Assignment, error) {
	tps, err := c.m.joinAndSync(ctx)
	if err != nil {
		return Assignment{}, err
	}
	return Assignment{Generation: c.m.gen(), Partitions: tps}, nil
}

// Heartbeat sends one heartbeat for the current generation.
func (c *classic) Heartbeat(ctx context.Context) error {
	m := c.m
	var resp wire.HeartbeatResponse
	err := m.coord.do(ctx, &wire.HeartbeatRequest{GroupID: m.opts.GroupID, GenerationID: m.generation, MemberID: m.memberID, GroupInstanceID: m.instanceID()}, &resp,
		func() wire.ErrorCode { return resp.ErrorCode })
	if err == nil && resp.ErrorCode != wire.None {
		err = codeErr(resp.ErrorCode, "Heartbeat")
	}
	return err
}

// Leave sends LeaveGroup for this member, so the others rebalance at once.
func (c *classic) Leave(ctx context.Context) error {
	m := c.m
	var resp wire.LeaveGroupResponse
	if err := m.coord.do(ctx, &wire.LeaveGroupRequest{GroupID: m.opts.GroupID, Members: []wire.LeaveGroupMember{{MemberID: m.memberID, GroupInstanceID: m.instanceID()}}},
		&resp, func() wire.ErrorCode { return resp.ErrorCode }); err != nil {
		return err
	}
	return codeErr(resp.ErrorCode, "LeaveGroup")
}

var _ membership = (*classic)(nil)
