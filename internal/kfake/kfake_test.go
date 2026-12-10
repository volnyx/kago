package kfake

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/conn"
	"github.com/volnyx/kago/internal/wire"
)

func dial(t *testing.T, addr string, timeout time.Duration) *conn.Conn {
	t.Helper()
	c, err := conn.Dial(context.Background(), addr, conn.Options{ClientID: "test", RequestTimeout: timeout})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestAllThirteenAPIsAndProduceFetch(t *testing.T) {
	f, err := New(Config{Brokers: 2, Topics: map[string]int32{"t": 2}})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c := dial(t, f.Addrs()[0], 2*time.Second) // ApiVersions handshake
	ctx := context.Background()
	// SASL APIs answer on a cluster without users: no mechanism is enabled.
	var hs wire.SaslHandshakeResponse
	if err := c.Do(ctx, &wire.SaslHandshakeRequest{Mechanism: "PLAIN"}, &hs); err != nil || hs.ErrorCode != wire.UnsupportedSaslMechanism {
		t.Fatalf("SaslHandshake: %v %v", err, hs.ErrorCode)
	}
	var sa wire.SaslAuthenticateResponse
	if err := c.Do(ctx, &wire.SaslAuthenticateRequest{AuthBytes: []byte("x")}, &sa); err != nil || sa.ErrorCode != wire.IllegalSaslState {
		t.Fatalf("SaslAuthenticate before handshake: %v %v", err, sa.ErrorCode)
	}
	var md wire.MetadataResponse
	if err := c.Do(ctx, &wire.MetadataRequest{Topics: []string{"t", "nope"}}, &md); err != nil {
		t.Fatal(err)
	}
	if len(md.Brokers) != 2 || md.Topics[1].ErrorCode != wire.UnknownTopicOrPartition || len(md.Topics[0].Partitions) != 2 {
		t.Fatalf("metadata %+v", md)
	}
	f.ProduceBatch("t", 0, BatchOpts{Gzip: true}, Rec{Value: []byte("a")}, Rec{Value: []byte("b")})
	var lo wire.ListOffsetsResponse
	c.Do(ctx, &wire.ListOffsetsRequest{ReplicaID: -1, Topics: []wire.ListOffsetsTopic{{Name: "t", Partitions: []wire.ListOffsetsPartition{{Partition: 0, CurrentLeaderEpoch: -1, Timestamp: wire.TimestampLatest}}}}}, &lo)
	if lo.Topics[0].Partitions[0].Offset != 2 {
		t.Fatalf("latest offset %+v", lo)
	}
	var fr wire.FetchResponse
	c.Do(ctx, &wire.FetchRequest{ReplicaID: -1, MaxWaitMs: 10, MinBytes: 1, MaxBytes: 1 << 20, SessionEpoch: -1,
		Topics: []wire.FetchTopic{{Name: "t", Partitions: []wire.FetchPartition{{Partition: 0, CurrentLeaderEpoch: -1, PartitionMaxBytes: 1 << 20}}}}}, &fr)
	res, err := wire.DecodeRecordSet(fr.Topics[0].Partitions[0].Records, "t", 0, 0)
	if err != nil || len(res.Records) != 2 {
		t.Fatalf("fetch: %v %d", err, len(res.Records))
	}
	// group flow
	var fc wire.FindCoordinatorResponse
	c.Do(ctx, &wire.FindCoordinatorRequest{CoordinatorKey: "g"}, &fc)
	if fc.NodeID != 0 {
		t.Fatalf("coordinator %d", fc.NodeID)
	}
	join := &wire.JoinGroupRequest{GroupID: "g", SessionTimeoutMs: 1000, RebalanceTimeoutMs: 1000, ProtocolType: "consumer",
		Protocols: []wire.JoinGroupProtocol{{Name: "range", Metadata: wire.Subscription{Topics: []string{"t"}}.Encode()}}}
	var jr wire.JoinGroupResponse
	c.Do(ctx, join, &jr)
	if jr.ErrorCode != wire.MemberIDRequired || jr.MemberID == "" {
		t.Fatalf("first join %+v", jr)
	}
	join.MemberID = jr.MemberID
	c.Do(ctx, join, &jr)
	if jr.ErrorCode != wire.None || jr.Leader != jr.MemberID || jr.GenerationID != 1 {
		t.Fatalf("join %+v", jr)
	}
	var sr wire.SyncGroupResponse
	c.Do(ctx, &wire.SyncGroupRequest{GroupID: "g", GenerationID: 1, MemberID: jr.MemberID,
		Assignments: []wire.SyncGroupAssignment{{MemberID: jr.MemberID, Assignment: []byte{0, 0, 0, 0, 0, 0}}}}, &sr)
	var hb wire.HeartbeatResponse
	c.Do(ctx, &wire.HeartbeatRequest{GroupID: "g", GenerationID: 1, MemberID: jr.MemberID}, &hb)
	if sr.ErrorCode != wire.None || hb.ErrorCode != wire.None {
		t.Fatalf("sync %v hb %v", sr.ErrorCode, hb.ErrorCode)
	}
	var oc wire.OffsetCommitResponse
	c.Do(ctx, &wire.OffsetCommitRequest{GroupID: "g", GenerationID: 0, MemberID: jr.MemberID,
		Topics: []wire.OffsetCommitTopic{{Name: "t", Partitions: []wire.OffsetCommitPartition{{Partition: 0, Offset: 2}}}}}, &oc)
	if oc.Topics[0].Partitions[0].ErrorCode != wire.IllegalGeneration {
		t.Fatal("stale generation commit must be fenced")
	}
	c.Do(ctx, &wire.OffsetCommitRequest{GroupID: "g", GenerationID: 1, MemberID: jr.MemberID,
		Topics: []wire.OffsetCommitTopic{{Name: "t", Partitions: []wire.OffsetCommitPartition{{Partition: 0, Offset: 2}}}}}, &oc)
	var of wire.OffsetFetchResponse
	c.Do(ctx, &wire.OffsetFetchRequest{GroupID: "g", Topics: []wire.OffsetFetchTopic{{Name: "t", Partitions: []int32{0, 1}}}}, &of)
	if of.Topics[0].Partitions[0].Offset != 2 || of.Topics[0].Partitions[1].Offset != -1 {
		t.Fatalf("offset fetch %+v", of)
	}
	var lr wire.LeaveGroupResponse
	c.Do(ctx, &wire.LeaveGroupRequest{GroupID: "g", Members: []wire.LeaveGroupMember{{MemberID: jr.MemberID}}}, &lr)
	if len(f.Members("g")) != 0 {
		t.Fatal("leave")
	}
	for _, k := range []int16{1, 2, 3, 8, 9, 10, 11, 12, 13, 14, 18} {
		if f.Requests(k) == 0 {
			t.Fatalf("API %s never exercised", wire.APIName(k))
		}
	}
}

func TestStallDropKillRestart(t *testing.T) {
	f, err := New(Config{Brokers: 1, Topics: map[string]int32{"t": 1}})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c := dial(t, f.Addrs()[0], 150*time.Millisecond)
	f.Stall(0, true)
	var md wire.MetadataResponse
	if err := c.Do(context.Background(), &wire.MetadataRequest{}, &md); !errors.Is(err, conn.ErrRequestTimeout) {
		t.Fatalf("stalled broker must time the request out: %v", err)
	}
	f.Stall(0, false)
	c2 := dial(t, f.Addrs()[0], time.Second)
	f.DropConnections(0)
	if err := c2.Do(context.Background(), &wire.MetadataRequest{}, &md); !errors.Is(err, conn.ErrConnClosed) {
		t.Fatalf("dropped: %v", err)
	}
	f.KillBroker(0)
	if _, err := conn.Dial(context.Background(), f.Addrs()[0], conn.Options{}); err == nil {
		t.Fatal("dial to a killed broker must fail")
	}
	if err := f.RestartBroker(0); err != nil {
		t.Fatal(err)
	}
	dial(t, f.Addrs()[0], time.Second)
	if l, _ := f.Leader("t", 0); l != -1 {
		t.Fatal("killed leader leaves the partition leaderless until an election")
	}
	f.ElectLeaders()
	if l, e := f.Leader("t", 0); l != 0 || e != 1 {
		t.Fatalf("elected %d epoch %d", l, e)
	}
}

func TestCoordinatorMoveLoads(t *testing.T) {
	f, err := New(Config{Brokers: 2, Topics: map[string]int32{"t": 1}})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.MoveCoordinator("g", 1, 200*time.Millisecond)
	c := dial(t, f.Addrs()[1], time.Second)
	var hb wire.HeartbeatResponse
	c.Do(context.Background(), &wire.HeartbeatRequest{GroupID: "g", MemberID: "x"}, &hb)
	if hb.ErrorCode != wire.CoordinatorLoadInProgress {
		t.Fatalf("loading coordinator answered %v", hb.ErrorCode)
	}
	old := dial(t, f.Addrs()[0], time.Second)
	old.Do(context.Background(), &wire.HeartbeatRequest{GroupID: "g", MemberID: "x"}, &hb)
	if hb.ErrorCode != wire.NotCoordinator {
		t.Fatalf("old coordinator answered %v", hb.ErrorCode)
	}
}

// The cooperative checker flags a partition handed to one member while
// another still claims it, and a partition assigned twice.
func TestCooperativeCheckerFlagsDoubleOwnership(t *testing.T) {
	sub := func(owned map[string][]int32) []byte {
		return wire.Subscription{Version: 1, Topics: []string{"t"}, Owned: owned}.Encode()
	}
	asg := func(ps ...int32) []byte { return wire.Assignment{Topics: map[string][]int32{"t": ps}}.Encode() }
	g := &group{protocol: "cooperative-sticky", members: map[string]*member{
		"a": {id: "a", metadata: sub(map[string][]int32{"t": {0, 1}})},
		"b": {id: "b", metadata: sub(nil)},
	}}
	g.assignments = map[string][]byte{"a": asg(0), "b": asg()}
	g.checkCooperative()
	if len(g.violations) != 0 {
		t.Fatalf("withholding a moving partition is legal: %v", g.violations)
	}
	g.assignments = map[string][]byte{"a": asg(0), "b": asg(1)}
	g.checkCooperative()
	g.assignments = map[string][]byte{"a": asg(0), "b": asg(0)}
	g.checkCooperative()
	if len(g.violations) < 2 {
		t.Fatalf("breaches not flagged: %v", g.violations)
	}
}
