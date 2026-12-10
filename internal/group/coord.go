package group

import (
	"context"
	"net"
	"strconv"
	"sync"

	"github.com/volnyx/kago/internal/cluster"
	"github.com/volnyx/kago/internal/conn"
	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/wire"
)

// coordinator owns the dedicated connection to the group coordinator. It is
// separate from the broker pool's fetch connection even when the coordinator
// also leads partitions, so heartbeats never queue behind a long-poll fetch.
type coordinator struct {
	cl    *cluster.Cluster
	group string
	opts  conn.Options

	dialMu sync.Mutex // serializes discovery
	mu     sync.Mutex // guards c and closed; never held across I/O
	c      *conn.Conn
	closed bool
}

// Conn returns the coordinator connection, discovering and dialling it if needed.
func (k *coordinator) Conn(ctx context.Context) (*conn.Conn, error) {
	k.dialMu.Lock()
	defer k.dialMu.Unlock()
	if c, closed := k.current(); closed {
		return nil, conn.ErrConnClosed
	} else if c != nil {
		return c, nil
	}
	var resp wire.FindCoordinatorResponse
	if err := k.cl.Do(ctx, &wire.FindCoordinatorRequest{CoordinatorKey: k.group, KeyType: 0}, &resp); err != nil {
		return nil, err
	}
	switch resp.ErrorCode.Class() {
	case wire.ClassNone:
	case wire.ClassFatal:
		return nil, wire.Fatal(resp.ErrorCode, "FindCoordinator", k.group)
	default:
		return nil, &wire.KafkaError{Code: resp.ErrorCode, Op: "FindCoordinator"}
	}
	addr := net.JoinHostPort(resp.Host, strconv.Itoa(int(resp.Port)))
	c, err := conn.Dial(ctx, addr, k.opts)
	if err != nil {
		return nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.closed {
		c.Close()
		return nil, conn.ErrConnClosed
	}
	k.c = c
	return c, nil
}

func (k *coordinator) current() (*conn.Conn, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.c != nil && k.c.Alive() {
		return k.c, k.closed
	}
	return nil, k.closed
}

// Current returns the open coordinator connection without dialling.
func (k *coordinator) Current() *conn.Conn {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.c != nil && k.c.Alive() {
		return k.c
	}
	return nil
}

// Invalidate drops c if it is the current connection, forcing rediscovery.
func (k *coordinator) Invalidate(c *conn.Conn) {
	k.mu.Lock()
	if c != nil && k.c == c {
		k.c = nil
	}
	k.mu.Unlock()
	if c != nil {
		c.Close()
	}
}

// Close closes the connection and stops future dials.
func (k *coordinator) Close() {
	k.mu.Lock()
	k.closed = true
	c := k.c
	k.c = nil
	k.mu.Unlock()
	if c != nil {
		c.Close()
	}
}

// do runs one request on the coordinator connection. Connection failures and
// coordinator-class errors drop the connection so the next call rediscovers.
func (k *coordinator) do(ctx context.Context, req wire.Request, resp wire.Message, code func() wire.ErrorCode) error {
	c, err := k.Conn(ctx)
	if err != nil {
		return err
	}
	if err := c.Do(ctx, req, resp); err != nil {
		if ctx.Err() == nil {
			k.Invalidate(c)
		}
		return err
	}
	ec := code()
	if ec == wire.NotCoordinator || ec == wire.CoordinatorNotAvailable {
		k.Invalidate(c)
	}
	return nil
}

// brokerStore is the default OffsetStore: OffsetFetch and OffsetCommit on the
// coordinator, commits fenced by generation and member ID.
type brokerStore struct {
	k          *coordinator
	instanceID *string // static membership: sent with every OffsetCommit
}

func codeErr(ec wire.ErrorCode, op string) error {
	switch ec.Class() {
	case wire.ClassNone:
		return nil
	case wire.ClassFatal:
		return wire.Fatal(ec, op, "")
	}
	return &wire.KafkaError{Code: ec, Op: op}
}

func groupByTopic(tps []kt.TopicPartition) map[string][]int32 {
	out := map[string][]int32{}
	for _, tp := range tps {
		out[tp.Topic] = append(out[tp.Topic], tp.Partition)
	}
	return out
}

func (s *brokerStore) Load(ctx context.Context, tps []kt.TopicPartition) (map[kt.TopicPartition]int64, error) {
	req := &wire.OffsetFetchRequest{GroupID: s.k.group, Topics: []wire.OffsetFetchTopic{}}
	for t, ps := range groupByTopic(tps) {
		req.Topics = append(req.Topics, wire.OffsetFetchTopic{Name: t, Partitions: ps})
	}
	var resp wire.OffsetFetchResponse
	if err := s.k.do(ctx, req, &resp, func() wire.ErrorCode { return resp.ErrorCode }); err != nil {
		return nil, err
	}
	if err := codeErr(resp.ErrorCode, "OffsetFetch"); err != nil {
		return nil, err
	}
	out := map[kt.TopicPartition]int64{}
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if err := codeErr(p.ErrorCode, "OffsetFetch"); err != nil {
				return nil, err
			}
			if p.Offset >= 0 {
				out[kt.TopicPartition{Topic: t.Name, Partition: p.Partition}] = p.Offset
			}
		}
	}
	return out, nil
}

func (s *brokerStore) Save(ctx context.Context, gen kt.Generation, offsets map[kt.TopicPartition]int64) error {
	return s.SaveEpochs(ctx, gen, offsets, nil)
}

// SaveEpochs is Save that also sends each offset's committed_leader_epoch
// (the leader epoch of the batch holding the last processed record), which
// later truncation detection needs. A missing epoch is sent as -1.
func (s *brokerStore) SaveEpochs(ctx context.Context, gen kt.Generation, offsets map[kt.TopicPartition]int64, epochs map[kt.TopicPartition]int32) error {
	if len(offsets) == 0 {
		return nil
	}
	req := &wire.OffsetCommitRequest{GroupID: s.k.group, GenerationID: gen.ID, MemberID: gen.MemberID, GroupInstanceID: s.instanceID}
	byTopic := map[string][]wire.OffsetCommitPartition{}
	for tp, off := range offsets {
		epoch, ok := epochs[tp]
		if !ok {
			epoch = -1
		}
		byTopic[tp.Topic] = append(byTopic[tp.Topic], wire.OffsetCommitPartition{Partition: tp.Partition, Offset: off, LeaderEpoch: epoch})
	}
	for t, ps := range byTopic {
		req.Topics = append(req.Topics, wire.OffsetCommitTopic{Name: t, Partitions: ps})
	}
	var resp wire.OffsetCommitResponse
	first := func() wire.ErrorCode {
		for _, t := range resp.Topics {
			for _, p := range t.Partitions {
				if p.ErrorCode != wire.None {
					return p.ErrorCode
				}
			}
		}
		return wire.None
	}
	if err := s.k.do(ctx, req, &resp, first); err != nil {
		return err
	}
	return codeErr(first(), "OffsetCommit")
}
