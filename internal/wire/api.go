package wire

// API keys for the 13 APIs kago speaks.
const (
	KeyFetch           int16 = 1
	KeyListOffsets     int16 = 2
	KeyMetadata        int16 = 3
	KeyOffsetCommit    int16 = 8
	KeyOffsetFetch     int16 = 9
	KeyFindCoordinator int16 = 10
	KeyJoinGroup       int16 = 11
	KeyHeartbeat       int16 = 12
	KeyLeaveGroup      int16 = 13
	KeySyncGroup       int16 = 14
	KeySaslHandshake   int16 = 17
	KeyApiVersions     int16 = 18
	KeySaslAuth        int16 = 36
)

// Pins is the one version kago uses per API. Every pin is at or past the
// Kafka 2.1 baseline kept by Kafka 4.0 (KIP-896) and below flexible encoding.
var Pins = map[int16]int16{
	KeyApiVersions:     2,
	KeySaslHandshake:   1,
	KeySaslAuth:        1,
	KeyMetadata:        7,
	KeyFindCoordinator: 2,
	KeyJoinGroup:       5,
	KeySyncGroup:       3,
	KeyHeartbeat:       3,
	KeyLeaveGroup:      3,
	KeyOffsetFetch:     5,
	KeyOffsetCommit:    7,
	KeyListOffsets:     4,
	KeyFetch:           11,
}

// APIName returns a readable name for an API key.
func APIName(key int16) string {
	switch key {
	case KeyFetch:
		return "Fetch"
	case KeyListOffsets:
		return "ListOffsets"
	case KeyMetadata:
		return "Metadata"
	case KeyOffsetCommit:
		return "OffsetCommit"
	case KeyOffsetFetch:
		return "OffsetFetch"
	case KeyFindCoordinator:
		return "FindCoordinator"
	case KeyJoinGroup:
		return "JoinGroup"
	case KeyHeartbeat:
		return "Heartbeat"
	case KeyLeaveGroup:
		return "LeaveGroup"
	case KeySyncGroup:
		return "SyncGroup"
	case KeyApiVersions:
		return "ApiVersions"
	case KeySaslHandshake:
		return "SaslHandshake"
	case KeySaslAuth:
		return "SaslAuthenticate"
	}
	return "Unknown"
}

// Message is a request or response body.
type Message interface {
	Encode(e *Encoder)
	Decode(d *Decoder)
}

// Request is a request body with its pinned key and version.
type Request interface {
	Message
	Key() int16
	Version() int16
}

// NewRequest returns an empty request struct for key (used by the fake broker).
func NewRequest(key int16) Request {
	switch key {
	case KeyApiVersions:
		return &ApiVersionsRequest{}
	case KeyMetadata:
		return &MetadataRequest{}
	case KeyFindCoordinator:
		return &FindCoordinatorRequest{}
	case KeyJoinGroup:
		return &JoinGroupRequest{}
	case KeySyncGroup:
		return &SyncGroupRequest{}
	case KeyHeartbeat:
		return &HeartbeatRequest{}
	case KeyLeaveGroup:
		return &LeaveGroupRequest{}
	case KeyOffsetFetch:
		return &OffsetFetchRequest{}
	case KeyOffsetCommit:
		return &OffsetCommitRequest{}
	case KeyListOffsets:
		return &ListOffsetsRequest{}
	case KeyFetch:
		return &FetchRequest{}
	case KeySaslHandshake:
		return &SaslHandshakeRequest{}
	case KeySaslAuth:
		return &SaslAuthenticateRequest{}
	}
	return nil
}

// AppendRequestFrame appends a full request frame: int32 size, header v1, body.
func AppendRequestFrame(e *Encoder, corrID int32, clientID string, r Request) {
	p := e.Placeholder32()
	start := e.Len()
	e.Int16(r.Key())
	e.Int16(r.Version())
	e.Int32(corrID)
	e.String(clientID)
	r.Encode(e)
	e.PatchInt32(p, int32(e.Len()-start))
}

// RequestHeader is header v1.
type RequestHeader struct {
	Key      int16
	Version  int16
	CorrID   int32
	ClientID *string
}

// DecodeRequestHeader reads header v1 from a frame body (size already stripped).
func DecodeRequestHeader(d *Decoder) RequestHeader {
	return RequestHeader{Key: d.Int16(), Version: d.Int16(), CorrID: d.Int32(), ClientID: d.NullableString()}
}

// AppendResponseFrame appends int32 size, header v0 (correlation ID) and body.
func AppendResponseFrame(e *Encoder, corrID int32, m Message) {
	p := e.Placeholder32()
	start := e.Len()
	e.Int32(corrID)
	m.Encode(e)
	e.PatchInt32(p, int32(e.Len()-start))
}

// ---------- ApiVersions v2 ----------

type ApiVersionsRequest struct{}

func (*ApiVersionsRequest) Key() int16      { return KeyApiVersions }
func (*ApiVersionsRequest) Version() int16  { return 2 }
func (*ApiVersionsRequest) Encode(*Encoder) {}
func (*ApiVersionsRequest) Decode(*Decoder) {}

type ApiVersionRange struct {
	Key, Min, Max int16
}

type ApiVersionsResponse struct {
	ErrorCode    ErrorCode
	APIs         []ApiVersionRange
	ThrottleTime int32
}

func (r *ApiVersionsResponse) Encode(e *Encoder) {
	e.Int16(int16(r.ErrorCode))
	e.ArrayLen(len(r.APIs))
	for _, a := range r.APIs {
		e.Int16(a.Key)
		e.Int16(a.Min)
		e.Int16(a.Max)
	}
	e.Int32(r.ThrottleTime)
}

func (r *ApiVersionsResponse) Decode(d *Decoder) {
	r.ErrorCode = ErrorCode(d.Int16())
	n := Count(d.ArrayLen(6))
	r.APIs = make([]ApiVersionRange, n)
	for i := range r.APIs {
		r.APIs[i] = ApiVersionRange{Key: d.Int16(), Min: d.Int16(), Max: d.Int16()}
	}
	r.ThrottleTime = d.Int32()
}

// ---------- Metadata v7 ----------

type MetadataRequest struct {
	Topics                 []string // nil = all topics
	AllowAutoTopicCreation bool
}

func (*MetadataRequest) Key() int16     { return KeyMetadata }
func (*MetadataRequest) Version() int16 { return 7 }

func (r *MetadataRequest) Encode(e *Encoder) {
	if r.Topics == nil {
		e.ArrayLen(-1)
	} else {
		e.ArrayLen(len(r.Topics))
		for _, t := range r.Topics {
			e.String(t)
		}
	}
	e.Bool(r.AllowAutoTopicCreation)
}

func (r *MetadataRequest) Decode(d *Decoder) {
	n := d.ArrayLen(2)
	if n >= 0 {
		r.Topics = make([]string, n)
		for i := range r.Topics {
			r.Topics[i] = d.String()
		}
	}
	r.AllowAutoTopicCreation = d.Bool()
}

type MetadataBroker struct {
	NodeID int32
	Host   string
	Port   int32
	Rack   *string
}

type MetadataPartition struct {
	ErrorCode       ErrorCode
	Partition       int32
	Leader          int32
	LeaderEpoch     int32
	Replicas        []int32
	ISR             []int32
	OfflineReplicas []int32
}

type MetadataTopic struct {
	ErrorCode  ErrorCode
	Name       string
	IsInternal bool
	Partitions []MetadataPartition
}

type MetadataResponse struct {
	ThrottleTime int32
	Brokers      []MetadataBroker
	ClusterID    *string
	ControllerID int32
	Topics       []MetadataTopic
}

func encodeInt32s(e *Encoder, v []int32) {
	e.ArrayLen(len(v))
	for _, x := range v {
		e.Int32(x)
	}
}

func decodeInt32s(d *Decoder) []int32 {
	n := Count(d.ArrayLen(4))
	v := make([]int32, n)
	for i := range v {
		v[i] = d.Int32()
	}
	return v
}

func (r *MetadataResponse) Encode(e *Encoder) {
	e.Int32(r.ThrottleTime)
	e.ArrayLen(len(r.Brokers))
	for _, b := range r.Brokers {
		e.Int32(b.NodeID)
		e.String(b.Host)
		e.Int32(b.Port)
		e.NullableString(b.Rack)
	}
	e.NullableString(r.ClusterID)
	e.Int32(r.ControllerID)
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.Int16(int16(t.ErrorCode))
		e.String(t.Name)
		e.Bool(t.IsInternal)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int16(int16(p.ErrorCode))
			e.Int32(p.Partition)
			e.Int32(p.Leader)
			e.Int32(p.LeaderEpoch)
			encodeInt32s(e, p.Replicas)
			encodeInt32s(e, p.ISR)
			encodeInt32s(e, p.OfflineReplicas)
		}
	}
}

func (r *MetadataResponse) Decode(d *Decoder) {
	r.ThrottleTime = d.Int32()
	nb := Count(d.ArrayLen(12))
	r.Brokers = make([]MetadataBroker, nb)
	for i := range r.Brokers {
		r.Brokers[i] = MetadataBroker{NodeID: d.Int32(), Host: d.String(), Port: d.Int32(), Rack: d.NullableString()}
	}
	r.ClusterID = d.NullableString()
	r.ControllerID = d.Int32()
	nt := Count(d.ArrayLen(9))
	r.Topics = make([]MetadataTopic, nt)
	for i := range r.Topics {
		t := &r.Topics[i]
		t.ErrorCode = ErrorCode(d.Int16())
		t.Name = d.String()
		t.IsInternal = d.Bool()
		np := Count(d.ArrayLen(26))
		t.Partitions = make([]MetadataPartition, np)
		for j := range t.Partitions {
			p := &t.Partitions[j]
			p.ErrorCode = ErrorCode(d.Int16())
			p.Partition = d.Int32()
			p.Leader = d.Int32()
			p.LeaderEpoch = d.Int32()
			p.Replicas = decodeInt32s(d)
			p.ISR = decodeInt32s(d)
			p.OfflineReplicas = decodeInt32s(d)
		}
	}
}

// ---------- FindCoordinator v2 ----------

type FindCoordinatorRequest struct {
	CoordinatorKey string // the group ID
	KeyType        int8   // 0 = group
}

func (*FindCoordinatorRequest) Key() int16     { return KeyFindCoordinator }
func (*FindCoordinatorRequest) Version() int16 { return 2 }

func (r *FindCoordinatorRequest) Encode(e *Encoder) {
	e.String(r.CoordinatorKey)
	e.Int8(r.KeyType)
}

func (r *FindCoordinatorRequest) Decode(d *Decoder) {
	r.CoordinatorKey = d.String()
	r.KeyType = d.Int8()
}

type FindCoordinatorResponse struct {
	ThrottleTime int32
	ErrorCode    ErrorCode
	ErrorMessage *string
	NodeID       int32
	Host         string
	Port         int32
}

func (r *FindCoordinatorResponse) Encode(e *Encoder) {
	e.Int32(r.ThrottleTime)
	e.Int16(int16(r.ErrorCode))
	e.NullableString(r.ErrorMessage)
	e.Int32(r.NodeID)
	e.String(r.Host)
	e.Int32(r.Port)
}

func (r *FindCoordinatorResponse) Decode(d *Decoder) {
	r.ThrottleTime = d.Int32()
	r.ErrorCode = ErrorCode(d.Int16())
	r.ErrorMessage = d.NullableString()
	r.NodeID = d.Int32()
	r.Host = d.String()
	r.Port = d.Int32()
}

// ---------- JoinGroup v5 ----------

type JoinGroupProtocol struct {
	Name     string
	Metadata []byte
}

type JoinGroupRequest struct {
	GroupID            string
	SessionTimeoutMs   int32
	RebalanceTimeoutMs int32
	MemberID           string
	GroupInstanceID    *string
	ProtocolType       string
	Protocols          []JoinGroupProtocol
}

func (*JoinGroupRequest) Key() int16     { return KeyJoinGroup }
func (*JoinGroupRequest) Version() int16 { return 5 }

func (r *JoinGroupRequest) Encode(e *Encoder) {
	e.String(r.GroupID)
	e.Int32(r.SessionTimeoutMs)
	e.Int32(r.RebalanceTimeoutMs)
	e.String(r.MemberID)
	e.NullableString(r.GroupInstanceID)
	e.String(r.ProtocolType)
	e.ArrayLen(len(r.Protocols))
	for _, p := range r.Protocols {
		e.String(p.Name)
		e.BytesField(p.Metadata)
	}
}

func (r *JoinGroupRequest) Decode(d *Decoder) {
	r.GroupID = d.String()
	r.SessionTimeoutMs = d.Int32()
	r.RebalanceTimeoutMs = d.Int32()
	r.MemberID = d.String()
	r.GroupInstanceID = d.NullableString()
	r.ProtocolType = d.String()
	n := Count(d.ArrayLen(6))
	r.Protocols = make([]JoinGroupProtocol, n)
	for i := range r.Protocols {
		r.Protocols[i] = JoinGroupProtocol{Name: d.String(), Metadata: d.BytesField()}
	}
}

type JoinGroupMember struct {
	MemberID        string
	GroupInstanceID *string
	Metadata        []byte
}

type JoinGroupResponse struct {
	ThrottleTime int32
	ErrorCode    ErrorCode
	GenerationID int32
	ProtocolName string
	Leader       string
	MemberID     string
	Members      []JoinGroupMember
}

func (r *JoinGroupResponse) Encode(e *Encoder) {
	e.Int32(r.ThrottleTime)
	e.Int16(int16(r.ErrorCode))
	e.Int32(r.GenerationID)
	e.String(r.ProtocolName)
	e.String(r.Leader)
	e.String(r.MemberID)
	e.ArrayLen(len(r.Members))
	for _, m := range r.Members {
		e.String(m.MemberID)
		e.NullableString(m.GroupInstanceID)
		e.BytesField(m.Metadata)
	}
}

func (r *JoinGroupResponse) Decode(d *Decoder) {
	r.ThrottleTime = d.Int32()
	r.ErrorCode = ErrorCode(d.Int16())
	r.GenerationID = d.Int32()
	r.ProtocolName = d.String()
	r.Leader = d.String()
	r.MemberID = d.String()
	n := Count(d.ArrayLen(8))
	r.Members = make([]JoinGroupMember, n)
	for i := range r.Members {
		r.Members[i] = JoinGroupMember{MemberID: d.String(), GroupInstanceID: d.NullableString(), Metadata: d.BytesField()}
	}
}

// ---------- SyncGroup v3 ----------

type SyncGroupAssignment struct {
	MemberID   string
	Assignment []byte
}

type SyncGroupRequest struct {
	GroupID         string
	GenerationID    int32
	MemberID        string
	GroupInstanceID *string
	Assignments     []SyncGroupAssignment
}

func (*SyncGroupRequest) Key() int16     { return KeySyncGroup }
func (*SyncGroupRequest) Version() int16 { return 3 }

func (r *SyncGroupRequest) Encode(e *Encoder) {
	e.String(r.GroupID)
	e.Int32(r.GenerationID)
	e.String(r.MemberID)
	e.NullableString(r.GroupInstanceID)
	e.ArrayLen(len(r.Assignments))
	for _, a := range r.Assignments {
		e.String(a.MemberID)
		e.BytesField(a.Assignment)
	}
}

func (r *SyncGroupRequest) Decode(d *Decoder) {
	r.GroupID = d.String()
	r.GenerationID = d.Int32()
	r.MemberID = d.String()
	r.GroupInstanceID = d.NullableString()
	n := Count(d.ArrayLen(6))
	r.Assignments = make([]SyncGroupAssignment, n)
	for i := range r.Assignments {
		r.Assignments[i] = SyncGroupAssignment{MemberID: d.String(), Assignment: d.BytesField()}
	}
}

type SyncGroupResponse struct {
	ThrottleTime int32
	ErrorCode    ErrorCode
	Assignment   []byte
}

func (r *SyncGroupResponse) Encode(e *Encoder) {
	e.Int32(r.ThrottleTime)
	e.Int16(int16(r.ErrorCode))
	e.BytesField(r.Assignment)
}

func (r *SyncGroupResponse) Decode(d *Decoder) {
	r.ThrottleTime = d.Int32()
	r.ErrorCode = ErrorCode(d.Int16())
	r.Assignment = d.BytesField()
}

// ---------- Heartbeat v3 ----------

type HeartbeatRequest struct {
	GroupID         string
	GenerationID    int32
	MemberID        string
	GroupInstanceID *string
}

func (*HeartbeatRequest) Key() int16     { return KeyHeartbeat }
func (*HeartbeatRequest) Version() int16 { return 3 }

func (r *HeartbeatRequest) Encode(e *Encoder) {
	e.String(r.GroupID)
	e.Int32(r.GenerationID)
	e.String(r.MemberID)
	e.NullableString(r.GroupInstanceID)
}

func (r *HeartbeatRequest) Decode(d *Decoder) {
	r.GroupID = d.String()
	r.GenerationID = d.Int32()
	r.MemberID = d.String()
	r.GroupInstanceID = d.NullableString()
}

type HeartbeatResponse struct {
	ThrottleTime int32
	ErrorCode    ErrorCode
}

func (r *HeartbeatResponse) Encode(e *Encoder) { e.Int32(r.ThrottleTime); e.Int16(int16(r.ErrorCode)) }
func (r *HeartbeatResponse) Decode(d *Decoder) {
	r.ThrottleTime = d.Int32()
	r.ErrorCode = ErrorCode(d.Int16())
}

// ---------- LeaveGroup v3 ----------

type LeaveGroupMember struct {
	MemberID        string
	GroupInstanceID *string
}

type LeaveGroupRequest struct {
	GroupID string
	Members []LeaveGroupMember
}

func (*LeaveGroupRequest) Key() int16     { return KeyLeaveGroup }
func (*LeaveGroupRequest) Version() int16 { return 3 }

func (r *LeaveGroupRequest) Encode(e *Encoder) {
	e.String(r.GroupID)
	e.ArrayLen(len(r.Members))
	for _, m := range r.Members {
		e.String(m.MemberID)
		e.NullableString(m.GroupInstanceID)
	}
}

func (r *LeaveGroupRequest) Decode(d *Decoder) {
	r.GroupID = d.String()
	n := Count(d.ArrayLen(4))
	r.Members = make([]LeaveGroupMember, n)
	for i := range r.Members {
		r.Members[i] = LeaveGroupMember{MemberID: d.String(), GroupInstanceID: d.NullableString()}
	}
}

type LeaveGroupMemberResponse struct {
	MemberID        string
	GroupInstanceID *string
	ErrorCode       ErrorCode
}

type LeaveGroupResponse struct {
	ThrottleTime int32
	ErrorCode    ErrorCode
	Members      []LeaveGroupMemberResponse
}

func (r *LeaveGroupResponse) Encode(e *Encoder) {
	e.Int32(r.ThrottleTime)
	e.Int16(int16(r.ErrorCode))
	e.ArrayLen(len(r.Members))
	for _, m := range r.Members {
		e.String(m.MemberID)
		e.NullableString(m.GroupInstanceID)
		e.Int16(int16(m.ErrorCode))
	}
}

func (r *LeaveGroupResponse) Decode(d *Decoder) {
	r.ThrottleTime = d.Int32()
	r.ErrorCode = ErrorCode(d.Int16())
	n := Count(d.ArrayLen(6))
	r.Members = make([]LeaveGroupMemberResponse, n)
	for i := range r.Members {
		r.Members[i] = LeaveGroupMemberResponse{MemberID: d.String(), GroupInstanceID: d.NullableString(), ErrorCode: ErrorCode(d.Int16())}
	}
}

// ---------- OffsetFetch v5 ----------

type OffsetFetchTopic struct {
	Name       string
	Partitions []int32
}

type OffsetFetchRequest struct {
	GroupID string
	Topics  []OffsetFetchTopic // nil = all
}

func (*OffsetFetchRequest) Key() int16     { return KeyOffsetFetch }
func (*OffsetFetchRequest) Version() int16 { return 5 }

func (r *OffsetFetchRequest) Encode(e *Encoder) {
	e.String(r.GroupID)
	if r.Topics == nil {
		e.ArrayLen(-1)
		return
	}
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		encodeInt32s(e, t.Partitions)
	}
}

func (r *OffsetFetchRequest) Decode(d *Decoder) {
	r.GroupID = d.String()
	n := d.ArrayLen(6)
	if n < 0 {
		return
	}
	r.Topics = make([]OffsetFetchTopic, n)
	for i := range r.Topics {
		r.Topics[i] = OffsetFetchTopic{Name: d.String(), Partitions: decodeInt32s(d)}
	}
}

type OffsetFetchPartition struct {
	Partition   int32
	Offset      int64
	LeaderEpoch int32
	Metadata    *string
	ErrorCode   ErrorCode
}

type OffsetFetchResponseTopic struct {
	Name       string
	Partitions []OffsetFetchPartition
}

type OffsetFetchResponse struct {
	ThrottleTime int32
	Topics       []OffsetFetchResponseTopic
	ErrorCode    ErrorCode
}

func (r *OffsetFetchResponse) Encode(e *Encoder) {
	e.Int32(r.ThrottleTime)
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition)
			e.Int64(p.Offset)
			e.Int32(p.LeaderEpoch)
			e.NullableString(p.Metadata)
			e.Int16(int16(p.ErrorCode))
		}
	}
	e.Int16(int16(r.ErrorCode))
}

func (r *OffsetFetchResponse) Decode(d *Decoder) {
	r.ThrottleTime = d.Int32()
	n := Count(d.ArrayLen(6))
	r.Topics = make([]OffsetFetchResponseTopic, n)
	for i := range r.Topics {
		t := &r.Topics[i]
		t.Name = d.String()
		np := Count(d.ArrayLen(20))
		t.Partitions = make([]OffsetFetchPartition, np)
		for j := range t.Partitions {
			t.Partitions[j] = OffsetFetchPartition{Partition: d.Int32(), Offset: d.Int64(), LeaderEpoch: d.Int32(), Metadata: d.NullableString(), ErrorCode: ErrorCode(d.Int16())}
		}
	}
	r.ErrorCode = ErrorCode(d.Int16())
}

// ---------- OffsetCommit v7 ----------

type OffsetCommitPartition struct {
	Partition   int32
	Offset      int64
	LeaderEpoch int32
	Metadata    *string
}

type OffsetCommitTopic struct {
	Name       string
	Partitions []OffsetCommitPartition
}

type OffsetCommitRequest struct {
	GroupID         string
	GenerationID    int32
	MemberID        string
	GroupInstanceID *string
	Topics          []OffsetCommitTopic
}

func (*OffsetCommitRequest) Key() int16     { return KeyOffsetCommit }
func (*OffsetCommitRequest) Version() int16 { return 7 }

func (r *OffsetCommitRequest) Encode(e *Encoder) {
	e.String(r.GroupID)
	e.Int32(r.GenerationID)
	e.String(r.MemberID)
	e.NullableString(r.GroupInstanceID)
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition)
			e.Int64(p.Offset)
			e.Int32(p.LeaderEpoch)
			e.NullableString(p.Metadata)
		}
	}
}

func (r *OffsetCommitRequest) Decode(d *Decoder) {
	r.GroupID = d.String()
	r.GenerationID = d.Int32()
	r.MemberID = d.String()
	r.GroupInstanceID = d.NullableString()
	n := Count(d.ArrayLen(6))
	r.Topics = make([]OffsetCommitTopic, n)
	for i := range r.Topics {
		t := &r.Topics[i]
		t.Name = d.String()
		np := Count(d.ArrayLen(18))
		t.Partitions = make([]OffsetCommitPartition, np)
		for j := range t.Partitions {
			t.Partitions[j] = OffsetCommitPartition{Partition: d.Int32(), Offset: d.Int64(), LeaderEpoch: d.Int32(), Metadata: d.NullableString()}
		}
	}
}

type OffsetCommitPartitionResponse struct {
	Partition int32
	ErrorCode ErrorCode
}

type OffsetCommitResponseTopic struct {
	Name       string
	Partitions []OffsetCommitPartitionResponse
}

type OffsetCommitResponse struct {
	ThrottleTime int32
	Topics       []OffsetCommitResponseTopic
}

func (r *OffsetCommitResponse) Encode(e *Encoder) {
	e.Int32(r.ThrottleTime)
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition)
			e.Int16(int16(p.ErrorCode))
		}
	}
}

func (r *OffsetCommitResponse) Decode(d *Decoder) {
	r.ThrottleTime = d.Int32()
	n := Count(d.ArrayLen(6))
	r.Topics = make([]OffsetCommitResponseTopic, n)
	for i := range r.Topics {
		t := &r.Topics[i]
		t.Name = d.String()
		np := Count(d.ArrayLen(6))
		t.Partitions = make([]OffsetCommitPartitionResponse, np)
		for j := range t.Partitions {
			t.Partitions[j] = OffsetCommitPartitionResponse{Partition: d.Int32(), ErrorCode: ErrorCode(d.Int16())}
		}
	}
}

// ---------- ListOffsets v4 ----------

const (
	TimestampEarliest int64 = -2
	TimestampLatest   int64 = -1
)

type ListOffsetsPartition struct {
	Partition          int32
	CurrentLeaderEpoch int32
	Timestamp          int64
}

type ListOffsetsTopic struct {
	Name       string
	Partitions []ListOffsetsPartition
}

type ListOffsetsRequest struct {
	ReplicaID      int32
	IsolationLevel int8
	Topics         []ListOffsetsTopic
}

func (*ListOffsetsRequest) Key() int16     { return KeyListOffsets }
func (*ListOffsetsRequest) Version() int16 { return 4 }

func (r *ListOffsetsRequest) Encode(e *Encoder) {
	e.Int32(r.ReplicaID)
	e.Int8(r.IsolationLevel)
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition)
			e.Int32(p.CurrentLeaderEpoch)
			e.Int64(p.Timestamp)
		}
	}
}

func (r *ListOffsetsRequest) Decode(d *Decoder) {
	r.ReplicaID = d.Int32()
	r.IsolationLevel = d.Int8()
	n := Count(d.ArrayLen(6))
	r.Topics = make([]ListOffsetsTopic, n)
	for i := range r.Topics {
		t := &r.Topics[i]
		t.Name = d.String()
		np := Count(d.ArrayLen(16))
		t.Partitions = make([]ListOffsetsPartition, np)
		for j := range t.Partitions {
			t.Partitions[j] = ListOffsetsPartition{Partition: d.Int32(), CurrentLeaderEpoch: d.Int32(), Timestamp: d.Int64()}
		}
	}
}

type ListOffsetsPartitionResponse struct {
	Partition   int32
	ErrorCode   ErrorCode
	Timestamp   int64
	Offset      int64
	LeaderEpoch int32
}

type ListOffsetsResponseTopic struct {
	Name       string
	Partitions []ListOffsetsPartitionResponse
}

type ListOffsetsResponse struct {
	ThrottleTime int32
	Topics       []ListOffsetsResponseTopic
}

func (r *ListOffsetsResponse) Encode(e *Encoder) {
	e.Int32(r.ThrottleTime)
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition)
			e.Int16(int16(p.ErrorCode))
			e.Int64(p.Timestamp)
			e.Int64(p.Offset)
			e.Int32(p.LeaderEpoch)
		}
	}
}

func (r *ListOffsetsResponse) Decode(d *Decoder) {
	r.ThrottleTime = d.Int32()
	n := Count(d.ArrayLen(6))
	r.Topics = make([]ListOffsetsResponseTopic, n)
	for i := range r.Topics {
		t := &r.Topics[i]
		t.Name = d.String()
		np := Count(d.ArrayLen(26))
		t.Partitions = make([]ListOffsetsPartitionResponse, np)
		for j := range t.Partitions {
			t.Partitions[j] = ListOffsetsPartitionResponse{Partition: d.Int32(), ErrorCode: ErrorCode(d.Int16()), Timestamp: d.Int64(), Offset: d.Int64(), LeaderEpoch: d.Int32()}
		}
	}
}

// ---------- Fetch v11 ----------

type FetchPartition struct {
	Partition          int32
	CurrentLeaderEpoch int32
	FetchOffset        int64
	LogStartOffset     int64
	PartitionMaxBytes  int32
}

type FetchTopic struct {
	Name       string
	Partitions []FetchPartition
}

type ForgottenTopic struct {
	Name       string
	Partitions []int32
}

type FetchRequest struct {
	ReplicaID      int32
	MaxWaitMs      int32
	MinBytes       int32
	MaxBytes       int32
	IsolationLevel int8
	SessionID      int32
	SessionEpoch   int32
	Topics         []FetchTopic
	Forgotten      []ForgottenTopic
	RackID         string
}

func (*FetchRequest) Key() int16     { return KeyFetch }
func (*FetchRequest) Version() int16 { return 11 }

func (r *FetchRequest) Encode(e *Encoder) {
	e.Int32(r.ReplicaID)
	e.Int32(r.MaxWaitMs)
	e.Int32(r.MinBytes)
	e.Int32(r.MaxBytes)
	e.Int8(r.IsolationLevel)
	e.Int32(r.SessionID)
	e.Int32(r.SessionEpoch)
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition)
			e.Int32(p.CurrentLeaderEpoch)
			e.Int64(p.FetchOffset)
			e.Int64(p.LogStartOffset)
			e.Int32(p.PartitionMaxBytes)
		}
	}
	e.ArrayLen(len(r.Forgotten))
	for _, f := range r.Forgotten {
		e.String(f.Name)
		encodeInt32s(e, f.Partitions)
	}
	e.String(r.RackID)
}

func (r *FetchRequest) Decode(d *Decoder) {
	r.ReplicaID = d.Int32()
	r.MaxWaitMs = d.Int32()
	r.MinBytes = d.Int32()
	r.MaxBytes = d.Int32()
	r.IsolationLevel = d.Int8()
	r.SessionID = d.Int32()
	r.SessionEpoch = d.Int32()
	n := Count(d.ArrayLen(6))
	r.Topics = make([]FetchTopic, n)
	for i := range r.Topics {
		t := &r.Topics[i]
		t.Name = d.String()
		np := Count(d.ArrayLen(28))
		t.Partitions = make([]FetchPartition, np)
		for j := range t.Partitions {
			t.Partitions[j] = FetchPartition{Partition: d.Int32(), CurrentLeaderEpoch: d.Int32(), FetchOffset: d.Int64(), LogStartOffset: d.Int64(), PartitionMaxBytes: d.Int32()}
		}
	}
	nf := Count(d.ArrayLen(6))
	r.Forgotten = make([]ForgottenTopic, nf)
	for i := range r.Forgotten {
		r.Forgotten[i] = ForgottenTopic{Name: d.String(), Partitions: decodeInt32s(d)}
	}
	r.RackID = d.String()
}

type AbortedTransaction struct {
	ProducerID  int64
	FirstOffset int64
}

type FetchPartitionResponse struct {
	Partition            int32
	ErrorCode            ErrorCode
	HighWatermark        int64
	LastStableOffset     int64
	LogStartOffset       int64
	Aborted              []AbortedTransaction // nil = null
	PreferredReadReplica int32
	Records              []byte // raw record set; nil = null
}

type FetchResponseTopic struct {
	Name       string
	Partitions []FetchPartitionResponse
}

type FetchResponse struct {
	ThrottleTime int32
	ErrorCode    ErrorCode
	SessionID    int32
	Topics       []FetchResponseTopic
}

func (r *FetchResponse) Encode(e *Encoder) {
	e.Int32(r.ThrottleTime)
	e.Int16(int16(r.ErrorCode))
	e.Int32(r.SessionID)
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition)
			e.Int16(int16(p.ErrorCode))
			e.Int64(p.HighWatermark)
			e.Int64(p.LastStableOffset)
			e.Int64(p.LogStartOffset)
			if p.Aborted == nil {
				e.ArrayLen(-1)
			} else {
				e.ArrayLen(len(p.Aborted))
				for _, a := range p.Aborted {
					e.Int64(a.ProducerID)
					e.Int64(a.FirstOffset)
				}
			}
			e.Int32(p.PreferredReadReplica)
			e.BytesField(p.Records)
		}
	}
}

func (r *FetchResponse) Decode(d *Decoder) {
	r.ThrottleTime = d.Int32()
	r.ErrorCode = ErrorCode(d.Int16())
	r.SessionID = d.Int32()
	n := Count(d.ArrayLen(6))
	r.Topics = make([]FetchResponseTopic, n)
	for i := range r.Topics {
		t := &r.Topics[i]
		t.Name = d.String()
		np := Count(d.ArrayLen(42))
		t.Partitions = make([]FetchPartitionResponse, np)
		for j := range t.Partitions {
			p := &t.Partitions[j]
			p.Partition = d.Int32()
			p.ErrorCode = ErrorCode(d.Int16())
			p.HighWatermark = d.Int64()
			p.LastStableOffset = d.Int64()
			p.LogStartOffset = d.Int64()
			na := d.ArrayLen(16)
			if na >= 0 {
				p.Aborted = make([]AbortedTransaction, na)
				for k := range p.Aborted {
					p.Aborted[k] = AbortedTransaction{ProducerID: d.Int64(), FirstOffset: d.Int64()}
				}
			}
			p.PreferredReadReplica = d.Int32()
			p.Records = d.BytesField()
		}
	}
}

// ---------- SaslHandshake v1 ----------

// SaslHandshakeRequest names the SASL mechanism the client will use.
type SaslHandshakeRequest struct {
	Mechanism string
}

func (*SaslHandshakeRequest) Key() int16          { return KeySaslHandshake }
func (*SaslHandshakeRequest) Version() int16      { return 1 }
func (r *SaslHandshakeRequest) Encode(e *Encoder) { e.String(r.Mechanism) }
func (r *SaslHandshakeRequest) Decode(d *Decoder) { r.Mechanism = d.String() }

// SaslHandshakeResponse lists the mechanisms the broker enables.
type SaslHandshakeResponse struct {
	ErrorCode  ErrorCode
	Mechanisms []string
}

func (r *SaslHandshakeResponse) Encode(e *Encoder) {
	e.Int16(int16(r.ErrorCode))
	e.ArrayLen(len(r.Mechanisms))
	for _, m := range r.Mechanisms {
		e.String(m)
	}
}

func (r *SaslHandshakeResponse) Decode(d *Decoder) {
	r.ErrorCode = ErrorCode(d.Int16())
	n := d.ArrayLen(2)
	if n >= 0 {
		r.Mechanisms = make([]string, n)
		for i := range r.Mechanisms {
			r.Mechanisms[i] = d.String()
		}
	}
}

// ---------- SaslAuthenticate v1 ----------

// SaslAuthenticateRequest carries one SASL token.
type SaslAuthenticateRequest struct {
	AuthBytes []byte
}

func (*SaslAuthenticateRequest) Key() int16     { return KeySaslAuth }
func (*SaslAuthenticateRequest) Version() int16 { return 1 }
func (r *SaslAuthenticateRequest) Encode(e *Encoder) {
	b := r.AuthBytes
	if b == nil {
		b = []byte{}
	}
	e.BytesField(b)
}
func (r *SaslAuthenticateRequest) Decode(d *Decoder) { r.AuthBytes = d.BytesField() }

// SaslAuthenticateResponse carries the server's token and, from v1, the
// session lifetime in milliseconds (KIP-368; 0 = no expiry).
type SaslAuthenticateResponse struct {
	ErrorCode         ErrorCode
	ErrorMessage      *string
	AuthBytes         []byte
	SessionLifetimeMs int64
}

func (r *SaslAuthenticateResponse) Encode(e *Encoder) {
	e.Int16(int16(r.ErrorCode))
	e.NullableString(r.ErrorMessage)
	b := r.AuthBytes
	if b == nil {
		b = []byte{}
	}
	e.BytesField(b)
	e.Int64(r.SessionLifetimeMs)
}

func (r *SaslAuthenticateResponse) Decode(d *Decoder) {
	r.ErrorCode = ErrorCode(d.Int16())
	r.ErrorMessage = d.NullableString()
	r.AuthBytes = d.BytesField()
	r.SessionLifetimeMs = d.Int64()
}
