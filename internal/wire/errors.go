package wire

import (
	"errors"
	"fmt"

	"github.com/volnyx/kago/internal/kt"
)

// ErrorCode is a Kafka protocol error code.
type ErrorCode int16

// Error codes used by kago (Kafka protocol guide).
const (
	None                      ErrorCode = 0
	OffsetOutOfRange          ErrorCode = 1
	CorruptMessage            ErrorCode = 2
	UnknownTopicOrPartition   ErrorCode = 3
	LeaderNotAvailable        ErrorCode = 5
	NotLeaderOrFollower       ErrorCode = 6
	RequestTimedOut           ErrorCode = 7
	CoordinatorLoadInProgress ErrorCode = 14
	CoordinatorNotAvailable   ErrorCode = 15
	NotCoordinator            ErrorCode = 16
	IllegalGeneration         ErrorCode = 22
	InconsistentGroupProtocol ErrorCode = 23
	InvalidGroupID            ErrorCode = 24
	UnknownMemberID           ErrorCode = 25
	InvalidSessionTimeout     ErrorCode = 26
	RebalanceInProgress       ErrorCode = 27
	TopicAuthorizationFailed  ErrorCode = 29
	GroupAuthorizationFailed  ErrorCode = 30
	UnsupportedSaslMechanism  ErrorCode = 33
	IllegalSaslState          ErrorCode = 34
	UnsupportedVersion        ErrorCode = 35
	KafkaStorageError         ErrorCode = 56
	SaslAuthenticationFailed  ErrorCode = 58
	FencedLeaderEpoch         ErrorCode = 74
	UnknownLeaderEpoch        ErrorCode = 75
	MemberIDRequired          ErrorCode = 79
	FencedInstanceID          ErrorCode = 82
	UnknownServerError        ErrorCode = -1
)

var names = map[ErrorCode]string{
	None:                      "NONE",
	OffsetOutOfRange:          "OFFSET_OUT_OF_RANGE",
	CorruptMessage:            "CORRUPT_MESSAGE",
	UnknownTopicOrPartition:   "UNKNOWN_TOPIC_OR_PARTITION",
	LeaderNotAvailable:        "LEADER_NOT_AVAILABLE",
	NotLeaderOrFollower:       "NOT_LEADER_OR_FOLLOWER",
	RequestTimedOut:           "REQUEST_TIMED_OUT",
	CoordinatorLoadInProgress: "COORDINATOR_LOAD_IN_PROGRESS",
	CoordinatorNotAvailable:   "COORDINATOR_NOT_AVAILABLE",
	NotCoordinator:            "NOT_COORDINATOR",
	IllegalGeneration:         "ILLEGAL_GENERATION",
	InconsistentGroupProtocol: "INCONSISTENT_GROUP_PROTOCOL",
	InvalidGroupID:            "INVALID_GROUP_ID",
	UnknownMemberID:           "UNKNOWN_MEMBER_ID",
	InvalidSessionTimeout:     "INVALID_SESSION_TIMEOUT",
	RebalanceInProgress:       "REBALANCE_IN_PROGRESS",
	TopicAuthorizationFailed:  "TOPIC_AUTHORIZATION_FAILED",
	GroupAuthorizationFailed:  "GROUP_AUTHORIZATION_FAILED",
	UnsupportedSaslMechanism:  "UNSUPPORTED_SASL_MECHANISM",
	IllegalSaslState:          "ILLEGAL_SASL_STATE",
	UnsupportedVersion:        "UNSUPPORTED_VERSION",
	KafkaStorageError:         "KAFKA_STORAGE_ERROR",
	SaslAuthenticationFailed:  "SASL_AUTHENTICATION_FAILED",
	FencedLeaderEpoch:         "FENCED_LEADER_EPOCH",
	UnknownLeaderEpoch:        "UNKNOWN_LEADER_EPOCH",
	MemberIDRequired:          "MEMBER_ID_REQUIRED",
	FencedInstanceID:          "FENCED_INSTANCE_ID",
	UnknownServerError:        "UNKNOWN_SERVER_ERROR",
}

func (c ErrorCode) String() string {
	if n, ok := names[c]; ok {
		return n
	}
	return fmt.Sprintf("KAFKA_ERROR_%d", int16(c))
}

// Class is the action kago takes for an error (the doc's error table).
type Class int

const (
	ClassNone Class = iota
	ClassNetwork
	ClassRouting
	ClassOffset
	ClassCoordinator
	ClassMembership
	ClassFatal
	ClassRetry // retriable, not in a named class: back off and retry
)

// Classify maps an error code to its class.
func (c ErrorCode) Class() Class {
	switch c {
	case None:
		return ClassNone
	case NotLeaderOrFollower, LeaderNotAvailable, UnknownTopicOrPartition, FencedLeaderEpoch, UnknownLeaderEpoch, KafkaStorageError:
		return ClassRouting
	case OffsetOutOfRange:
		return ClassOffset
	case CoordinatorNotAvailable, NotCoordinator, CoordinatorLoadInProgress:
		return ClassCoordinator
	case RebalanceInProgress, IllegalGeneration, UnknownMemberID, MemberIDRequired:
		return ClassMembership
	case TopicAuthorizationFailed, GroupAuthorizationFailed, InvalidGroupID, UnsupportedVersion, CorruptMessage,
		InconsistentGroupProtocol, InvalidSessionTimeout, FencedInstanceID,
		SaslAuthenticationFailed, UnsupportedSaslMechanism, IllegalSaslState:
		return ClassFatal
	}
	return ClassRetry
}

// Fatal returns a *kt.Error for a fatal code, tagged with the operation.
func Fatal(code ErrorCode, op string, msg string) error {
	if h := fatalHints[code]; h != "" {
		if msg != "" {
			msg += "; "
		}
		msg += h
	}
	return &kt.Error{Code: int16(code), Name: code.String(), Op: op, Msg: msg}
}

// fatalHints turn the fatal codes users most often cause by configuration
// into an actionable message.
var fatalHints = map[ErrorCode]string{
	FencedInstanceID:          "another consumer is running with the same Config.InstanceID; every process needs its own (for example the pod name)",
	InvalidSessionTimeout:     "the broker rejected SessionTimeout; it must lie within the broker's group.min.session.timeout.ms and group.max.session.timeout.ms (6s to 30m by default)",
	InconsistentGroupProtocol: "group members use different assignors (Config.Assignor) or protocol types; every member of a group must share one",
}

// KafkaError wraps a non-fatal error code returned by a broker.
type KafkaError struct {
	Code ErrorCode
	Op   string
}

func (e *KafkaError) Error() string { return e.Op + ": " + e.Code.String() }

// CodeOf extracts a Kafka error code from err, or None.
func CodeOf(err error) ErrorCode {
	var ke *KafkaError
	if errors.As(err, &ke) {
		return ke.Code
	}
	var fe *kt.Error
	if errors.As(err, &fe) {
		return ErrorCode(fe.Code)
	}
	return None
}

// ErrCorrupt reports a record batch that failed validation (CRC, magic, framing).
func ErrCorrupt(msg string) error {
	return Fatal(CorruptMessage, "decode records", msg)
}
