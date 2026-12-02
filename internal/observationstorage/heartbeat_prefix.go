package observationstorage

import (
	"errors"
	"strings"
	"time"

	"fugue/internal/model"
)

var ErrHeartbeatPrefixIntegrity = errors.New("observation retention prefix integrity check failed")

const (
	HeartbeatChainPrefix   = "platform-consumer-heartbeat:"
	HeartbeatRetentionLock = int64(315609238744311)
)

// Normal and shadow consumers share a chain namespace. Each event kind must
// match its target identity before it qualifies for retention.
func HeartbeatEventAllowed(event model.AuditEvent, chain string) bool {
	if event.TargetID == "" || event.ChainID != chain || chain != HeartbeatChainPrefix+event.TargetID {
		return false
	}
	if strings.HasPrefix(event.TargetID, "shadow_") {
		return event.Action == "platform_consumer.shadow_observed" && event.TargetType == "platform_shadow_consumer"
	}
	return event.Action == "platform_consumer.heartbeat_accepted" && event.TargetType == "platform_consumer"
}

// HeartbeatPrefix identifies the oldest contiguous, verifiable prefix. It
// preserves the replay head and a minimum of 24 hours of history. The caller
// commits the returned boundary and deletion in the same transaction.
func HeartbeatPrefix(events []model.AuditEvent, anchor model.AuditEvent, chain string, head int64,
	policy ObservationRetentionPolicy, now time.Time, verify func(model.AuditEvent) error,
) (model.AuditEvent, []string, error) {
	boundary := anchor
	minimumCutoff := now.Add(-24 * time.Hour)
	ageCutoff := now.Add(-time.Duration(policy.HeartbeatDays) * 24 * time.Hour)
	var ids []string
	for _, event := range events {
		if event.ChainSequence >= head || !event.CreatedAt.Before(minimumCutoff) ||
			(!event.CreatedAt.Before(ageCutoff) && event.ChainSequence > head-int64(policy.HeartbeatRowsPerChain)) {
			break
		}
		if !HeartbeatEventAllowed(event, chain) || event.ChainSequence != boundary.ChainSequence+1 ||
			event.PreviousHash != boundary.EventHash || verify(event) != nil {
			return model.AuditEvent{}, nil, ErrHeartbeatPrefixIntegrity
		}
		boundary = event
		ids = append(ids, event.ID)
	}
	return boundary, ids, nil
}
