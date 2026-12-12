package checkpoint

import (
	"cmp"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"fugue/internal/edgequality"
)

// ApplyForwarding changes only forwarding state between full observations.
// In particular, a stats read cannot renew DNS proofs or ASN evidence.
func (o Observation) ApplyForwarding(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var last State
	if len(raw) > maxCheckpointBytes || json.Unmarshal(raw, &last) != nil || last.ObservedAt.IsZero() {
		return nil, errors.New("invalid passive forwarding checkpoint")
	}
	if o.At.Before(last.ObservedAt) || !o.At.After(last.ForwardingAt) {
		return nil, nil
	}
	next := last
	o.Holds = last.ExplorationHolds
	o.mergeFailures(last, &next)
	if slices.Equal(last.ForwardingFailures, next.ForwardingFailures) {
		return nil, nil
	}
	next.ForwardingAt = o.At
	encoded, err := json.Marshal(next)
	if len(encoded) > maxCheckpointBytes {
		return nil, errors.New("passive forwarding checkpoint exceeds bound")
	}
	return encoded, err
}

func (o Observation) mergeFailures(last State, next *State) {
	next.ExplorationHolds = slices.Clone(o.Holds)
	next.ForwardingFailures = slices.Clone(o.ForwardingFailures)
	next.FailureSince = make(map[string]time.Time)
	for _, endpoint := range o.ForwardingFailures {
		next.FailureSince[endpoint.EdgeID] = o.At
		if !slices.Contains(next.ExplorationHolds, endpoint) {
			next.ExplorationHolds = append(next.ExplorationHolds, endpoint)
		}
	}
	for _, endpoint := range last.ForwardingFailures {
		id := endpoint.EdgeID
		if slices.Contains(next.ForwardingFailures, endpoint) {
			continue
		}
		identity, found := o.Identities[id]
		matches := found && identity.GroupID == endpoint.GroupID && (identity.IPv4 == endpoint.Address || identity.IPv6 == endpoint.Address)
		since := last.FailureSince[id]
		if since.IsZero() {
			since = last.ObservedAt
		}
		success := o.ForwardSuccess[id]
		if matches && !since.IsZero() && success.After(since) && !success.After(o.At) {
			continue
		}
		if _, found := next.FailureSince[id]; !found {
			next.FailureSince[id] = since
		}
		next.ForwardingFailures = append(next.ForwardingFailures, endpoint)
		if !slices.Contains(next.ExplorationHolds, endpoint) {
			next.ExplorationHolds = append(next.ExplorationHolds, endpoint)
		}
	}
	order := func(a, b edgequality.PassiveEndpoint) int {
		if a.EdgeID != b.EdgeID {
			return cmp.Compare(a.EdgeID, b.EdgeID)
		}
		return cmp.Compare(a.Address, b.Address)
	}
	slices.SortFunc(next.ExplorationHolds, order)
	slices.SortFunc(next.ForwardingFailures, order)
}
