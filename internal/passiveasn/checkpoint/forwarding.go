package checkpoint

import (
	"cmp"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/frontnetwork"
	"fugue/internal/model/edgeadmission"
)

func (o *Observation) ObserveFront(id string, stats *frontnetwork.PassiveStats) {
	identity, known := o.Identities[id]
	if !known || identity.Front == nil || stats == nil {
		return
	}
	if o.FailureEvents == nil {
		o.FailureEvents = make(map[string]time.Time)
	}
	if o.ForwardSuccess == nil {
		o.ForwardSuccess = make(map[string]time.Time)
	}
	started := identity.Front.ProcessStartedAt
	if started.IsZero() || started.After(o.At) || identity.Front.Backend.PodUID == "" {
		return
	}
	failure, success := stats.LastForwardFailure, stats.LastForwardSuccess
	if !failure.IsZero() && (failure.Before(started) || failure.After(o.At)) {
		return
	}
	if !success.After(started) || success.After(o.At) {
		success = time.Time{}
	}
	o.FailureEvents[id], o.ForwardSuccess[id] = failure, success
	if failure.IsZero() && !stats.ForwardingFailed() || !failure.IsZero() && success.After(failure) {
		return
	}
	for _, address := range []string{identity.IPv4, identity.IPv6} {
		if address != "" {
			o.ForwardingFailures = append(o.ForwardingFailures, edgequality.PassiveEndpoint{EdgeID: id, GroupID: identity.GroupID, Address: address})
		}
	}
}

func sameForwarding(before, after State) bool {
	return slices.Equal(before.ForwardingFailures, after.ForwardingFailures) && maps.Equal(before.Penalties, after.Penalties)
}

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
	if sameForwarding(last, next) {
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
	next.ForwardingFailures = nil
	next.FailureSince = make(map[string]time.Time)
	next.Penalties = maps.Clone(last.Penalties)
	if next.Penalties == nil {
		next.Penalties = make(map[string]edgeadmission.Penalty)
	}
	endpoints := slices.Clone(last.ForwardingFailures)
	for _, endpoint := range o.ForwardingFailures {
		if !slices.Contains(endpoints, endpoint) {
			endpoints = append(endpoints, endpoint)
		}
	}
	for id, identity := range o.Identities {
		for _, address := range []string{identity.IPv4, identity.IPv6} {
			if address == "" {
				continue
			}
			endpoint := edgequality.PassiveEndpoint{EdgeID: id, GroupID: identity.GroupID, Address: address}
			if _, tracked := next.Penalties[penaltyKey(endpoint)]; tracked && !slices.Contains(endpoints, endpoint) {
				endpoints = append(endpoints, endpoint)
			}
		}
	}
	for _, endpoint := range endpoints {
		id := endpoint.EdgeID
		key := penaltyKey(endpoint)
		penalty, tracked := last.Penalties[key]
		identity, found := o.Identities[id]
		matches := found && identity.GroupID == endpoint.GroupID && (identity.IPv4 == endpoint.Address || identity.IPv6 == endpoint.Address)
		failed := slices.Contains(o.ForwardingFailures, endpoint)
		event, observed := o.FailureEvents[id]
		witnessed := matches && identity.Front != nil && identity.Front.Backend.PodUID != "" && !identity.Front.ProcessStartedAt.IsZero() && !identity.Front.ProcessStartedAt.After(o.At)
		if witnessed && (observed || tracked) {
			success := o.ForwardSuccess[id]
			if !success.After(identity.Front.ProcessStartedAt) {
				success = time.Time{}
			}
			if !failed || event.Before(identity.Front.ProcessStartedAt) || event.After(o.At) {
				event = time.Time{}
			}
			if !tracked && event.IsZero() && !failed && observed {
				event = last.FailureSince[id]
				if event.IsZero() {
					event = last.ObservedAt
				}
			}
			penalty = penalty.Observe(event, success, o.At)
			if !penalty.Failure.IsZero() {
				next.Penalties[key] = penalty
				if !penalty.Suspended(o.At) && !(failed && event.IsZero()) {
					if observed && (failed || slices.Contains(last.ForwardingFailures, endpoint)) {
						next.ExplorationHolds = slices.DeleteFunc(next.ExplorationHolds, func(held edgequality.PassiveEndpoint) bool { return held == endpoint })
					}
					continue
				}
			}
		} else if tracked && !slices.Contains(last.ForwardingFailures, endpoint) && !failed {
			continue
		}
		since := last.FailureSince[id]
		if since.IsZero() {
			since = last.ObservedAt
		}
		if failed && !slices.Contains(last.ForwardingFailures, endpoint) {
			since = o.At
		}
		if !penalty.Failure.IsZero() {
			since = penalty.Failure
		}
		success := o.ForwardSuccess[id]
		if !tracked && !failed && !penalty.Suspended(o.At) && matches && !since.IsZero() && success.After(since) && !success.After(o.At) {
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

func penaltyKey(endpoint edgequality.PassiveEndpoint) string {
	return endpoint.GroupID + "/" + endpoint.EdgeID + "/" + endpoint.Address
}
