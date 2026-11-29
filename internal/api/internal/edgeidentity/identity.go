// Package edgeidentity owns the edge authorization decision and its metrics.
package edgeidentity

import (
	"crypto/subtle"
	"errors"
	"io"
	"strings"
	"sync"

	"fugue/internal/observability"
)

type Scope struct {
	edgeID, groupID string
	scoped          bool
}

func (s Scope) EdgeID() string { return s.edgeID }

func (s Scope) GroupID() string { return s.groupID }

func (s Scope) IsScoped() bool { return s.scoped }

func (s Scope) Constrain(edgeID, groupID *string) error {
	if !s.scoped {
		return nil
	}
	if strings.TrimSpace(*edgeID) == "" {
		*edgeID = s.edgeID
	}
	if strings.TrimSpace(*groupID) == "" {
		*groupID = s.groupID
	}
	if !strings.EqualFold(strings.TrimSpace(*groupID), s.groupID) {
		return errors.New("edge token cannot access another edge_group_id")
	}
	return nil
}

const (
	authScoped = iota
	authLegacy
	authDenied
)

type LookupOutcome uint8

const (
	LookupMatched LookupOutcome = iota
	LookupMissing
	LookupError
)

type Observations struct {
	mu              sync.Mutex
	authentications [3]uint64
	nodeLookups     [3]uint64
}

// Authenticate resolves a token through a read-only lookup. The optional
// legacy credential is used only by API test fixtures.
func (o *Observations) Authenticate(token, legacyToken string, lookup func(string) (edgeID, groupID string, found bool, err error)) (Scope, bool, error) {
	token = strings.TrimSpace(token)
	if token != "" {
		if lookup != nil {
			edgeID, groupID, found, err := lookup(token)
			if err != nil {
				return Scope{}, false, err
			}
			if found {
				o.recordAuthentication(authScoped)
				return Scope{edgeID: edgeID, groupID: groupID, scoped: true}, true, nil
			}
		}
		if legacy := strings.TrimSpace(legacyToken); legacy != "" && subtle.ConstantTimeCompare([]byte(token), []byte(legacy)) == 1 {
			o.recordAuthentication(authLegacy)
			return Scope{}, true, nil
		}
	}
	o.recordAuthentication(authDenied)
	return Scope{}, false, nil
}

func (o *Observations) recordAuthentication(outcome int) {
	o.mu.Lock()
	o.authentications[outcome]++
	o.mu.Unlock()
}

func (o *Observations) RecordNodeLookup(outcome LookupOutcome) {
	if outcome > LookupError {
		return
	}
	o.mu.Lock()
	o.nodeLookups[outcome]++
	o.mu.Unlock()
}

func (o *Observations) WritePrometheus(w io.Writer) {
	o.mu.Lock()
	authentications, nodeLookups := o.authentications, o.nodeLookups
	o.mu.Unlock()
	observability.WriteMetricHeader(w, "fugue_edge_authentications_total", "Edge authentication attempts by outcome method.", "counter")
	for i, label := range [...]string{"scoped", "legacy", "denied"} {
		observability.WriteMetricSample(w, "fugue_edge_authentications_total", map[string]string{"method": label}, float64(authentications[i]))
	}
	observability.WriteMetricHeader(w, "fugue_node_updater_edge_identity_lookup_total", "Node updater edge credential lookups by exact edge identity result.", "counter")
	for i, label := range [...]string{"matched", "missing", "error"} {
		observability.WriteMetricSample(w, "fugue_node_updater_edge_identity_lookup_total", map[string]string{"outcome": label}, float64(nodeLookups[i]))
	}
}
