package evidence

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"net/netip"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/model"
)

// ClassificationWitness is optional diagnostic evidence in the committed
// checkpoint. It is not a serving decision, writer grant or rollout receipt.
type ClassificationWitness struct {
	Version    int       `json:"version"`
	ObservedAt time.Time `json:"observed_at"`
	Mapping    string    `json:"mapping"`
	Policy     string    `json:"policy"`
	RISDigest  string    `json:"ris_digest,omitempty"`
	Input      string    `json:"input"`
	Output     string    `json:"output"`
	Meaningful bool      `json:"meaningful"`
}

func (w ClassificationWitness) Valid() bool {
	return w.Version == 1 && !w.ObservedAt.IsZero() && digest(w.Input) && digest(w.Output) && digest(w.Policy) &&
		(w.Mapping == RISMapping && digest(w.RISDigest) || w.Mapping == w.Policy && w.RISDigest == "")
}

func digest(s string) bool {
	if len(s) != 71 || s[:7] != "sha256:" {
		return false
	}
	for _, c := range s[7:] {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

type ClosedClassification struct {
	Current, Prior                 []edgequality.PassiveASNComparison
	CurrentCoverage, PriorCoverage edgequality.PassiveASNCoverage
	Witness                        *ClassificationWitness
}

// ClassifyClosedWindows computes the pre-checkpoint observations. Giving
// an observation over budget no witness must not stop the incumbent writer.
func ClassifyClosedWindows(windows ClosedWindows, identities map[string]edgequality.PassiveEdgeIdentity, attribution Attribution, risDigest string, observedAt time.Time) ClosedClassification {
	var result ClosedClassification
	var input string
	var ok bool
	if attribution.Rules > 0 || attribution.Mapping == RISMapping {
		input, ok = classificationInput(windows, identities)
	}
	lookup := attribution.Lookup
	var origins map[netip.Prefix]uint32
	if ok {
		origins = make(map[netip.Prefix]uint32)
		lookup = func(prefix netip.Prefix) uint32 {
			asn := attribution.Lookup(prefix)
			origins[prefix] = asn
			return asn
		}
	}
	result.Current, result.CurrentCoverage = edgequality.ComparePassiveASN(windows.Current, identities, lookup, observedAt)
	result.Prior, result.PriorCoverage = edgequality.ComparePassiveASN(windows.Prior, identities, lookup, windows.PriorEnd)
	if !ok {
		return result
	}
	if attribution.Mapping != RISMapping {
		risDigest = ""
	}
	output := newClassificationHash()
	enc := json.NewEncoder(output)
	if enc.Encode(origins) != nil || enc.Encode(result.Current) != nil || enc.Encode(result.Prior) != nil ||
		enc.Encode(result.CurrentCoverage) != nil || enc.Encode(result.PriorCoverage) != nil {
		return result
	}
	w := ClassificationWitness{Version: 1, ObservedAt: observedAt.UTC(), Mapping: attribution.Mapping, Policy: attribution.PolicyDigest,
		RISDigest: risDigest, Input: input, Output: output.digest(), Meaningful: len(result.Current)+len(result.Prior) > 0}
	if w.Valid() {
		result.Witness = &w
	}
	return result
}

func classificationInput(windows ClosedWindows, identities map[string]edgequality.PassiveEdgeIdentity) (string, bool) {
	if windows.CappedEdges != 0 {
		return "", false
	}
	h := newClassificationHash()
	enc := json.NewEncoder(h)
	// Keep the exact admission identity, but not resource versions which the
	// classifier intentionally ignores for an unchanged serving process.
	bound := make(map[string]edgequality.PassiveEdgeIdentity, len(identities))
	for edge, identity := range identities {
		if identity.Front != nil {
			front := *identity.Front
			front.ProcessStartedAt = front.ProcessStartedAt.UTC()
			front.Backend.PodVersion, front.Backend.EndpointsDigest = "", ""
			identity.Front = &front
		}
		bound[edge] = identity
	}
	if enc.Encode(bound) != nil || enc.Encode(windows.CurrentEnd.UTC()) != nil || enc.Encode(windows.PriorEnd.UTC()) != nil {
		return "", false
	}
	// Preserve SQL order: it breaks ties between identical-time snapshots.
	for _, rows := range [][]model.EdgeNetworkSample{windows.Current, windows.Prior} {
		if enc.Encode(len(rows)) != nil {
			return "", false
		}
		for i := range rows {
			if enc.Encode(&rows[i]) != nil {
				return "", false
			}
		}
	}
	return h.digest(), true
}

type classificationHash struct {
	hash.Hash
	remaining int
}

func newClassificationHash() *classificationHash {
	return &classificationHash{Hash: sha256.New(), remaining: 16 << 20}
}

func (h *classificationHash) Write(b []byte) (int, error) {
	if len(b) > h.remaining {
		return 0, errors.New("Passive ASN classification digest budget exceeded")
	}
	h.remaining -= len(b)
	return h.Hash.Write(b)
}

func (h *classificationHash) digest() string {
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}
