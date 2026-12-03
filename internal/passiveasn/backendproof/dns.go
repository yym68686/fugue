package backendproof

import (
	"time"

	"fugue/internal/dnsserver"
	"fugue/internal/model"
	"fugue/internal/passiveasn/checkpoint"
)

type DNSObservation struct {
	Proof                  checkpoint.DNSProof
	Answers, ECS, ASNHints int
}

// ObserveDNS interprets the decision journal of the verified backend. Proof
// and metrics do not establish a Pod identity or authorize serving changes.
func ObserveDNS(snapshot dnsserver.DNSDecisionSnapshot, podUID, scopeKey string, observedAt, evaluatedAt time.Time) DNSObservation {
	result := DNSObservation{Proof: checkpoint.DNSProof{Process: snapshot.ProcessID, PodUID: podUID, ScopeKey: scopeKey}}
	loaded := snapshot.Publication.Loaded
	if loaded != nil && loaded.ArtifactID != "" && loaded.Digest != "" && loaded.ReleaseSetID != "" &&
		loaded.ReleaseChannel == model.PlatformArtifactReleaseChannelFull && !snapshot.Publication.ServingLKG {
		result.Proof.Publication = *loaded
	}
	for _, receipt := range snapshot.Receipts {
		if receipt.ProcessID != snapshot.ProcessID || receipt.ObservedAt.Before(observedAt.Add(-10*time.Minute)) ||
			receipt.ObservedAt.After(evaluatedAt) {
			continue
		}
		ecs, hint, valid := dnsserver.DecisionECSCoverage(receipt)
		if valid {
			result.Answers++
		}
		if ecs {
			result.ECS++
		}
		if hint {
			result.ASNHints++
		}
		if valid && result.Proof.Publication.ArtifactID != "" && receipt.AnswerPublication != nil &&
			*receipt.AnswerPublication == result.Proof.Publication {
			result.Proof.WireVerified = true
			if ecs {
				for _, record := range receipt.Records {
					if record.PassiveASN != nil && record.PassiveASN.ASN != 0 && record.PassiveASN.ObservationDigest != "" {
						result.Proof.Verified = true
						break
					}
				}
			}
		}
	}
	return result
}
