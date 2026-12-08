package api

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"time"

	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"github.com/miekg/dns"
)

func compileBoundPhysicalQualitySelection(receipt edgequality.Receipt, now time.Time) (*model.DNSPhysicalSelection, error) {
	selection, _, err := compileBoundPhysicalQualitySelectionWithDeadline(receipt, now)
	return selection, err
}

func compileBoundPhysicalQualitySelectionWithDeadline(receipt edgequality.Receipt, now time.Time) (*model.DNSPhysicalSelection, time.Time, error) {
	if !edgequality.IsNetworkPolicy(receipt.Snapshot.Policy.Version) {
		return nil, time.Time{}, errors.New("physical publication requires the supported network policy")
	}
	var answer dnsserver.DNSDecisionReceipt
	if len(receipt.Snapshot.ActualDNSReceipt) == 0 || json.Unmarshal(receipt.Snapshot.ActualDNSReceipt, &answer) != nil {
		return nil, time.Time{}, errors.New("physical publication lacks a captured actual DNS answer")
	}
	if answer.QType != dns.TypeA {
		return nil, time.Time{}, errors.New("physical publication requires actual IPv4 DNS evidence")
	}
	evidence, err := dnsserver.QualityEvidenceFromCapturedDNSDecision(answer, receipt.Snapshot.CapturedAt, now, time.Duration(receipt.Snapshot.Policy.EvidenceMaxAgeSeconds)*time.Second)
	if err != nil {
		return nil, time.Time{}, err
	}
	if err := validateBoundPhysicalQualitySnapshot(receipt.Snapshot, evidence); err != nil {
		return nil, time.Time{}, err
	}
	binding := edgequality.DNSBinding{ReceiptID: evidence.ReceiptID, Hostname: evidence.Hostname, Scope: evidence.Scope,
		CurrentEdgeID: evidence.EdgeID, ObservedAt: evidence.ObservedAt, ReplayMatched: true, WriteSucceeded: true,
		LoadedDigest: evidence.Publication.Digest, PolicyDigest: evidence.Publication.PolicyDigest}
	selection, err := edgequality.CompileSelection(receipt, binding, now)
	if err != nil {
		return nil, time.Time{}, err
	}
	deadline := selection.CapturedAt.Add(time.Duration(receipt.Snapshot.Policy.EvidenceMaxAgeSeconds) * time.Second)
	if until := evidence.ObservedAt.Add(time.Duration(receipt.Snapshot.Policy.EvidenceMaxAgeSeconds) * time.Second); until.Before(deadline) {
		deadline = until
	}
	// Match CompileSelection's time-dependent branches exactly. Measured
	// candidates are evaluated at capture time; only a learning primary or an
	// unmeasured fallback rechecks proof age at publication time. A historical
	// route lease's ValidUntil is not the lifetime of this quality observation;
	// serving separately requires fresh route/TLS evidence.
	ordered := map[string]bool{}
	for _, edgeID := range selection.OrderedEdgeIDs {
		ordered[edgeID] = true
	}
	dependent := map[string]bool{}
	for _, candidate := range receipt.Result.Candidates {
		if ordered[candidate.EdgeID] && !candidate.Ready && len(candidate.HardGates) == 0 {
			dependent[candidate.EdgeID] = true
		}
	}
	for _, candidate := range receipt.Snapshot.Candidates {
		if !dependent[candidate.EdgeID] || candidate.ProofObservedAt == nil {
			continue
		}
		if until := candidate.ProofObservedAt.Add(time.Duration(receipt.Snapshot.Policy.EvidenceMaxAgeSeconds) * time.Second); until.Before(deadline) {
			deadline = until
		}
	}
	return selection, deadline, nil
}

func validateBoundPhysicalQualitySnapshot(snapshot edgequality.Snapshot, evidence dnsserver.QualityAnswerEvidence) error {
	if model.IsContinuityPhysicalNetworkPolicy(snapshot.Policy.Version) && !reflect.DeepEqual(snapshot.PreviousSelection, evidence.PreviousSelection) {
		return errors.New("previous quality order differs from actual DNS receipt")
	}
	if evidence.Hostname != edgequality.DNSHostname(snapshot) || evidence.Scope != snapshot.Scope || evidence.EdgeID != snapshot.CurrentEdgeID ||
		!sameQualityTime(snapshot.LastSwitchAt, evidence.PrimarySince) {
		return errors.New("physical publication context or cooldown differs from actual DNS answer")
	}
	if len(snapshot.ServiceReceipts) > 0 {
		if _, err := edgequality.Evaluate(snapshot); err != nil {
			return err
		}
		for _, receipt := range snapshot.ServiceReceipts {
			if len(receipt.Snapshot.ServiceReceipts) > 0 {
				return errors.New("nested shared-service receipt is unsupported")
			}
			if err := validateBoundPhysicalQualitySnapshot(receipt.Snapshot, evidence); err != nil {
				return err
			}
		}
		return nil
	}
	derived := snapshot
	derived.Observations = nil
	derived.Candidates = append([]edgequality.Candidate(nil), snapshot.Candidates...)
	for index := range derived.Candidates {
		candidate := &derived.Candidates[index]
		candidate.HardGates = append([]string(nil), candidate.HardGates...)
		candidate.RouteGeneration, candidate.RouteProofVerified, candidate.ProofObservedAt = "", false, nil
	}
	bindPhysicalQualityEvidence(&derived, evidence)
	probes, err := edgequality.ClientProbeObservations(derived)
	if err != nil {
		return err
	}
	derived.Observations = append(derived.Observations, probes...)
	for index, candidate := range snapshot.Candidates {
		bound := derived.Candidates[index]
		if candidate.RouteGeneration != bound.RouteGeneration || candidate.RouteProofVerified != bound.RouteProofVerified || !sameQualityTime(candidate.ProofObservedAt, bound.ProofObservedAt) {
			return errors.New("physical publication candidate differs from captured route proof")
		}
		if model.IsContinuityPhysicalNetworkPolicy(snapshot.Policy.Version) && !slices.Equal(candidate.HardGates, bound.HardGates) {
			return errors.New("physical publication candidate gates differ from current route evidence")
		}
	}
	observations := make(map[string]int, len(derived.Observations))
	for i := range derived.Observations {
		observations[derived.Observations[i].ID] = i
	}
	seen := make([]bool, len(derived.Observations))
	seenCount := 0
	for i := range snapshot.Observations {
		observation := &snapshot.Observations[i]
		if observation.ClientSource != "public_tcp_info" && observation.ClientSource != "authenticated_client_probe" && observation.ServiceSource != "service_endpoint_tcp" && observation.CapacitySource != "kubelet_node_allocatable_v1" {
			continue
		}
		idx, found := observations[observation.ID]
		if !found || seen[idx] || !equalQualityObservation(*observation, derived.Observations[idx]) {
			return errors.New("physical publication measurement differs from captured network evidence")
		}
		seen[idx] = true
		seenCount++
	}
	if seenCount != len(observations) {
		return errors.New("physical publication omits captured network measurements")
	}
	return nil
}

func sameQualityTime(left, right *time.Time) bool {
	return left == nil && right == nil || left != nil && right != nil && left.Equal(*right)
}

func equalFloat64PtrExact(a, b *float64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalFloat64MapExact(a, b map[string]float64) bool {
	if (a == nil) != (b == nil) || len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || av != bv {
			return false
		}
	}
	return true
}

func equalQualityObservation(a, b edgequality.Observation) bool {
	return a.ID == b.ID &&
		a.EdgeID == b.EdgeID &&
		a.Hostname == b.Hostname &&
		a.TrafficClass == b.TrafficClass &&
		a.Scope == b.Scope &&
		a.RouteGeneration == b.RouteGeneration &&
		equalTimeExact(a.ObservedAt, b.ObservedAt) &&
		a.ClientSource == b.ClientSource &&
		a.ServiceSource == b.ServiceSource &&
		a.ClientProbeRoundID == b.ClientProbeRoundID &&
		a.NodeCapacityID == b.NodeCapacityID &&
		a.ClientCohort == b.ClientCohort &&
		a.CapacitySource == b.CapacitySource &&
		a.RouteWitnessID == b.RouteWitnessID &&
		equalFloat64PtrExact(a.ClientNetworkMS, b.ClientNetworkMS) &&
		equalFloat64PtrExact(a.ServiceNetworkMS, b.ServiceNetworkMS) &&
		equalFloat64PtrExact(a.UploadBPS, b.UploadBPS) &&
		equalFloat64PtrExact(a.DownloadBPS, b.DownloadBPS) &&
		equalFloat64PtrExact(a.ClientFailureRate, b.ClientFailureRate) &&
		equalFloat64PtrExact(a.ServiceFailureRate, b.ServiceFailureRate) &&
		equalFloat64PtrExact(a.CapacityUtilization, b.CapacityUtilization) &&
		equalFloat64PtrExact(a.ClientRetransmissionRate, b.ClientRetransmissionRate) &&
		equalFloat64MapExact(a.Diagnostics, b.Diagnostics)
}
