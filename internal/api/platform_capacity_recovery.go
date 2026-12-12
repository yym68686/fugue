package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"time"

	"fugue/internal/clientmeasurement"
	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/routeprobe"
)

type capacityRecoveryResult struct {
	codeDetail string
	codePlan   *model.EdgeCodeRecoveryPlan
	evidence   *platformproducer.CapacityRecoveryEvidence
	validUntil time.Time
	reason     string
}

type preparedCapacityRecovery struct {
	Plan       model.EdgeClientProbePlan             `json:"plan"`
	Code       platformproducer.CapacityCodeIdentity `json:"code"`
	Reference  string                                `json:"reference"`
	ValidUntil time.Time                             `json:"valid_until"`
}

func (s *Server) prepareCapacityRecovery(ctx context.Context, hold platformproducer.OfflineEdge, holds []platformproducer.OfflineEdge) (*preparedCapacityRecovery, capacityRecoveryResult) {
	fail := func(reason string) (*preparedCapacityRecovery, capacityRecoveryResult) {
		return nil, capacityRecoveryResult{reason: reason}
	}
	now := time.Now().UTC()
	node, _, err := s.store.GetEdgeNode(hold.EdgeID)
	if err != nil || node.EdgeGroupID != hold.EdgeGroupID || node.PublicIPv4 != hold.PublicIPv4 || !edgeNodeRouteServingCapable(node, now) || node.Draining {
		return fail("route_unavailable")
	}
	before, err := s.readOfflineCode(ctx, hold, node)
	if err != nil {
		return nil, capacityCodeFailureResult(err)
	}
	probe := s.offlineEdgeRecoveryProbe
	if probe == nil {
		probe = routeprobe.Probe
	}
	getProof := func(node model.EdgeNode) (routeprobe.Proof, error) {
		started := time.Now().UTC()
		proof, err := probe(ctx, hold.Recovery.Hostname, hold.Recovery.Path, node.PublicIPv4, "", time.Duration(hold.Recovery.ProbeTimeoutSeconds)*time.Second)
		checked := time.Now().UTC()
		if err != nil || proof.EdgeID != node.ID || proof.GroupID != node.EdgeGroupID || proof.State != "" || !platformproducer.ValidDigest(proof.Digest) || proof.Version == "" || proof.CheckedAt.Before(started) || proof.CheckedAt.After(checked) || !proof.ValidUntil.After(checked) {
			return routeprobe.Proof{}, errors.New("fresh route proof unavailable")
		}
		return proof, nil
	}
	proof, err := getProof(node)
	if err != nil {
		return fail("route_unavailable")
	}
	var reference model.EdgeNode
	var referenceProof routeprobe.Proof
	var heldCount, lookupFailures, ineligible, proofFailures int
	for _, id := range hold.Recovery.Capacity.ReferenceEdgeIDs {
		if ctx.Err() != nil {
			break
		}
		// A recovery subject cannot serve as another subject's control sample.
		if slices.ContainsFunc(holds, func(h platformproducer.OfflineEdge) bool { return h.EdgeID == id }) {
			heldCount++
			continue
		}
		candidate, _, err := s.store.GetEdgeNode(id)
		if err != nil {
			lookupFailures++
			continue
		}
		if candidate.ID == node.ID || candidate.PublicIPv4 == node.PublicIPv4 || !edgeNodeRouteServingCapable(candidate, time.Now().UTC()) || candidate.Draining {
			ineligible++
			continue
		}
		p, err := getProof(candidate)
		if err == nil {
			reference, referenceProof = candidate, p
			break
		}
		proofFailures++
	}
	if reference.ID == "" {
		slog.WarnContext(ctx, "capacity recovery reference selection failed", "edge", hold.EdgeID,
			"held", heldCount, "lookup_failures", lookupFailures, "ineligible", ineligible,
			"proof_failures", proofFailures, "context_error", ctx.Err())
		return fail("reference_unavailable")
	}
	seed := make([]byte, 32)
	if _, err := rand.Read(seed); err != nil {
		return fail("evidence_unavailable")
	}
	encodedSeed := hex.EncodeToString(seed)
	targets := []string{node.ID, reference.ID}
	slices.Sort(targets)
	plan := model.EdgeClientProbePlan{Schema: "fugue.client-probe-plan/v1", RoundID: model.NewID("capacity_recovery"), ObserverLabel: "platform-capacity-recovery"}
	now = time.Now().UTC()
	for i, n := range []model.EdgeNode{node, reference} {
		p := []routeprobe.Proof{proof, referenceProof}[i]
		permit, err := clientmeasurement.SignPermit(model.EdgeClientProbePermit{Schema: "fugue.client-probe-permit/v1", RoundID: plan.RoundID, AttemptID: model.NewID("capacity_attempt"), ObserverID: platformproducer.OfflineRecoveryDigest(hold), Hostname: hold.Recovery.Hostname, Path: hold.Recovery.Path, TrafficClass: hold.Recovery.Capacity.TrafficClass, EdgeID: n.ID, EdgeGroupID: n.EdgeGroupID, Address: n.PublicIPv4, RouteDigest: p.Digest, BundleVersion: p.Version, IssuedAt: now, ExpiresAt: now.Add(time.Minute), BodyBytes: clientmeasurement.BodyBytes, BodySeed: encodedSeed, BodySHA256: clientmeasurement.Digest(clientmeasurement.Payload(encodedSeed)), TargetEdgeIDs: targets}, s.clientProbeKeys())
		if err != nil || clientmeasurement.ValidatePermit(permit) != nil {
			return fail("evidence_unavailable")
		}
		plan.Permits = append(plan.Permits, permit)
	}
	validUntil := proof.ValidUntil
	if referenceProof.ValidUntil.Before(validUntil) {
		validUntil = referenceProof.ValidUntil
	}
	return &preparedCapacityRecovery{Plan: plan, Code: before, Reference: reference.ID, ValidUntil: validUntil}, capacityRecoveryResult{}
}

func (s *Server) probeCapacityRecovery(parent context.Context, hold platformproducer.OfflineEdge, holds []platformproducer.OfflineEdge) capacityRecoveryResult {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	round, failure := s.prepareCapacityRecovery(ctx, hold, holds)
	if round == nil {
		return failure
	}
	measure := s.offlineCapacityMeasure
	if measure == nil {
		measure = clientmeasurement.MeasureRound
	}
	measureCtx, stop := context.WithTimeout(ctx, time.Duration(hold.Recovery.Capacity.MaxElapsedMilliseconds)*time.Millisecond)
	report, err := measure(measureCtx, round.Plan)
	stop()
	if err != nil || !reflect.DeepEqual(report.Plan, round.Plan) {
		return capacityRecoveryResult{reason: "evidence_unavailable"}
	}
	return s.finishCapacityRecovery(ctx, hold, *round, report)
}

func (s *Server) finishCapacityRecovery(ctx context.Context, hold platformproducer.OfflineEdge, round preparedCapacityRecovery, report model.EdgeClientProbeReport) capacityRecoveryResult {
	fail := func(reason string) capacityRecoveryResult { return capacityRecoveryResult{reason: reason} }
	node, _, err := s.store.GetEdgeNode(hold.EdgeID)
	if err != nil || node.EdgeGroupID != hold.EdgeGroupID || node.PublicIPv4 != hold.PublicIPv4 || !edgeNodeRouteServingCapable(node, time.Now().UTC()) || node.Draining || !reflect.DeepEqual(round.Plan, report.Plan) {
		return fail("route_unavailable")
	}
	after, err := s.readOfflineCode(ctx, hold, node)
	if err != nil {
		return capacityCodeFailureResult(err)
	}
	if round.Code != after {
		return capacityCodeFailureResult(codeObservationError("code_identity_conflict", "observation_changed"))
	}
	checked := time.Now().UTC()
	evidence, reason := s.evaluateCapacityRound(hold, round.Reference, report, round.Code, checked)
	// Retain a bounded audit ring separately from the compact signed projection;
	// raw reports never enter every DNS consumer's retained configuration graph.
	// Failed measurements are diagnostic evidence too. Retaining one never
	// grants admission; only the independently validated successful result can.
	if err := s.retainCapacityRound(ctx, hold, report, round.Code, checked); err != nil {
		return fail("evidence_unavailable")
	}
	validUntil := round.ValidUntil
	if !validUntil.After(checked) {
		return fail("route_unavailable")
	}
	return capacityRecoveryResult{evidence: evidence, validUntil: validUntil, reason: reason}
}

func (s *Server) evaluateCapacityRound(hold platformproducer.OfflineEdge, reference string, report model.EdgeClientProbeReport, code platformproducer.CapacityCodeIdentity, at time.Time) (*platformproducer.CapacityRecoveryEvidence, string) {
	if hold.Recovery == nil || hold.Recovery.Capacity == nil || !code.Valid() || len(report.Plan.Permits) != 2 || report.Plan.Permits[0].Address == report.Plan.Permits[1].Address {
		return nil, "evidence_unavailable"
	}
	if _, err := clientmeasurement.ValidateReport(report); err != nil {
		return nil, "evidence_unavailable"
	}
	keys := s.clientProbeKeys()
	var held *platformproducer.CapacityRecoveryEvidence
	raw, _ := json.Marshal(report)
	subjectUnavailable, referenceUnavailable, belowPolicy := false, false, false
	for _, permit := range report.Plan.Permits {
		if permit.ObserverID != platformproducer.OfflineRecoveryDigest(hold) || permit.Hostname != hold.Recovery.Hostname || permit.Path != hold.Recovery.Path || permit.TrafficClass != hold.Recovery.Capacity.TrafficClass || (permit.EdgeID != hold.EdgeID && permit.EdgeID != reference) || clientmeasurement.VerifyPermit(permit, keys, at) != nil {
			return nil, "evidence_unavailable"
		}
		i := slices.IndexFunc(report.Outcomes, func(o model.EdgeClientProbeOutcome) bool { return o.AttemptID == permit.AttemptID })
		outcome := report.Outcomes[i]
		if outcome.StartedAt.Before(permit.IssuedAt.Add(-clientmeasurement.ClientClockSkew)) || outcome.CompletedAt.After(at.Add(clientmeasurement.ClientClockSkew)) || outcome.Attestation != nil && clientmeasurement.VerifyAttestation(*outcome.Attestation, permit, keys) != nil {
			return nil, "evidence_unavailable"
		}
		elapsed := outcome.CompletedAt.Sub(outcome.StartedAt).Seconds() * 1000
		if outcome.Failure != "" || outcome.HTTPStatus != 200 || outcome.Attestation == nil {
			slog.Warn("capacity recovery response failed", "edge", hold.EdgeID, "measured_edge", permit.EdgeID,
				"attempt", permit.AttemptID, "elapsed_ms", elapsed, "failure", outcome.Failure, "status", outcome.HTTPStatus,
				"attested", outcome.Attestation != nil, "bytes", outcome.BytesReceived)
			if permit.EdgeID == reference {
				referenceUnavailable = true
			} else {
				subjectUnavailable = true
			}
			continue
		}
		e := &platformproducer.CapacityRecoveryEvidence{CheckedAt: at, ReportDigest: clientmeasurement.Digest(raw), ReferenceEdgeID: reference, Bytes: outcome.BytesReceived, ElapsedMilliseconds: elapsed, BytesPerSecond: float64(outcome.BytesReceived) * 1000 / elapsed, Code: code, RouteDigest: permit.RouteDigest}
		if !e.Passes(*hold.Recovery.Capacity, hold.EdgeID) {
			if permit.EdgeID == reference {
				slog.Warn("capacity recovery reference below policy", "edge", hold.EdgeID,
					"reference", reference, "elapsed_ms", elapsed, "bytes", e.Bytes, "bytes_per_second", e.BytesPerSecond)
				referenceUnavailable = true
			} else {
				belowPolicy = true
			}
		}
		if permit.EdgeID == hold.EdgeID {
			backend := outcome.Attestation.ClientNetwork.Backend
			if permit.EdgeGroupID != hold.EdgeGroupID || permit.Address != hold.PublicIPv4 || backend.PodUID != code.FrontPodUID || backend.ServiceUID != code.ServiceUID || outcome.Attestation.ClientNetwork.Slot != code.Slot {
				return nil, "code_not_current"
			}
			held = e
		}
	}
	if referenceUnavailable {
		return nil, "reference_unavailable"
	}
	if subjectUnavailable || held == nil {
		return nil, "capacity_unavailable"
	}
	if belowPolicy {
		return nil, "capacity_below_policy"
	}
	return held, "capacity_verified"
}

type retainedCapacityRound struct {
	CheckedAt time.Time                             `json:"checked_at"`
	Code      platformproducer.CapacityCodeIdentity `json:"code"`
	Report    model.EdgeClientProbeReport           `json:"report"`
}

func (s *Server) retainCapacityRound(ctx context.Context, hold platformproducer.OfflineEdge, report model.EdgeClientProbeReport, code platformproducer.CapacityCodeIdentity, at time.Time) error {
	locked, err := s.store.UpdateObservationCheckpoint(ctx, platformproducer.OfflineRecoveryKey(hold)+"/capacity-rounds", func(raw []byte) ([]byte, error) {
		var rounds []retainedCapacityRound
		if len(raw) > 1<<20 || len(raw) > 0 && json.Unmarshal(raw, &rounds) != nil || len(rounds) > 8 {
			return nil, errors.New("capacity evidence history invalid")
		}
		if len(rounds) == 8 {
			rounds = rounds[1:]
		}
		rounds = append(rounds, retainedCapacityRound{CheckedAt: at, Code: code, Report: report})
		encoded, err := json.Marshal(rounds)
		if err != nil || len(encoded) > 1<<20 {
			return nil, errors.New("capacity evidence history exceeds bound")
		}
		return encoded, nil
	})
	if err == nil && !locked {
		return errors.New("capacity evidence history busy")
	}
	return err
}
