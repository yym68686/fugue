package api

import (
	"context"
	"encoding/json"
	"errors"
	"fugue/internal/clientmeasurement"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/offlinerecovery/edgecode"
	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func capacityRecoveryFixture(t *testing.T) (*Server, platformproducer.Policy, platformproducer.OfflineEdge, platformproducer.ProjectionPolicyInput) {
	t.Helper()
	return capacityRecoveryFixtureVersion(t, platformproducer.CapacityRecoveryVersion)
}

func capacityRecoveryFixtureVersion(t *testing.T, version string) (*Server, platformproducer.Policy, platformproducer.OfflineEdge, platformproducer.ProjectionPolicyInput) {
	t.Helper()
	s, p, h, input := offlineRecoveryFixture(t)
	h.Recovery.Capacity = &platformproducer.CapacityRecoveryPolicy{Version: platformproducer.CapacityRecoveryVersion, TrafficClass: "streaming", ReferenceEdgeIDs: []string{"edge-b"}, MinimumBytesPerSecond: 262144, MaxElapsedMilliseconds: 5000, MinimumStableSeconds: 600}
	if version == platformproducer.CapacitySingleVersion {
		h.Recovery.Capacity.Version = version
		h.Recovery.Capacity.MinimumStableSeconds = 0
		h.Recovery.SuccessThreshold, h.Recovery.FailureThreshold = 1, 1
	}
	input.OfflineEdges = []platformproducer.OfflineEdge{h}
	input.Generation += "-capacity"
	raw, _ := json.Marshal(input)
	var content map[string]any
	json.Unmarshal(raw, &content)
	source := testkit.Must(s.store.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: "global"}, Generation: input.Generation, Content: content}))(t)
	source = testkit.Must(s.store.ValidatePlatformArtifact(source.ID, []model.PlatformArtifactValidationResult{{Name: "fixture", Pass: true}}))(t)
	p.DNSPolicyArtifactID, p.DNSPolicyDigest = source.ID, source.ContentHash
	testkit.NoErr(t, testkit.Err2(s.store.UpdateEdgeHeartbeat(model.EdgeNode{ID: "edge-b", EdgeGroupID: "edge-group-a", PublicIPv4: "9.9.9.9", Healthy: true, Status: model.EdgeHealthHealthy})))
	s.offlineCapacityCode = func(context.Context, model.EdgeNode) (platformproducer.CapacityCodeIdentity, error) {
		return testCapacityCode(), nil
	}
	s.offlineEdgeRecoveryProbe = func(ctx context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error) {
		id := "edge-a"
		if address == "9.9.9.9" {
			id = "edge-b"
		}
		at := time.Now().UTC()
		return routeprobe.Proof{EdgeID: id, GroupID: "edge-group-a", Digest: "sha256:" + strings.Repeat("a", 64), Version: "bundle-a", CheckedAt: at, ValidUntil: at.Add(time.Hour)}, nil
	}
	return s, p, h, input
}

func capacityReport(t *testing.T, s *Server, plan model.EdgeClientProbePlan, started, completed time.Time) model.EdgeClientProbeReport {
	t.Helper()
	report := model.EdgeClientProbeReport{Schema: "fugue.client-probe-report/v1", Plan: plan}
	for _, permit := range plan.Permits {
		rtt := 30.0
		sample := model.EdgeClientNetworkSample{ConnectionID: "connection-" + permit.AttemptID, Slot: "a", Scope: "tcp_peer:203.0.113.0/24", StartedAt: started, ObservedAt: started, TCPInfoAvailable: true, RTTMS: &rtt, Backend: &model.EdgeClientNetworkBackend{Namespace: "system", PodName: "front", PodUID: "pod-a", PodVersion: "10", ServiceName: "public", ServiceUID: "service-a", ServiceVersion: "20", EndpointsDigest: "sha256:" + strings.Repeat("b", 64)}}
		attestation := testkit.Must(clientmeasurement.SignAttestation(model.EdgeClientProbeAttestation{Schema: "fugue.client-probe-attestation/v1", AttemptID: permit.AttemptID, EdgeID: permit.EdgeID, EdgeGroupID: permit.EdgeGroupID, RouteDigest: permit.RouteDigest, BundleVersion: permit.BundleVersion, ObservedAt: sample.ObservedAt, ClientNetwork: sample}, s.clientProbeKeys()))(t)
		report.Outcomes = append(report.Outcomes, model.EdgeClientProbeOutcome{AttemptID: permit.AttemptID, StartedAt: started, CompletedAt: completed, BytesReceived: clientmeasurement.BodyBytes, BodySHA256: permit.BodySHA256, BodySeconds: completed.Sub(started).Seconds() / 2, HTTPStatus: 200, Attestation: &attestation})
	}
	return report
}

func TestSingleRecoveryInternalWorkerRestoresDNSWithoutCI(t *testing.T) {
	t.Setenv("FUGUE_EDGE_CAPACITY_OBSERVER", "internal")
	server, policy, hold, input := capacityRecoveryFixtureVersion(t, platformproducer.CapacitySingleVersion)
	ctx := t.Context()
	nodes := []model.EdgeNode{{ID: hold.EdgeID, EdgeGroupID: hold.EdgeGroupID, PublicIPv4: hold.PublicIPv4}, {ID: "edge-b", EdgeGroupID: hold.EdgeGroupID, PublicIPv4: "9.9.9.9"}}
	checkMembership := func(at time.Time, expected int) {
		t.Helper()
		projection := platformIntentProjectionResponse{Policy: platformconfig.PolicySnapshot{Generation: "old", Scope: "global"}}
		mustNoErr(t, server.projectDNSReadinessWithRecovery(ctx, &projection, nodes, at, &input))
		testkit.Require(t, len(projection.RuntimeSnapshot.DNSEdgeEndpoints) == expected, "unexpected DNS candidate count", projection.RuntimeSnapshot.DNSEdgeEndpoints)
	}
	checkMembership(time.Now().UTC(), 1)
	server.offlineCapacityMeasure = func(ctx context.Context, plan model.EdgeClientProbePlan) (model.EdgeClientProbeReport, error) {
		started := time.Now().UTC()
		time.Sleep(time.Millisecond)
		return capacityReport(t, server, plan, started, time.Now().UTC()), nil
	}
	mustNoErr(t, server.reconcileOfflineEdgeRecovery(ctx, policy))
	checkMembership(time.Now().UTC(), 2)
	checkMembership(time.Now().UTC().Add(24*time.Hour), 2)
}

func TestCapacityRecoveryColdStartWithoutExternalReport(t *testing.T) {
	t.Setenv("FUGUE_EDGE_CAPACITY_OBSERVER", "")
	server, policy, hold, _ := capacityRecoveryFixture(t)
	ctx := t.Context()
	before, err := server.readOfflineRecovery(ctx, hold)
	mustNoErr(t, err)
	testkit.Require(t, before.LastAttempt.IsZero() && !before.Ready(hold, time.Now().UTC()), "expected a suspended member without evidence")
	measurements := 0
	server.offlineCapacityMeasure = func(ctx context.Context, plan model.EdgeClientProbePlan) (model.EdgeClientProbeReport, error) {
		measurements++
		started := time.Now().UTC()
		time.Sleep(time.Millisecond)
		return capacityReport(t, server, plan, started, time.Now().UTC()), nil
	}
	mustNoErr(t, server.reconcileOfflineEdgeRecovery(ctx, policy))
	mustNoErr(t, server.reconcileOfflineEdgeRecovery(ctx, policy))
	after, err := server.readOfflineRecovery(ctx, hold)
	mustNoErr(t, err)
	testkit.Require(t, measurements == 1 && after.Successes == 1 && after.LastResult == "capacity_verified" && after.Capacity != nil, "missing or duplicate first measurement", after)
	testkit.Require(t, !after.Ready(hold, time.Now().UTC()), "first measurement bypassed stability threshold")
}

func TestCapacityRecoveryRoundRequiresBothSignaturesFullElapsedAndPhysicalIdentity(t *testing.T) {
	s, _, h, _ := capacityRecoveryFixture(t)
	raw := clientReportFixture(t, s)
	for i := range raw.Plan.Permits {
		p := raw.Plan.Permits[i]
		p.ObserverID = platformproducer.OfflineRecoveryDigest(h)
		p.Hostname = h.Recovery.Hostname
		p.Path = h.Recovery.Path
		p.EdgeGroupID = h.EdgeGroupID
		p.Address = h.PublicIPv4
		if p.EdgeID == "edge-b" {
			p.Address = "9.9.9.9"
		}
		raw.Plan.Permits[i], _ = clientmeasurement.SignPermit(p, s.clientProbeKeys())
	}
	for _, scenario := range []string{"valid", "bounded_clock_skew", "forged_permit", "forged_attestation", "revoked_key", "foreign_observer", "wrong_class", "held_slow_headers", "reference_slow_headers", "partial_body", "foreign_front", "foreign_service", "wrong_socket_slot", "future", "duplicate_edge", "missing_reference", "reference_failed", "subject_failed", "subject_rejected", "subject_slow_reference_rejected"} {
		t.Run(scenario, func(t *testing.T) {
			issued := raw.Plan.Permits[0].IssuedAt
			plan := raw.Plan
			plan.Permits = append([]model.EdgeClientProbePermit(nil), raw.Plan.Permits...)
			report := capacityReport(t, s, plan, issued.Add(time.Second), issued.Add(3*time.Second))
			code := testCapacityCode()
			revoked := s.bundleRevokedKeyIDs
			defer func() { s.bundleRevokedKeyIDs = revoked }()
			switch scenario {
			case "bounded_clock_skew":
				for i := range report.Outcomes {
					report.Outcomes[i].StartedAt = report.Outcomes[i].StartedAt.Add(-1500 * time.Millisecond)
					report.Outcomes[i].CompletedAt = report.Outcomes[i].CompletedAt.Add(-1500 * time.Millisecond)
				}
			case "forged_permit":
				report.Plan.Permits[0].Signature = "forged"
			case "forged_attestation":
				report.Outcomes[1].Attestation.Signature = "forged"
			case "revoked_key":
				s.bundleRevokedKeyIDs = []string{report.Plan.Permits[0].KeyID}
			case "foreign_observer":
				report.Plan.Permits[0].ObserverID = "unrelated"
			case "wrong_class":
				report.Plan.Permits[0].TrafficClass = "dynamic_api"
			case "held_slow_headers":
				report.Outcomes[0].CompletedAt = issued.Add(8 * time.Second)
				report.Outcomes[0].BodySeconds = 0.001
			case "reference_slow_headers":
				report.Outcomes[1].CompletedAt = issued.Add(8 * time.Second)
				report.Outcomes[1].BodySeconds = 0.001
			case "partial_body":
				report.Outcomes[0].BytesReceived--
			case "foreign_front":
				code.FrontPodUID = "another-front"
			case "foreign_service":
				code.ServiceUID = "another-service"
			case "wrong_socket_slot":
				code.Slot = "b"
			case "future":
				report.Outcomes[0].CompletedAt = time.Now().Add(clientmeasurement.ClientClockSkew + time.Second)
			case "duplicate_edge":
				report.Plan.Permits[1] = report.Plan.Permits[0]
			case "missing_reference":
				report.Outcomes = report.Outcomes[:1]
			case "reference_failed":
				report.Outcomes[1].Failure = "body"
			case "subject_failed":
				report.Outcomes[0].Failure = "body"
				report.Outcomes[0].BytesReceived--
			case "subject_rejected":
				report.Outcomes[0].Failure = "response"
				report.Outcomes[0].HTTPStatus = 503
				report.Outcomes[0].Attestation = nil
				report.Outcomes[0].BytesReceived = 0
			case "subject_slow_reference_rejected":
				report.Outcomes[0].CompletedAt = issued.Add(8 * time.Second)
				report.Outcomes[1].Failure = "response"
				report.Outcomes[1].HTTPStatus = 503
				report.Outcomes[1].Attestation = nil
				report.Outcomes[1].BytesReceived = 0
			}
			e, reason := s.evaluateCapacityRound(h, "edge-b", report, code, time.Now().UTC())
			switch scenario {
			case "forged_permit", "forged_attestation", "revoked_key", "foreign_observer", "wrong_class", "future", "duplicate_edge", "missing_reference":
				testkit.Require(t, reason == "evidence_unavailable", "untrusted observation attributed to node", reason)
			}
			testkit.Require(t, (e != nil && reason == "capacity_verified") == (scenario == "valid" || scenario == "bounded_clock_skew"), scenario, e, reason)
			testkit.Require(t, !(e != nil && e.ElapsedMilliseconds != 2000), "used body-only time for capacity", e)
			want := map[string]string{"valid": "capacity_verified", "held_slow_headers": "capacity_below_policy", "reference_slow_headers": "reference_unavailable", "reference_failed": "reference_unavailable", "subject_failed": "capacity_unavailable", "subject_rejected": "capacity_unavailable", "subject_slow_reference_rejected": "reference_unavailable"}[scenario]
			testkit.Requiref(t, !(want != "" && reason != want), "capacity classification: got %s, want %s", reason, want)
		})
	}
}

func TestCapacityRecoveryPersistsSignedRoundBeforeAdmittingAndRejectsCodeChange(t *testing.T) {
	for _, scenario := range []string{"valid", "code_changed", "reference_failed", "subject_rejected", "report_replaced", "evidence_corrupt", "deadline", "code_missing"} {
		t.Run(scenario, func(t *testing.T) {
			s, p, h, _ := capacityRecoveryFixture(t)
			code := testCapacityCode()
			now := time.Now().UTC()
			previous := platformproducer.OfflineRecoveryObservation{EdgeID: h.EdgeID, DeclarationDigest: platformproducer.OfflineRecoveryDigest(h), LastAttempt: now.Add(-6 * time.Minute), LastSuccess: now.Add(-6 * time.Minute), FirstSuccess: now.Add(-12 * time.Minute), ProofValidUntil: now.Add(time.Hour), Successes: 2, Capacity: &platformproducer.CapacityRecoveryEvidence{CheckedAt: now.Add(-6 * time.Minute), ReportDigest: "sha256:" + strings.Repeat("b", 64), ReferenceEdgeID: "edge-b", Bytes: 1 << 20, ElapsedMilliseconds: 2000, BytesPerSecond: 524288, Code: code, RouteDigest: "sha256:" + strings.Repeat("a", 64)}}
			testkit.NoErr(t, testkit.Err(s.store.UpdateObservationCheckpoint(context.Background(), platformproducer.OfflineRecoveryKey(h), func([]byte) ([]byte, error) { return json.Marshal(previous) })))
			calls, measureCalls := 0, 0
			s.offlineCapacityCode = func(context.Context, model.EdgeNode) (platformproducer.CapacityCodeIdentity, error) {
				calls++
				if scenario == "code_missing" {
					return code, errors.New("no current authority")
				}
				if scenario == "code_changed" && calls == 2 {
					code.WorkerPodUID = "replacement"
				}
				return code, nil
			}
			if scenario == "evidence_corrupt" {
				s.store.UpdateObservationCheckpoint(context.Background(), platformproducer.OfflineRecoveryKey(h)+"/capacity-rounds", func([]byte) ([]byte, error) { return []byte("invalid"), nil })
			}
			s.offlineCapacityMeasure = func(ctx context.Context, plan model.EdgeClientProbePlan) (model.EdgeClientProbeReport, error) {
				measureCalls++
				deadline, ok := ctx.Deadline()
				testkit.Check(t, !(!ok || time.Until(deadline) > 5*time.Second), "missing bounded transfer deadline")
				if scenario == "deadline" {
					return model.EdgeClientProbeReport{}, context.DeadlineExceeded
				}
				started := time.Now().UTC()
				time.Sleep(time.Millisecond)
				report := capacityReport(t, s, plan, started, time.Now().UTC())
				if scenario == "reference_failed" {
					report.Outcomes[1].Failure = "body"
				}
				if scenario == "subject_rejected" {
					report.Outcomes[0].Failure = "response"
					report.Outcomes[0].HTTPStatus = 503
					report.Outcomes[0].Attestation = nil
					report.Outcomes[0].BytesReceived = 0
				}
				if scenario == "report_replaced" {
					report.Plan.RoundID = "another-round"
				}
				return report, nil
			}
			mustNoErr(t, s.reconcileOfflineEdgeRecovery(context.Background(), p))
			observed, err := s.readOfflineRecovery(context.Background(), h)
			mustNoErr(t, err)
			testkit.Require(t, observed.Ready(h, time.Now().UTC()) == (scenario == "valid"), "incorrect readmission", scenario, observed)
			if scenario == "deadline" || scenario == "report_replaced" {
				testkit.Require(t, observed.LastResult == "evidence_unavailable", "measurement failure attributed to edge", observed)
			}
			testkit.Require(t, !(scenario == "code_missing" && measureCalls != 0), "spent network budget without current code")
			if scenario == "valid" {
				raw, err := s.store.ReadObservationCheckpoint(context.Background(), platformproducer.OfflineRecoveryKey(h)+"/capacity-rounds")
				var rounds []retainedCapacityRound
				testkit.Require(t, !(err != nil || json.Unmarshal(raw, &rounds) != nil || len(rounds) != 1), "missing durable evidence", err)
				encoded, _ := json.Marshal(rounds[0].Report)
				testkit.Require(t, clientmeasurement.Digest(encoded) == observed.Capacity.ReportDigest, "observation not bound to retained signed round")
			} else if observed.Admitted || observed.Successes != 0 {
				t.Fatal("failure retained old progress", observed)
			}
			if scenario == "subject_rejected" || scenario == "reference_failed" {
				want := "capacity_unavailable"
				index := 0
				if scenario == "reference_failed" {
					want, index = "reference_unavailable", 1
				}
				testkit.Require(t, !(observed.LastResult != want || observed.Capacity != nil), "inconclusive round claimed a capacity measurement", observed)
				raw, err := s.store.ReadObservationCheckpoint(context.Background(), platformproducer.OfflineRecoveryKey(h)+"/capacity-rounds")
				var rounds []retainedCapacityRound
				testkit.Require(t, !(err != nil || json.Unmarshal(raw, &rounds) != nil || len(rounds) != 1 || rounds[0].Report.Outcomes[index].Failure == ""), "failed measurement was not retained for diagnosis", err)
			}
			// A second replica/restart cannot immediately reuse the round.
			before := measureCalls
			if err := s.reconcileOfflineEdgeRecovery(context.Background(), p); err != nil || before != measureCalls {
				t.Fatal("probe interval replay", err)
			}
		})
	}
}

func TestOfflineRecoveryCorruptFactKeepsOnlySubjectHeld(t *testing.T) {
	s, _, h, input := offlineRecoveryFixture(t)
	s.store.UpdateObservationCheckpoint(context.Background(), platformproducer.OfflineRecoveryKey(h), func([]byte) ([]byte, error) { return []byte("broken"), nil })
	nodes := []model.EdgeNode{{ID: h.EdgeID, EdgeGroupID: h.EdgeGroupID, PublicIPv4: h.PublicIPv4}, {ID: "edge-b", EdgeGroupID: h.EdgeGroupID, PublicIPv4: "9.9.9.9"}}
	projection := platformIntentProjectionResponse{Policy: platformconfig.PolicySnapshot{Generation: "existing", Scope: "global"}}
	if err := s.projectDNSReadinessWithRecovery(context.Background(), &projection, nodes, time.Now().UTC(), &input); err != nil || len(projection.RuntimeSnapshot.DNSEdgeEndpoints) != 1 {
		t.Fatal("corrupt recovery fact blocked healthy member publication", err)
	}
}

func TestOfflineRecoveryWorkerDoesNotOwnConfigurationProducerLock(t *testing.T) {
	s, p, h, _ := offlineRecoveryFixture(t)
	p.SchemaVersion, p.Generation, p.Mode, p.InputSource, p.IntervalSeconds, p.RefreshSeconds = platformproducer.Schema, "independent-recovery", "shadow", "business-static-intent", 30, 300
	raw, _ := json.Marshal(p)
	var content map[string]any
	json.Unmarshal(raw, &content)
	a, err := s.store.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: platformproducer.Scope}, Generation: p.Generation, Content: content})
	mustNoErr(t, err)
	a, err = s.store.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "fixture", Pass: true}})
	mustNoErr(t, err)
	if _, _, _, _, err = s.store.ReleasePlatformArtifact(a.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, platformProducerPrincipal()); err != nil {
		t.Fatal(err)
	}
	entered, done := make(chan struct{}), make(chan struct{})
	var probes atomic.Int32
	s.offlineEdgeRecoveryProbe = func(ctx context.Context, _, _, _, _ string, _ time.Duration) (routeprobe.Proof, error) {
		probes.Add(1)
		close(entered)
		<-ctx.Done()
		return routeprobe.Proof{}, ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { defer close(done); s.runOfflineEdgeRecovery(ctx) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("recovery worker did not start")
	}
	// The normal producer can enter its own election and reach capture while the
	// held endpoint is still hung. A capture sentinel avoids unrelated fixtures.
	sentinel := errors.New("reached independent publication capture")
	publicationCtx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	acquired, err := s.store.WithAdvisoryLock(publicationCtx, platformproducer.Actor, func() error {
		_, err := s.reconcilePlatformConfigurationWithCapture(publicationCtx, func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
			return platformIntentProjectionResponse{}, sentinel
		})
		return err
	})
	testkit.Require(t, !(!acquired || !errors.Is(err, sentinel) || probes.Load() != 1), "offline member blocked configuration producer", acquired, err)
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("recovery worker ignored cancellation")
	}
	o, err := s.readOfflineRecovery(context.Background(), h)
	testkit.Require(t, !(err != nil || o.Admitted), "canceled recovery admitted subject", o, err)
}

func TestCapacityCodeFailuresCannotInventOrRetainACatchupPlan(t *testing.T) {
	for _, scenario := range []string{"timeout", "code-old", "conflict", "recovered-observation"} {
		t.Run(scenario, func(t *testing.T) {
			s, policy, hold, _ := capacityRecoveryFixture(t)
			current := model.EdgeCodeRecoveryTarget{Slot: "a", FrontGeneration: 3, BundleGeneration: "bundle-c", WorkerSourceSHA: strings.Repeat("c", 40), WorkerImageDigest: "sha256:" + strings.Repeat("c", 64)}
			previous := model.EdgeCodeRecoveryTarget{Slot: "b", FrontGeneration: 2, BundleGeneration: "bundle-b", WorkerSourceSHA: strings.Repeat("b", 40), WorkerImageDigest: "sha256:" + strings.Repeat("b", 64)}
			observed := model.EdgeCodeRecoveryTarget{Slot: "a", FrontGeneration: 1, BundleGeneration: "bundle-a", WorkerSourceSHA: strings.Repeat("a", 40), WorkerImageDigest: "sha256:" + strings.Repeat("a", 64)}
			plan, err := model.PlanEdgeCodeRecovery("sha256:"+strings.Repeat("d", 64), observed, current, &previous)
			mustNoErr(t, err)
			before := platformproducer.OfflineRecoveryObservation{EdgeID: hold.EdgeID, DeclarationDigest: platformproducer.OfflineRecoveryDigest(hold), LastAttempt: time.Now().Add(-6 * time.Minute), CodePlan: &plan, CodeDetail: "code_binding", LastResult: "code_not_current"}
			_, err = s.store.UpdateObservationCheckpoint(context.Background(), platformproducer.OfflineRecoveryKey(hold), func([]byte) ([]byte, error) { return json.Marshal(before) })
			mustNoErr(t, err)
			s.offlineCapacityCode = func(context.Context, model.EdgeNode) (platformproducer.CapacityCodeIdentity, error) {
				if scenario == "code-old" {
					return testCapacityCode(), &edgecode.Error{Reason: "code_not_current", Detail: "code_binding", Plan: &plan}
				}
				if scenario == "conflict" {
					return testCapacityCode(), codeObservationError("code_identity_conflict", "worker_target")
				}
				if scenario == "recovered-observation" {
					return testCapacityCode(), nil
				}
				return platformproducer.CapacityCodeIdentity{}, context.DeadlineExceeded
			}
			s.offlineCapacityMeasure = func(context.Context, model.EdgeClientProbePlan) (model.EdgeClientProbeReport, error) {
				testkit.Check(t, scenario == "recovered-observation", "network transfer began without verified current code")
				return model.EdgeClientProbeReport{}, context.DeadlineExceeded
			}
			testkit.NoErr(t, s.reconcileOfflineEdgeRecovery(context.Background(), policy))
			result, err := s.readOfflineRecovery(context.Background(), hold)
			testkit.Require(t, !(err != nil || result.Admitted), result, err)
			testkit.Require(t, (result.CodePlan != nil) == (scenario == "code-old"), "stale or speculative code plan retained", result)
			testkit.Require(t, !(scenario == "timeout" && result.LastResult != "code_observation_unavailable"), "timeout claimed obsolete code", result)
			if scenario == "recovered-observation" {
				testkit.Require(t, result.CodeDetail == "" && result.LastResult == "evidence_unavailable", "measurement timeout retained code detail or blamed the edge", result)
			}
		})
	}
}
