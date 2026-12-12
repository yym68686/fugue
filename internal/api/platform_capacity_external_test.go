package api

import (
	"context"
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/materialization"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLostCapacityClaimAllowsRecoveryOnNextInterval(t *testing.T) {
	server, _, hold, input := capacityRecoveryFixture(t)
	hold.Recovery.SuccessThreshold, hold.Recovery.FailureThreshold = 1, 1
	hold.Recovery.Capacity.Version, hold.Recovery.Capacity.MinimumStableSeconds = platformproducer.CapacitySingleVersion, 0
	input.OfflineEdges = []platformproducer.OfflineEdge{hold}
	ctx := t.Context()
	lost, blocked, err := server.claimExternalCapacity(ctx, hold, input.OfflineEdges, "observer-a")
	mustNoErr(t, err)
	testkit.Require(t, lost != nil && blocked == "", "initial claim failed", blocked)
	locked, err := server.store.UpdateObservationCheckpoint(ctx, platformproducer.OfflineRecoveryKey(hold), func(raw []byte) ([]byte, error) {
		var observation platformproducer.OfflineRecoveryObservation
		if err := json.Unmarshal(raw, &observation); err != nil {
			return nil, err
		}
		observation.LastAttempt = observation.LastAttempt.Add(-time.Duration(hold.Recovery.ProbeIntervalSeconds) * time.Second)
		return json.Marshal(observation)
	})
	mustNoErr(t, err)
	testkit.Require(t, locked, "failed to advance claim interval")
	next, blocked, err := server.claimExternalCapacity(ctx, hold, input.OfflineEdges, "observer-b")
	mustNoErr(t, err)
	testkit.Require(t, next != nil && next.Plan.RoundID != lost.Plan.RoundID, "missing fresh plan", blocked)
	started := time.Now().UTC()
	time.Sleep(time.Millisecond)
	finished := time.Now().UTC()
	late := capacityReport(t, server, lost.Plan, started, finished)
	_, err = server.recordExternalCapacity(ctx, input.OfflineEdges, "observer-a", late)
	testkit.WantErr(t, err, "superseded report accepted")
	report := capacityReport(t, server, next.Plan, started, finished)
	result, err := server.recordExternalCapacity(ctx, input.OfflineEdges, "observer-b", report)
	mustNoErr(t, err)
	observed, err := server.readOfflineRecovery(ctx, hold)
	mustNoErr(t, err)
	testkit.Require(t, result == "capacity_verified" && observed.Ready(hold, time.Now().UTC()), "replacement round failed to restore admission", result)
}

func TestSingleCapacityRoundRestoresPublishedMembershipAndSurvivesRestart(t *testing.T) {
	s, _, hold, input := capacityRecoveryFixture(t)
	hold.Recovery.SuccessThreshold, hold.Recovery.FailureThreshold = 1, 1
	hold.Recovery.Capacity.Version, hold.Recovery.Capacity.MinimumStableSeconds = platformproducer.CapacitySingleVersion, 0
	input.OfflineEdges = []platformproducer.OfflineEdge{hold}
	ctx := t.Context()
	plan, blocked, err := s.claimExternalCapacity(ctx, hold, input.OfflineEdges, "observer-a")
	testkit.Require(t, !(err != nil || plan == nil || blocked != ""), "single-round policy could not claim a signed measurement", blocked, err)
	started := time.Now().UTC()
	time.Sleep(time.Millisecond)
	report := capacityReport(t, s, plan.Plan, started, time.Now().UTC())
	for i := 0; i < 2; i++ {
		if result, err := s.recordExternalCapacity(ctx, input.OfflineEdges, "observer-a", report); err != nil || result != "capacity_verified" {
			t.Fatal("one complete round or its idempotent completion failed", result, err)
		}
	}
	observation, err := s.readOfflineRecovery(ctx, hold)
	later := time.Now().UTC().Add(365 * 24 * time.Hour)
	testkit.Require(t, !(err != nil || !observation.Ready(hold, later) || observation.Successes != 1), "completed recovery was lost on checkpoint reload or by age", observation, err)
	nodes := []model.EdgeNode{{ID: hold.EdgeID, EdgeGroupID: hold.EdgeGroupID, PublicIPv4: hold.PublicIPv4}, {ID: "edge-b", EdgeGroupID: hold.EdgeGroupID, PublicIPv4: "9.9.9.9"}}
	projection := platformIntentProjectionResponse{Policy: platformconfig.PolicySnapshot{Generation: "old", Scope: "global"}}
	if err := s.projectDNSReadinessWithRecovery(ctx, &projection, nodes, later, &input); err != nil || len(projection.RuntimeSnapshot.DNSEdgeEndpoints) != 2 {
		t.Fatal("single success did not restore candidate membership", err)
	}
	parent := model.PlatformArtifact{Metadata: map[string]string{}, Provenance: model.PlatformArtifactProvenance{SignedAt: later}}
	mustNoErr(t, materialization.PinOfflineRecoveryEvidence(&parent, projection.RuntimeSnapshot))
	if frozen, err := platformproducer.PublicationOfflineHolds(parent, input.OfflineEdges); err != nil || len(frozen) != 0 {
		t.Fatal("signed publication did not preserve recovered membership", err)
	}
}

func TestCapacityExternalClaimsAreBoundedAndReportsCannotReplayOrChangeIdentity(t *testing.T) {
	for _, scenario := range []string{"valid", "replay", "resume_completion", "foreign_observer", "forged", "code_changed", "superseded", "reference_failed", "changed_policy"} {
		t.Run(scenario, func(t *testing.T) {
			s, _, hold, input := capacityRecoveryFixture(t)
			ctx := context.Background()
			now := time.Now().UTC()
			previous := platformproducer.OfflineRecoveryObservation{EdgeID: hold.EdgeID, DeclarationDigest: platformproducer.OfflineRecoveryDigest(hold), LastAttempt: now.Add(-6 * time.Minute), LastSuccess: now.Add(-6 * time.Minute), FirstSuccess: now.Add(-12 * time.Minute), ProofValidUntil: now.Add(time.Hour), Successes: 2, Capacity: &platformproducer.CapacityRecoveryEvidence{CheckedAt: now.Add(-6 * time.Minute), ReportDigest: "sha256:" + strings.Repeat("b", 64), ReferenceEdgeID: "edge-b", Bytes: 1 << 20, ElapsedMilliseconds: 2000, BytesPerSecond: 524288, Code: testCapacityCode(), RouteDigest: "sha256:" + strings.Repeat("a", 64)}}
			key := platformproducer.OfflineRecoveryKey(hold)
			s.store.UpdateObservationCheckpoint(ctx, key, func([]byte) ([]byte, error) { return json.Marshal(previous) })
			plan, blocked, err := s.claimExternalCapacity(ctx, hold, input.OfflineEdges, "observer-a")
			testkit.Require(t, !(err != nil || plan == nil || blocked != ""), "failed to issue bounded plan", blocked, err)
			second, blocked, err := s.claimExternalCapacity(ctx, hold, input.OfflineEdges, "observer-b")
			testkit.Require(t, !(err != nil || second != nil || blocked != ""), "duplicate observer spent interval budget", blocked, err)
			started := time.Now().UTC()
			time.Sleep(time.Millisecond)
			report := capacityReport(t, s, plan.Plan, started, time.Now().UTC())
			observer := "observer-a"
			switch scenario {
			case "foreign_observer":
				observer = "observer-b"
			case "forged":
				report.Plan.Permits[0].Signature = "forged"
			case "code_changed":
				s.offlineCapacityCode = func(context.Context, model.EdgeNode) (platformproducer.CapacityCodeIdentity, error) {
					code := testCapacityCode()
					code.WorkerPodUID = "replacement"
					return code, nil
				}
			case "superseded":
				s.store.UpdateObservationCheckpoint(ctx, key, func(raw []byte) ([]byte, error) {
					var o platformproducer.OfflineRecoveryObservation
					json.Unmarshal(raw, &o)
					o.LastAttempt = time.Now().UTC()
					return json.Marshal(o)
				})
			case "reference_failed":
				report.Outcomes[1].Failure = "body"
			case "changed_policy":
				input.OfflineEdges[0].Recovery.Capacity.MinimumBytesPerSecond++
			}
			result, err := s.recordExternalCapacity(ctx, input.OfflineEdges, observer, report)
			rejected := scenario == "foreign_observer" || scenario == "forged" || scenario == "superseded" || scenario == "changed_policy"
			testkit.Require(t, (err != nil) == rejected, "unexpected report disposition", result, err)
			if scenario == "replay" || scenario == "resume_completion" {
				if scenario == "resume_completion" {
					// Simulate a crash after persisting the consumed report but
					// before completing its admission checkpoint.
					raw, _ := s.store.ReadObservationCheckpoint(ctx, key+"/external")
					var pending externalCapacityRound
					json.Unmarshal(raw, &pending)
					claimed := previous
					claimed.LastAttempt = pending.ClaimedAt
					s.store.UpdateObservationCheckpoint(ctx, key, func([]byte) ([]byte, error) { return json.Marshal(claimed) })
				}
				if result, err = s.recordExternalCapacity(ctx, input.OfflineEdges, observer, report); err != nil || result != "capacity_verified" {
					t.Fatal("idempotent completion failed", result, err)
				}
				report.Outcomes[0].BytesReceived--
				testkit.WantErr(t, testkit.Err(s.recordExternalCapacity(ctx, input.OfflineEdges, observer, report)), "consumed claim accepted a different report")
			}
			observed, err := s.readOfflineRecovery(ctx, hold)
			valid := scenario == "valid" || scenario == "replay" || scenario == "resume_completion"
			testkit.Require(t, !(err != nil || observed.Ready(hold, time.Now().UTC()) != valid), "incorrect readmission", observed, err)
			testkit.Require(t, !(valid && observed.Successes != 3), "report replay manufactured consecutive successes", observed)
		})
	}
}

func TestCapacityExternalBlockedPreparationIsNotAnIdleInterval(t *testing.T) {
	s, _, hold, input := capacityRecoveryFixture(t)
	s.offlineCapacityCode = func(context.Context, model.EdgeNode) (platformproducer.CapacityCodeIdentity, error) {
		return platformproducer.CapacityCodeIdentity{}, codeObservationError("code_not_current", "code_binding")
	}
	for _, want := range []string{"code_not_current", ""} {
		plan, blocked, err := s.claimExternalCapacity(t.Context(), hold, input.OfflineEdges, "observer-a")
		testkit.Requiref(t, !(err != nil || plan != nil || blocked != want), "unexpected claim: plan=%v, blocked=%q, error=%v", plan, blocked, err)
		w := httptest.NewRecorder()
		writeNoExternalCapacityPlan(w, blocked)
		testkit.Require(t, !(w.Code != http.StatusNoContent || w.Header().Get("X-Fugue-Capacity-Recovery-Blocked") != want || w.Body.Len() != 0), "wrong non-plan response", w.Code, w.Header(), w.Body)
	}
	o, err := s.readOfflineRecovery(t.Context(), hold)
	testkit.Require(t, !(err != nil || o.LastResult != "code_not_current" || o.CodeDetail != "code_binding" || o.Ready(hold, time.Now().UTC())), "diagnostic did not preserve the failed recovery observation", o, err)
}

func TestCapacityExternalObserverOwnsOnlyCapacityIntervals(t *testing.T) {
	t.Setenv("FUGUE_EDGE_CAPACITY_OBSERVER", "external")
	s, policy, hold, _ := capacityRecoveryFixture(t)
	s.offlineCapacityMeasure = func(context.Context, model.EdgeClientProbePlan) (model.EdgeClientProbeReport, error) {
		t.Fatal("cluster-local probe reset external observation")
		return model.EdgeClientProbeReport{}, nil
	}
	mustNoErr(t, s.reconcileOfflineEdgeRecovery(context.Background(), policy))
	o, err := s.readOfflineRecovery(context.Background(), hold)
	testkit.Require(t, !(err != nil || !o.LastAttempt.IsZero()), "internal worker claimed external interval", o, err)
}
