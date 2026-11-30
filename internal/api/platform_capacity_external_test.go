package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
)

func TestSingleCapacityRoundRestoresPublishedMembershipAndSurvivesRestart(t *testing.T) {
	s, _, hold, input := capacityRecoveryFixture(t)
	hold.Recovery.SuccessThreshold, hold.Recovery.FailureThreshold = 1, 1
	hold.Recovery.Capacity.Version, hold.Recovery.Capacity.MinimumStableSeconds = platformproducer.CapacitySingleVersion, 0
	input.OfflineEdges = []platformproducer.OfflineEdge{hold}
	ctx := t.Context()
	plan, blocked, err := s.claimExternalCapacity(ctx, hold, input.OfflineEdges, "observer-a")
	if err != nil || plan == nil || blocked != "" {
		t.Fatal("single-round policy could not claim a signed measurement", blocked, err)
	}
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
	if err != nil || !observation.Ready(hold, later) || observation.Successes != 1 {
		t.Fatal("completed recovery was lost on checkpoint reload or by age", observation, err)
	}
	nodes := []model.EdgeNode{{ID: hold.EdgeID, EdgeGroupID: hold.EdgeGroupID, PublicIPv4: hold.PublicIPv4}, {ID: "edge-b", EdgeGroupID: hold.EdgeGroupID, PublicIPv4: "9.9.9.9"}}
	projection := platformIntentProjectionResponse{Policy: platformconfig.PolicySnapshot{Generation: "old", Scope: "global"}}
	if err := s.projectDNSReadinessWithRecovery(ctx, &projection, nodes, later, &input); err != nil || len(projection.RuntimeSnapshot.DNSEdgeEndpoints) != 2 {
		t.Fatal("single success did not restore candidate membership", err)
	}
	parent := model.PlatformArtifact{Metadata: map[string]string{}, Provenance: model.PlatformArtifactProvenance{SignedAt: later}}
	if err := pinOfflineRecoveryEvidence(&parent, projection.RuntimeSnapshot); err != nil {
		t.Fatal(err)
	}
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
			if err != nil || plan == nil || blocked != "" {
				t.Fatal("failed to issue bounded plan", blocked, err)
			}
			second, blocked, err := s.claimExternalCapacity(ctx, hold, input.OfflineEdges, "observer-b")
			if err != nil || second != nil || blocked != "" {
				t.Fatal("duplicate observer spent interval budget", blocked, err)
			}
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
			if (err != nil) != rejected {
				t.Fatal("unexpected report disposition", result, err)
			}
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
				if _, err = s.recordExternalCapacity(ctx, input.OfflineEdges, observer, report); err == nil {
					t.Fatal("consumed claim accepted a different report")
				}
			}
			observed, err := s.readOfflineRecovery(ctx, hold)
			valid := scenario == "valid" || scenario == "replay" || scenario == "resume_completion"
			if err != nil || observed.Ready(hold, time.Now().UTC()) != valid {
				t.Fatal("incorrect readmission", observed, err)
			}
			if valid && observed.Successes != 3 {
				t.Fatal("report replay manufactured consecutive successes", observed)
			}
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
		if err != nil || plan != nil || blocked != want {
			t.Fatalf("unexpected claim: plan=%v, blocked=%q, error=%v", plan, blocked, err)
		}
		w := httptest.NewRecorder()
		writeNoExternalCapacityPlan(w, blocked)
		if w.Code != http.StatusNoContent || w.Header().Get("X-Fugue-Capacity-Recovery-Blocked") != want || w.Body.Len() != 0 {
			t.Fatal("wrong non-plan response", w.Code, w.Header(), w.Body)
		}
	}
	o, err := s.readOfflineRecovery(t.Context(), hold)
	if err != nil || o.LastResult != "code_not_current" || o.CodeDetail != "code_binding" || o.Ready(hold, time.Now().UTC()) {
		t.Fatal("diagnostic did not preserve the failed recovery observation", o, err)
	}
}

func TestCapacityExternalObserverOwnsOnlyCapacityIntervals(t *testing.T) {
	s, policy, hold, _ := capacityRecoveryFixture(t)
	s.offlineCapacityMeasure = func(context.Context, model.EdgeClientProbePlan) (model.EdgeClientProbeReport, error) {
		t.Fatal("cluster-local probe reset external observation")
		return model.EdgeClientProbeReport{}, nil
	}
	for _, mode := range []string{legacyCapacityObserver, "frozen", nativeCapacityObserver} {
		t.Setenv(capacityObserverModeEnv, mode)
		if err := s.reconcileOfflineEdgeRecovery(t.Context(), policy); err != nil {
			t.Fatal(err)
		}
		o, err := s.readOfflineRecovery(t.Context(), hold)
		if err != nil || !o.LastAttempt.IsZero() {
			t.Fatalf("cluster-local worker claimed interval in %q mode: %+v %v", mode, o, err)
		}
	}
}

func TestCapacityRecoveryObserverCutoverRestrictsBothEndpoints(t *testing.T) {
	s, _, hold, _ := capacityRecoveryFixture(t)
	const adminSecret = "fixture-capacity-admin"
	s.auth = auth.New(s.store, adminSecret)
	key, token, err := s.store.CreateAPIKey("", "native capacity observer", []string{auth.CapacityRecoveryObserverScope})
	if err != nil {
		t.Fatal(err)
	}
	_, another, err := s.store.CreateAPIKey("", "another capacity observer", []string{auth.CapacityRecoveryObserverScope})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(nativeCapacityObserverSHAEnv, model.HashSecret(token))
	h := s.Handler()
	checkpoint := platformproducer.OfflineRecoveryKey(hold)
	baseline, err := s.store.ReadObservationCheckpoint(t.Context(), checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, mode, keyID, credential string
		status                        int
	}{
		{"legacy accepts old identity", legacyCapacityObserver, key.ID, adminSecret, http.StatusBadRequest},
		{"legacy denies new identity", legacyCapacityObserver, key.ID, token, http.StatusForbidden},
		{"freeze denies old identity", "frozen", key.ID, adminSecret, http.StatusServiceUnavailable},
		{"freeze denies new identity", "frozen", key.ID, token, http.StatusServiceUnavailable},
		{"native accepts enrolled key", nativeCapacityObserver, key.ID, token, http.StatusBadRequest},
		{"native denies old identity", nativeCapacityObserver, key.ID, adminSecret, http.StatusForbidden},
		{"native denies another scoped key", nativeCapacityObserver, key.ID, another, http.StatusForbidden},
		{"native without enrollment is closed", nativeCapacityObserver, "", token, http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(capacityObserverModeEnv, tc.mode)
			t.Setenv(nativeCapacityObserverKeyEnv, tc.keyID)
			for _, path := range []string{"/v1/admin/edge-recovery/client-probes", "/v1/admin/edge-recovery/client-probes/report"} {
				// An admitted identity reaches body validation, before touching any checkpoint.
				r := httptest.NewRequest(http.MethodPost, path, strings.NewReader("[]"))
				r.Header.Set("Authorization", "Bearer "+tc.credential)
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if w.Code != tc.status {
					t.Fatalf("%s returned %d, want %d: %s", path, w.Code, tc.status, w.Body)
				}
			}
			r := httptest.NewRequest(http.MethodGet, "/v1/admin/edge-recovery/client-probes", nil)
			r.Header.Set("Authorization", "Bearer "+tc.credential)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			want := tc.status
			if want == http.StatusBadRequest {
				want = http.StatusNoContent
			}
			if w.Code != want || w.Header().Get("Cache-Control") != "private, no-store" || want == http.StatusNoContent && w.Body.Len() != 0 {
				t.Fatalf("authority check returned %d, want %d: %s", w.Code, want, w.Body)
			}
		})
	}
	r := httptest.NewRequest(http.MethodGet, "/v1/api-keys", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("capacity observer accessed a non-observer API: %d", w.Code)
	}
	rotatedKey, rotatedToken, err := s.store.RotateAPIKey(key.ID, nil, nil)
	if err != nil || rotatedKey.ID != key.ID || rotatedToken == token {
		t.Fatalf("could not set up same-ID key rotation: %v", err)
	}
	t.Setenv(capacityObserverModeEnv, nativeCapacityObserver)
	t.Setenv(nativeCapacityObserverKeyEnv, key.ID)
	r = httptest.NewRequest(http.MethodGet, "/v1/admin/edge-recovery/client-probes", nil)
	r.Header.Set("Authorization", "Bearer "+rotatedToken)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("unapproved replacement bearer inherited an enrolled database key ID: %d", w.Code)
	}
	current, err := s.store.ReadObservationCheckpoint(t.Context(), checkpoint)
	if err != nil || !bytes.Equal(current, baseline) {
		t.Fatalf("authority checks changed the observation checkpoint: %v", err)
	}
	pending, err := s.store.ReadObservationCheckpoint(t.Context(), checkpoint+"/external")
	if err != nil || len(pending) != 0 {
		t.Fatalf("authority checks created a pending probe round: %v", err)
	}
}
