package store

import (
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func testExclusionPolicy() model.EdgeRoutePolicy {
	now := time.Now().UTC()
	return model.EdgeRoutePolicy{
		Hostname: "api.example.test", AppID: "app-test", TenantID: "tenant-test",
		ExcludedEdgeIDs: []string{"edge-de-1"}, ExclusionReason: "tls failure",
		ExclusionOwnerDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", ExclusionCreatedAt: &now,
		MinHealthyEdgeNodes: 1, RoutePolicy: model.EdgeRoutePolicyEnabled,
	}
}

func TestEdgeRoutePolicyExclusionCASAndCrashReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "postgres-fixture")
	s := newStoreTestDatabase(t, path)
	input := testExclusionPolicy()
	seedStoreTestIdentity(t, s, input.TenantID, "edge-test", input.AppID)
	created, err := s.PutEdgeRoutePolicyCAS(input, 0, "")
	mustNoErr(t, err)
	testkit.Requiref(t, !(created.ExclusionGeneration != 1 || created.ExclusionFence == "" || created.ExclusionScope != model.EdgeExclusionScopeEdge), "unexpected created CAS record: %+v", created)
	if _, err := s.DeleteEdgeRoutePolicy(created.Hostname); !errors.Is(err, ErrConflict) {
		t.Fatalf("generic delete bypassed exclusion fence: %v", err)
	}
	unsafeClear := created
	unsafeClear.EdgeGroupID = "edge-group-country-us"
	unsafeClear.ExcludedEdgeIDs = nil
	if _, err := s.PutEdgeRoutePolicyCAS(unsafeClear, created.ExclusionGeneration, created.ExclusionFence); !errors.Is(err, ErrConflict) {
		t.Fatalf("clear without enforced active/TLS evidence = %v, want conflict", err)
	}

	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			candidate := created
			candidate.ExclusionReason = "concurrent update"
			if _, err := s.PutEdgeRoutePolicyCAS(candidate, created.ExclusionGeneration, created.ExclusionFence); err == nil {
				wins.Add(1)
			} else if !errors.Is(err, ErrConflict) {
				t.Errorf("unexpected CAS error: %v", err)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("CAS wins = %d, want 1", wins.Load())
	}

	reopened := newStoreTestDatabase(t, path)
	stored, err := reopened.GetEdgeRoutePolicy(created.Hostname)
	mustNoErr(t, err)
	testkit.Requiref(t, !(stored.ExclusionGeneration != 2 || stored.ExclusionFence == created.ExclusionFence || stored.ExclusionReason != "concurrent update"), "reopened CAS record mismatch: %+v", stored)
	if _, err := reopened.DeleteEdgeRoutePolicyCAS(stored.Hostname, created.ExclusionGeneration, created.ExclusionFence); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale delete = %v, want conflict", err)
	}
	if _, err := reopened.DeleteEdgeRoutePolicyCAS(stored.Hostname, stored.ExclusionGeneration, stored.ExclusionFence); !errors.Is(err, ErrConflict) {
		t.Fatalf("delete without enforced active/TLS evidence = %v, want conflict", err)
	}
}

func TestEdgeRoutePolicyExclusionCASRejectsUnsealedOwnerMaterial(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	invalidOwner := testExclusionPolicy()
	invalidOwner.ExclusionOwnerDigest = "platform-admin"
	if _, err := s.PutEdgeRoutePolicyCAS(invalidOwner, 0, ""); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("unsealed owner material = %v, want invalid input", err)
	}
	missingReason := testExclusionPolicy()
	missingReason.ExclusionReason = ""
	if _, err := s.PutEdgeRoutePolicyCAS(missingReason, 0, ""); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("missing exclusion reason = %v, want invalid input", err)
	}
}

func TestEdgeExclusionTLSClearPredicateRejectsStaleAndUnknown(t *testing.T) {
	now := time.Now().UTC()
	instance := model.EdgeNodeInstance{EffectiveHealthy: true, ConsecutiveHealthy: 2, LastHeartbeatAt: now, Node: model.EdgeNode{TLSStatus: model.EdgeTLSStatusReady}}
	testkit.Require(t, edgeExclusionInstanceClearEligible(instance, now), "fresh exact TLS-ready instance rejected")
	instance.Node.TLSStatus = model.EdgeTLSStatusPending
	testkit.Require(t, !edgeExclusionInstanceClearEligible(instance, now), "TLS unknown/pending evidence cleared exclusion")
	instance.Node.TLSStatus = model.EdgeTLSStatusReady
	instance.LastHeartbeatAt = now.Add(-time.Minute - time.Nanosecond)
	testkit.Require(t, !edgeExclusionInstanceClearEligible(instance, now), "stale TLS evidence cleared exclusion")
}

func TestEdgeExclusionClearMaterialRequiresEnforcedAuthorityAndNoConflict(t *testing.T) {
	now := time.Now().UTC()
	instance := model.EdgeNodeInstance{EdgeID: "edge-de-1", EdgeGroupID: "edge-group-country-de", Slot: model.EdgeSlotB, InstanceUID: "pod-b", ReleaseEpoch: "release-b", EffectiveHealthy: true, ConsecutiveHealthy: 2, LastHeartbeatAt: now, Node: model.EdgeNode{TLSStatus: model.EdgeTLSStatusReady}}
	epoch := model.EdgeActiveEpoch{EdgeGroupID: instance.EdgeGroupID, Slot: instance.Slot, ReleaseEpoch: instance.ReleaseEpoch, FenceSequence: 1, MinHealthyInstances: 1}
	activation := model.EdgeActivationState{Phase: model.EdgeActivationPhaseActive, RouteAuthority: model.EdgeRouteAuthorityActiveEpoch}
	if err := validateEdgeExclusionClearMaterial(activation, []model.EdgeNodeInstance{instance}, []model.EdgeActiveEpoch{epoch}, []string{instance.EdgeID}, nil, now); !errors.Is(err, ErrConflict) {
		t.Fatalf("in-flight active phase clear = %v", err)
	}
	activation.Phase = model.EdgeActivationPhaseEnforced
	mustNoErr(t, validateEdgeExclusionClearMaterial(activation, []model.EdgeNodeInstance{instance}, []model.EdgeActiveEpoch{epoch}, []string{instance.EdgeID}, nil, now))
	activation.Remediation = &model.EdgeRemediationAction{Phase: model.EdgeRemediationPhasePrepared}
	if err := validateEdgeExclusionClearMaterial(activation, []model.EdgeNodeInstance{instance}, []model.EdgeActiveEpoch{epoch}, []string{instance.EdgeID}, nil, now); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting remediation clear = %v", err)
	}
}

func TestLegacyEdgeRoutePolicyExclusionMigratesToHold(t *testing.T) {
	path := filepath.Join(t.TempDir(), "postgres-fixture")
	s := newStoreTestDatabase(t, path)
	legacy := testExclusionPolicy()
	legacy.ExclusionOwnerDigest = ""
	legacy.ExclusionCreatedAt = nil
	legacy.ExclusionGeneration = 0
	legacy.ExclusionFence = ""
	seedStoreTestIdentity(t, s, legacy.TenantID, "edge-test", legacy.AppID)
	// Simulate data from before PostgreSQL started rejecting unfenced
	// exclusions, then rerun the real schema migration against it.
	tx, err := s.db.BeginTx(t.Context(), nil)
	mustNoErr(t, err)
	defer tx.Rollback()
	if _, err := tx.ExecContext(t.Context(), `ALTER TABLE fugue_edge_route_policies DISABLE TRIGGER fugue_edge_route_policy_exclusion_cas_guard`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(t.Context(), `INSERT INTO fugue_edge_route_policies
		(id,hostname,tenant_id,app_id,excluded_edge_ids,route_policy,enabled,created_at,updated_at)
		VALUES ('legacy',$1,$2,$3,'["edge-de-1"]',$4,true,now(),now())`,
		legacy.Hostname, legacy.TenantID, legacy.AppID, legacy.RoutePolicy); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(t.Context(), postgresSchemaBatch()); err != nil {
		t.Fatal(err)
	}
	mustNoErr(t, tx.Commit())

	reopened := newStoreTestDatabase(t, path)
	stored, err := reopened.GetEdgeRoutePolicy(legacy.Hostname)
	mustNoErr(t, err)
	testkit.Requiref(t, !(stored.ExclusionLifecycle != model.EdgeExclusionLifecycleLegacyHold || stored.ExclusionGeneration != 1 || stored.ExclusionFence == "" || stored.ExclusionCreatedAt == nil), "legacy exclusion did not migrate fail-closed: %+v", stored)
	testkit.Require(t, model.EdgeRoutePolicyHasExclusions(stored), "legacy migration silently cleared exclusion")
}
