package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"reflect"
	"testing"
	"time"
)

func handoffPartitionFixture(t *testing.T) (*Server, platformIntentProjectionResponse, store.RouteBusinessSnapshot, *sql.DB) {
	t.Helper()
	s, r, _, path := retainedTrafficAPIFixture(t, func(r *platformconfig.CompileRequest) {
		route := &r.Intent.Routes[0]
		route.DeploymentGeneration, route.CachePolicyID, route.CacheNamespace = "deploy-old", "static", "app-a_deploy-old"
		r.Intent.CachePolicies = defaultEdgeCachePolicies()
		route.CachePolicyID = r.Intent.CachePolicies[0].ID
		route.OriginRef, route.RuntimeID = "origin-a", model.DefaultManagedRuntimeID
		r.RuntimeSnapshot.Origins = []platformconfig.OriginObservation{{Ref: "origin-a", RuntimeID: model.DefaultManagedRuntimeID, RuntimeType: model.RuntimeTypeManagedShared, Status: model.EdgeRouteStatusActive, ObservedAt: *r.RuntimeSnapshot.CapturedAt}}
		r.RuntimeSnapshot.Releases[0].RuntimeID = model.DefaultManagedRuntimeID
	})
	now := time.Now().UTC()
	r.RuntimeSnapshot.CapturedAt = &now
	r.Intent.Generation, r.Policy.Generation = "intent-new", "policy-new"
	r.Intent.Routes[0].DeploymentGeneration, r.Intent.Routes[0].CacheNamespace = "deploy-next", "app-a_deploy-next"
	r.RuntimeSnapshot.Releases[0].Status, r.RuntimeSnapshot.Releases[0].StatusReason = model.EdgeRouteStatusUnavailable, platformconfig.ManagedHandoffReleaseReason
	// The runtime observer can publish deployed/Ready presentation state before
	// the operation commits its image/stable release. Route projection must keep
	// the independent invariant instead of that reassuring controller message.
	app := model.App{ID: "app-a", TenantID: "tenant-a", Spec: model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID}, Status: model.AppStatus{Phase: "deployed", LastOperationID: "deploy-next"}, ObservedStatus: &model.AppObservedStatus{Phase: "unavailable", Message: "deployment ready (1/1 replicas)", InvariantViolations: []string{"current_image_mismatch"}}}
	r.RuntimeSnapshot.Origins[0].Status, r.RuntimeSnapshot.Origins[0].StatusReason = edgeRouteStatus(app, model.DefaultManagedRuntimeID, true)
	// A code handoff must not block independently authorized peer/DNS recovery.
	r.Intent.Routes[1].Enabled = false
	r.Intent.DNS = []platformconfig.DNSIntent{{Hostname: "recovery.example.test", Type: "A", Values: []string{"192.0.2.30"}, TTL: 60}}
	b := store.RouteBusinessSnapshot{Apps: []model.App{app}, Operations: []store.RouteBusinessOperation{{ID: "deploy-next", TenantID: "tenant-a", AppID: "app-a", Type: model.OperationTypeDeploy, Status: model.OperationStatusRunning}}, TrafficPolicies: []model.AppTrafficPolicy{{ID: "traffic-a", AppID: "app-a", TenantID: "tenant-a", Mode: "single", StableReleaseID: "release-a", StableWeight: 100}}}
	db := openStoreTestSQL(t, path)
	persistHandoffBusiness(t, db, b)
	return s, platformIntentProjectionResponse{Intent: r.Intent, Policy: r.Policy, RuntimeSnapshot: r.RuntimeSnapshot, CapturedAt: now}, b, db
}

func persistHandoffBusiness(t *testing.T, db *sql.DB, b store.RouteBusinessSnapshot) {
	t.Helper()
	tx, err := db.Begin()
	mustNoErr(t, err)
	defer tx.Rollback()
	exec := func(query string, args ...any) {
		t.Helper()
		testkit.NoErr(t, testkit.Err(tx.Exec(query, args...)))
	}
	encode := func(value any) []byte {
		t.Helper()
		raw := testkit.Must(json.Marshal(value))(t)
		return raw
	}
	for _, app := range b.Apps {
		projectID := app.ProjectID
		if projectID == "" {
			projectID = "project-" + app.TenantID
		}
		name := app.Name
		if name == "" {
			name = app.ID
		}
		exec(`INSERT INTO fugue_tenants (id, name, slug, status, created_at, updated_at)
VALUES ($1, $1, $1, 'active', now(), now()) ON CONFLICT (id) DO NOTHING`, app.TenantID)
		exec(`INSERT INTO fugue_projects (id, tenant_id, name, slug, created_at, updated_at)
VALUES ($1, $2, $1, $1, now(), now()) ON CONFLICT (id) DO NOTHING`, projectID, app.TenantID)
		exec(`INSERT INTO fugue_apps (id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, NULLIF($6::jsonb, 'null'::jsonb), NULLIF($7::jsonb, 'null'::jsonb), $8::jsonb, $9::jsonb, $10, $11)
ON CONFLICT (id) DO UPDATE SET spec_json=excluded.spec_json, status_json=excluded.status_json, route_json=excluded.route_json, updated_at=excluded.updated_at`,
			app.ID, app.TenantID, projectID, name, app.Description, encode(model.AppOriginSource(app)), encode(app.Route),
			encode(app.Spec), encode(app.Status), app.CreatedAt, app.UpdatedAt)
	}
	if b.Releases != nil {
		exec(`DELETE FROM fugue_app_releases`)
		for _, r := range b.Releases {
			exec(`INSERT INTO fugue_app_releases (id, tenant_id, app_id, role, source_ref, resolved_image_ref, upstream_url,
    runtime_id, deployment_name, service_name, status, status_reason, rollback_target_release_id, release_message,
    spec_snapshot_json, revision_workload_json, ready_at, promoted_at, retired_at, retention_until, created_at, updated_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,NULLIF($15::jsonb, 'null'::jsonb),NULLIF($16::jsonb, 'null'::jsonb),$17,$18,$19,$20,$21,$22)`,
				r.ID, r.TenantID, r.AppID, r.Role, r.SourceRef, r.ResolvedImageRef, r.UpstreamURL, r.RuntimeID,
				r.DeploymentName, r.ServiceName, r.Status, r.StatusReason, r.RollbackTargetID, r.ReleaseMessage,
				encode(r.SpecSnapshot), encode(r.RevisionWorkload), r.ReadyAt, r.PromotedAt, r.RetiredAt, r.RetentionUntil, r.CreatedAt, r.UpdatedAt)
		}
	}
	exec(`DELETE FROM fugue_app_traffic_policies`)
	for _, p := range b.TrafficPolicies {
		exec(`INSERT INTO fugue_app_traffic_policies (id, tenant_id, app_id, mode, stable_release_id, candidate_release_id,
    stable_weight, candidate_weight, sticky_header, sticky_cookie, updated_by_type, updated_by_id, created_at, updated_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`, p.ID, p.TenantID, p.AppID, p.Mode,
			p.StableReleaseID, p.CandidateReleaseID, p.StableWeight, p.CandidateWeight, p.StickyHeader,
			p.StickyCookie, p.UpdatedByType, p.UpdatedByID, p.CreatedAt, p.UpdatedAt)
	}
	exec(`DELETE FROM fugue_operations`)
	for _, op := range b.Operations {
		exec(`INSERT INTO fugue_operations (id, tenant_id, app_id, type, status, execution_mode,
    requested_by_type, requested_by_id, created_at, updated_at, completed_at)
VALUES ($1,$2,$3,$4,$5,'managed','system','handoff-fixture',now(),now(),$6)`, op.ID, op.TenantID, op.AppID, op.Type, op.Status, op.CompletedAt)
	}
	testkit.NoErr(t, tx.Commit())
}

func TestManagedHandoffPartitionPreservesPathAcrossOperationCacheAndDNSChurn(t *testing.T) {
	s, p, b, _ := handoffPartitionFixture(t)
	ctx := context.Background()
	// The typed producer may translate its diagnostics. Older captures in
	// the boundary tests below lack status_code and still have to replay.
	p.RuntimeSnapshot.Releases[0].StatusCode = platformconfig.DeploymentPending
	p.RuntimeSnapshot.Releases[0].StatusReason = "waiting for the replacement generation"
	p.RuntimeSnapshot.Origins[0].StatusCode = model.OriginImageMismatch
	p.RuntimeSnapshot.Origins[0].StatusReason = "different image"
	before, _ := json.Marshal(p)
	mustNoErr(t, s.guardPendingStableHandoffs(ctx, p, b))
	s.captureManagedHandoffPartitions(ctx, &p, b)
	s.captureRetainedTrafficPartitions(ctx, &p)
	testkit.Require(t, len(p.RuntimeSnapshot.RetainedTrafficPartitions) == 1, "operation/cache churn withdrew previously verified serving path", p.Issues)
	part := p.RuntimeSnapshot.RetainedTrafficPartitions[0]
	testkit.Require(t, !(p.RuntimeSnapshot.Releases[0].Status != model.EdgeRouteStatusUnavailable || p.RuntimeSnapshot.Origins[0].Status != model.EdgeRouteStatusUnavailable), "retention invented a healthy origin/release")
	mustNoErr(t, projectReadyReleaseOrigins(&p, []releaseRuntimeReadiness{{ReleaseID: "release-a", Ready: false}}))
	testkit.Require(t, p.RuntimeSnapshot.Origins[0].Status == model.EdgeRouteStatusUnavailable, "origin projection invented readiness")
	compiled, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: p.Intent, Policy: p.Policy, RuntimeSnapshot: p.RuntimeSnapshot})
	mustNoErr(t, err)
	var routes []platformconfig.CompiledRoute
	raw, _ := json.Marshal(compiled.RouteArtifact.Content["routes"])
	mustNoErr(t, json.Unmarshal(raw, &routes))
	for _, route := range routes {
		testkit.Require(t, !(route.AppID == "app-a" && (len(route.Upstreams) != 1 || route.Status == model.EdgeRouteStatusUnavailable || route.DeploymentGeneration != "deploy-old" || route.CacheNamespace != "app-a_deploy-old")), "verified path not retained exactly", route)
		testkit.Require(t, !(route.AppID == "app-b" && route.Enabled), "peer disable lost")
	}
	testkit.Require(t, part.ExpiresAt.After(p.CapturedAt), "invalid expiry")
	var original platformIntentProjectionResponse
	_ = json.Unmarshal(before, &original)
	a, _ := json.Marshal(p.Intent)
	z, _ := json.Marshal(original.Intent)
	testkit.Require(t, string(a) == string(z), "desired configuration was rewritten")
	source, err := s.readRetainedTrafficSource(ctx, "global")
	mustNoErr(t, err)
	testkit.Require(t, !(!reflect.DeepEqual(part.Routes, source.routes["tenant-a\x00app-a"]) || !part.ExpiresAt.Equal(source.expiry("tenant-a", "app-a"))), "retention changed source route or renewed old evidence")
	if err = s.validateRetainedTrafficCompilation(ctx, compiled); err != nil {
		t.Fatal("valid handoff refused admission", err)
	}
	stored, err := s.materializePlatformCompilation(ctx, compiled, platformProducerPrincipal(), nil)
	mustNoErr(t, err)
	// Ordinary shadow/gray/full convergence can advance DNS/peer inputs while
	// keeping this exact old path. Repeated captures cannot renew its expiry.
	for _, channel := range []string{"shadow", "gray", "full"} {
		req := model.PlatformArtifactReleaseRequest{ReleaseChannel: channel}
		if channel == "gray" {
			req.CanaryRuleRef = "cohort=complete"
		}
		_, release, _, _, err := s.store.ReleasePlatformArtifact(stored.ReleaseArtifact.ID, req, platformProducerPrincipal())
		mustNoErr(t, err)
		reportServingProducerAPI(t, s, stored.ReleaseArtifact, release)
		if channel == "full" {
			_, _, _, _, err = s.store.VerifyPlatformArtifactReleaseLKG(release.ID, model.PlatformArtifactVerifyLKGRequest{FencingToken: release.FencingToken, Reason: "synthetic handoff convergence", Evidence: model.PlatformArtifactVerificationEvidence{ConsumerConvergence: true, LocalProbe: true, PlatformEvidence: true, WatchWindow: true, BaselineMonotonic: true, DatabaseRollbackCompatible: true, EvidenceRefs: []string{"synthetic"}}}, platformProducerPrincipal())
			mustNoErr(t, err)
		}
	}
	var next platformIntentProjectionResponse
	_ = json.Unmarshal(before, &next)
	s.captureManagedHandoffPartitions(ctx, &next, b)
	testkit.Require(t, !(len(next.RuntimeSnapshot.RetainedTrafficPartitions) != 1 || !next.RuntimeSnapshot.RetainedTrafficPartitions[0].ExpiresAt.Equal(part.ExpiresAt) || !reflect.DeepEqual(next.RuntimeSnapshot.RetainedTrafficPartitions[0].Routes, part.Routes)), "renewal extended evidence or lost exact route")
	// A fresh independently ready successor leaves the continuity branch and
	// uses the desired epoch normally, with no carried old binding or facts.
	next.RuntimeSnapshot.RetainedTrafficPartitions = nil
	next.RuntimeSnapshot.Facts = nil
	next.RuntimeSnapshot.Releases[0].ID = "release-next"
	next.RuntimeSnapshot.Releases[0].Status = model.EdgeRouteStatusActive
	next.RuntimeSnapshot.Releases[0].StatusReason = ""
	next.RuntimeSnapshot.Releases[0].StatusCode = ""
	next.Policy.TrafficConstraints[0].StableReleaseID = "release-next"
	testkit.NoErr(t, projectReadyReleaseOrigins(&next, []releaseRuntimeReadiness{{ReleaseID: "release-next", Ready: true}}))
	ready := testkit.Must(platformconfig.Compile(platformconfig.CompileRequest{Intent: next.Intent, Policy: next.Policy, RuntimeSnapshot: next.RuntimeSnapshot}))(t)
	raw, _ = json.Marshal(ready.RouteArtifact.Content["routes"])
	_ = json.Unmarshal(raw, &routes)
	for _, route := range routes {
		testkit.Require(t, !(route.AppID == "app-a" && (len(route.Upstreams) != 1 || route.Upstreams[0].ReleaseID != "release-next" || route.DeploymentGeneration != "deploy-next" || route.Status == model.EdgeRouteStatusUnavailable)), "ready successor stayed on old binding")
	}
}

func TestManagedHandoffPartitionAuthorityAndOriginBoundaries(t *testing.T) {
	s, base, b, _ := handoffPartitionFixture(t)
	raw, _ := json.Marshal(base)
	for _, scenario := range []string{"disabled", "maintenance", "upstream", "cache policy", "custom cache namespace", "wrong operation epoch", "runtime", "tenant", "tls", "weights", "stable selection", "no operation", "missing lifecycle", "wrong operation app", "wrong operation tenant", "not deployment", "finished", "canceled", "operation failed", "failed", "unmanaged", "expired", "insufficient budget", "other origin failure", "other release failure", "unknown release code", "unknown origin code", "ready"} {
		t.Run(scenario, func(t *testing.T) {
			var p platformIntentProjectionResponse
			_ = json.Unmarshal(raw, &p)
			business := b
			business.Apps = append([]model.App(nil), b.Apps...)
			business.TrafficPolicies = append([]model.AppTrafficPolicy(nil), b.TrafficPolicies...)
			business.Operations = append([]store.RouteBusinessOperation(nil), b.Operations...)
			budget := time.Duration(0)
			switch scenario {
			case "disabled":
				p.Intent.Routes[0].Enabled = false
			case "maintenance":
				p.Intent.Routes[0].Status = model.EdgeRouteStatusDisabled
			case "upstream":
				p.Intent.Routes[0].UpstreamURL = "http://other:8080"
			case "cache policy":
				p.Intent.CachePolicies[0].TTLSeconds++
			case "custom cache namespace":
				p.Intent.Routes[0].CacheNamespace = "explicit-cache"
			case "wrong operation epoch":
				p.Intent.Routes[0].DeploymentGeneration = "another-operation"
			case "runtime":
				p.Intent.Routes[0].RuntimeID = "another-runtime"
			case "tenant":
				business.Apps[0].TenantID = "other-tenant"
			case "tls":
				p.Intent.Routes[0].TLSPolicy = "another-policy"
			case "weights":
				p.Policy.TrafficConstraints[0].StableWeight = 90
			case "stable selection":
				p.Policy.TrafficConstraints[0].StableReleaseID = "selected"
			case "no operation":
				business.Apps[0].Status.LastOperationID = ""
			case "finished":
				business.Operations[0].Status = model.OperationStatusCompleted
			case "canceled":
				business.Operations[0].Status = model.OperationStatusCanceled
			case "operation failed":
				business.Operations[0].Status = model.OperationStatusFailed
			case "missing lifecycle":
				business.Operations = nil
			case "wrong operation app":
				business.Operations[0].AppID = "other-app"
			case "wrong operation tenant":
				business.Operations[0].TenantID = "other-tenant"
			case "not deployment":
				business.Operations[0].Type = model.OperationTypeScale
			case "failed":
				business.Apps[0].Status.LastFailedOperation = &model.AppOperationFailure{ID: "deploy-next"}
			case "unmanaged":
				business.Apps[0].Spec.RuntimeID = "external"
			case "expired":
				p.CapturedAt = p.CapturedAt.Add(2 * time.Hour)
			case "insufficient budget":
				budget = 2 * time.Hour
			case "unknown release code":
				p.RuntimeSnapshot.Releases[0].StatusCode = "future_failure"
			case "unknown origin code":
				p.RuntimeSnapshot.Origins[0].StatusCode = "future_failure"
			case "other release failure":
				p.RuntimeSnapshot.Releases[0].StatusReason = "release service ownership differs"
			case "ready":
				p.RuntimeSnapshot.Releases[0].Status = model.EdgeRouteStatusActive
			case "other origin failure":
				p.RuntimeSnapshot.Origins[0].StatusReason = "origin independently unavailable"
			}
			s.captureManagedHandoffPartitions(context.Background(), &p, business, budget)
			if scenario == "other origin failure" || scenario == "unknown origin code" {
				compiled := testkit.Must(platformconfig.Compile(platformconfig.CompileRequest{Intent: p.Intent, Policy: p.Policy, RuntimeSnapshot: p.RuntimeSnapshot}))(t)
				var routes []platformconfig.CompiledRoute
				data, _ := json.Marshal(compiled.RouteArtifact.Content["routes"])
				_ = json.Unmarshal(data, &routes)
				for _, r := range routes {
					testkit.Require(t, !(r.AppID == "app-a" && (r.Status != model.EdgeRouteStatusUnavailable || len(r.Upstreams) > 0)), "unrelated negative origin bypassed")
				}
			} else if len(p.RuntimeSnapshot.RetainedTrafficPartitions) > 0 {
				t.Fatal("explicit authority or invalid handoff retained", scenario)
			}
		})
	}
}

func TestManagedHandoffAdmissionRechecksDurableOperationAndExactSource(t *testing.T) {
	s, p, b, db := handoffPartitionFixture(t)
	s.captureManagedHandoffPartitions(context.Background(), &p, b)
	compiled := testkit.Must(platformconfig.Compile(platformconfig.CompileRequest{Intent: p.Intent, Policy: p.Policy, RuntimeSnapshot: p.RuntimeSnapshot}))(t)
	testkit.NoErr(t, s.validateRetainedTrafficCompilation(context.Background(), compiled))
	for _, scenario := range []string{"finished", "replaced operation", "failed", "explicit selection", "forged route", "extended expiry", "forged input digest", "forged fact", "revoked source"} {
		t.Run(scenario, func(t *testing.T) {
			raw, _ := json.Marshal(compiled)
			var copy platformconfig.CompileResult
			_ = json.Unmarshal(raw, &copy)
			business := b
			business.Apps = append([]model.App(nil), b.Apps...)
			business.TrafficPolicies = append([]model.AppTrafficPolicy(nil), b.TrafficPolicies...)
			business.Operations = append([]store.RouteBusinessOperation(nil), b.Operations...)
			switch scenario {
			case "finished":
				business.Operations[0].Status = model.OperationStatusCompleted
			case "replaced operation":
				business.Apps[0].Status.LastOperationID = "new-operation"
			case "failed":
				business.Apps[0].Status.LastFailedOperation = &model.AppOperationFailure{ID: "deploy-next"}
			case "explicit selection":
				business.TrafficPolicies[0].StableReleaseID = "selected"
			case "forged route":
				copy.InputSnapshot.RetainedTrafficPartitions[0].Routes[0].UpstreamURL = "http://forged:8080"
			case "extended expiry":
				copy.InputSnapshot.RetainedTrafficPartitions[0].ExpiresAt = copy.InputSnapshot.RetainedTrafficPartitions[0].ExpiresAt.Add(time.Second)
			case "forged input digest":
				copy.InputSnapshot.RetainedTrafficPartitions[0].InputDigest = "sha256:forged"
			case "forged fact":
				copy.InputSnapshot.Facts[platformconfig.ManagedServingHandoffsFact] = []platformconfig.ManagedServingHandoff{{TenantID: "tenant-a", AppID: "app-a", ReleaseID: "release-a", OperationID: "forged"}}
			case "revoked source":
				source, e := s.readRetainedTrafficSource(context.Background(), "global")
				testkit.Require(t, e == nil, e)
				_, e = s.store.ValidatePlatformArtifact(source.route.ID, []model.PlatformArtifactValidationResult{{Name: "revoked", Pass: false}})
				testkit.Require(t, e == nil, e)
				defer func() {
					_, _ = s.store.ValidatePlatformArtifact(source.route.ID, []model.PlatformArtifactValidationResult{{Name: "restore", Pass: true}})
				}()
			}
			persistHandoffBusiness(t, db, business)
			defer persistHandoffBusiness(t, db, b)
			if e := s.validateRetainedTrafficCompilation(context.Background(), copy); e == nil {
				t.Fatal("untrusted handoff admitted", scenario)
			}
		})
	}
}

func TestOriginInvariantDecisionUsesObservedViolationOnly(t *testing.T) {
	now := time.Now().UTC()
	for _, tc := range []struct {
		name       string
		violations []string
		reason     string
		want       model.OriginStatusCode
	}{
		{"image mismatch", []string{"current_image_mismatch"}, "", model.OriginImageMismatch},
		{"independent failure", []string{"current_image_mismatch", "missing_service"}, "", model.OriginUnavailable},
		{"same text in a message", nil, "", ""},
		{"runtime control unknown", []string{"current_image_mismatch"}, runtime.AppObservationReasonRuntimeControlUnknown, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := model.App{ObservedStatus: &model.AppObservedStatus{Phase: "unavailable", Reason: tc.reason, InvariantViolations: tc.violations, Message: platformconfig.ManagedHandoffOriginReason}}
			status, _, code := edgeOriginStatus(app, model.DefaultManagedRuntimeID, true, now)
			testkit.Equal(t, status, model.EdgeRouteStatusUnavailable)
			testkit.Equal(t, code, tc.want)
		})
	}
}
