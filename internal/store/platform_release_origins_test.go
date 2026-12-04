package store

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
)

func TestReboundOriginGuardPostgresProtectsServingAndRollback(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant, _, app := seedAppImageTrackingTestStore(t, s, "Rollback fence")
	ctx := t.Context()
	now := time.Now().UTC()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := s.db.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	release := model.AppRelease{ID: "release", TenantID: tenant.ID, AppID: app.ID,
		RevisionWorkload: &model.AppReleaseWorkload{Namespace: "tenant-ns", DeploymentName: "revision", ServiceName: "revision"}}
	exec(`INSERT INTO fugue_app_releases (id,tenant_id,app_id,role,status,created_at,updated_at,service_name,deployment_name,revision_workload_json)
VALUES ($1,$2,$3,'stable','serving',$4,$4,'revision','revision','{"service_name":"revision","deployment_name":"revision","namespace":"tenant-ns"}')`, release.ID, release.TenantID, release.AppID, now)
	targetURL := func(name string) string { return "http://" + name + ".tenant-ns.svc.cluster.local:8080" }
	makeChild := func(id, scope, origin string, enabled bool) model.PlatformArtifact {
		return model.PlatformArtifact{ID: id, ScopeKey: scope, ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
			Content: map[string]any{"routes": []platformconfig.CompiledRoute{{RouteIntent: platformconfig.RouteIntent{
				AppID: release.AppID, TenantID: release.TenantID, Enabled: enabled, UpstreamURL: targetURL("canonical"),
				Upstreams: []platformconfig.UpstreamIntent{{ReleaseID: release.ID, Role: model.AppReleaseRoleStable, Weight: 100, UpstreamURL: targetURL(origin)}},
			}}}}}
	}
	persist := func(a model.PlatformArtifact) {
		t.Helper()
		body, err := json.Marshal(a.Content)
		if err != nil {
			t.Fatal(err)
		}
		exec(`INSERT INTO fugue_platform_artifacts
(id,artifact_kind,scope_key,generation,status,content_hash,content_json,created_at,updated_at)
VALUES ($1,$2,$3,$1,'validated',$1,$4,$5,$5)`, a.ID, a.ArtifactKind, a.ScopeKey, string(body), now)
	}
	makeParent := func(id string, child model.PlatformArtifact) model.PlatformArtifact {
		persist(child)
		a := model.PlatformArtifact{ID: id, ScopeKey: child.ScopeKey, ArtifactKind: model.PlatformArtifactKindReleaseSet,
			Content: map[string]any{"artifact_ids": []any{child.ID}}}
		persist(a)
		return a
	}
	old := makeChild("old-route", "global", "revision", true)
	oldParent := makeParent("old", old)
	next := makeChild("new-route", "global", "canonical", true)
	nextParent := makeParent("new", next)
	cell := makeParent("cell", makeChild("cell-route", "authority-cell:cell-example", "canonical", true))
	checkAdmission := func(parent, child model.PlatformArtifact, reject bool) {
		t.Helper()
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		err = pgRejectReboundReleaseOrigins(ctx, tx, parent, &storeProjection{PlatformArtifacts: []model.PlatformArtifact{child}})
		if (reject && !errors.Is(err, ErrConflict)) || (!reject && err != nil) {
			t.Fatalf("admission: reject=%t, got %v", reject, err)
		}
	}
	checkRetire := func(want string) {
		t.Helper()
		err := s.CheckAlignedRevisionUnreferenced(ctx, release)
		if (want == "" && err != nil) || (want != "" && (!errors.Is(err, ErrConflict) || !strings.Contains(err.Error(), want))) {
			t.Fatalf("retirement: want %q, got %v", want, err)
		}
	}
	active := func(root model.PlatformArtifact, channel string, at time.Time) {
		t.Helper()
		id := root.ID + "-" + channel
		lane := root.ScopeKey + "-" + channel
		exec(`INSERT INTO fugue_platform_artifact_releases(id,artifact_id,artifact_kind,scope_key,generation,release_channel,status,released_at,created_at,updated_at)
VALUES ($1,$2,'release_set',$3,$2,$4,'active',$5,$5,$5)`, id, root.ID, root.ScopeKey, channel, at)
		exec(`INSERT INTO fugue_platform_release_lanes (lane_key,artifact_kind,scope_key,release_channel,active_release_id,updated_at)
VALUES ($1,'release_set',$2,$3,$4,$5)`, lane, root.ScopeKey, channel, id, at)
	}
	checkAdmission(oldParent, old, false) // The promoted candidate is still the serving target.
	exec(`UPDATE fugue_app_releases SET service_name='canonical',deployment_name='canonical' WHERE id=$1`, release.ID)
	checkAdmission(oldParent, old, true) // Same release ID cannot authorize a different Service.
	checkAdmission(nextParent, next, false)
	disabled := makeChild("disabled", "global", "revision", false)
	checkAdmission(makeParent("disabled-parent", disabled), disabled, false)
	unweighted := makeChild("legacy", "global", "revision", true)
	routes := unweighted.Content["routes"].([]platformconfig.CompiledRoute)
	routes[0].UpstreamURL, routes[0].Upstreams = targetURL("revision"), nil
	checkAdmission(unweighted, unweighted, true)

	active(cell, "full", now)
	active(oldParent, "gray", now)
	checkRetire("global gray")
	active(nextParent, "full", now.Add(time.Second))
	checkRetire("") // The newer full supersedes the old gray.
	exec(`INSERT INTO fugue_platform_lkg_snapshots(id,artifact_id,artifact_kind,scope_key,generation,content_hash,expires_at,created_at,updated_at)
VALUES ('global-lkg',$1,'release_set','global',$1,$1,$2,$3,$3)`, oldParent.ID, now.Add(time.Hour), now)
	checkRetire("global rollback") // Healthy Edge/region traffic does not make this rollback safe.
	exec(`UPDATE fugue_platform_lkg_snapshots SET expires_at=$1 WHERE id='global-lkg'`, now.Add(-time.Hour))
	checkRetire("global rollback")
	exec(`UPDATE fugue_platform_lkg_snapshots SET artifact_id=$1,generation=$1,content_hash=$1 WHERE id='global-lkg'`, nextParent.ID)
	checkRetire("")
}
