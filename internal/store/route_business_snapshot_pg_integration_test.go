package store

import (
	"context"
	"database/sql"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestRouteBusinessSnapshotPostgresIsRepeatableAcrossBusinessWrites(t *testing.T) {
	s := billingBatchPGStore(t)
	tenant := billingBatchPGTenant(t, s)
	project := mustCreateProject(t, s, tenant.ID, "snapshot", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "snapshot-old", "", model.AppSpec{Image: "registry.example/image:v1", Ports: []int{8080}, Replicas: 1})
	mustNoErr(t, err)
	release, err := s.CreateAppRelease(model.AppRelease{TenantID: tenant.ID, AppID: app.ID, Role: model.AppReleaseRoleStable, Status: model.AppReleaseStatusServing, UpstreamURL: "http://old"})
	mustNoErr(t, err)
	testkit.NoErr(t, testkit.Err(s.seedTrafficPolicy(model.AppTrafficPolicy{TenantID: tenant.ID, AppID: app.ID, Mode: model.AppTrafficModeSingle, StableReleaseID: release.ID, StableWeight: 100})))
	opID := model.NewID("snapshot_deploy")
	testkit.NoErr(t, testkit.Err(s.db.Exec(`INSERT INTO fugue_operations (id,tenant_id,app_id,type,status,execution_mode,requested_by_type,requested_by_id,created_at,updated_at)
VALUES ($1,$2,$3,'deploy','running','managed','system','snapshot-test',now(),now())`, opID, tenant.ID, app.ID)))
	testkit.NoErr(t, testkit.Err(s.db.Exec(`UPDATE fugue_apps SET status_json=status_json || jsonb_build_object('phase','deployed','last_operation_id',$2::text) WHERE id=$1`, app.ID, opID)))
	ctx := context.Background()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	mustNoErr(t, err)
	defer tx.Rollback()
	var revision string
	mustNoErr(t, tx.QueryRowContext(ctx, `SELECT pg_current_snapshot()::text`).Scan(&revision))
	writer, err := s.db.BeginTx(ctx, nil)
	mustNoErr(t, err)
	defer writer.Rollback()
	testkit.NoErr(t, testkit.Err(writer.ExecContext(ctx, `UPDATE fugue_apps SET name='snapshot-new' WHERE id=$1`, app.ID)))
	testkit.NoErr(t, testkit.Err(writer.ExecContext(ctx, `UPDATE fugue_app_releases SET upstream_url='http://new' WHERE id=$1`, release.ID)))
	completed := time.Now().UTC()
	testkit.NoErr(t, testkit.Err(writer.ExecContext(ctx, `UPDATE fugue_operations SET status='completed', completed_at=$2 WHERE id=$1`, opID, completed)))
	app.Spec.Image = "registry.example/image:v2"
	testkit.NoErr(t, s.pgSyncStableReleaseForCompletedDeployTx(ctx, writer, app, model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec}, completed))
	mustNoErr(t, writer.Commit())
	old, err := readRouteBusinessSnapshotTx(ctx, tx)
	mustNoErr(t, err)
	testkit.Require(t, old.Revision == "postgres:"+revision, "snapshot revision changed")
	find := func(snapshot RouteBusinessSnapshot) (string, string) {
		var name, url string
		for _, a := range snapshot.Apps {
			if a.ID == app.ID {
				name = a.Name
			}
		}
		for _, r := range snapshot.Releases {
			if r.ID == release.ID {
				url = r.UpstreamURL
			}
		}
		return name, url
	}
	if name, url := find(old); name != "snapshot-old" || url != "http://old" {
		t.Fatalf("snapshot mixed commits: %s %s", name, url)
	}
	testkit.Requiref(t, !(len(old.Operations) != 1 || old.Operations[0].ID != opID || !old.Operations[0].ActiveDeploy()), "snapshot mixed operation completion with old serving inputs: %+v", old.Operations)
	mustNoErr(t, tx.Commit())
	current, err := s.CaptureRouteBusinessSnapshot(ctx)
	mustNoErr(t, err)
	if name, url := find(current); name != "snapshot-new" || url != "http://new" || !strings.HasPrefix(current.Revision, "postgres:") {
		t.Fatalf("new snapshot missed commit: %s %s", name, url)
	}
	var promoted model.AppRelease
	if len(current.TrafficPolicies) == 1 {
		for _, r := range current.Releases {
			if r.ID == current.TrafficPolicies[0].StableReleaseID {
				promoted = r
			}
		}
	}
	testkit.Requiref(t, !(len(current.Operations) != 1 || current.Operations[0].ID != opID || current.Operations[0].ActiveDeploy() || len(current.TrafficPolicies) != 1 || promoted.ID == release.ID || !current.Operations[0].SyncedStableRelease(current.TrafficPolicies[0], promoted)), "missing completed deploy and its automatic policy sync: ops=%+v policies=%+v", current.Operations, current.TrafficPolicies)
	testkit.NoErr(t, testkit.Err(s.db.Exec(`UPDATE fugue_app_traffic_policies SET updated_at=updated_at+interval '30 milliseconds' WHERE id=$1`, current.TrafficPolicies[0].ID)))
	legacy, err := s.CaptureRouteBusinessSnapshot(ctx)
	testkit.Requiref(t, !(err != nil || len(legacy.Operations) != 1), "legacy writer lost exact promotion evidence: %+v, %v", legacy.Operations, err)
	testkit.NoErr(t, testkit.Err(s.db.Exec(`UPDATE fugue_app_traffic_policies SET updated_by_type='api-key', updated_by_id='operator' WHERE id=$1`, current.TrafficPolicies[0].ID)))
	edited, err := s.CaptureRouteBusinessSnapshot(ctx)
	testkit.Requiref(t, !(err != nil || len(edited.Operations) != 0), "stale completion remained eligible after unrelated policy write: %+v, %v", edited.Operations, err)
}

func TestRouteBusinessSnapshotBindsSharedCertificateToDomainOwner(t *testing.T) {
	s := billingBatchPGStore(t)
	tenant := billingBatchPGTenant(t, s)
	project := mustCreateProject(t, s, tenant.ID, "snapshot", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "binding", "", model.AppSpec{Image: "registry.example/image:v1", Ports: []int{8080}, Replicas: 1})
	mustNoErr(t, err)
	host := "external.example.test"
	_, err = s.db.Exec(`INSERT INTO fugue_app_domains (hostname,tenant_id,app_id,status,dns_mode,tls_status,verified_at,created_at,updated_at)
    VALUES ($1,$2,$3,'verified','external','ready',now(),now(),now())`, host, tenant.ID, app.ID)
	mustNoErr(t, err)
	check := func(want bool) {
		t.Helper()
		snapshot, err := s.CaptureRouteBusinessSnapshot(context.Background())
		mustNoErr(t, err)
		if slices.Contains(snapshot.SharedCertificateHosts, host) != want {
			t.Fatalf("expected shared certificate registration=%t, got %v", want, snapshot.SharedCertificateHosts)
		}
	}
	check(false)
	_, err = s.db.Exec(`INSERT INTO fugue_edge_tls_certificates (hostname,tenant_id,app_id,certificate_pem,private_key_pem,created_at,updated_at)
    VALUES ($1,$2,'different','fixture','fixture',now(),now())`, host, tenant.ID)
	mustNoErr(t, err)
	check(false)
	_, err = s.db.Exec(`UPDATE fugue_edge_tls_certificates SET tenant_id='different',app_id=$2 WHERE hostname=$1`, host, app.ID)
	mustNoErr(t, err)
	check(false)
	_, err = s.db.Exec(`UPDATE fugue_edge_tls_certificates SET tenant_id=$2 WHERE hostname=$1`, host, tenant.ID)
	mustNoErr(t, err)
	check(true)
	_, err = s.db.Exec(`UPDATE fugue_app_domains SET tls_status='error',tls_ready_at=NULL WHERE hostname=$1`, host)
	mustNoErr(t, err)
	check(true)
}
