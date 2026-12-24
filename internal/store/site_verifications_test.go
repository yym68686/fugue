package store

import (
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestSiteVerificationDeleteQuarantineAndReuse(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "site-tenant")
	project := mustCreateProject(t, s, tenant.ID, "site-project", "")
	host := "owner.apps.example.test"
	spec := model.AppSpec{Image: "registry.example/app:v1", Ports: []int{8080}, Replicas: 1}
	owner := testkit.Must(s.CreateAppWithRoute(tenant.ID, project.ID, "owner", "", spec, model.AppRoute{Hostname: host}))(t)
	ctx := t.Context()
	value := "google-site-verification=synthetic_0123456789"
	mustNoErr(t, s.ChangeSiteVerification(ctx, owner, value, ""))
	if err := s.CheckSiteAssignment("child." + host); !errors.Is(err, ErrConflict) {
		t.Fatal("descendant not protected", err)
	}
	_, err := s.db.Exec(`INSERT INTO fugue_project_route_tables(project_id,tenant_id,domains_json,entrypoints_json,created_at,updated_at)
 VALUES($1,$2,'[]',jsonb_build_array(jsonb_build_object('domain',$3::text)),now(),now())`, project.ID, tenant.ID, host)
	if !errors.Is(mapDBErr(err), ErrConflict) {
		t.Fatal("direct project entrypoint must respect hostname reservation", err)
	}
	_, err = s.db.Exec(`UPDATE fugue_apps SET status_json=status_json||'{"phase":"deleting"}'::jsonb WHERE id=$1`, owner.ID)
	mustNoErr(t, err)
	v := testkit.Must(s.NextSiteWithdrawal(ctx))(t)
	if v.Value != value || v.AppID != owner.ID {
		t.Fatal("wrong withdrawal")
	}
	_, err = s.db.Exec("DELETE FROM fugue_apps WHERE id=$1", owner.ID)
	mustNoErr(t, err)
	mustNoErr(t, s.ObserveSiteWithdrawal(ctx, v, true))
	if !errors.Is(s.CheckSiteAssignment(host), ErrConflict) {
		t.Fatal("first absence released hostname early")
	}
	afterHold := func() SiteVerification {
		t.Helper()
		_, err := s.db.Exec(`UPDATE fugue_site_verifications SET absent_since=now()-interval '25 hours',check_after=now() WHERE id=$1`, v.ID)
		mustNoErr(t, err)
		return testkit.Must(s.NextSiteWithdrawal(ctx))(t)
	}
	old := afterHold()
	mustNoErr(t, s.ObserveSiteWithdrawal(ctx, old, false))
	mustNoErr(t, s.ObserveSiteWithdrawal(ctx, old, true))
	if !errors.Is(s.CheckSiteAssignment(host), ErrConflict) {
		t.Fatal("stale observation released hostname")
	}
	mustNoErr(t, s.ObserveSiteWithdrawal(ctx, afterHold(), true))
	mustNoErr(t, s.CheckSiteAssignment(host))
	next := testkit.Must(s.CreateAppWithRoute(tenant.ID, project.ID, "next", "", spec, model.AppRoute{Hostname: host}))(t)
	rows, shared, err := s.SiteVerifications(ctx, next)
	if err != nil || shared || len(rows) != 0 {
		t.Fatalf("reassignment inherited previous verification: %v %v %v", rows, shared, err)
	}
}
