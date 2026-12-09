package store

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func routeBusinessExecutionFixture() model.App {
	return model.App{ID: "route-app", TenantID: "tenant", Spec: model.AppSpec{
		Image: "registry.example/app:v1", Ports: []int{8080}, Replicas: 2, RuntimeID: "runtime",
		Env:          map[string]string{model.AppEdgeRequestBodyPoliciesEnv: `[{"name":"upload"}]`, "CONFIG": "retained"},
		GeneratedEnv: map[string]model.AppGeneratedEnvSpec{"GENERATED": {Generate: "random", Length: 32}},
		Files:        []model.AppFile{{Path: "/config", Content: strings.Repeat("private-file", 100000), Secret: true}},
		Command:      []string{"run"}, Args: []string{"--serve"},
	}}
}

func assertRouteExecutionProjection(t *testing.T, got, full model.App) {
	t.Helper()
	testkit.Require(t, !(len(got.Spec.Files) != 0 || len(got.Spec.GeneratedEnv) != 0 || len(got.Spec.Command) != 0 || len(got.Spec.Args) != 0), "compiler app view kept execution payload")
	want := full
	want.Spec.Files, want.Spec.GeneratedEnv, want.Spec.Command, want.Spec.Args = nil, nil, nil, nil
	testkit.Require(t, reflect.DeepEqual(got.Spec, want.Spec), "compiler app view changed retained fields")
	testkit.Require(t, got.Spec.Env[model.AppEdgeRequestBodyPoliciesEnv] == full.Spec.Env[model.AppEdgeRequestBodyPoliciesEnv], "route request-body constraint was omitted")
}

func TestRouteBusinessSnapshotPostgresOmitsExecutionPayloadAndRetainsRouteEnvironment(t *testing.T) {
	s := billingBatchPGStore(t)
	tenant := billingBatchPGTenant(t, s)
	project := mustCreateProject(t, s, tenant.ID, "route-projection", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "route-projection", "", model.AppSpec{Image: "registry.example/app:v1", Ports: []int{8080}, Replicas: 1})
	mustNoErr(t, err)
	spec := routeBusinessExecutionFixture().Spec
	raw, err := json.Marshal(spec)
	mustNoErr(t, err)
	if _, err = s.db.Exec(`UPDATE fugue_apps SET spec_json=$2 WHERE id=$1`, app.ID, raw); err != nil {
		t.Fatal(err)
	}
	full, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	snapshot, err := s.CaptureRouteBusinessSnapshot(context.Background())
	mustNoErr(t, err)
	var got *model.App
	for i := range snapshot.Apps {
		if snapshot.Apps[i].ID == app.ID {
			got = &snapshot.Apps[i]
		}
	}
	testkit.Require(t, got != nil, "app missing")
	assertRouteExecutionProjection(t, *got, full)
	// Read the actual SQL projection, before scanApp or normalize can discard
	// fields, so this also guards the database-to-API transfer reduction.
	var projected []byte
	mustNoErr(t, s.db.QueryRow(`SELECT spec_json FROM (SELECT `+routeBusinessAppSelectColumns+` FROM fugue_apps WHERE id=$1) projected`, app.ID).Scan(&projected))
	var projectedSpec model.AppSpec
	mustNoErr(t, json.Unmarshal(projected, &projectedSpec))
	assertRouteExecutionProjection(t, model.App{Spec: projectedSpec}, model.App{Spec: spec})
	testkit.Requiref(t, len(projected)*100 < len(raw), "large execution payload crossed SQL projection: %d of %d bytes", len(projected), len(raw))
	t.Logf("spec SQL result: %d -> %d bytes", len(raw), len(projected))
	var persisted []byte
	mustNoErr(t, s.db.QueryRow(`SELECT spec_json FROM fugue_apps WHERE id=$1`, app.ID).Scan(&persisted))
	var retained model.AppSpec
	if err := json.Unmarshal(persisted, &retained); err != nil || !reflect.DeepEqual(retained, spec) {
		t.Fatal("configuration mutation", err)
	}
	for _, tc := range []struct {
		name, spec string
		valid      bool
	}{
		{"null", `null`, true},
		{"empty object", `{}`, true},
		{"array", `[]`, false},
		{"scalar", `"invalid"`, false},
		{"invalid route environment", `{"env":42}`, false},
		{"invalid ports", `{"ports":"invalid"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := s.db.Exec(`UPDATE fugue_apps SET spec_json=$2 WHERE id=$1`, app.ID, tc.spec); err != nil {
				t.Fatal(err)
			}
			full, fullErr := s.GetApp(app.ID)
			snapshot, snapshotErr := s.CaptureRouteBusinessSnapshot(context.Background())
			testkit.Requiref(t, !((fullErr == nil) != tc.valid || (snapshotErr == nil) != tc.valid), "decoder behavior changed: full=%v snapshot=%v", fullErr, snapshotErr)
			if !tc.valid {
				testkit.Require(t, !(snapshot.Revision != "" || len(snapshot.Apps) != 0), "failed capture returned a partial snapshot")
				return
			}
			for _, projected := range snapshot.Apps {
				if projected.ID == app.ID {
					assertRouteExecutionProjection(t, projected, full)
					return
				}
			}
			t.Fatal("valid app missing")
		})
	}
}
