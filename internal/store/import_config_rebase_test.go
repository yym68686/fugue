package store

import (
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"reflect"
	"testing"
)

func TestImportDeployPreservesInterveningConfiguration(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "configuration isolation")
	project := mustCreateProject(t, s, tenant.ID, "site", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "site", "", model.AppSpec{Image: "registry.example/site:old", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID, Env: map[string]string{"EDIT": "before", "REMOVE": "before", "KEEP": "before"}})
	mustNoErr(t, err)
	requested := *cloneAppSpec(&app.Spec)
	requested.Env["BUILD_SETTING"] = "requested"
	parent, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeImport, DesiredSpec: &requested, DesiredSource: &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/site:new"}})
	mustNoErr(t, err)
	testkit.Require(t, !(parent.ConfigBaseSpec == nil || !reflect.DeepEqual(*parent.ConfigBaseSpec, app.Spec)), "import did not capture its acceptance-time config")
	changed := *cloneAppSpec(&app.Spec)
	changed.Env["EDIT"] = "after"
	changed.Env["NEW"] = "after"
	delete(changed.Env, "REMOVE")
	changed.Replicas = 2
	configOp, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &changed})
	mustNoErr(t, err)
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperation(configOp.ID, "", "configuration recovered")))
	built := *cloneAppSpec(parent.DesiredSpec)
	built.Image = "registry.example/site@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	built.RestartToken = "restart_new"
	deploy, err := s.CreateDeployOperationAfterImport(parent.ID, model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &built, DesiredSource: parent.DesiredSource})
	mustNoErr(t, err)
	if got := testkit.Must(s.ImportForDeploy(t.Context(), deploy))(t); got != parent.ID {
		t.Fatalf("new deployment linked to %q, want import %q", got, parent.ID)
	}
	if got := testkit.Must(s.ImportForDeploy(t.Context(), configOp))(t); got != "" {
		t.Fatalf("unrelated deployment linked to %q", got)
	}
	foreign := deploy
	foreign.TenantID = "other"
	if got := testkit.Must(s.ImportForDeploy(t.Context(), foreign))(t); got != "" {
		t.Fatalf("lookup returned another tenant's import %q", got)
	}
	wantEnv := map[string]string{"EDIT": "after", "NEW": "after", "KEEP": "before", "BUILD_SETTING": "requested"}
	if !reflect.DeepEqual(deploy.DesiredSpec.Env, wantEnv) || deploy.DesiredSpec.Replicas != 2 {
		t.Fatal("build reverted intervening environment or replica changes")
	}
	if deploy.DesiredSpec.Image != built.Image || deploy.DesiredSpec.RestartToken != "restart_new" {
		t.Fatal("merge lost the new image or restart token")
	}
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperation(deploy.ID, "", "built artifact activated")))
	current, err := s.GetApp(app.ID)
	testkit.Requiref(t, !(err != nil || !reflect.DeepEqual(current.Spec.Env, wantEnv)), "wrong persisted configuration: %+v %v", current.Spec.Env, err)
	storedParent, err := s.GetOperation(parent.ID)
	testkit.Require(t, !(err != nil || storedParent.ConfigBaseSpec.Env["EDIT"] != "before"), "rebase mutated the immutable baseline")
}

func TestImportConfigRebaseNestedDeletionAndImmutableInputs(t *testing.T) {
	base := model.AppSpec{Image: "old", Env: map[string]string{"A": "old"}, Resources: &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 128}}
	desired := *cloneAppSpec(&base)
	desired.Image = "new"
	desired.Resources.MemoryMebibytes = 256
	desired.Env["B"] = "build"
	current := *cloneAppSpec(&base)
	current.Resources.CPUMilliCores = 200
	current.Env = nil
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired}
	mustNoErr(t, rebaseImportDeployConfiguration(&op, model.App{Spec: current}, &base))
	testkit.Requiref(t, !(op.DesiredSpec.Env != nil || op.DesiredSpec.Resources.CPUMilliCores != 200 || op.DesiredSpec.Resources.MemoryMebibytes != 256 || op.DesiredSpec.Image != "new"), "wrong nested rebase: %+v", op.DesiredSpec)
	testkit.Require(t, !(base.Resources.CPUMilliCores != 100 || desired.Env["B"] != "build" || desired.Resources.CPUMilliCores != 100), "rebase mutated inputs")
}

func TestImportConfigurationBaselinePostgres(t *testing.T) {
	s := billingBatchPGStore(t)
	tenant := billingBatchPGTenant(t, s)
	project := mustCreateProject(t, s, tenant.ID, "config", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "config", "", model.AppSpec{Image: "registry.example/config:old", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID, Env: map[string]string{"CONFIG": "old"}})
	mustNoErr(t, err)
	parent, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeImport, DesiredSpec: cloneAppSpec(&app.Spec), DesiredSource: &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/config:new"}})
	mustNoErr(t, err)
	parent, err = s.GetOperation(parent.ID)
	testkit.Requiref(t, !(err != nil || parent.ConfigBaseSpec == nil || parent.ConfigBaseSpec.Env["CONFIG"] != "old"), "missing persisted acceptance baseline: %v", err)
	changed := *cloneAppSpec(&app.Spec)
	changed.Env["CONFIG"] = "recovered"
	raw, _ := json.Marshal(changed)
	testkit.NoErr(t, testkit.Err(s.db.Exec(`UPDATE fugue_apps SET spec_json=$2 WHERE id=$1`, app.ID, raw)))
	built := *cloneAppSpec(parent.DesiredSpec)
	built.Image = "registry.example/config:new"
	deploy, err := s.CreateDeployOperationAfterImport(parent.ID, model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &built})
	mustNoErr(t, err)
	deploy, err = s.GetOperation(deploy.ID)
	testkit.Requiref(t, !(err != nil || deploy.DesiredSpec.Env["CONFIG"] != "recovered" || deploy.DesiredSpec.Image != built.Image), "stale persisted deployment: %+v %v", deploy.DesiredSpec, err)
	// Legacy persisted operations use both SQL NULL and JSON null. Removing a
	// private envelope field must never apply jsonb deletion to a scalar.
	testkit.NoErr(t, testkit.Err(s.db.Exec(`UPDATE fugue_operations SET desired_source_json='null'::jsonb WHERE id=$1`, deploy.ID)))
	images, err := s.ListImageOperationsByApps(tenant.ID, false, []string{app.ID})
	testkit.Requiref(t, !(err != nil || len(images[app.ID]) != 2), "image history failed with JSON-null source: %d %v", len(images[app.ID]), err)
	for _, operation := range images[app.ID] {
		testkit.Require(t, operation.ConfigBaseSpec == nil, "image history retained configuration baseline")
	}
}

func TestQueuedBuildDeployRebasesAfterScaleAndEnvironmentComplete(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	testQueuedBuildRebase(t, s)
}

func TestQueuedBuildDeployRebasesPostgres(t *testing.T) {
	testQueuedBuildRebase(t, billingBatchPGStore(t))
}

func testQueuedBuildRebase(t *testing.T, s *Store) {
	t.Helper()
	tenant := mustCreateTenant(t, s, model.NewID("queued_build_merge"))
	project := mustCreateProject(t, s, tenant.ID, "queued", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "queued", "", model.AppSpec{Image: "registry.example/app:old", RuntimeID: model.DefaultManagedRuntimeID, Ports: []int{8080}, Replicas: 1, Env: map[string]string{"EDIT": "old", "REMOVE": "old"}})
	mustNoErr(t, err)
	parent, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeImport, DesiredSpec: cloneAppSpec(&app.Spec), DesiredSource: &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/app:new"}})
	mustNoErr(t, err)
	built := cloneAppSpec(&app.Spec)
	built.Image = "registry.example/app:new"
	deploy, err := s.CreateDeployOperationAfterImport(parent.ID, model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: built, DesiredSource: parent.DesiredSource})
	mustNoErr(t, err)
	testkit.Require(t, deploy.ConfigBaseSpec != nil, "queued deployment lost configuration baseline")
	replicas := 2
	scale, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeScale, DesiredReplicas: &replicas})
	mustNoErr(t, err)
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperation(scale.ID, "", "scaled")))
	live, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	edited := cloneAppSpec(&live.Spec)
	edited.Env["EDIT"] = "new"
	delete(edited.Env, "REMOVE")
	edit, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: edited})
	mustNoErr(t, err)
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperation(edit.ID, "", "edited")))
	merged, err := s.RebaseDeployOperationForExecution(deploy.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(merged.DesiredSpec.Replicas != 2 || merged.DesiredSpec.Env["EDIT"] != "new" || merged.DesiredSpec.Env["REMOVE"] != "" || merged.DesiredSpec.Image != built.Image), "queued artifact reverted config: %+v", merged.DesiredSpec)
	again, err := s.RebaseDeployOperationForExecution(deploy.ID)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(again.DesiredSpec, merged.DesiredSpec)), "rebase is not idempotent", err)
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperation(deploy.ID, "", "activated")))
	final, err := s.GetApp(app.ID)
	testkit.Require(t, !(err != nil || final.Spec.Replicas != 2 || final.Spec.Env["EDIT"] != "new" || final.Spec.Image != built.Image), "completion lost merged intent", err)
	if _, err = s.RebaseDeployOperationForExecution(deploy.ID); err != ErrConflict {
		t.Fatal("completed operation was reopened", err)
	}
}

func TestQueuedConfigurationKeepsCurrentArtifactAndConflictsOnCompetingImage(t *testing.T) {
	base := model.AppSpec{Image: "old", Env: map[string]string{"EDIT": "old"}}
	current := model.App{Spec: model.AppSpec{Image: "current", Env: map[string]string{"EDIT": "old"}}, Source: &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "current"}}
	requested := model.AppSpec{Image: "old", Env: map[string]string{"EDIT": "new"}}
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &requested}
	if e := rebaseImportDeployConfiguration(&op, current, &base); e != nil {
		t.Fatal(e)
	}
	testkit.Requiref(t, !(op.DesiredSpec.Image != "current" || op.DesiredSpec.Env["EDIT"] != "new" || op.DesiredSource.ImageRef != "current"), "wrong artifact merge: %+v", op)
	competing := model.AppSpec{Image: "competing"}
	op.DesiredSpec = &competing
	testkit.Equal(t, rebaseImportDeployConfiguration(&op, current, &base), ErrConflict)
}
