package store

import (
	"reflect"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestReleaseMetadataPostgresPreservesFactsAndFullConfig(t *testing.T) {
	s := billingBatchPGStore(t)
	tenant := billingBatchPGTenant(t, s)
	project := mustCreateProject(t, s, tenant.ID, "release", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "release", "", model.AppSpec{Image: "registry.example/release:v1", RuntimeID: model.DefaultManagedRuntimeID, Ports: []int{8080}, Replicas: 1})
	mustNoErr(t, err)
	release, err := s.CreateAppRelease(model.AppRelease{TenantID: tenant.ID, AppID: app.ID, Role: model.AppReleaseRoleStable, Status: model.AppReleaseStatusServing, ResolvedImageRef: app.Spec.Image, DeploymentName: "release", SpecSnapshot: &model.AppSpec{Env: map[string]string{"PRIVATE": "config"}}})
	mustNoErr(t, err)
	filter := model.AppReleaseFilter{TenantID: tenant.ID, AppID: app.ID, ActiveOnly: true}
	full, err := s.ListAppReleases(filter)
	testkit.Require(t, !(err != nil || len(full) != 1), err)
	metadata, err := s.ListAppReleaseMetadata(filter)
	testkit.Require(t, !(err != nil || len(metadata) != 1), err)
	want := full[0]
	want.SpecSnapshot = nil
	testkit.Require(t, reflect.DeepEqual(metadata[0], want), "metadata changed release facts")
	stored, err := s.GetAppRelease(tenant.ID, false, release.ID)
	testkit.Require(t, !(err != nil || stored.SpecSnapshot.Env["PRIVATE"] != "config"), "metadata reader altered rollback config")
}
