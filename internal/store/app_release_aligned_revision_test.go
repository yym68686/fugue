package store

import (
	"context"
	"encoding/json"
	"testing"

	"fugue/internal/model"
	retirement "fugue/internal/releaseretirement/contract"
	"fugue/internal/testkit"
)

func TestAlignedReleaseRevisionContractKeepsServingRelease(t *testing.T) {
	r := model.AppRelease{Role: model.AppReleaseRoleStable, Status: model.AppReleaseStatusServing,
		DeploymentName: "canonical", ServiceName: "canonical", RevisionWorkload: &model.AppReleaseWorkload{DeploymentName: "original", ServiceName: "original"}}
	testkit.Require(t, !(retirement.AwaitingDrain(r) || !retirement.HasAlignedRevision(r)), "workload withdrawal was confused with release retirement")
	for _, scenario := range []string{"same_target", "same_service", "not_serving", "unbound", "empty_target"} {
		copy := r
		switch scenario {
		case "same_target":
			copy.DeploymentName = copy.RevisionWorkload.DeploymentName
		case "same_service":
			copy.ServiceName = copy.RevisionWorkload.ServiceName
		case "not_serving":
			copy.Role = model.AppReleaseRoleCandidate
		case "unbound":
			copy.RevisionWorkload = nil
		case "empty_target":
			copy.DeploymentName = ""
		}
		testkit.Require(t, !retirement.HasAlignedRevision(copy), "unsafe aligned revision discovered", scenario)
	}
}

func TestAlignedReleaseRevisionPostgresDiscovery(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := billingBatchPGTenant(t, s)
	project := mustCreateProject(t, s, tenant.ID, "aligned", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "aligned", "", model.AppSpec{Image: "registry.example/app:v1", RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1, Ports: []int{8080}})
	mustNoErr(t, err)
	binding, _ := json.Marshal(model.AppReleaseWorkload{DeploymentName: "original", ServiceName: "original"})
	// Seed immutable historical provenance without manufacturing a running
	// operation; discovery must depend on facts, not executable snapshots.
	if _, err := s.db.Exec(`INSERT INTO fugue_app_releases(id,tenant_id,app_id,role,status,deployment_name,service_name,revision_workload_json,created_at,updated_at) VALUES($1,$2,$3,'stable','serving','canonical','canonical',$4,now(),now())`, model.NewID("aligned"), tenant.ID, app.ID, binding); err != nil {
		t.Fatal(err)
	}
	targets, err := s.ListAppReleaseRetirementTargets(context.Background())
	mustNoErr(t, err)
	count := 0
	for _, target := range targets {
		if target.AppID == app.ID && target.TenantID == tenant.ID {
			count++
		}
	}
	testkit.Require(t, count == 1, "Postgres omitted aligned stable original workload", targets)
	if _, err := s.db.Exec(`UPDATE fugue_app_releases SET service_name='original' WHERE app_id=$1`, app.ID); err != nil {
		t.Fatal(err)
	}
	targets, err = s.ListAppReleaseRetirementTargets(context.Background())
	mustNoErr(t, err)
	for _, target := range targets {
		testkit.Require(t, target.AppID != app.ID, "Postgres queued a release whose Service still uses the original workload")
	}
}
