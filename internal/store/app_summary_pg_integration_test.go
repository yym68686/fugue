package store

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAppSummaryPostgresPreservesReadFieldsAndFullConfiguration(t *testing.T) {
	s := billingBatchPGStore(t)
	tenant := billingBatchPGTenant(t, s)
	project := mustCreateProject(t, s, tenant.ID, "summary", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "summary", "", model.AppSpec{Image: "registry.example/app:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID, Resources: &model.ResourceSpec{CPUMilliCores: 250, MemoryMebibytes: 512}})
	mustNoErr(t, err)
	spec := app.Spec
	spec.Env = map[string]string{"TOKEN": "private"}
	spec.Files = []model.AppFile{{Path: "/config", Content: strings.Repeat("value", 10000), Secret: true}}
	spec.Command = []string{"run"}
	spec.Args = []string{"--serve"}
	raw, _ := json.Marshal(spec)
	if _, err := s.db.Exec(`UPDATE fugue_apps SET spec_json=$2 WHERE id=$1`, app.ID, raw); err != nil {
		t.Fatal(err)
	}
	full, err := s.ListApps(tenant.ID, false)
	testkit.Require(t, !(err != nil || len(full) != 1), err)
	summary, err := s.ListAppSummaries(tenant.ID, false, true)
	testkit.Require(t, !(err != nil || len(summary) != 1), err)
	testkit.Require(t, reflect.DeepEqual(summary[0], AppReadSummary(full[0])), "summary changed retained app fields")
	measured, timing, err := s.ListAppSummariesWithTiming(tenant.ID, false, true)
	testkit.Requiref(t, !(err != nil || !reflect.DeepEqual(measured, summary)), "measured read changed response: %v", err)
	testkit.Requiref(t, !(timing.Query <= 0 || timing.Rows <= 0 || timing.Decode <= 0 || timing.Services <= 0), "missing read stages: %+v", timing)
	testkit.Require(t, !(full[0].Spec.Env["TOKEN"] != "private" || len(full[0].Spec.Files[0].Content) != 50000), "summary mutated full configuration")
	foreign, err := s.ListAppSummaries("foreign", false, true)
	testkit.Require(t, !(err != nil || len(foreign) != 0), "summary crossed tenant boundary")
	deleted, err := s.CreateApp(tenant.ID, project.ID, "retired-worker", "", app.Spec)
	mustNoErr(t, err)
	deletedStatus, _ := json.Marshal(model.AppStatus{Phase: "deleted"})
	if _, err := s.db.Exec(`UPDATE fugue_apps SET status_json=$2 WHERE id=$1`, deleted.ID, deletedStatus); err != nil {
		t.Fatal(err)
	}
	visible, visibleTiming, err := s.ListAppSummariesWithTiming(tenant.ID, false, false)
	testkit.Requiref(t, !(err != nil || len(visible) != 1 || visible[0].ID != app.ID || visibleTiming.Rows <= 0), "deleted tombstone entered visible summary: apps=%+v timing=%+v err=%v", visible, visibleTiming, err)
	deletedMetadata, err := s.pgListDeletedAppsMetadata(tenant.ID, false)
	testkit.Requiref(t, !(err != nil || len(deletedMetadata) != 1 || deletedMetadata[0].ID != deleted.ID), "visible filter removed deleted-app metadata: apps=%+v err=%v", deletedMetadata, err)
	if _, err := s.db.Exec(`UPDATE fugue_apps SET spec_json='null'::jsonb WHERE id=$1`, app.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ListAppSummaries(tenant.ID, false, false); err != nil {
		t.Fatalf("JSON-null config failed: %v", err)
	}
}
