package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/storagerecovery"
	"fugue/internal/testkit"
)

func TestIndependentBackingServiceRecoveryRequiresAdminAndExactIntent(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "recovery-tenant")
	raiseManagedTestCap(t, s, tenant.ID)
	project := mustCreateProject(t, s, tenant.ID, "project", "")
	source, _, err := s.CreateRuntime(tenant.ID, "source", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	target, _, err := s.CreateRuntime(tenant.ID, "target", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	app, err := s.CreateApp(tenant.ID, project.ID, "worker", "", model.AppSpec{Image: "example.test/worker:v1", RuntimeID: source.ID, Replicas: 1})
	mustNoErr(t, err)
	service, err := s.CreateBackingService(tenant.ID, project.ID, "database", "", model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{RuntimeID: source.ID, StorageSize: "2Gi", StorageClassName: "source-local", Database: "test", User: "test", Password: "secret", Instances: 2, SynchronousReplicas: 1, FailoverTargetRuntimeID: target.ID}})
	mustNoErr(t, err)
	if _, err := s.BindBackingService(tenant.ID, app.ID, service.ID, "", nil); err != nil {
		t.Fatal(err)
	}
	_, key := mustCreateAPIKey(t, s, tenant.ID, "app-writer", []string{"app.write"})
	server := NewServer(s, auth.New(s, "bootstrap-test"), nil, ServerConfig{})
	path := "/v1/backing-services/" + service.ID + "/recover"
	intent := map[string]any{"target_runtime_id": target.ID, "target_node_name": "target-node", "storage_size": "10Gi", "storage_class_name": "target-network"}
	rec := mustJSONRequest(t, server, http.MethodPost, path, key, intent, http.StatusForbidden)
	rec = mustJSONRequest(t, server, http.MethodPost, path, "bootstrap-test", intent, http.StatusOK)
	if ops, err := s.ListOperationsByApp(tenant.ID, true, app.ID); err != nil || len(ops) != 0 {
		t.Fatalf("dry run mutated store: %+v %v", ops, err)
	}
	intent["dry_run"] = false
	var operationID string
	for i := 0; i < 2; i++ {
		rec = mustJSONRequest(t, server, http.MethodPost, path, "bootstrap-test", intent, http.StatusAccepted)
		var response struct {
			Operation model.Operation `json:"operation"`
		}
		mustNoErr(t, json.Unmarshal(rec.Body.Bytes(), &response))
		op := response.Operation
		testkit.Requiref(t, !(op.Type != storagerecovery.OperationType || op.AppID != app.ID || op.ServiceID != service.ID || op.TargetRuntimeID != target.ID), "wrong recovery operation: %+v", op)
		if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil || op.DesiredSpec.Postgres.StorageClassName != "target-network" || op.DesiredSpec.Postgres.StorageSize != "10Gi" {
			t.Fatalf("recovery destination lost: %+v", op.DesiredSpec)
		}
		if pg := op.DesiredSpec.Postgres; pg.Instances != 2 || pg.SynchronousReplicas != 1 || pg.FailoverTargetRuntimeID != source.ID {
			t.Fatalf("recovery silently downgraded HA or retained the destination as its own replica: %+v", pg)
		}
		testkit.Requiref(t, !(i > 0 && op.ID != operationID), "repeat created another operation: %s != %s", op.ID, operationID)
		operationID = op.ID
	}
	intent["storage_class_name"] = "another-target"
	rec = mustJSONRequest(t, server, http.MethodPost, path, "bootstrap-test", intent, http.StatusConflict)
}
