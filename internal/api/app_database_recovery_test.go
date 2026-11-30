package api

import (
	"encoding/json"
	"net/http"
	"sync"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/storagerecovery"
)

func TestDatabaseRecoveryAuthorizationDryRunAndIdempotency(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatal(err)
	}
	tenant, err := s.CreateTenant("recovery-test")
	if err != nil {
		t.Fatal(err)
	}
	project, err := s.CreateProject(tenant.ID, "demo", "")
	if err != nil {
		t.Fatal(err)
	}
	rt, _, err := s.CreateRuntime(tenant.ID, "worker", model.RuntimeTypeManagedOwned, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, key, err := s.CreateAPIKey(tenant.ID, "app-writer", []string{"app.write"})
	if err != nil {
		t.Fatal(err)
	}
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "example.test/app:v1", RuntimeID: rt.ID, Replicas: 1, Postgres: &model.AppPostgresSpec{Database: "demo", RuntimeID: rt.ID, StorageSize: "20Gi", Instances: 1}})
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer(s, auth.New(s, "bootstrap-test"), nil, ServerConfig{})
	path := "/v1/apps/" + app.ID + "/database/recover"
	rec := performJSONRequest(t, server, http.MethodPost, path, key, map[string]any{"dry_run": false})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("app writer could grow host storage: %d %s", rec.Code, rec.Body.String())
	}
	rec = performJSONRequest(t, server, http.MethodPost, path, "bootstrap-test", map[string]any{})
	if rec.Code != http.StatusOK {
		t.Fatalf("default dry run: %d %s", rec.Code, rec.Body.String())
	}
	ops, err := s.ListOperationsByApp(tenant.ID, true, app.ID)
	if err != nil || len(ops) != 0 {
		t.Fatalf("dry run mutated state: %v %v", ops, err)
	}
	type result struct {
		code int
		body []byte
	}
	const calls = 8
	responses := make(chan result, calls)
	start := make(chan struct{})
	var inFlight sync.WaitGroup
	for range calls {
		inFlight.Go(func() {
			<-start
			response := performJSONRequest(t, server, http.MethodPost, path, "bootstrap-test", map[string]any{"dry_run": false})
			responses <- result{response.Code, response.Body.Bytes()}
		})
	}
	close(start)
	inFlight.Wait()
	close(responses)
	var operationID string
	accepted := 0
	for result := range responses {
		if result.code != http.StatusAccepted {
			t.Fatalf("apply: %d %s", result.code, result.body)
		}
		var response struct {
			Operation model.Operation `json:"operation"`
			Resumed   bool            `json:"resumed"`
		}
		if err := json.Unmarshal(result.body, &response); err != nil {
			t.Fatal(err)
		}
		if response.Operation.ID == "" || response.Operation.Type != storagerecovery.OperationType {
			t.Fatalf("unexpected operation type %s", response.Operation.Type)
		}
		if operationID != "" && response.Operation.ID != operationID {
			t.Fatal("retry created a second recovery")
		}
		operationID = response.Operation.ID
		if !response.Resumed {
			accepted++
		}
	}
	if accepted != 1 {
		t.Fatalf("expected one initial acceptance, got %d", accepted)
	}
	ops, err = s.ListOperationsByApp(tenant.ID, true, app.ID)
	if err != nil || len(ops) != 1 || ops[0].ID != operationID {
		t.Fatalf("recovery operation was not unique: %v %v", ops, err)
	}
	events, err := s.ListAuditEvents(tenant.ID, false, 100)
	if err != nil {
		t.Fatal(err)
	}
	recoveryAudits := 0
	for _, event := range events {
		if event.Action == "app.database_recover" && event.TargetID == operationID {
			recoveryAudits++
		}
	}
	if recoveryAudits != 1 {
		t.Fatalf("expected one recovery acceptance audit, got %d", recoveryAudits)
	}
	rec = performJSONRequest(t, server, http.MethodPost, path, "bootstrap-test", map[string]any{"dry_run": false, "target_node_name": "different-node"})
	if rec.Code != http.StatusConflict {
		t.Fatalf("changed intent adopted wrong operation: %d", rec.Code)
	}
}
