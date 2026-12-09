package api

import (
	"encoding/json"
	"net/http"
	"sync"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/storagerecovery"
	"fugue/internal/testkit"
)

func TestDatabaseRecoveryAuthorizationDryRunAndIdempotency(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "recovery-test")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	rt, _, err := s.CreateRuntime(tenant.ID, "worker", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, key := mustCreateAPIKey(t, s, tenant.ID, "app-writer", []string{"app.write"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "example.test/app:v1", RuntimeID: rt.ID, Replicas: 1, Postgres: &model.AppPostgresSpec{Database: "demo", RuntimeID: rt.ID, StorageSize: "20Gi", Instances: 1}})
	mustNoErr(t, err)
	server := NewServer(s, auth.New(s, "bootstrap-test"), nil, ServerConfig{})
	path := "/v1/apps/" + app.ID + "/database/recover"
	mustJSONRequest(t, server, http.MethodPost, path, key, map[string]any{"dry_run": false}, http.StatusForbidden)
	mustJSONRequest(t, server, http.MethodPost, path, "bootstrap-test", map[string]any{}, http.StatusOK)
	ops, err := s.ListOperationsByApp(tenant.ID, true, app.ID)
	testkit.Requiref(t, !(err != nil || len(ops) != 0), "dry run mutated state: %v %v", ops, err)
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
		testkit.Requiref(t, result.code == http.StatusAccepted, "apply: %d %s", result.code, result.body)
		var response struct {
			Operation model.Operation `json:"operation"`
			Resumed   bool            `json:"resumed"`
		}
		mustNoErr(t, json.Unmarshal(result.body, &response))
		testkit.Requiref(t, !(response.Operation.ID == "" || response.Operation.Type != storagerecovery.OperationType), "unexpected operation type %s", response.Operation.Type)
		testkit.Require(t, !(operationID != "" && response.Operation.ID != operationID), "retry created a second recovery")
		operationID = response.Operation.ID
		if !response.Resumed {
			accepted++
		}
	}
	testkit.Requiref(t, accepted == 1, "expected one initial acceptance, got %d", accepted)
	ops, err = s.ListOperationsByApp(tenant.ID, true, app.ID)
	testkit.Requiref(t, !(err != nil || len(ops) != 1 || ops[0].ID != operationID), "recovery operation was not unique: %v %v", ops, err)
	events, err := s.ListAuditEvents(tenant.ID, false, 100)
	mustNoErr(t, err)
	recoveryAudits := 0
	for _, event := range events {
		if event.Action == "app.database_recover" && event.TargetID == operationID {
			recoveryAudits++
		}
	}
	testkit.Requiref(t, recoveryAudits == 1, "expected one recovery acceptance audit, got %d", recoveryAudits)
	mustJSONRequest(t, server, http.MethodPost, path, "bootstrap-test", map[string]any{"dry_run": false, "target_node_name": "different-node"}, http.StatusConflict)
}
