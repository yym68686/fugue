package api

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestDeleteRuntimeRemovesOwnedOfflineRuntime(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Delete Runtime Owner")
	_, ownerKey := mustCreateAPIKey(t, s, tenant.ID, "runtime-owner", []string{"runtime.write"})
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "offline-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	if _, err := s.DetachRuntimeOwnership(runtimeObj.ID); err != nil {
		t.Fatalf("detach runtime ownership: %v", err)
	}

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := mustJSONRequest(t, server, http.MethodDelete, "/v1/runtimes/"+runtimeObj.ID, ownerKey, nil, http.StatusOK)

	var response struct {
		Deleted bool          `json:"deleted"`
		Runtime model.Runtime `json:"runtime"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Require(t, response.Deleted, "expected runtime delete response to be marked deleted")
	testkit.Requiref(t, response.Runtime.ID == runtimeObj.ID, "expected deleted runtime %q, got %q", runtimeObj.ID, response.Runtime.ID)
	if _, err := s.GetRuntime(runtimeObj.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected runtime to be deleted, got %v", err)
	}

	events, err := s.ListAuditEvents(tenant.ID, false, 0)
	mustNoErr(t, err)
	testkit.Requiref(t, len(events) == 1, "expected one audit event, got %+v", events)
	if events[0].Action != "runtime.delete" {
		t.Fatalf("expected runtime.delete audit event, got %q", events[0].Action)
	}
	if events[0].TargetID != runtimeObj.ID {
		t.Fatalf("expected delete audit target %q, got %q", runtimeObj.ID, events[0].TargetID)
	}
}

func TestDeleteRuntimeRequiresOwner(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	owner := mustCreateTenant(t, s, "Delete Owner")
	other := mustCreateTenant(t, s, "Delete Other")
	_, otherKey := mustCreateAPIKey(t, s, other.ID, "other-runtime-writer", []string{"runtime.write"})
	runtimeObj, _, err := s.CreateRuntime(owner.ID, "owner-offline-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	if _, err := s.DetachRuntimeOwnership(runtimeObj.ID); err != nil {
		t.Fatalf("detach runtime ownership: %v", err)
	}

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := mustJSONRequest(t, server, http.MethodDelete, "/v1/runtimes/"+runtimeObj.ID, otherKey, nil, http.StatusForbidden)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "only runtime owner can delete this server"), "expected owner-only error, got %s", recorder.Body.String())
}

func TestDeleteRuntimeReturnsConflictDetailsForReferencedOfflineRuntime(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Delete Runtime Blocked Owner")
	project := mustCreateProject(t, s, tenant.ID, "blocked-runtime", "blocked runtime project")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:   500,
		MemoryMebibytes: 1024,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}
	_, ownerKey := mustCreateAPIKey(t, s, tenant.ID, "runtime-owner", []string{"runtime.write"})
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "blocked-offline-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	if _, err := s.CreateApp(tenant.ID, project.ID, "blocked-app", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: runtimeObj.ID,
	}); err != nil {
		t.Fatalf("create app: %v", err)
	}
	if _, err := s.DetachRuntimeOwnership(runtimeObj.ID); err != nil {
		t.Fatalf("detach runtime ownership: %v", err)
	}

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := mustJSONRequest(t, server, http.MethodDelete, "/v1/runtimes/"+runtimeObj.ID, ownerKey, nil, http.StatusConflict)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "apps, services, or active operations"), "expected detailed conflict error, got %s", recorder.Body.String())
}
