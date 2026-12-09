package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestProjectRuntimeReservationRequiresRuntimeReserveScope(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Runtime Reservation API Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	runtimeObj, _, err := stateStore.CreateRuntime(tenant.ID, "tenant-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, projectWriter := mustCreateAPIKey(t, stateStore, tenant.ID, "project-writer", []string{"project.write"})
	_, runtimeReserver := mustCreateAPIKey(t, stateStore, tenant.ID, "runtime-reserver", []string{"runtime.reserve"})
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})

	forbiddenReq := httptest.NewRequest(http.MethodPost, "/v1/projects/"+project.ID+"/runtime-reservations", strings.NewReader(`{"runtime_id":"`+runtimeObj.ID+`"}`))
	forbiddenReq.Header.Set("Authorization", "Bearer "+projectWriter)
	forbiddenReq.Header.Set("Content-Type", "application/json")
	forbiddenRecorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(forbiddenRecorder, forbiddenReq)
	mustStatus(t, forbiddenRecorder, http.StatusForbidden)

	reserveReq := httptest.NewRequest(http.MethodPost, "/v1/projects/"+project.ID+"/runtime-reservations", strings.NewReader(`{"runtime_id":"`+runtimeObj.ID+`"}`))
	reserveReq.Header.Set("Authorization", "Bearer "+runtimeReserver)
	reserveReq.Header.Set("Content-Type", "application/json")
	reserveRecorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(reserveRecorder, reserveReq)
	mustStatus(t, reserveRecorder, http.StatusCreated)
	var reserveResponse struct {
		RuntimeReservation model.ProjectRuntimeReservation `json:"runtime_reservation"`
	}
	mustNoErr(t, json.Unmarshal(reserveRecorder.Body.Bytes(), &reserveResponse))
	testkit.Requiref(t, !(reserveResponse.RuntimeReservation.RuntimeID != runtimeObj.ID || reserveResponse.RuntimeReservation.ProjectID != project.ID), "unexpected reserve response: %+v", reserveResponse.RuntimeReservation)

	listReq := httptest.NewRequest(http.MethodGet, "/v1/projects/"+project.ID+"/runtime-reservations", nil)
	listReq.Header.Set("Authorization", "Bearer "+projectWriter)
	listRecorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(listRecorder, listReq)
	mustStatus(t, listRecorder, http.StatusOK)
	var listResponse struct {
		RuntimeReservations []model.ProjectRuntimeReservation `json:"runtime_reservations"`
	}
	mustNoErr(t, json.Unmarshal(listRecorder.Body.Bytes(), &listResponse))
	testkit.Requiref(t, !(len(listResponse.RuntimeReservations) != 1 || listResponse.RuntimeReservations[0].RuntimeID != runtimeObj.ID), "unexpected reservation list: %+v", listResponse.RuntimeReservations)

	deleteReq := httptest.NewRequest(http.MethodDelete, "/v1/projects/"+project.ID+"/runtime-reservations/"+runtimeObj.ID, nil)
	deleteReq.Header.Set("Authorization", "Bearer "+runtimeReserver)
	deleteRecorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(deleteRecorder, deleteReq)
	mustStatus(t, deleteRecorder, http.StatusOK)
}
