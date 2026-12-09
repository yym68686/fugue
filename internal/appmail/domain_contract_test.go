package appmail

import (
	"encoding/json"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAppMailHostnameRequiresExactOwnedApplicationSubdomain(t *testing.T) {
	for _, host := range []string{"apps.example.test", "nested.app.apps.example.test", "foreign.example.test", "-invalid.apps.example.test"} {
		if _, err := Hostname(model.App{Route: &model.AppRoute{Hostname: host}}, "apps.example.test"); err == nil {
			t.Fatal("accepted", host)
		}
	}
	if host, err := Hostname(model.App{Route: &model.AppRoute{Hostname: "app.apps.example.test"}}, "apps.example.test"); err != nil || host != "app.apps.example.test" {
		t.Fatal(host, err)
	}
}

func TestAppMailProviderObservationMustMatchSavedGenerationAndOwner(t *testing.T) {
	b := model.AppMailBinding{AppID: "app", TenantID: "tenant", ProjectID: "project", Hostname: "app.apps.example.test", Generation: 3, State: "suspended"}
	value := map[string]any{"appId": b.AppID, "tenantId": b.TenantID, "projectId": b.ProjectID, "hostname": b.Hostname, "generation": b.Generation, "state": b.State}
	raw, _ := json.Marshal(value)
	testkit.NoErr(t, ValidateObservation(raw, b))
	for key, altered := range map[string]any{"tenantId": "other", "projectId": "other", "hostname": "other.apps.example.test", "generation": 2, "state": "active"} {
		copy := map[string]any{}
		for k, v := range value {
			copy[k] = v
		}
		copy[key] = altered
		raw, _ = json.Marshal(copy)
		if err := ValidateObservation(raw, b); err == nil {
			t.Fatal("accepted stale or foreign observation", key)
		}
	}
}
