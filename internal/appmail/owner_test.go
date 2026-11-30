package appmail

import (
	"testing"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
)

func testBinding(id string) model.AppMailBinding {
	return model.AppMailBinding{AppID: id, TenantID: "tenant", ProjectID: "project", Hostname: id + ".apps.example.test", Generation: 9, State: "active"}
}

func testApp(b model.AppMailBinding) model.App {
	return model.App{ID: b.AppID, TenantID: b.TenantID, ProjectID: b.ProjectID, Route: &model.AppRoute{Hostname: b.Hostname}}
}

func TestOwnerIdentityAndLifecycle(t *testing.T) {
	binding := testBinding("mail")
	for _, tc := range []struct {
		name   string
		change func(*model.App)
		err    error
	}{
		{name: "valid"},
		{name: "missing", err: storecontract.ErrNotFound},
		{name: "other tenant", change: func(app *model.App) { app.TenantID = "transferred" }},
		{name: "other project", change: func(app *model.App) { app.ProjectID = "transferred" }},
		{name: "other host", change: func(app *model.App) { app.Route.Hostname = "other.apps.example.test" }},
		{name: "deleting", change: func(app *model.App) { app.Status.Phase = "deleting" }},
		{name: "deleted", change: func(app *model.App) { app.Status.Phase = "deleted" }},
		{name: "disabled", change: func(app *model.App) { app.Status.Phase = "disabled" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := testApp(binding)
			if tc.change != nil {
				tc.change(&app)
			}
			if invalid := invalidOwner(app, tc.err, binding, "apps.example.test"); invalid != (tc.name != "valid") {
				t.Fatalf("invalid owner = %v", invalid)
			}
		})
	}
}
