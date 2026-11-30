package appmail

import "fugue/internal/model"

func invalidOwner(app model.App, appErr error, binding model.AppMailBinding, base string) bool {
	host, _ := Hostname(app, base)
	return appErr != nil || app.TenantID != binding.TenantID || app.ProjectID != binding.ProjectID ||
		host != binding.Hostname || app.Status.Phase == "deleted" || app.Status.Phase == "deleting" || app.Status.Phase == "disabled"
}
