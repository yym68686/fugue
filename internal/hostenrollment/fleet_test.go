package hostenrollment

import (
	"testing"

	"fugue/internal/model"
)

func TestFleetGrantIdentity(t *testing.T) {
	const scope = "fleet.host:machine-a:updater-a:sender-a:receiver-b"
	admin := model.Principal{Scopes: map[string]struct{}{"platform.admin": {}}}
	if !MayIssueFleetKey(admin, "", []string{scope}) {
		t.Fatal("cannot enroll platform Fleet key")
	}
	if MayIssueFleetKey(admin, "tenant", []string{scope}) || MayIssueFleetKey(model.Principal{}, "", []string{scope}) {
		t.Fatal("tenant could mint Fleet authority")
	}
	for _, p := range []model.Principal{
		{ActorType: model.ActorTypeAPIKey, Scopes: map[string]struct{}{scope: {}, "*": {}}},
		{ActorType: model.ActorTypeAPIKey, TenantID: "tenant", Scopes: map[string]struct{}{scope: {}}},
		{ActorType: model.ActorTypeNodeUpdater, Scopes: map[string]struct{}{scope: {}}},
		{ActorType: model.ActorTypeAPIKey, Scopes: map[string]struct{}{"fleet.host:a:b:c:c": {}}},
		{ActorType: model.ActorTypeAPIKey, Scopes: map[string]struct{}{"fleet.host:::x:y": {}}},
		{ActorType: model.ActorTypeAPIKey, Scopes: map[string]struct{}{"fleet.host:a:b:../c:d": {}}},
	} {
		if g, err := FleetAccess(p); err == nil || g.Active() {
			t.Fatalf("invalid Fleet scope accepted for %s", p.ActorType)
		}
	}
}
