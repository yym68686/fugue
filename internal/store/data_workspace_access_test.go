package store

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestDataWorkspaceAccessRoleForTenantAndAPIKeyGrants(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Grantee")
	apiKey, _ := mustCreateAPIKey(t, s, tenant.ID, "target", []string{"data.read"})
	tenantWorkspace, err := s.CreateDataWorkspace(model.DataWorkspace{Name: "tenant shared"})
	mustNoErr(t, err)
	apiKeyWorkspace, err := s.CreateDataWorkspace(model.DataWorkspace{Name: "token shared"})
	mustNoErr(t, err)

	if _, err := s.GrantDataWorkspaceAccess(tenantWorkspace.ID, "", true, model.DataWorkspaceAccessSubjectTenant, tenant.ID, model.DataWorkspaceAccessRoleReader, "test"); err != nil {
		t.Fatalf("grant tenant access: %v", err)
	}
	grants, err := s.ListDataWorkspaceAccessGrants(tenantWorkspace.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(grants) == 1, "expected one tenant grant, got %+v", grants)
	role, ok, err := s.DataWorkspaceAccessRole(tenantWorkspace.ID, tenant.ID, model.ActorTypeAPIKey, apiKey.ID, false)
	mustNoErr(t, err)
	if !ok || role != model.DataWorkspaceAccessRoleReader {
		t.Fatalf("expected tenant reader role, got role=%q ok=%t grants=%+v tenant=%q actor_type=%q actor_id=%q", role, ok, grants, tenant.ID, model.ActorTypeAPIKey, apiKey.ID)
	}

	if _, err := s.GrantDataWorkspaceAccess(apiKeyWorkspace.ID, "", true, model.DataWorkspaceAccessSubjectAPIKey, apiKey.ID, model.DataWorkspaceAccessRoleWriter, "test"); err != nil {
		t.Fatalf("grant api key access: %v", err)
	}
	role, ok, err = s.DataWorkspaceAccessRole(apiKeyWorkspace.ID, tenant.ID, model.ActorTypeAPIKey, apiKey.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, !(!ok || role != model.DataWorkspaceAccessRoleWriter), "expected api key writer role, got role=%q ok=%t", role, ok)
}
