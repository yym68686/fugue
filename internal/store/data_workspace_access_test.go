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
	tenantWorkspace := testkit.Must(s.CreateDataWorkspace(model.DataWorkspace{Name: "tenant shared"}))(t)
	apiKeyWorkspace := testkit.Must(s.CreateDataWorkspace(model.DataWorkspace{Name: "token shared"}))(t)

	testkit.NoErr(t, testkit.Err(s.GrantDataWorkspaceAccess(tenantWorkspace.ID, "", true, model.DataWorkspaceAccessSubjectTenant, tenant.ID, model.DataWorkspaceAccessRoleReader, "test")), "grant tenant access")
	grants := testkit.Must(s.ListDataWorkspaceAccessGrants(tenantWorkspace.ID))(t)
	testkit.Requiref(t, len(grants) == 1, "expected one tenant grant, got %+v", grants)
	role, ok := testkit.Must2(s.DataWorkspaceAccessRole(tenantWorkspace.ID, tenant.ID, model.ActorTypeAPIKey, apiKey.ID, false))(t)
	testkit.Requiref(t, !(!ok || role != model.DataWorkspaceAccessRoleReader), "expected tenant reader role, got role=%q ok=%t grants=%+v tenant=%q actor_type=%q actor_id=%q", role, ok, grants, tenant.ID, model.ActorTypeAPIKey, apiKey.ID)

	testkit.NoErr(t, testkit.Err(s.GrantDataWorkspaceAccess(apiKeyWorkspace.ID, "", true, model.DataWorkspaceAccessSubjectAPIKey, apiKey.ID, model.DataWorkspaceAccessRoleWriter, "test")), "grant api key access")
	role, ok = testkit.Must2(s.DataWorkspaceAccessRole(apiKeyWorkspace.ID, tenant.ID, model.ActorTypeAPIKey, apiKey.ID, false))(t)
	testkit.Requiref(t, !(!ok || role != model.DataWorkspaceAccessRoleWriter), "expected api key writer role, got role=%q ok=%t", role, ok)
}
