package api

import (
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
)

func TestRuntimeSharingGrantExposesRuntimeAndNodeToGrantee(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	owner := mustCreateTenant(t, s, "Owner Tenant")
	grantee := mustCreateTenant(t, s, "Grantee Tenant")
	_, ownerKey := mustCreateAPIKey(t, s, owner.ID, "runtime-owner", []string{"runtime.write"})
	_, granteeKey := mustCreateAPIKey(t, s, grantee.ID, "viewer", []string{"project.write"})
	_, nodeSecret, err := s.CreateNodeKey(owner.ID, "default")
	mustNoErr(t, err)
	_, runtimeObj, err := s.BootstrapClusterNode(nodeSecret, "shared-node", "https://shared-node.example.com", nil, "", "")
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/runtimes/"+runtimeObj.ID, granteeKey, nil, http.StatusForbidden)

	recorder = performJSONRequest(t, server, http.MethodPost, "/v1/runtimes/"+runtimeObj.ID+"/sharing/grants", ownerKey, map[string]any{
		"tenant_id": grantee.ID,
	})
	mustStatus(t, recorder, http.StatusOK)
	var grantResponse struct {
		Grant model.RuntimeAccessGrant `json:"grant"`
	}
	mustDecodeJSON(t, recorder, &grantResponse)
	if grantResponse.Grant.RuntimeID != runtimeObj.ID || grantResponse.Grant.TenantID != grantee.ID {
		t.Fatalf("unexpected grant response: %+v", grantResponse.Grant)
	}

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/runtimes/"+runtimeObj.ID+"/sharing", ownerKey, nil, http.StatusOK)
	var sharingResponse struct {
		Runtime model.Runtime              `json:"runtime"`
		Grants  []model.RuntimeAccessGrant `json:"grants"`
	}
	mustDecodeJSON(t, recorder, &sharingResponse)
	if sharingResponse.Runtime.ID != runtimeObj.ID || len(sharingResponse.Grants) != 1 {
		t.Fatalf("unexpected sharing response: %+v", sharingResponse)
	}

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/runtimes/"+runtimeObj.ID+"/sharing", granteeKey, nil, http.StatusForbidden)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/runtimes/"+runtimeObj.ID, granteeKey, nil, http.StatusOK)
	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/nodes/"+runtimeObj.ID, granteeKey, nil, http.StatusOK)

	recorder = mustJSONRequest(t, server, http.MethodDelete, "/v1/runtimes/"+runtimeObj.ID+"/sharing/grants/"+grantee.ID, ownerKey, nil, http.StatusOK)
	var revokeResponse struct {
		Removed bool `json:"removed"`
	}
	mustDecodeJSON(t, recorder, &revokeResponse)
	if !revokeResponse.Removed {
		t.Fatal("expected revoke response to remove grant")
	}

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/runtimes/"+runtimeObj.ID, granteeKey, nil, http.StatusForbidden)
}

func TestRuntimeSharingMutationRequiresOwner(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	owner := mustCreateTenant(t, s, "Mutation Owner")
	other := mustCreateTenant(t, s, "Mutation Other")
	third := mustCreateTenant(t, s, "Mutation Third")
	_, otherKey := mustCreateAPIKey(t, s, other.ID, "other-writer", []string{"runtime.write"})
	_, nodeSecret, err := s.CreateNodeKey(owner.ID, "default")
	mustNoErr(t, err)
	_, runtimeObj, err := s.BootstrapClusterNode(nodeSecret, "owner-node", "https://owner-node.example.com", nil, "", "")
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/runtimes/"+runtimeObj.ID+"/sharing/grants", otherKey, map[string]any{
		"tenant_id": third.ID,
	})
	mustStatus(t, recorder, http.StatusForbidden)

	recorder = performJSONRequest(t, server, http.MethodPost, "/v1/runtimes/"+runtimeObj.ID+"/sharing/mode", otherKey, map[string]any{
		"access_mode": model.RuntimeAccessModePrivate,
	})
	mustStatus(t, recorder, http.StatusForbidden)
}

func TestPlatformAdminCanManageRuntimeSharingAcrossTenants(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	owner := mustCreateTenant(t, s, "Admin Share Owner")
	grantee := mustCreateTenant(t, s, "Admin Share Grantee")
	_, nodeSecret, err := s.CreateNodeKey(owner.ID, "default")
	mustNoErr(t, err)
	_, runtimeObj, err := s.BootstrapClusterNode(nodeSecret, "admin-shared-node", "https://admin-shared-node.example.com", nil, "", "")
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, "bootstrap-secret"), nil, ServerConfig{})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/runtimes/"+runtimeObj.ID+"/sharing/grants", "bootstrap-secret", map[string]any{
		"tenant_id": grantee.ID,
	})
	mustStatus(t, recorder, http.StatusOK)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/runtimes/"+runtimeObj.ID+"/sharing", "bootstrap-secret", nil, http.StatusOK)

	recorder = performJSONRequest(t, server, http.MethodPost, "/v1/runtimes/"+runtimeObj.ID+"/sharing/mode", "bootstrap-secret", map[string]any{
		"access_mode": model.RuntimeAccessModePublic,
	})
	mustStatus(t, recorder, http.StatusOK)
}

func TestSetRuntimeAccessModeRequiresPlatformAdmin(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	owner := mustCreateTenant(t, s, "Platform Shared Owner")
	consumer := mustCreateTenant(t, s, "Platform Shared Consumer")
	_, ownerKey := mustCreateAPIKey(t, s, owner.ID, "owner-writer", []string{"runtime.write"})
	_, adminKey := mustCreateAPIKey(t, s, owner.ID, "owner-admin", []string{"platform.admin"})
	_, consumerKey := mustCreateAPIKey(t, s, consumer.ID, "consumer", []string{"project.write"})
	_, nodeSecret, err := s.CreateNodeKey(owner.ID, "default")
	mustNoErr(t, err)
	_, runtimeObj, err := s.BootstrapClusterNode(nodeSecret, "shared-cluster-node", "https://shared-cluster-node.example.com", nil, "", "")
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/runtimes/"+runtimeObj.ID+"/sharing/mode", ownerKey, map[string]any{
		"access_mode": model.RuntimeAccessModePlatformShared,
	})
	mustStatus(t, recorder, http.StatusForbidden)

	recorder = performJSONRequest(t, server, http.MethodPost, "/v1/runtimes/"+runtimeObj.ID+"/sharing/mode", adminKey, map[string]any{
		"access_mode": model.RuntimeAccessModePlatformShared,
	})
	mustStatus(t, recorder, http.StatusOK)
	var response struct {
		Runtime model.Runtime `json:"runtime"`
	}
	mustDecodeJSON(t, recorder, &response)
	if response.Runtime.AccessMode != model.RuntimeAccessModePlatformShared {
		t.Fatalf("expected platform-shared access mode, got %q", response.Runtime.AccessMode)
	}

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/runtimes/"+runtimeObj.ID, consumerKey, nil, http.StatusOK)
}

func TestRuntimeOwnerCanSetPublicAccessAndOffer(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	owner := mustCreateTenant(t, s, "Public Offer Owner")
	consumer := mustCreateTenant(t, s, "Public Offer Consumer")
	_, ownerKey := mustCreateAPIKey(t, s, owner.ID, "owner-writer", []string{"runtime.write"})
	_, consumerKey := mustCreateAPIKey(t, s, consumer.ID, "consumer", []string{"project.write"})
	_, nodeSecret, err := s.CreateNodeKey(owner.ID, "default")
	mustNoErr(t, err)
	_, runtimeObj, err := s.BootstrapClusterNode(nodeSecret, "public-offer-node", "https://public-offer-node.example.com", nil, "", "")
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/runtimes/"+runtimeObj.ID+"/sharing/mode", ownerKey, map[string]any{
		"access_mode": model.RuntimeAccessModePublic,
	})
	mustStatus(t, recorder, http.StatusOK)
	var accessModeResponse struct {
		Runtime model.Runtime `json:"runtime"`
	}
	mustDecodeJSON(t, recorder, &accessModeResponse)
	if accessModeResponse.Runtime.AccessMode != model.RuntimeAccessModePublic {
		t.Fatalf("expected public access mode, got %q", accessModeResponse.Runtime.AccessMode)
	}

	recorder = performJSONRequest(t, server, http.MethodPost, "/v1/runtimes/"+runtimeObj.ID+"/public-offer", ownerKey, map[string]any{
		"reference_bundle": map[string]any{
			"cpu_millicores":    2000,
			"memory_mebibytes":  4096,
			"storage_gibibytes": 30,
		},
		"reference_monthly_price_microcents": 400 * int64(1_000_000),
	})
	mustStatus(t, recorder, http.StatusOK)
	var offerResponse struct {
		Runtime model.Runtime `json:"runtime"`
	}
	mustDecodeJSON(t, recorder, &offerResponse)
	if offerResponse.Runtime.PublicOffer == nil {
		t.Fatal("expected runtime public offer in response")
	}
	if offerResponse.Runtime.PublicOffer.ReferenceMonthlyPriceMicroCents != 400*int64(1_000_000) {
		t.Fatalf("unexpected public offer monthly price: %+v", offerResponse.Runtime.PublicOffer)
	}

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/runtimes/"+runtimeObj.ID, consumerKey, nil, http.StatusOK)
}
