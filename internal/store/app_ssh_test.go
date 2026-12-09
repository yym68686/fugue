package store

import (
	"errors"
	"sync"
	"testing"

	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
)

const testSSHPublicKey = "ssh-ed25519 AQIDBAUGBwg= laptop"
const testOtherSSHPublicKey = "ssh-ed25519 CQoLDA0ODxA= workstation"

func TestAppSSHKeyCRUDAndTenantIsolation(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenantA := mustCreateTenant(t, s, "tenant-a")
	tenantB := mustCreateTenant(t, s, "tenant-b")

	keyA, err := s.CreateSSHKey(tenantA.ID, "laptop", testSSHPublicKey)
	mustNoErr(t, err)
	if _, err := s.CreateSSHKey(tenantA.ID, "duplicate", testSSHPublicKey); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected duplicate active key conflict, got %v", err)
	}
	if _, err := s.CreateSSHKey(tenantB.ID, "same-fingerprint-other-tenant", testSSHPublicKey); err != nil {
		t.Fatalf("same key should be allowed in another tenant: %v", err)
	}

	keysA, err := s.ListSSHKeys(tenantA.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(keysA) != 1 || keysA[0].ID != keyA.ID), "expected only tenant a key, got %+v", keysA)
	allKeys, err := s.ListSSHKeys("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(allKeys) == 2, "expected platform admin to see two keys, got %+v", allKeys)

	deleted, err := s.DeleteSSHKey(keyA.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, deleted.ID == keyA.ID, "unexpected deleted key: %+v", deleted)
	keysA, err = s.ListSSHKeys(tenantA.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(keysA) == 0, "expected tenant a key to be deleted, got %+v", keysA)
}

func TestAppSSHConcurrentPortAllocationIsUnique(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "acme")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "us-runtime", model.RuntimeTypeManagedShared, "", nil)
	mustNoErr(t, err)

	const appCount = 8
	apps := make([]model.App, appCount)
	for i := 0; i < appCount; i++ {
		app, err := s.CreateApp(tenant.ID, project.ID, "agent-"+string(rune('a'+i)), "", model.AppSpec{
			Image:     "example/agent:ssh",
			RuntimeID: runtimeObj.ID,
			Replicas:  1,
		})
		mustNoErr(t, err)
		apps[i] = app
	}

	endpoints := make(chan model.AppSSHEndpoint, appCount)
	errs := make(chan error, appCount)
	var wg sync.WaitGroup
	for _, app := range apps {
		app := app
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, endpoint, err := s.UpsertAppSSHConfig(app.ID, AppSSHUpdate{
				Enabled:         true,
				AuthorizedKeys:  []string{testSSHPublicKey},
				Hostname:        "ssh.fugue.pro",
				PublicPortStart: 25000,
				PublicPortEnd:   25000 + appCount - 1,
			})
			if err != nil {
				errs <- err
				return
			}
			endpoints <- endpoint
		}()
	}
	wg.Wait()
	close(errs)
	close(endpoints)
	for err := range errs {
		t.Fatalf("enable ssh concurrently: %v", err)
	}
	seen := map[int]struct{}{}
	for endpoint := range endpoints {
		testkit.Requiref(t, !(endpoint.PublicPort < 25000 || endpoint.PublicPort >= 25000+appCount), "port outside expected range: %+v", endpoint)
		if _, exists := seen[endpoint.PublicPort]; exists {
			t.Fatalf("duplicate public port allocated: %d", endpoint.PublicPort)
		}
		seen[endpoint.PublicPort] = struct{}{}
	}
	testkit.Requiref(t, len(seen) == appCount, "expected %d unique ports, got %d", appCount, len(seen))
}

func TestAppSSHAllocatesPortsAndRoutesByEdgeGroup(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "acme")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "us-runtime", model.RuntimeTypeManagedOwned, "", map[string]string{
		runtimepkg.LocationCountryCodeLabelKey: "us",
		runtimepkg.EdgeGroupIDLabelKey:         "edge-group-public-a",
	})
	mustNoErr(t, err)
	key, err := s.CreateSSHKey(tenant.ID, "laptop", testSSHPublicKey)
	mustNoErr(t, err)
	appA, err := s.CreateApp(tenant.ID, project.ID, "agent-a", "", model.AppSpec{
		Image:     "example/agent:ssh",
		RuntimeID: runtimeObj.ID,
		Replicas:  1,
	})
	mustNoErr(t, err)
	appB, err := s.CreateApp(tenant.ID, project.ID, "agent-b", "", model.AppSpec{
		Image:     "example/agent:ssh",
		RuntimeID: runtimeObj.ID,
		Replicas:  1,
	})
	mustNoErr(t, err)

	updatedA, endpointA, err := s.UpsertAppSSHConfig(appA.ID, AppSSHUpdate{
		Enabled:          true,
		AuthorizedKeyIDs: []string{key.ID},
		Hostname:         "ssh.fugue.pro",
		PublicPortStart:  23000,
		PublicPortEnd:    23001,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(endpointA.PublicPort != 23000 || endpointA.EdgeGroupID != "edge-group-public-a"), "unexpected endpoint a: %+v", endpointA)
	if updatedA.Spec.SSH == nil || len(updatedA.Spec.SSH.AuthorizedKeys) != 1 || updatedA.Spec.SSH.AuthorizedKeys[0] != key.PublicKey {
		t.Fatalf("expected app spec to include resolved authorized key, got %+v", updatedA.Spec.SSH)
	}

	_, endpointB, err := s.UpsertAppSSHConfig(appB.ID, AppSSHUpdate{
		Enabled:         true,
		AuthorizedKeys:  []string{testOtherSSHPublicKey},
		Hostname:        "ssh.fugue.pro",
		PublicPortStart: 23000,
		PublicPortEnd:   23001,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, endpointB.PublicPort == 23001, "expected second app to get next public port, got %+v", endpointB)

	routes, err := s.ListEdgeSSHRoutes(AppSSHRouteOptions{EdgeGroupID: "edge-group-public-a"})
	mustNoErr(t, err)
	testkit.Requiref(t, len(routes) == 2, "expected two routes for us edge group, got %+v", routes)
	filtered, err := s.ListEdgeSSHRoutes(AppSSHRouteOptions{EdgeGroupID: "edge-group-public-b"})
	mustNoErr(t, err)
	testkit.Requiref(t, len(filtered) == 0, "expected no routes for de edge group, got %+v", filtered)
}

func TestAppSSHMarksExternalOwnedRuntimeUnsupported(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "acme")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "external", model.RuntimeTypeExternalOwned, "", nil)
	mustNoErr(t, err)
	app, err := s.CreateApp(tenant.ID, project.ID, "agent", "", model.AppSpec{
		Image:     "example/agent:ssh",
		RuntimeID: runtimeObj.ID,
		Replicas:  1,
	})
	mustNoErr(t, err)
	_, endpoint, err := s.UpsertAppSSHConfig(app.ID, AppSSHUpdate{
		Enabled:         true,
		AuthorizedKeys:  []string{testSSHPublicKey},
		Hostname:        "ssh.fugue.pro",
		PublicPortStart: 24000,
		PublicPortEnd:   24000,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, endpoint.Status == model.AppSSHEndpointStatusUnsupported, "expected unsupported endpoint, got %+v", endpoint)
	routes, err := s.ListEdgeSSHRoutes(AppSSHRouteOptions{})
	mustNoErr(t, err)
	testkit.Requiref(t, len(routes) == 0, "unsupported endpoint must not publish routes, got %+v", routes)
}
