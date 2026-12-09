package store

import (
	"net/url"
	"os"
	"strings"
	"testing"

	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestMachineSharedPoolPreservesDisabledBuildsPostgres(t *testing.T) {
	address := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if address == "" {
		t.Skip("set disposable local PostgreSQL URL")
	}
	u, err := url.Parse(address)
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1" || !strings.Contains(u.Path, "fugue_test")), "requires a disposable loopback fugue_test database")
	testMachineSharedPoolPreservesDisabledBuilds(t, address)
}

func testMachineSharedPoolPreservesDisabledBuilds(t *testing.T, address string) {
	t.Helper()

	s := New(address)
	mustNoErr(t, s.Init())
	if s.db != nil {
		defer s.db.Close()
	}
	tenant := mustCreateTenant(t, s, model.NewID("tenant"))
	_, secret := testkit.Must2(s.CreateNodeKey(tenant.ID, "worker"))(t)
	labels := map[string]string{runtimepkg.SharedPoolLabelKey: runtimepkg.SharedPoolLabelValue, runtimepkg.BuildNodeLabelKey: runtimepkg.BuildNodeLabelValue}
	clusterNode := strings.ReplaceAll(model.NewID("worker"), "_", "-")
	_, runtime := testkit.Must2(s.BootstrapClusterNode(secret, clusterNode, "https://worker.example.test", labels, clusterNode, clusterNode))(t)
	runtime = testkit.Must(s.SetRuntimePoolMode(runtime.ID, model.RuntimePoolModeInternalShared))(t)
	machine := testkit.Must(s.GetMachineByClusterNodeName(runtime.ClusterNodeName))(t)
	policy := machine.Policy
	policy.AllowBuilds = false
	testkit.NoErr(t, testkit.Err(s.SetMachinePolicyByClusterNodeName(runtime.ClusterNodeName, policy)))
	// Replay runtime registration with stale build labels and a pool refresh.
	// Neither operational fact is allowed to re-enable explicit build intent.
	testkit.NoErr(t, testkit.Err2(s.BootstrapClusterNode(secret, clusterNode, "https://worker.example.test", labels, clusterNode, clusterNode)))
	testkit.NoErr(t, testkit.Err(s.SetRuntimePoolMode(runtime.ID, model.RuntimePoolModeInternalShared)))
	reopened := New(address)
	mustNoErr(t, reopened.Init())
	if reopened.db != nil {
		defer reopened.db.Close()
	}
	machine = testkit.Must(reopened.GetMachineByClusterNodeName(runtime.ClusterNodeName))(t)
	testkit.Requiref(t, !(machine.Policy.AllowBuilds || !machine.Policy.AllowAppRuntime || !machine.Policy.AllowSharedPool || machine.RuntimeID != runtime.ID || machine.TenantID != tenant.ID), "shared runtime overwrote build isolation or ownership: %+v", machine)
}
