package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func TestAccountStorageDeploymentScope(t *testing.T) {
	var calls atomic.Int32
	var stale atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/storage/capacity" || r.URL.Query().Get("tenant_id") != "workspace" || r.Method != "GET" {
			t.Error("unexpected request", r.URL.Path)
		}
		c := sc.AccountCapacity{Default: true, CanJoin: true, Runtime: model.DefaultManagedRuntimeID, Capacity: 60 << 30, State: "ready"}
		if stale.Load() {
			c.State = "stale"
			c.CanJoin = false
		}
		_ = json.NewEncoder(w).Encode(c)
	}))
	defer ts.Close()
	client := testkit.Must(NewClient(ts.URL, "fixture"))(t)
	choose := func(opts deployCommonOptions) (*model.AppPersistentStorageSpec, error) {
		ps, err := deployStorageOptions(t.TempDir(), opts)
		if err != nil {
			return nil, err
		}
		return ps, chooseDeploymentStorage(client, "workspace", "", opts, ps)
	}
	base := deployCommonOptions{Replicas: 1, StorageMounts: []string{"/data"}}
	if ps, err := choose(base); err != nil || !ps.AccountStorage() || ps.StorageSize != "" || ps.StorageReservation != "" || ps.StorageClassName != "" || ps.Mode != "movable_rwo" {
		t.Fatalf("wrong default %+v %v", ps, err)
	}
	stale.Store(true)
	if _, err := choose(base); err == nil {
		t.Fatal("silent fallback to a fixed size on stale data")
	}
	for _, update := range []func(*deployCommonOptions){
		func(o *deployCommonOptions) { o.StorageSize = "10Gi" },
		func(o *deployCommonOptions) { o.StorageReservation = "0" },
		func(o *deployCommonOptions) { o.StorageClass = "custom" },
		func(o *deployCommonOptions) { o.Replicas = 2 },
		func(o *deployCommonOptions) { o.StorageMode = "dedicated_pvc" },
	} {
		opts := base
		update(&opts)
		if ps, err := choose(opts); err != nil || ps.AccountStorage() {
			t.Fatal("changed explicit volume", err)
		}
		opts.StorageScope = "account"
		if _, err := choose(opts); err == nil {
			t.Fatal("conflicting scope accepted")
		}
	}
	if calls.Load() != 2 {
		t.Fatal("unnecessary capacity request")
	}
	base.ServiceStorageScopes = []string{"site=account"}
	if o, err := topologyStorageOptions(base); err != nil || o["site"].CapacityScope != "account" {
		t.Fatal(o, err)
	}
	base.ServiceStorageSizes = []string{"SITE=3Gi"}
	if _, err := topologyStorageOptions(base); err == nil {
		t.Fatal("conflicting service size")
	}
}
