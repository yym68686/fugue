package api

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"fugue/internal/apispec"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/store"
)

// Optional counters are often absent in a valid response. A misspelled field
// must still fail the contract check even when all sampled volumes are offline.
func TestStorageCapacityWireNamesMatchOpenAPI(t *testing.T) {
	var contract struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]json.RawMessage
			}
		}
	}
	if err := json.Unmarshal(apispec.JSON(), &contract); err != nil {
		t.Fatal(err)
	}
	types := map[string]any{
		"StorageAllocationPolicy":  sc.AllocationPolicy{},
		"StorageBudget":            sc.Budget{},
		"StorageBudgetProjection":  sc.BudgetProjection{},
		"StorageRuntimePolicy":     sc.RuntimePolicy{},
		"StoragePolicyUpdate":      sc.PolicyUpdate{},
		"StoragePolicyReview":      sc.PolicyReview{},
		"StorageDevice":            sc.Device{},
		"StoragePoolLimits":        sc.PoolLimits{},
		"StoragePoolUpdate":        sc.PoolUpdate{},
		"StorageNodePool":          sc.NodePool{},
		"StoragePoolPage":          sc.PoolPage{},
		"StorageNodeBinding":       sc.NodeBinding{},
		"StorageTenantCapacity":    sc.TenantCapacity{},
		"StorageInventoryPart":     sc.InventoryPart{},
		"StorageInventoryReceipt":  sc.InventoryReceipt{},
		"StorageReleaseNodeVolume": store.ReleaseNodeVolume{},
		"AppStorageCapacity":       sc.View{}, "StorageCapacitySpec": sc.Spec{},
		"StorageCapacityEffective": sc.Effective{}, "StorageCapacityPlan": sc.Plan{},
		"StorageCapacityCapabilities": sc.Capabilities{}, "StorageCapacityBlocker": sc.Blocker{},
		"StorageCapacityRequest": sc.Request{}, "StoragePoolStatus": sc.Pool{},
		"StoragePoolObservation": sc.Observation{}, "StorageVolumeObservation": sc.Volume{},
		"StorageBindingSummary": sc.Binding{}, "StoragePoolPolicy": sc.Policy{},
		"StorageReleaseConfirmation": store.StorageReleaseConfirmation{},
	}
	for name, example := range types {
		properties := contract.Components.Schemas[name].Properties
		fields := reflect.TypeOf(example)
		for i := 0; i < fields.NumField(); i++ {
			field := strings.Split(fields.Field(i).Tag.Get("json"), ",")[0]
			if field == "-" {
				continue
			}
			if _, ok := properties[field]; !ok {
				t.Errorf("%s.%s has no matching OpenAPI property", name, field)
			}
			delete(properties, field)
		}
		for field := range properties {
			t.Errorf("%s.%s is missing on the wire", name, field)
		}
	}
}
