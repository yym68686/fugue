package cli

import "testing"

func TestStorageCapacityDeployFlags(t *testing.T) {
	opts := deployCommonOptions{StorageSize: "2Gi", StorageReservation: "0", ServiceStorageSizes: []string{"cache=3Gi"}, ServiceStorageReservations: []string{"cache=0", "db=1024Mi"}}
	ps, err := deployStorageOptions(t.TempDir(), opts)
	if err != nil || ps.StorageReservation != "0" || len(ps.Mounts) == 0 {
		t.Fatalf("explicit zero lost: %+v %v", ps, err)
	}
	overrides, err := topologyStorageOptions(opts)
	if err != nil || overrides["cache"].StorageSize != "3Gi" || overrides["cache"].StorageReservation != "0" || overrides["db"].StorageReservation != "1Gi" {
		t.Fatalf("bad overrides %+v %v", overrides, err)
	}
	opts.ServiceStorageReservations = append(opts.ServiceStorageReservations, "CACHE=5Gi")
	if _, err := topologyStorageOptions(opts); err == nil {
		t.Fatal("duplicate reservation accepted")
	}
}
