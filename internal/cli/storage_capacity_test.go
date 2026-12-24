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

func TestDeploySingleWriterStorage(t *testing.T) {
	opts := deployCommonOptions{StorageSize: "5Gi", StorageMounts: []string{"/state"}, StorageWriterPolicy: "exclusive", Replicas: 1}
	ps, err := deployStorageOptions(t.TempDir(), opts)
	if err != nil || ps.WriterPolicy != "exclusive" || ps.StorageReservation != "" || len(ps.Mounts) != 1 || ps.Mounts[0].Path != "/state" {
		t.Fatalf("exclusive volume with default capacity must retain its mount and policy: %+v %v", ps, err)
	}
	opts.Replicas = 2
	if _, err := deployStorageOptions(t.TempDir(), opts); err == nil {
		t.Fatal("exclusive writer cannot have two replicas")
	}
	opts.Replicas = 1
	opts.StorageWriterPolicy = "invalid"
	if _, err := deployStorageOptions(t.TempDir(), opts); err == nil {
		t.Fatal("invalid writer policy accepted")
	}
	if _, err := deployStorageOptions(t.TempDir(), deployCommonOptions{StorageWriterPolicy: "exclusive"}); err == nil {
		t.Fatal("writer policy requires storage")
	}
}
