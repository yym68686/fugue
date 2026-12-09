package localpvinventory

import (
	"database/sql"
	"errors"
	"slices"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

func testRepository(t *testing.T) Repository {
	t.Helper()
	db, err := sql.Open("pgx", testpostgres.Database(t, ""))
	testkit.NoErr(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return NewPostgres(db)
}

func TestLocalPVInventoryUpsertReplacesNodeSnapshot(t *testing.T) {
	t.Parallel()

	repo := testRepository(t)
	first, err := repo.Upsert(model.LocalPVInventory{
		NodeID:             "machine-1",
		ClusterNodeName:    "worker-1",
		VGName:             "fugue-vg",
		ImagePath:          "/var/lib/fugue/lvm-localpv/fugue-vg.img",
		ImageSizeBytes:     10,
		LVCount:            1,
		ActiveLVCount:      1,
		BoundPVCount:       1,
		SafeToDecommission: false,
		UnsafeReasons:      []string{"active_lvs_present"},
		ObservedAt:         time.Now().UTC().Add(-time.Minute),
	})
	testkit.NoErrf(t, err, "upsert first inventory: %v", err)
	second, err := repo.Upsert(model.LocalPVInventory{
		NodeID:             "machine-1",
		ClusterNodeName:    "worker-1",
		VGName:             "fugue-vg",
		ImagePath:          "/var/lib/fugue/lvm-localpv/fugue-vg.img",
		ImageSizeBytes:     10,
		LoopDevice:         "/dev/loop9",
		LoopBackingFile:    "/var/lib/fugue/lvm-localpv/fugue-vg.img",
		LVCount:            0,
		ActiveLVCount:      0,
		BoundPVCount:       0,
		SafeToDecommission: true,
		ObservedAt:         time.Now().UTC(),
	})
	testkit.NoErrf(t, err, "upsert second inventory: %v", err)
	testkit.Requiref(t, !(first.ID != second.ID || !first.CreatedAt.Equal(second.CreatedAt)), "expected inventory row replacement, got first=%s second=%s", first.ID, second.ID)
	inventories, err := repo.List(model.LocalPVInventoryFilter{ClusterNodeName: " worker-1 "})
	testkit.NoErrf(t, err, "list inventories: %v", err)
	testkit.Requiref(t, !(len(inventories) != 1 || !inventories[0].SafeToDecommission || inventories[0].LVCount != 0), "unexpected inventories: %+v", inventories)
}

func TestLocalPVInventoryUnknownBindingsRoundTripAndFilters(t *testing.T) {
	repo := testRepository(t)
	at := time.Now().UTC().Truncate(time.Microsecond)
	older, err := repo.Upsert(model.LocalPVInventory{
		ClusterNodeName: "worker", RuntimeID: "old-runtime", ObservedAt: at.Add(-time.Hour),
		BoundPVCount: -1,
	})
	testkit.NoErr(t, err)
	newer, err := repo.Upsert(model.LocalPVInventory{
		NodeID: " machine ", ClusterNodeName: "worker", RuntimeID: "runtime", ObservedAt: at,
		BoundPVCount: 0, NodeRoles: []string{" worker ", "control", "worker"},
		UnsafeReasons: []string{"kubectl_pv_unavailable"},
	})
	testkit.NoErr(t, err)
	rows, err := repo.List(model.LocalPVInventoryFilter{ClusterNodeName: "worker"})
	testkit.Requiref(t, !(err != nil || len(rows) != 2 || rows[0].ID != newer.ID || rows[1].ID != older.ID), "latest observation should be first: %+v, %v", rows, err)
	for _, row := range rows {
		testkit.Requiref(t, !(row.BoundPVCount != -1 || row.BoundPVCountKnown), "unknown binding became a known zero: %+v", row)
	}
	rows, err = repo.List(model.LocalPVInventoryFilter{NodeID: " machine ", RuntimeID: "runtime", StaleAfter: at})
	testkit.Requiref(t, !(err != nil || len(rows) != 1 || rows[0].ID != newer.ID || !slices.Equal(rows[0].NodeRoles, []string{"control", "worker"})), "filtered inventory or normalized roles changed: %+v, %v", rows, err)
}

func TestLocalPVInventoryRejectsMissingIdentityWithoutDatabase(t *testing.T) {
	if _, err := (Repository{}).Upsert(model.LocalPVInventory{ClusterNodeName: " "}); !errors.Is(err, ErrMissingIdentity) {
		t.Fatalf("missing identity: %v", err)
	}
}
