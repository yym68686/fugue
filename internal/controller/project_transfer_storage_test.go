package controller

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"fugue/internal/localpvsafety"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPostgresLocalPVExpansionAccountsForAllClaimsAndReserve(t *testing.T) {
	const gib = int64(1 << 30)
	requirements := map[string]*managedPostgresLocalPVCapacityRequirement{}
	testkit.NoErr(t, addPostgresLocalPVRequirement(requirements, "node", "vg", "first", 3*gib))
	testkit.NoErr(t, addPostgresLocalPVRequirement(requirements, "node", "vg", "second", 2*gib))
	now := time.Now()
	pool := model.LocalPVInventory{ClusterNodeName: "node", VGName: "vg", PVSizeBytes: 18 * gib, PVFreeBytes: 10 * gib, ObservedAt: now}
	check := func(inv ...model.LocalPVInventory) error { return checkPostgresPoolHeadroom(requirements, inv, now) }
	testkit.NoErr(t, check(pool))
	testkit.Require(t, check() != nil, "missing capacity inventory allowed")
	stale := pool
	stale.ObservedAt = now.Add(-localpvsafety.DefaultInventoryTTL - time.Second)
	testkit.Require(t, check(stale) != nil, "stale pool capacity allowed")
	pool.PVFreeBytes--
	err := check(stale, pool)
	testkit.Require(t, err != nil && strings.Contains(err.Error(), "insufficient LocalPV capacity") && strings.Contains(err.Error(), "first,second"), "sum of all databases and reserve must fit")
	testkit.Require(t, addPostgresLocalPVRequirement(requirements, "node", "vg", "overflow", math.MaxInt64) != nil, "overflow accepted")
}

func TestProjectTransferReusesOnlyItsUnusedReservation(t *testing.T) {
	st := coldPostgresState{PrimaryPVCUID: "claim", Phase: "copying", ControlDigest: "old", FileDigest: "old"}
	for _, tc := range []struct {
		name, body string
		allow      bool
	}{
		{"pending", `{"metadata":{"uid":"claim"},"spec":{},"status":{"phase":"Pending"}}`, true},
		{"bound", `{"metadata":{"uid":"claim"},"spec":{"volumeName":"pv"},"status":{"phase":"Bound"}}`, false},
		{"replaced", `{"metadata":{"uid":"other"},"spec":{},"status":{"phase":"Pending"}}`, false},
		{"prebound", `{"metadata":{"uid":"claim"},"spec":{"volumeName":"pv"},"status":{"phase":"Pending"}}`, false},
		{"selected", `{"metadata":{"uid":"claim","annotations":{"volume.kubernetes.io/selected-node":"host"}},"spec":{},"status":{"phase":"Pending"}}`, false},
		{"initialized", `{"metadata":{"uid":"claim","annotations":{"cnpg.io/pvcStatus":"ready"}},"spec":{},"status":{"phase":"Pending"}}`, false},
		{"owned", `{"metadata":{"uid":"claim","ownerReferences":[{"uid":"external"}]},"spec":{},"status":{"phase":"Pending"}}`, false},
		{"restore", `{"metadata":{"uid":"claim"},"spec":{"dataSourceRef":{"name":"source"}},"status":{"phase":"Pending"}}`, false},
		{"unknown", `{"metadata":{"uid":"claim"},"spec":{},"status":{}}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var claim map[string]any
			testkit.NoErr(t, json.Unmarshal([]byte(tc.body), &claim))
			testkit.Require(t, unusedTransferReservation(&st, claim) == tc.allow, "legacy journal does not prove the claim is empty")
			planned := coldPostgresState{Phase: "planned", PrimaryPVCUID: "claim"}
			testkit.Require(t, unusedTransferReservation(&planned, claim) == tc.allow, "planned reservation is not eligible for a read-only mount")
		})
	}
}
