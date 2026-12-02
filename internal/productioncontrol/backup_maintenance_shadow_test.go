package productioncontrol

import (
	"encoding/json"
	"testing"
	"time"
)

func TestDraftBackupMaintenanceFreezeChecksShadowParity(t *testing.T) {
	epoch := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	preview, before, now := epoch.Add(time.Second), epoch.Add(time.Minute), epoch.Add(2*time.Minute)
	retention := BackupMaintenanceRetentionObservation{epoch.Add(2 * time.Second), epoch.Add(3 * time.Second)}
	handoff := BackupMaintenanceHandoffObservation{"succeeded", 2, &preview, true}
	live := BackupMaintenanceObservation{
		Provider: BackupExecutionObserver{SystemID: "123456789", Database: "fixture", Role: "backup-observer"},
		Resource: BackupMaintenanceQueueResource, Owner: "worker", OwnerAt: &epoch, ExecutionOwner: "worker",
		ObservedAt: now, WorkerQueueCapable: true, Handoff: &handoff, LastRetention: &retention,
	}
	var shadow backupMaintenanceShadow
	shadow.Schema, shadow.Primary, shadow.Equal = "fugue.backup-maintenance-shadow/v1", true, true
	shadow.DatabaseSystem, shadow.Database, shadow.ObservedAt = live.Provider.SystemID, live.Provider.Database, before
	installed := false // Private provider objects don't install the shared guards.
	shadow.FreezeInstalled = &installed
	shadow.Legacy.Owner, shadow.Legacy.ExecutionOwner, shadow.Legacy.OwnerAt = live.Owner, live.ExecutionOwner, epoch
	shadow.Legacy.BoundPreview, shadow.Legacy.Status, shadow.Legacy.Preview = true, handoff.Status, handoff.Preview
	shadow.Legacy.Attempts, shadow.Legacy.JobUpdatedAt = handoff.Attempts, preview
	shadow.Native.Owner, shadow.Native.ExecutionOwner, shadow.Native.OwnerAt = live.Owner, live.ExecutionOwner, epoch
	queued, running, retrying := int64(1), int64(0), int64(0)
	shadow.Native.ObservedAt, shadow.Native.WorkerQueueCapable = before, true
	shadow.Native.Queued, shadow.Native.Running, shadow.Native.Retrying = &queued, &running, &retrying
	shadow.Native.Handoff, shadow.Native.LastRetention = &handoff, &retention
	encode := func(report backupMaintenanceShadow) []byte {
		t.Helper()
		raw, err := json.Marshal(report)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	raw := encode(shadow)
	approved, err := DraftBackupMaintenanceFreeze("fixture", "freeze-queue", live, raw)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := InspectBackupMaintenanceFreeze(approved)
	if err != nil || plan.ShadowDigest != digest(raw) || !plan.WorkerSince.Equal(epoch) {
		t.Fatalf("freeze did not bind the exact reviewed snapshot: %+v %v", plan, err)
	}
	if _, err := DraftBackupMaintenanceFreeze("fixture", "freeze-queue", live, []byte(`{"equal":true}`)); err == nil {
		t.Fatal("accepted claimed parity without evidence")
	}
	for _, test := range []struct {
		name string
		edit func(*backupMaintenanceShadow, *BackupMaintenanceObservation)
	}{
		{"wrong primary", func(s *backupMaintenanceShadow, _ *BackupMaintenanceObservation) { s.DatabaseSystem = "123456780" }},
		{"existing guard", func(s *backupMaintenanceShadow, _ *BackupMaintenanceObservation) {
			active := true
			s.FreezeInstalled = &active
		}},
		{"wrong database", func(s *backupMaintenanceShadow, _ *BackupMaintenanceObservation) { s.Database = "other" }},
		{"replica", func(s *backupMaintenanceShadow, _ *BackupMaintenanceObservation) { s.Primary = false }},
		{"different epoch", func(s *backupMaintenanceShadow, _ *BackupMaintenanceObservation) { s.Native.OwnerAt = preview }},
		{"mixed snapshots", func(s *backupMaintenanceShadow, _ *BackupMaintenanceObservation) { s.Native.ObservedAt = now }},
		{"live read precedes snapshot", func(_ *backupMaintenanceShadow, o *BackupMaintenanceObservation) { o.ObservedAt = preview }},
		{"false legacy binding", func(s *backupMaintenanceShadow, _ *BackupMaintenanceObservation) { s.Legacy.BoundPreview = false }},
		{"different preview", func(s *backupMaintenanceShadow, _ *BackupMaintenanceObservation) { s.Legacy.Attempts++ }},
		{"preview changed at readback", func(_ *backupMaintenanceShadow, o *BackupMaintenanceObservation) {
			changed := handoff
			changed.Attempts++
			o.Handoff = &changed
		}},
		{"no executing retention", func(s *backupMaintenanceShadow, _ *BackupMaintenanceObservation) { s.Native.LastRetention = nil }},
		{"missing queue count", func(s *backupMaintenanceShadow, _ *BackupMaintenanceObservation) { s.Native.Queued = nil }},
	} {
		t.Run(test.name, func(t *testing.T) {
			report, readback := shadow, live
			test.edit(&report, &readback)
			if _, err := DraftBackupMaintenanceFreeze("fixture", "freeze-queue", readback, encode(report)); err == nil {
				t.Fatal("accepted inconsistent shadow evidence")
			}
		})
	}
}
