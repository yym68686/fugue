package backupworker

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/objectstorage"
)

func TestFailedRunNamespaceNeverListsTheBackendRoot(t *testing.T) {
	for _, test := range []struct{ kind, prefix string }{
		{model.BackupTargetControlPlaneDatabase, "control-plane/"},
		{model.BackupTargetRegistry, "platform/registry/"},
		{model.BackupTargetAppDatabase, "apps/tenant/"},
		{model.BackupTargetPersistentStorage, "apps/tenant/"},
		{model.BackupTargetDataWorkspace, "data-workspaces/tenant/"},
		{"unknown", ""},
	} {
		t.Run(test.kind, func(t *testing.T) {
			run := model.BackupRun{Target: model.BackupTarget{Type: test.kind, TenantID: "tenant"}}
			if got := failedRunNamespace(run); got != test.prefix {
				t.Fatalf("got %q, want %q", got, test.prefix)
			}
		})
	}
	for _, tenant := range []string{"..", "tenant/path", "", "."} {
		run := model.BackupRun{Target: model.BackupTarget{Type: model.BackupTargetAppDatabase, TenantID: tenant}}
		if got := failedRunNamespace(run); got != "" {
			t.Fatalf("invalid owner %q permitted prefix %q", tenant, got)
		}
	}
}

func TestFailedRunScanRetainsAmbiguousMovedObjects(t *testing.T) {
	run := model.BackupRun{ID: "run", TenantID: "tenant", ProjectID: "new", AppID: "app", Target: model.BackupTarget{Type: model.BackupTargetAppDatabase}}
	keys, _, err := FailedRunObjectKeys(run, "root", []objectstorage.ObjectInfo{
		{Key: "root/apps/tenant/new/app/run/database.dump"},
		{Key: "root/apps/tenant/old/app/run/manifest.json"},
	})
	if err == nil || len(keys) != 0 {
		t.Fatalf("ambiguous prior project permitted deletion of %v, err %v", keys, err)
	}
	run.Target.TenantID = "other"
	if got := failedRunNamespace(run); got != "" {
		t.Fatalf("conflicting owner selected %q", got)
	}
}
