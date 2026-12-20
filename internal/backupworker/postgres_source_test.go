package backupworker

import (
	"context"
	"errors"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

type primaryLab struct {
	LonghornClient
	role, primary string
}

func (l *primaryLab) GetJSON(_ context.Context, path string, out any) error {
	if strings.Contains(path, "persistentvolumeclaims?") {
		pvc := func(name, role, kind string) snapshotObject {
			return snapshotObject{
				"metadata": snapshotObject{"namespace": "tenant", "uid": name + "-uid", "name": name,
					"labels":          snapshotObject{"cnpg.io/cluster": "database", "cnpg.io/instanceRole": role, "cnpg.io/instanceName": name, "cnpg.io/pvcRole": kind},
					"ownerReferences": []any{snapshotObject{"kind": "Cluster", "name": "database", "uid": "cluster-uid", "apiVersion": runtime.CloudNativePGAPIVersion}}},
				"spec": snapshotObject{"storageClassName": "longhorn", "volumeName": "pv-" + name}, "status": snapshotObject{"phase": "Bound"},
			}
		}
		claims := []snapshotObject{pvc(l.primary, "primary", "PG_DATA")}
		switch l.role {
		case "PG_WAL", "PG_TABLESPACE", "unknown":
			claims = append(claims, pvc("db-special", "replica", l.role))
		case "primary", "replica":
			claims = append(claims, pvc("db-other", l.role, "PG_DATA"))
		}
		return copyResponse(snapshotObject{"items": claims}, out)
	}
	if !strings.HasSuffix(path, "/persistentvolumes/pv-"+l.primary) {
		return errors.New("unexpected operation")
	}
	return copyResponse(snapshotObject{
		"metadata": snapshotObject{"uid": "pv-uid", "name": "pv-" + l.primary},
		"spec": snapshotObject{"storageClassName": "longhorn", "claimRef": snapshotObject{"name": l.primary, "namespace": "tenant", "uid": l.primary + "-uid"},
			"csi": snapshotObject{"driver": "driver.longhorn.io", "volumeHandle": "volume-" + l.primary}},
		"status": snapshotObject{"phase": "Bound"},
	}, out)
}
func TestManagedPostgresSnapshotBoundary(t *testing.T) {
	client := &primaryLab{primary: "db-one", role: "replica"}
	source, err := postgresVolume(t.Context(), client, "tenant", "database")
	if err != nil || source.instance != "db-one" || source.clusterUID != "cluster-uid" {
		t.Fatal(source, err)
	}
	for _, role := range []string{"PG_WAL", "PG_TABLESPACE", "unknown", "primary"} {
		client.role = role
		if _, err := postgresVolume(t.Context(), client, "tenant", "database"); err == nil {
			t.Fatalf("accepted %s", role)
		}
	}
	client.role, client.primary = "replica", "db-two"
	if err := source.stable(t.Context(), client, "tenant", "database"); err == nil {
		t.Fatal("role change was not fenced")
	}
}

type databaseSnapshotFixture struct {
	*snapshotLab
	policy model.BackupPolicy
}

func (f databaseSnapshotFixture) GetBackupPolicy(string, string, bool) (model.BackupPolicy, error) {
	return f.policy, nil
}
func (f databaseSnapshotFixture) BackupArtifactExistsForRun(string) (bool, error) {
	return f.recorded != 0, nil
}

func TestManagedSnapshotNeverRequestsExportCredentials(t *testing.T) {
	f := &databaseSnapshotFixture{snapshotLab: newSnapshotLab(t)}
	f.app.Spec.Postgres = &model.AppPostgresSpec{ServiceName: "database", Database: "records"}
	target, engine, err := ResolveEngine(model.BackupTarget{Type: model.BackupTargetAppDatabase, AppID: f.app.ID, TenantID: f.app.TenantID, ProjectID: f.app.ProjectID}, model.BackupEngineLonghornSnapshot, true)
	if err != nil {
		t.Fatal(err)
	}
	f.policy = model.BackupPolicy{ID: "database-policy", Target: target, Engine: engine, RemoteSnapshotRequired: true, Status: model.BackupPolicyStatusActive, Enabled: true}
	run := model.BackupRun{ID: "database-run", PolicyID: f.policy.ID, Target: target, AppID: f.app.ID, BackendID: f.backend.ID}
	snapshotErr := errors.New("snapshot not available")
	snapshots := 0
	db := DatabaseEngines{Store: f,
		AppSnapshot: func(_ context.Context, r model.BackupRun, app model.App, b model.BackupBackend) ([]model.BackupArtifact, error) {
			snapshots++
			if r.Target.Engine != model.BackupEngineLonghornSnapshot || !r.Target.RemoteSnapshotRequired || app.ID != f.app.ID || b.ID != f.backend.ID {
				t.Fatal("wrong snapshot target")
			}
			return nil, snapshotErr
		},
		AppPostgresPassword: func(context.Context, model.BackupRun) (string, error) {
			t.Fatal("snapshot requested a logical export credential")
			return "", errors.New("unexpected export")
		},
	}
	check := func(want error) {
		t.Helper()
		if out, err := db.RunApp(t.Context(), run); len(out) != 0 || !errors.Is(err, want) {
			t.Fatalf("artifacts %d, error %v, want %v", len(out), err, want)
		}
	}
	check(snapshotErr)
	f.app.Spec.Postgres.Suspended = true
	check(ErrManagedPostgresSuspended)
	f.app.Spec.Postgres.Suspended = false
	f.policy.Engine = model.BackupEngineLogicalPGDump
	f.policy.Target.Engine = model.BackupEngineLogicalPGDump
	f.policy.RemoteSnapshotRequired = false
	f.policy.Target.RemoteSnapshotRequired = false
	if _, err = db.RunApp(t.Context(), run); err == nil {
		t.Fatal("queued snapshot followed a changed export policy")
	}
	if snapshots != 1 || f.recorded != 0 {
		t.Fatalf("got %d attempts and %d records", snapshots, f.recorded)
	}
}
