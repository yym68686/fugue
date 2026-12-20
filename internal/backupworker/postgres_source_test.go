package backupworker

import (
	"context"
	"errors"
	"strings"
	"testing"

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
