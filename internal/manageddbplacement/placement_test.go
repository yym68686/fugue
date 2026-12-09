package manageddbplacement

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAppDatabaseRecoveryPlanUsesOwnedDatabasePlacement(t *testing.T) {
	app := model.App{Spec: model.AppSpec{RuntimeID: "app-runtime"}}
	database := model.AppPostgresSpec{
		RuntimeID: "owned-runtime", PrimaryNodeName: "source", FailoverTargetRuntimeID: "replica-runtime",
		Instances: 2, SynchronousReplicas: 1, StorageSize: "30Gi",
	}
	desired, plan, err := PrepareRecovery(app, &database, RecoveryRequest{TargetNodeName: " target "})
	testkit.Requiref(t, !(err != nil || plan.TargetRuntimeID != "owned-runtime" || plan.TargetNodeName != "target" || !plan.LivePreflightPending), "unexpected recovery plan: %#v, %v", plan, err)
	pg := desired.Postgres
	testkit.Requiref(t, !(pg == nil || pg.PrimaryNodeName != "target" || pg.FailoverTargetRuntimeID != "" || pg.Instances != 2 || pg.SynchronousReplicas != 1 || pg.StorageSize != "30Gi"), "unexpected desired database: %#v", pg)
	testkit.Requiref(t, !(database.PrimaryNodeName != "source" || database.FailoverTargetRuntimeID != "replica-runtime"), "recovery plan changed the source database: %#v", database)
}

func TestManagedPostgresStorageGrowthKeepsExistingPlacement(t *testing.T) {
	current := &model.AppPostgresSpec{StorageSize: "5Gi", StorageClassName: "local", PrimaryNodeName: "worker"}
	for _, tc := range []struct {
		name, node, source, target, size, class string
		want                                    bool
	}{
		{"same pin", "worker", "r1", "r1", "10Gi", "local", true},
		{"unspecified pin", "", "r1", "r1", "10Gi", "local", true},
		{"new pin", "other", "r1", "r1", "10Gi", "local", false},
		{"new runtime", "worker", "r1", "r2", "10Gi", "local", false},
		{"new class", "worker", "r1", "r1", "10Gi", "remote", false},
		{"same capacity", "worker", "r1", "r1", "5120Mi", "local", false},
		{"shrink", "worker", "r1", "r1", "4Gi", "local", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			desired := *current
			desired.StorageSize = tc.size
			desired.StorageClassName = tc.class
			if got := ManagedPostgresStorageGrowthInPlace(current, &desired, tc.source, tc.target, tc.node); got != tc.want {
				t.Fatalf("got %t want %t", got, tc.want)
			}
		})
	}
}
