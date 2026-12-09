package backupworker

import (
	"context"
	"testing"
	"time"

	"fugue/internal/kubelease"
	"fugue/internal/model"

	"fugue/internal/testkit"
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type handoffLeaseReader struct {
	kubelease.Client
	lease coordinationv1.Lease
	found bool
}

func (r handoffLeaseReader) Get(context.Context, string, string) (coordinationv1.Lease, bool, error) {
	return r.lease, r.found, nil
}

func TestCoordinationClearForHandoff(t *testing.T) {
	now := time.Now().UTC()
	duration := int32(120)
	config := CoordinationConfig{LeaseNamespace: "system", LeaseName: "control-plane-backup"}
	for _, tc := range []struct {
		name, holder, status  string
		found, expired, clear bool
		reads                 int
	}{
		{name: "unprovisioned Lease waits"},
		{name: "no holder", found: true, clear: true},
		{name: "ongoing backup", found: true, holder: "backup/run"},
		{name: "expired release holder", found: true, holder: "release/run", expired: true},
		{name: "expired live run", found: true, holder: "backup/run", expired: true, status: model.BackupRunStatusRunning, reads: 1},
		{name: "expired completed run", found: true, holder: "backup/run", expired: true, status: model.BackupRunStatusFailed, clear: true, reads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			renewed := metav1.NewMicroTime(now)
			if tc.expired {
				renewed = metav1.NewMicroTime(now.Add(-time.Hour))
			}
			lease := coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{
				HolderIdentity: &tc.holder, RenewTime: &renewed, LeaseDurationSeconds: &duration,
			}}
			reads := 0
			clear, err := config.CoordinationClearForHandoff(t.Context(), handoffLeaseReader{lease: lease, found: tc.found}, now, func(_ context.Context, id string) (model.BackupRun, error) {
				reads++
				testkit.Checkf(t, id == "run", "unexpected durable run %q", id)
				return model.BackupRun{ID: id, Status: tc.status, Target: model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase}}, nil
			})
			testkit.Requiref(t, !(err != nil || clear != tc.clear || reads != tc.reads), "clear = %v, err = %v, durable reads = %d, expected clear = %v and %d reads", clear, err, reads, tc.clear, tc.reads)
		})
	}
}
