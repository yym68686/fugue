package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/testkit"
)

func TestDeclaredHealthBudgetPreservesDefaultAndOuterCancellation(t *testing.T) {
	release := declarativerelease.PlanRelease{}
	if got := healthWaitTimeout(release, 120*time.Second); got != 120*time.Second {
		t.Fatal("default component budget changed", got)
	}
	release.Workload.HealthTimeoutSeconds = 240
	if got := healthWaitTimeout(release, 120*time.Second); got != 240*time.Second {
		t.Fatal("explicit cold recovery budget ignored", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cluster := &kubectlCluster{timeout: time.Millisecond}
	if observation, err := cluster.WaitHealthy(ctx, release, declarativerelease.TargetIdentity{Present: true}, nil); err == nil || !strings.Contains(err.Error(), context.Canceled.Error()) || observation.HealthDigest != "" {
		t.Fatal("longer budget bypassed outer cancellation or manufactured success", err)
	}
}

func TestReleaseExecutionBudgetIncludesForwardAndRollbackHealth(t *testing.T) {
	for _, tc := range []struct {
		name    string
		seconds int
		edge    bool
		want    time.Duration
	}{
		{name: "default", want: 6 * time.Minute},
		{name: "api", seconds: 180, want: 8 * time.Minute},
		{name: "maximum", seconds: 300, want: 12 * time.Minute},
		{name: "edge", edge: true, want: 12 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := declarativerelease.PlanRelease{
				Workload: declarativerelease.Workload{HealthTimeoutSeconds: tc.seconds},
			}
			if tc.edge {
				release.Transition = &declarativerelease.Transition{EdgeGroupAB: &declarativerelease.EdgeGroupABTransition{}}
			}
			got := releaseExecutionTimeout(release, 120*time.Second)
			testkit.Requiref(t, !(got != tc.want || got+2*componentLeaseFinalizationTimeout >= time.Duration(componentLeaseDurationSeconds)*time.Second), "unsafe execution budget %v; want %v and time for lease finalization", got, tc.want)
		})
	}
}
