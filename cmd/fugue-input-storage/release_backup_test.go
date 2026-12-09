package main

import "testing"
import "fugue/internal/testkit"

func TestReleaseBackupFlagsRejectUnrelatedOperations(t *testing.T) {
	testkit.Require(t, validReleaseBackupFlags(map[string]bool{"mode": true, "release-backup-contract": true}), "exact read-only flags refused")
	for _, key := range []string{"apply", "rehearse", "digest", "backup-contract", "source-verification-contract"} {
		testkit.Require(t, !validReleaseBackupFlags(map[string]bool{"mode": true, "release-backup-contract": true, key: true}), "unrelated operation accepted", key)
	}
}
