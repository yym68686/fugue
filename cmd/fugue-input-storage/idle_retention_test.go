package main

import "testing"
import "fugue/internal/testkit"

func TestRetentionInventoryModes(t *testing.T) {
	for _, mode := range []string{"archive-retention-inventory", "archive-retention-prepared-inventory", idleRetentionMode} {
		testkit.Require(t, isRetentionInventoryMode(mode), mode)
	}
	for _, mode := range []string{"archive-retire", "archive-copy", "archive-retention-idle-inventory-apply", ""} {
		testkit.Require(t, !isRetentionInventoryMode(mode), mode)
	}
}
