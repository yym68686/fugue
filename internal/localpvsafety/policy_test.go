package localpvsafety

import (
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestRequiredFreeBytesUsesLargerAbsoluteOrPercentReserve(t *testing.T) {
	t.Parallel()

	if got := RequiredFreeBytes(20 << 30); got != 5<<30 {
		t.Fatalf("20Gi required free = %d, want %d", got, int64(5<<30))
	}
	if got := RequiredFreeBytes(100 << 30); got != 10<<30 {
		t.Fatalf("100Gi required free = %d, want %d", got, int64(10<<30))
	}
}

func TestHasCapacityHeadroomRejectsInvalidAndLowFreeCapacity(t *testing.T) {
	t.Parallel()

	testkit.Require(t, !HasCapacityHeadroom(100<<30, 1<<30), "expected one GiB free in a 100GiB volume group to fail")
	testkit.Require(t, HasCapacityHeadroom(100<<30, 12<<30), "expected twelve GiB free in a 100GiB volume group to pass")
	testkit.Require(t, !(HasCapacityHeadroom(0, 0) || HasCapacityHeadroom(10, 11)), "expected invalid capacity observations to fail")
}

func TestFilesystemCapacityConvergedAllowsFormattingOverhead(t *testing.T) {
	t.Parallel()

	testkit.Require(t, !FilesystemCapacityConverged(28<<30, 40<<30), "expected a 28Gi filesystem not to satisfy a 40Gi provisioned volume")
	testkit.Require(t, FilesystemCapacityConverged(38<<30, 40<<30), "expected a 38Gi filesystem to satisfy a 40Gi provisioned volume")
}

func TestIsFreshUsesTTL(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.July, 27, 8, 0, 0, 0, time.UTC)
	testkit.Require(t, IsFresh(now.Add(-30*time.Minute), now, time.Hour), "expected recent inventory to be fresh")
	testkit.Require(t, !IsFresh(now.Add(-2*time.Hour), now, time.Hour), "expected old inventory to be stale")
	testkit.Require(t, !IsFresh(now.Add(10*time.Minute), now, time.Hour), "expected an implausibly future-dated inventory to be stale")
}
