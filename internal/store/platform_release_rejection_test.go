package store

import (
	"errors"
	"fugue/internal/testkit"
	"testing"
)

func TestReleaseRejectionPreservesCauseAndSpecificStage(t *testing.T) {
	inner := platformReleaseRejected("routing_source_selection", ErrConflict)
	outer := platformReleaseRejected("capability_admission", inner)
	testkit.Require(t, !(!errors.Is(outer, ErrConflict) || outer.Error() != ErrConflict.Error() || PlatformReleaseFailureStage(outer) != "routing_source_selection"), "diagnostic wrapper changed semantics")
	testkit.Require(t, platformReleaseRejected("phase", nil) == nil, "diagnostics invented failure")
}
