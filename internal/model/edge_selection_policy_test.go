package model

import "testing"
import "fugue/internal/testkit"

func TestDefaultEdgeSelectionPolicyIsStickyAndValidated(t *testing.T) {
	policy := DefaultEdgeSelectionPolicy()
	testkit.Require(t, policy != nil, "default policy is nil")
	testkit.NoErr(t, policy.Validate(), "default policy must validate")
	testkit.Requiref(t, !(policy.Mode != EdgeSelectionModeStickyLatency || !policy.Sticky || policy.StandbyCount != 1), "unexpected sticky policy: %+v", policy)
}

func TestEdgeSelectionPolicyRejectsUnsafeValues(t *testing.T) {
	policy := *DefaultEdgeSelectionPolicy()
	policy.FailureThreshold = 0
	testkit.Require(t, policy.Validate() != nil, "zero failure threshold must be rejected")
	policy = *DefaultEdgeSelectionPolicy()
	policy.Mode = "country_pinned"
	testkit.Require(t, policy.Validate() != nil, "unknown selection mode must be rejected")
}
