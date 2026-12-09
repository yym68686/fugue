package model

import "testing"
import "fugue/internal/testkit"

func TestAppNodeLossPolicyValidationAndLegacyDefaults(t *testing.T) {
	seconds := int64(0)
	for _, policy := range []*AppNodeLossPolicy{nil, {Mode: AppNodeLossWait}, {Mode: AppNodeLossLegacy}, {Mode: AppNodeLossReplace}, {Mode: AppNodeLossReplace, TolerationSeconds: &seconds}} {
		testkit.NoErr(t, ValidateAppNodeLossPolicy(policy))
	}
	for _, policy := range []*AppNodeLossPolicy{{}, {Mode: "automatic"}, {Mode: AppNodeLossWait, TolerationSeconds: &seconds}, {Mode: AppNodeLossLegacy, TolerationSeconds: &seconds}} {
		testkit.Require(t, ValidateAppNodeLossPolicy(policy) != nil, "invalid policy accepted", policy)
	}
	seconds = -1
	testkit.Require(t, ValidateAppNodeLossPolicy(&AppNodeLossPolicy{Mode: AppNodeLossReplace, TolerationSeconds: &seconds}) != nil, "negative timeout accepted")
	seconds = 86401
	testkit.Require(t, ValidateAppNodeLossPolicy(&AppNodeLossPolicy{Mode: AppNodeLossReplace, TolerationSeconds: &seconds}) != nil, "excessive timeout accepted")
	var legacy AppSpec
	ApplyAppSpecDefaults(&legacy)
	testkit.Require(t, legacy.NodeLoss == nil, "reading legacy spec silently changed lifecycle")
}
