package edgecontrol

import (
	"errors"
	"fugue/internal/inputarchive"
	"fugue/internal/testkit"
	"testing"
)

func TestRetiredPendingRetentionDoesNotEraseLegacyRequirements(t *testing.T) {
	for _, state := range []persistentGroupState{
		{PendingRootsRequired: true},
		{PendingRootRecords: []GroupPendingRootRecord{{Receipt: inputarchive.PendingRootReceipt{RegistryRevision: 1}}}},
	} {
		testkit.Require(t, errors.Is(validateGroupPendingRoots(state), ErrGroupPendingRoot), "invalid legacy retention state treated as empty")
	}
	mustNoErr(t, validateGroupPendingRoots(persistentGroupState{}))
}
