package store

import (
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestImageReplicationTaskAdvisoryLockIdentityIsTextSafeAndUnambiguous(t *testing.T) {
	first := model.ImageReplicationTask{
		ID: "", ImageID: "image", SourceReplicaID: "a\x00b", TargetNodeID: "c",
		TargetRuntimeID: "runtime", TargetClusterNodeName: "node", Priority: "normal",
	}
	second := first
	second.SourceReplicaID = "a"
	second.TargetNodeID = "b\x00c"

	left, err := imageReplicationTaskAdvisoryLockIdentity(first)
	mustNoErr(t, err)
	right, err := imageReplicationTaskAdvisoryLockIdentity(second)
	mustNoErr(t, err)
	testkit.Require(t, !(strings.ContainsRune(left, '\x00') || strings.ContainsRune(right, '\x00')), "advisory lock identity must be valid PostgreSQL text without NUL bytes")
	testkit.Requiref(t, left != right, "distinct task identities collided: %q", left)
	again, err := imageReplicationTaskAdvisoryLockIdentity(first)
	testkit.Requiref(t, !(err != nil || again != left), "identity must be deterministic: %q vs %q (err=%v)", left, again, err)
}
