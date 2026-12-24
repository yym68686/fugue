package nodeinstaller

import (
	"os/exec"
	"strings"
	"testing"
)

func TestLegacyRetirementOnlyUnlinksReviewedFile(t *testing.T) {
	cmd := exec.Command("python3", "-I", "-")
	cmd.Stdin = strings.NewReader(strings.Split(nodeStoragePython(), "if __name__ ==")[0] + `
from unittest.mock import Mock,patch
with tempfile.TemporaryDirectory() as folder:
    STATE=Path(folder)
    LEGACY_IMAGE=STATE/"archive"
    ROOT_MOUNT=STATE
    trusted=lambda p,*args:p
    run=Mock(return_value="")
    same_root_mount=Mock()
    image_immutable=Mock(return_value=True)
    set_immutable=Mock()
    forbid_image_users=Mock()
    LEGACY_IMAGE.write_bytes(b"original")
    marker=STATE/"legacy-retirement.json"
    inode=LEGACY_IMAGE.stat()
    proof=dict(state="detached", plan_sha256="f"*64, image=dict(inode=inode.st_ino, size=inode.st_size, handles=["claim"]), allocated_bytes=inode.st_blocks*512)
    def deny(f):
        try:f()
        except ValueError:return
        raise AssertionError("unsafe archive transition")
    deny(detached_observation)
    persist(marker,proof)
    assert detached_observation()[1]["state"]=="detached"
    other=STATE/"other"
    os.link(LEGACY_IMAGE,other)
    deny(lambda:unlink_legacy_image(proof))
    other.unlink()
    run.return_value="attached"
    deny(lambda:unlink_legacy_image(proof))
    run.return_value=""
    deny(lambda:unlink_legacy_image(dict(proof, allocated_bytes=1)))
    LEGACY_IMAGE.rename(other)
    LEGACY_IMAGE.write_bytes(b"replaced")
    deny(lambda:unlink_legacy_image(proof))
    assert LEGACY_IMAGE.read_bytes()==b"replaced"
    LEGACY_IMAGE.unlink()
    other.rename(LEGACY_IMAGE)
    set_immutable.assert_not_called()
    with patch("os.unlink",side_effect=PermissionError):
        try:unlink_legacy_image(proof)
        except PermissionError:pass
        else:raise AssertionError("expected simulated interruption")
    assert [x.args[1] for x in set_immutable.call_args_list]==[False,True]
    assert LEGACY_IMAGE.read_bytes()==b"original"
    persist(marker,dict(proof,state="unlinking",free_before_bytes=1))
    unlink_legacy_image(proof)
    assert not LEGACY_IMAGE.exists()
    # Crash after unlink must not publish a completed retirement.
    assert detached_observation()[1]["state"]=="detached"
    persist(marker,dict(proof,state="retired",free_before_bytes=1,free_after_bytes=10))
    assert detached_observation()[1]["state"]=="retired"
    LEGACY_IMAGE.write_bytes(b"new")
    deny(detached_observation)
    assert LEGACY_IMAGE.read_bytes()==b"new"
`)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
}
