//go:build linux

package nodefile

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path"

	"golang.org/x/sys/unix"
)

// csiStagingParent derives kubelet's persistent-device staging path. The
// driver is a verified component name and the opaque handle is always hashed.
func csiStagingParent(witness CRIMountWitness) (string, error) {
	if !validGrantIdentifier(witness.CSIDriver) || witness.CSIDriver == "." || witness.CSIDriver == ".." ||
		!validCSIVolumeHandle(witness.VolumeHandle) {
		return "", ErrUnauthorized
	}
	digest := sha256.Sum256([]byte(witness.VolumeHandle))
	return path.Join("plugins", "kubernetes.io", "csi", witness.CSIDriver, fmt.Sprintf("%x", digest)), nil
}

// pinCSIStagedAndPublishedRoot checks the independent root recorded by the
// node's CSI staging mount against the CRI-confirmed pod publication. It works
// only for drivers that stage on a distinct filesystem. The caller still
// needs live attachment, exclusivity, revocation and incarnation checks; this
// does not create a writable staging directory for file mutations.
func pinCSIStagedAndPublishedRoot(ctx context.Context, kubeletRoot string, witness CRIMountWitness) (*os.File, error) {
	published, err := csiPodVolumeParent(kubeletRoot, witness)
	if err != nil || ctx.Err() != nil {
		return nil, ErrUnauthorized
	}
	staging, err := csiStagingParent(witness)
	if err != nil {
		return nil, err
	}
	root, err := openKubeletRoot(kubeletRoot)
	if err != nil {
		return nil, ErrUnauthorized
	}
	defer unix.Close(root)
	podParent, err := unix.Openat2(root, published, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: mountResolveFlags,
	})
	if err != nil {
		return nil, ErrUnauthorized
	}
	defer unix.Close(podParent)
	podMeta, err := readRootOwnedCSIMetadata(ctx, podParent, "vol_data.json")
	if err != nil || validateKubeletCSIMetadata(podMeta, witness) != nil {
		return nil, ErrUnauthorized
	}
	stageParent, err := unix.Openat2(root, staging, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: mountResolveFlags,
	})
	if err != nil {
		return nil, ErrUnauthorized
	}
	defer unix.Close(stageParent)
	stageMeta, err := readRootOwnedCSIMetadata(ctx, stageParent, "vol_data.json")
	if err != nil || stageMeta["volumeHandle"] != witness.VolumeHandle || stageMeta["driverName"] != witness.CSIDriver {
		return nil, ErrUnauthorized
	}
	stageBase, err := observeMountedDirectory(stageParent)
	if err != nil {
		return nil, ErrUnauthorized
	}
	stage, err := openCSIMountChild(stageParent, "globalmount")
	if err != nil {
		return nil, ErrUnauthorized
	}
	defer unix.Close(stage)
	identity, err := observeMountedDirectory(stage)
	if err != nil || identity.id == stageBase.id || identity.root.device == stageBase.root.device ||
		identity.root.device.major == 0 || identity.root.inode == 0 {
		return nil, ErrUnauthorized
	}
	pinned, err := pinPublishedDirectory(ctx, podParent, "mount", identity.root)
	if err != nil {
		return nil, err
	}
	publishedIdentity, err := observeMountedDirectory(int(pinned.Fd()))
	if err != nil || publishedIdentity.id == identity.id {
		pinned.Close()
		return nil, ErrUnauthorized
	}
	confirmed, err := openCSIMountChild(stageParent, "globalmount")
	if err != nil {
		pinned.Close()
		return nil, ErrUnauthorized
	}
	defer unix.Close(confirmed)
	if current, err := observeMountedDirectory(confirmed); err != nil || current != identity || ctx.Err() != nil {
		pinned.Close()
		return nil, ErrUnauthorized
	}
	return pinned, nil
}
