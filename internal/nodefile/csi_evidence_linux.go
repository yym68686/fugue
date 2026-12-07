//go:build linux

package nodefile

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path"
	"strconv"

	"golang.org/x/sys/unix"
)

const maxCSIMetadataBytes = 16 << 10

// csiPodVolumeParent derives the kubelet-managed directory independently of
// CRI. The opaque driver volume handle is never used as a path component.
func csiPodVolumeParent(root string, witness CRIMountWitness) (string, error) {
	if !cleanVolumePath(root) || !validTarget(witness.Target) ||
		!validGrantIdentifier(witness.Target.PodUID) || !validGrantIdentifier(witness.VolumeName) ||
		witness.Target.PodUID == "." || witness.Target.PodUID == ".." || witness.VolumeName == "." || witness.VolumeName == ".." ||
		!validGrantIdentifier(witness.CSIDriver) || !validCSIVolumeHandle(witness.VolumeHandle) {
		return "", ErrUnauthorized
	}
	rel := path.Join("pods", witness.Target.PodUID, "volumes", "kubernetes.io~csi", witness.VolumeName)
	if witness.RuntimeSource != path.Join(root, rel, "mount") {
		return "", ErrUnauthorized
	}
	return rel, nil
}

// checkKubeletCSIMetadata proves only the local kubelet record, not the
// kernel mount, backing device, or live attachment. In particular kubelet
// writes vol_data.json before NodePublishVolume succeeds. This function
// grants no access and never opens the volume or a path supplied by CRI.
func checkKubeletCSIMetadata(ctx context.Context, kubeletRoot string, witness CRIMountWitness) error {
	rel, err := csiPodVolumeParent(kubeletRoot, witness)
	if err != nil || ctx.Err() != nil {
		return ErrUnauthorized
	}
	root, err := openKubeletRoot(kubeletRoot)
	if err != nil {
		return ErrUnauthorized
	}
	defer unix.Close(root)
	data, err := readRootOwnedCSIMetadata(ctx, root, rel+"/vol_data.json")
	if err != nil {
		return err
	}
	return validateKubeletCSIMetadata(data, witness)
}

func openKubeletRoot(kubeletRoot string) (int, error) {
	return unix.Openat2(unix.AT_FDCWD, kubeletRoot, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS,
	})
}

func readRootOwnedCSIMetadata(ctx context.Context, parent int, name string) (map[string]string, error) {
	if ctx.Err() != nil {
		return nil, ErrUnauthorized
	}
	fd, err := unix.Openat2(parent, name, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_CLOEXEC, Resolve: mountResolveFlags,
	})
	if err != nil {
		return nil, ErrUnauthorized
	}
	defer unix.Close(fd)
	var before, after unix.Stat_t
	if unix.Fstat(fd, &before) != nil || !unaliasedRegularFile(before) || before.Uid != 0 ||
		before.Mode&0022 != 0 || before.Size < 2 || before.Size > maxCSIMetadataBytes {
		return nil, ErrUnauthorized
	}
	// Inspect the inode before opening for I/O, then reopen the pinned file,
	// not the pathname, so an unexpected special file is never read.
	readFD, err := unix.Open("/proc/self/fd/"+strconv.Itoa(fd), unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, ErrUnauthorized
	}
	f := os.NewFile(uintptr(readFD), "kubelet-csi-metadata")
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxCSIMetadataBytes+1))
	if err != nil || int64(len(raw)) != before.Size || unix.Fstat(readFD, &after) != nil ||
		before.Dev != after.Dev || before.Ino != after.Ino || before.Mode != after.Mode || before.Nlink != after.Nlink || before.Uid != after.Uid ||
		before.Mtim != after.Mtim || before.Ctim != after.Ctim || before.Size != after.Size || ctx.Err() != nil {
		return nil, ErrUnauthorized
	}
	return decodeCSIMetadata(raw)
}

func matchKubeletCSIMetadata(raw []byte, witness CRIMountWitness) error {
	data, err := decodeCSIMetadata(raw)
	if err != nil {
		return err
	}
	return validateKubeletCSIMetadata(data, witness)
}

func decodeCSIMetadata(raw []byte) (map[string]string, error) {
	if len(raw) > maxCSIMetadataBytes {
		return nil, ErrUnauthorized
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return nil, ErrUnauthorized
	}
	data := make(map[string]string)
	for dec.More() {
		keyToken, err := dec.Token()
		key, ok := keyToken.(string)
		if err != nil || !ok {
			return nil, ErrUnauthorized
		}
		if _, exists := data[key]; exists {
			return nil, ErrUnauthorized
		}
		value, err := dec.Token()
		text, ok := value.(string)
		if err != nil || !ok {
			return nil, ErrUnauthorized
		}
		data[key] = text
	}
	if token, err := dec.Token(); err != nil || token != json.Delim('}') {
		return nil, ErrUnauthorized
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, ErrUnauthorized
	}
	return data, nil
}

func validateKubeletCSIMetadata(data map[string]string, witness CRIMountWitness) error {
	if data["specVolID"] != witness.VolumeName || data["volumeHandle"] != witness.VolumeHandle ||
		data["driverName"] != witness.CSIDriver || data["nodeName"] != witness.Target.Node ||
		data["volumeLifecycleMode"] != "Persistent" || data["attachmentID"] != csiAttachmentName(witness.VolumeAdmission) {
		return ErrUnauthorized
	}
	return nil
}
