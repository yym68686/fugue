//go:build linux

package nodefile

import (
	"context"
	"os"

	"golang.org/x/sys/unix"
)

type mountDevice struct{ major, minor uint32 }

type csiRootIdentity struct {
	device mountDevice
	inode  uint64
}

type mountedDirectory struct {
	id   uint64
	root csiRootIdentity
}

// pinCSIPublishedMount pins the already-published directory without reading
// file contents. The expected device and root inode must come from a separate,
// live CSI attachment verifier, not from the path or CRI witness.
// This is not by itself an admission decision: the caller still has to
// validate that attachment, its exclusivity, and the live workload.
func pinCSIPublishedMount(ctx context.Context, kubeletRoot string, witness CRIMountWitness, expected csiRootIdentity) (*os.File, error) {
	rel, err := csiPodVolumeParent(kubeletRoot, witness)
	if err != nil || ctx.Err() != nil || expected.device.major == 0 || expected.inode == 0 {
		return nil, ErrUnauthorized
	}
	root, err := unix.Openat2(unix.AT_FDCWD, kubeletRoot, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return nil, ErrUnauthorized
	}
	defer unix.Close(root)
	parent, err := unix.Openat2(root, rel, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: mountResolveFlags,
	})
	if err != nil {
		return nil, ErrUnauthorized
	}
	defer unix.Close(parent)
	return pinPublishedDirectory(ctx, parent, "mount", expected)
}

func pinPublishedDirectory(ctx context.Context, parent int, name string, expected csiRootIdentity) (*os.File, error) {
	parentIdentity, err := observeMountedDirectory(parent)
	if err != nil || ctx.Err() != nil || expected.device == parentIdentity.root.device {
		return nil, ErrUnauthorized
	}
	open := func() (int, error) {
		// This final component must cross a mount boundary. No ancestor,
		// symlink, or client-supplied path is resolved here.
		return unix.Openat2(parent, name, &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS,
		})
	}
	fd, err := open()
	if err != nil {
		return nil, ErrUnauthorized
	}
	pinned := os.NewFile(uintptr(fd), "published-volume")
	identity, err := observeMountedDirectory(fd)
	if err != nil || identity.id == parentIdentity.id || identity.root != expected || ctx.Err() != nil {
		pinned.Close()
		return nil, ErrUnauthorized
	}
	// Reobserve the current name without letting a different mount replace
	// the descriptor we will return. A pinned FD alone can survive unmount.
	current, err := open()
	if err != nil {
		pinned.Close()
		return nil, ErrUnauthorized
	}
	defer unix.Close(current)
	observed, err := observeMountedDirectory(current)
	if err != nil || observed != identity || ctx.Err() != nil {
		pinned.Close()
		return nil, ErrUnauthorized
	}
	return pinned, nil
}

func observeMountedDirectory(fd int) (mountedDirectory, error) {
	var info unix.Statx_t
	const fields = unix.STATX_TYPE | unix.STATX_INO | unix.STATX_MNT_ID_UNIQUE
	if unix.Statx(fd, "", unix.AT_EMPTY_PATH|unix.AT_STATX_DONT_SYNC, fields, &info) != nil ||
		info.Mask&fields != fields || info.Mode&unix.S_IFMT != unix.S_IFDIR || info.Mnt_id == 0 {
		return mountedDirectory{}, ErrUnauthorized
	}
	return mountedDirectory{
		id:   info.Mnt_id,
		root: csiRootIdentity{device: mountDevice{info.Dev_major, info.Dev_minor}, inode: info.Ino},
	}, nil
}
