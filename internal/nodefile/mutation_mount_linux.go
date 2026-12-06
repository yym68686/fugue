//go:build linux

package nodefile

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// MutationMountResolver must return two owned descriptors obtained from the
// live runtime. The workspace must occupy a dedicated volume, not a subpath
// of a shared writable filesystem. Staging must be on the same volume, but
// unreachable by workloads (including aliases or preexisting descriptors).
// An executor must not publish or infer these capabilities from user paths.
type MutationMountResolver interface {
	OpenMutationMount(context.Context, Target, string) (root, staging *os.File, err error)
}

// MutationMountExecutor handles only bounded, typed operations. No command
// string or host pathname is passed to the runtime.
type MutationMountExecutor struct {
	Resolver        MutationMountResolver
	ReservedTopDirs []string
}

type mutationMountReceipt struct {
	Operation Operation `json:"operation"`
	Path      string    `json:"path"`
	Size      int64     `json:"size"`
	Mode      uint32    `json:"mode"`
	Modified  time.Time `json:"modified_at"`
}

const mountResolveFlags = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV

func (e MutationMountExecutor) ExecuteFile(ctx context.Context, b Binding, data []byte) ([]byte, error) {
	r := b.Request
	now := time.Now()
	if e.Resolver == nil || ctx.Err() != nil || !validTarget(b.Target) || b.MountID == "" ||
		b.IssuedAt.IsZero() || b.IssuedAt.After(now) || !b.ExpiresAt.After(now) || b.ExpiresAt.Sub(b.IssuedAt) > MaxGrantLifetime ||
		!validRequest(r, e.ReservedTopDirs) || strings.Count(r.Path, "/") >= 64 {
		return nil, ErrUnauthorized
	}
	switch r.Operation {
	case Write:
		w := r.Options.Write
		if data == nil || ValidateWrite(w, data, w.Mode, w.MkdirParents) != nil {
			return nil, ErrUnauthorized
		}
	case Mkdir, Remove:
		// Recursive removal is not the same operation as rmdir. Reject it
		// before touching the filesystem until a bounded protocol exists.
		if data != nil || r.Options.Recursive {
			return nil, ErrUnauthorized
		}
	default:
		return nil, ErrUnauthorized
	}
	ctx, cancel := context.WithDeadline(ctx, b.ExpiresAt)
	defer cancel()
	root, stage, err := e.Resolver.OpenMutationMount(ctx, b.Target, b.MountID)
	if root != nil {
		defer root.Close()
	}
	if stage != nil && stage != root {
		defer stage.Close()
	}
	if err != nil || root == nil || stage == nil || ctx.Err() != nil {
		return nil, ErrUnauthorized
	}
	rootFD, stageFD := int(root.Fd()), int(stage.Fd())
	var ri, si unix.Stat_t
	if unix.Fstat(rootFD, &ri) != nil || unix.Fstat(stageFD, &si) != nil ||
		ri.Mode&unix.S_IFMT != unix.S_IFDIR || si.Mode&unix.S_IFMT != unix.S_IFDIR ||
		ri.Dev != si.Dev || ri.Ino == si.Ino || si.Mode&0077 != 0 || si.Uid != uint32(os.Geteuid()) {
		return nil, ErrUnauthorized
	}
	parent, leaf := path.Dir(r.Path), path.Base(r.Path)
	createParents := r.Operation == Write && r.Options.Write.MkdirParents || r.Operation == Mkdir && r.Options.Parents
	parentFD, err := openMutationDirectory(ctx, rootFD, stageFD, parent, createParents)
	if err != nil {
		return nil, err
	}
	defer unix.Close(parentFD)
	receipt := mutationMountReceipt{Operation: r.Operation, Path: r.Path}
	var result unix.Stat_t
	switch r.Operation {
	case Write:
		if err := replaceMountFile(ctx, parentFD, stageFD, leaf, data, r.Options.Write.Mode, &result); err != nil {
			return nil, err
		}
	case Mkdir:
		if err := installMountDirectory(ctx, parentFD, stageFD, leaf, r.Options.Mode, r.Options.Parents, &result); err != nil {
			return nil, err
		}
	case Remove:
		if err := removeMountEntry(ctx, parentFD, leaf); err != nil {
			return nil, err
		}
		return json.Marshal(receipt)
	}
	receipt.Size, receipt.Mode = result.Size, result.Mode&0777
	receipt.Modified = time.Unix(result.Mtim.Sec, result.Mtim.Nsec).UTC()
	return json.Marshal(receipt)
}

func mountDirFD(root int, rel string) (int, error) {
	return unix.Openat2(root, rel, &unix.OpenHow{
		Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: mountResolveFlags,
	})
}

func openMutationDirectory(ctx context.Context, root, stage int, rel string, parents bool) (int, error) {
	fd, err := mountDirFD(root, rel)
	if !parents || !errors.Is(err, unix.ENOENT) {
		return fd, err
	}
	current, err := mountDirFD(root, ".")
	if err != nil {
		return -1, err
	}
	for _, component := range strings.Split(rel, "/") {
		if err := ctx.Err(); err != nil {
			_ = unix.Close(current)
			return -1, err
		}
		next, err := mountDirFD(current, component)
		if errors.Is(err, unix.ENOENT) {
			var info unix.Stat_t
			if err = installMountDirectory(ctx, current, stage, component, 0755, true, &info); err == nil {
				next, err = mountDirFD(current, component)
			}
		}
		_ = unix.Close(current)
		if err != nil {
			return -1, err
		}
		current = next
	}
	return current, nil
}

func stagedMountName() (string, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	return "operation-" + hex.EncodeToString(nonce[:]), nil
}

func mountEntryStat(parent int, leaf string) (unix.Stat_t, error) {
	var info unix.Stat_t
	fd, err := unix.Openat2(parent, leaf, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC, Resolve: mountResolveFlags,
	})
	if err != nil {
		return info, err
	}
	defer unix.Close(fd)
	err = unix.Fstat(fd, &info)
	return info, err
}

func replaceMountFile(ctx context.Context, parent, stage int, leaf string, data []byte, mode uint32, result *unix.Stat_t) error {
	name, err := stagedMountName()
	if err != nil {
		return err
	}
	fd, err := unix.Openat(stage, name, unix.O_WRONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_CREAT|unix.O_EXCL, 0600)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), "staged-node-file")
	defer f.Close()
	defer unix.Unlinkat(stage, name, 0)
	if n, err := f.Write(data); err != nil || n != len(data) {
		return errors.Join(err, io.ErrShortWrite)
	}
	if err := unix.Fchmod(fd, mode); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := unix.Fstat(fd, result); err != nil || result.Size != int64(len(data)) || !unaliasedRegularFile(*result) {
		return ErrUnauthorized
	}
	info, err := mountEntryStat(parent, leaf)
	switch {
	case err == nil && !unaliasedRegularFile(info):
		return ErrUnauthorized
	case err != nil && !errors.Is(err, unix.ENOENT):
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var flags uint
	if errors.Is(err, unix.ENOENT) {
		flags = unix.RENAME_NOREPLACE
	}
	// Replacing an existing name never writes into that inode, even if an
	// application races to swap in a link. Directories cannot be replaced by
	// a regular file. Creation may not overwrite a concurrently added name.
	if err := unix.Renameat2(stage, name, parent, leaf, flags); err != nil {
		return err
	}
	return errors.Join(unix.Fsync(parent), unix.Fsync(stage))
}

func installMountDirectory(ctx context.Context, parent, stage int, leaf string, mode uint32, acceptExisting bool, result *unix.Stat_t) error {
	name, err := stagedMountName()
	if err != nil {
		return err
	}
	if err := unix.Mkdirat(stage, name, 0700); err != nil {
		return err
	}
	defer unix.Unlinkat(stage, name, unix.AT_REMOVEDIR)
	fd, err := mountDirFD(stage, name)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	if err := unix.Fchmod(fd, mode); err != nil {
		return err
	}
	if err := unix.Fsync(fd); err != nil {
		return err
	}
	if err := unix.Fstat(fd, result); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err = unix.Renameat2(stage, name, parent, leaf, unix.RENAME_NOREPLACE)
	if acceptExisting && errors.Is(err, unix.EEXIST) {
		info, inspectErr := mountEntryStat(parent, leaf)
		if inspectErr != nil || info.Mode&unix.S_IFMT != unix.S_IFDIR {
			return ErrUnauthorized
		}
		*result = info // Do not chmod an existing inode.
		return unix.Fsync(parent)
	}
	if err != nil {
		return err
	}
	return errors.Join(unix.Fsync(parent), unix.Fsync(stage))
}

func removeMountEntry(ctx context.Context, parent int, leaf string) error {
	info, err := mountEntryStat(parent, leaf)
	if err != nil {
		return err
	}
	var flags int
	switch info.Mode & unix.S_IFMT {
	case unix.S_IFDIR:
		flags = unix.AT_REMOVEDIR
	case unix.S_IFREG, unix.S_IFLNK:
		// unlink removes only the authorized name, not any link target.
	default:
		return ErrUnauthorized
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := unix.Unlinkat(parent, leaf, flags); err != nil {
		return err
	}
	return unix.Fsync(parent)
}
