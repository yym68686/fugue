//go:build linux

package nodefile

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path"
	"sort"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

// ReadMountResolver returns an owned directory FD for the exact, still-live
// Target and MountID in the binding. The resolver must obtain it from trusted
// runtime metadata, never from a client-supplied host path.
type ReadMountResolver interface {
	OpenReadMount(context.Context, Binding) (*os.File, error)
}

// ReadMountExecutor supports only typed reads and directory listings. It
// never launches a process or traverses another mount.
type ReadMountExecutor struct {
	Resolver        ReadMountResolver
	ReservedTopDirs []string
}

func (e ReadMountExecutor) ExecuteFile(ctx context.Context, b Binding, data []byte) ([]byte, error) {
	req := b.Request
	if e.Resolver == nil || b.MountID == "" || data != nil || !validTarget(b.Target) || (req.Operation != Read && req.Operation != List) ||
		!validRequest(req, e.ReservedTopDirs) || ctx.Err() != nil || b.ExpiresAt.IsZero() ||
		!b.ExpiresAt.After(time.Now()) || b.ExpiresAt.Sub(b.IssuedAt) > MaxGrantLifetime {
		return nil, ErrUnauthorized
	}
	// The directory receipt currently describes direct children only. Do
	// not acknowledge a signed depth we cannot honor.
	if req.Operation == List && req.Options.Depth > 1 {
		return nil, ErrUnauthorized
	}
	ctx, cancel := context.WithDeadline(ctx, b.ExpiresAt)
	defer cancel()
	root, err := e.Resolver.OpenReadMount(ctx, b)
	if err != nil || root == nil {
		if root != nil {
			_ = root.Close()
		}
		return nil, ErrUnauthorized
	}
	defer root.Close()
	info, err := root.Stat()
	if err != nil || !info.IsDir() || ctx.Err() != nil {
		return nil, ErrUnauthorized
	}
	if req.Operation == List {
		return e.listMount(ctx, root, req.Path)
	}
	fd, err := unix.Openat2(int(root.Fd()), req.Path, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, readPathError(err)
	}
	pinned := os.NewFile(uintptr(fd), "authorized-node-file")
	defer pinned.Close()
	var before unix.Stat_t
	if err := unix.Fstat(fd, &before); err != nil {
		return nil, err
	}
	if before.Mode&unix.S_IFMT == unix.S_IFDIR {
		return nil, ErrReadPathWrongKind
	}
	if !unaliasedRegularFile(before) {
		return nil, ErrUnauthorized
	}
	// Open the pinned regular inode, not the mutable pathname. O_PATH did
	// not read from a device or wait for a peer on a FIFO.
	f, err := os.Open("/proc/self/fd/" + strconv.Itoa(fd))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var opened unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &opened); err != nil || !unaliasedRegularFile(opened) ||
		before.Dev != opened.Dev || before.Ino != opened.Ino {
		return nil, ErrUnauthorized
	}
	buf := make([]byte, min(int64(req.Options.ReadMaxBytes), opened.Size))
	read := 0
	for read < len(buf) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n, err := f.Read(buf[read:min(len(buf), read+(64<<10))])
		read += n
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if n == 0 {
			return nil, io.ErrNoProgress
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var final unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &final); err != nil {
		return nil, err
	}
	if !unaliasedRegularFile(final) || opened.Size != final.Size || opened.Mtim != final.Mtim ||
		opened.Ctim != final.Ctim || opened.Mode != final.Mode || read != len(buf) {
		// Contents or metadata changed while reading. Do not return bytes
		// and size from different versions of the inode.
		return nil, ErrNodeFileUnavailable
	}
	return json.Marshal(ReadReceipt{
		Content: buf, Size: opened.Size, Mode: opened.Mode & 0777,
		ModifiedAt: time.Unix(opened.Mtim.Sec, opened.Mtim.Nsec).UTC(),
		Truncated:  opened.Size > int64(req.Options.ReadMaxBytes),
	})
}

func unaliasedRegularFile(info unix.Stat_t) bool {
	return info.Mode&unix.S_IFMT == unix.S_IFREG && info.Nlink == 1
}

func readPathError(err error) error {
	switch {
	case errors.Is(err, unix.ENOENT):
		return ErrReadPathNotFound
	case errors.Is(err, unix.ENOTDIR):
		return ErrReadPathWrongKind
	case errors.Is(err, unix.ELOOP), errors.Is(err, unix.EXDEV):
		return ErrUnauthorized
	default:
		return err
	}
}

const maxDirectoryEntries = 4096

func (e ReadMountExecutor) listMount(ctx context.Context, root *os.File, rel string) ([]byte, error) {
	fd, err := unix.Openat2(int(root.Fd()), rel, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NONBLOCK,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, readPathError(err)
	}
	dir := os.NewFile(uintptr(fd), "authorized-node-directory")
	defer dir.Close()
	names, err := dir.Readdirnames(maxDirectoryEntries + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if len(names) > maxDirectoryEntries {
		return nil, errors.New("node file directory exceeds entry limit")
	}
	entries := make([]DirectoryEntry, 0, len(names))
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		child := Request{Operation: List, Path: path.Join(rel, name)}
		if !validRequest(child, e.ReservedTopDirs) {
			continue
		}
		childFD, err := unix.Openat2(fd, name, &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
		})
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EXDEV) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var info unix.Stat_t
		err = unix.Fstat(childFD, &info)
		_ = unix.Close(childFD)
		if err != nil {
			return nil, err
		}
		kind := "file"
		switch info.Mode & unix.S_IFMT {
		case unix.S_IFDIR:
			kind = "dir"
		case unix.S_IFLNK:
			kind = "symlink"
		case unix.S_IFREG:
			if !unaliasedRegularFile(info) {
				continue
			}
		default:
			continue
		}
		entries = append(entries, DirectoryEntry{
			Name: name, Path: child.Path, Kind: kind, Size: info.Size,
			Mode: info.Mode & 0777, ModifiedAt: time.Unix(info.Mtim.Sec, info.Mtim.Nsec).UTC(),
		})
	}
	sort.Slice(entries, func(i, j int) bool {
		if (entries[i].Kind == "dir") != (entries[j].Kind == "dir") {
			return entries[i].Kind == "dir"
		}
		return entries[i].Name < entries[j].Name
	})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	receipt, err := json.Marshal(entries)
	if err != nil {
		return nil, err
	}
	if len(receipt) > maxReceiptBytes {
		return nil, errors.New("node file directory exceeds receipt limit")
	}
	return receipt, nil
}
