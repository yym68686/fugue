//go:build linux

// Package workspacefs implements confined filesystem operations for a trusted
// filesystem helper. The helper mounts only platform-selected business storage
// and uses kernel-enforced openat2(RESOLVE_BENEATH|RESOLVE_NO_SYMLINKS|
// RESOLVE_NO_MAGICLINKS|RESOLVE_NO_XDEV) on pinned file descriptors.
package workspacefs

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"sort"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const confinedResolveFlags = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS |
	unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV

// ReadFile opens a regular, unaliased file under an already-open business
// volume. Mount crossing and link resolution are prohibited by the same
// kernel operation that acquires the handle. There is no path-based fallback.
func ReadFile(root *os.File, name string, limit int64, reserved []string) ([]byte, fs.FileInfo, error) {
	if root == nil || !BusinessRelativePath(name, reserved) || name == "." || limit < 1 || limit > MaxReadBytes {
		return nil, nil, ErrProtected
	}
	var fd int
	err := withVolume(root, func(rootFD int) error {
		var err error
		fd, err = unix.Openat2(rootFD, name, &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_CLOEXEC,
			Resolve: confinedResolveFlags,
		})
		return err
	})
	if err != nil {
		return nil, nil, classifyOpenError(err)
	}
	defer unix.Close(fd)

	var pinned unix.Stat_t
	if err := unix.Fstat(fd, &pinned); err != nil {
		return nil, nil, err
	}
	if pinned.Mode&unix.S_IFMT == unix.S_IFDIR {
		return nil, nil, fmt.Errorf("%w: %w", ErrIsDirectory, ErrProtected)
	}
	if !unaliasedRegularFile(pinned) {
		return nil, nil, ErrProtected
	}
	// Reopen the pinned regular inode, not a tenant-supplied path. The
	// helper's own procfs is trusted and the fd stays open until completion.
	readFD, err := unix.Open(fmt.Sprintf("/proc/self/fd/%d", fd), unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, err
	}
	file := os.NewFile(uintptr(readFD), path.Base(name))
	defer file.Close()
	var opened unix.Stat_t
	if err := unix.Fstat(readFD, &opened); err != nil {
		return nil, nil, err
	}
	if opened.Dev != pinned.Dev || opened.Ino != pinned.Ino || !unaliasedRegularFile(opened) {
		return nil, nil, ErrProtected
	}
	info, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}
	data, err := io.ReadAll(io.LimitReader(file, limit))
	return data, info, err
}

// ReadDirectFile reads a single mounted business file (not a directory mount)
// after verifying that the mount path has no symlink components and is an
// unaliased regular file.
func ReadDirectFile(mountPath string, limit int64) ([]byte, fs.FileInfo, error) {
	if !ValidMountRoot(mountPath) || limit < 1 || limit > MaxReadBytes {
		return nil, nil, ErrProtected
	}
	fd, err := openMountNoSymlinks(mountPath, unix.O_PATH|unix.O_CLOEXEC)
	if err != nil {
		return nil, nil, classifyOpenError(err)
	}
	defer unix.Close(fd)
	var pinned unix.Stat_t
	if err := unix.Fstat(fd, &pinned); err != nil {
		return nil, nil, err
	}
	if pinned.Mode&unix.S_IFMT == unix.S_IFDIR {
		return nil, nil, fmt.Errorf("%w: %w", ErrIsDirectory, ErrProtected)
	}
	if !unaliasedRegularFile(pinned) {
		return nil, nil, ErrProtected
	}
	readFD, err := unix.Open(fmt.Sprintf("/proc/self/fd/%d", fd), unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, err
	}
	file := os.NewFile(uintptr(readFD), path.Base(mountPath))
	defer file.Close()
	var opened unix.Stat_t
	if err := unix.Fstat(readFD, &opened); err != nil {
		return nil, nil, err
	}
	if opened.Dev != pinned.Dev || opened.Ino != pinned.Ino || !unaliasedRegularFile(opened) {
		return nil, nil, ErrProtected
	}
	info, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}
	data, err := io.ReadAll(io.LimitReader(file, limit))
	return data, info, err
}

// OpenMountRoot opens a platform-selected directory mount root without
// following any symbolic links along the mount path.
func OpenMountRoot(mountPath string) (*os.File, error) {
	if !ValidMountRoot(mountPath) {
		return nil, ErrProtected
	}
	fd, err := openMountNoSymlinks(mountPath, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NONBLOCK)
	if err != nil {
		return nil, classifyOpenError(err)
	}
	return os.NewFile(uintptr(fd), mountPath), nil
}

// ListDir returns direct children of rel under root. Symlinks, hard-linked
// regular files, device/FIFO nodes, and reserved names are excluded.
func ListDir(root *os.File, rel string, reserved []string) ([]TreeEntry, error) {
	if root == nil || !BusinessRelativePath(rel, reserved) {
		return nil, ErrProtected
	}
	var dirFD int
	err := withVolume(root, func(rootFD int) error {
		var err error
		dirFD, err = unix.Openat2(rootFD, rel, &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NONBLOCK,
			Resolve: confinedResolveFlags,
		})
		return err
	})
	if err != nil {
		return nil, classifyOpenError(err)
	}
	dir := os.NewFile(uintptr(dirFD), "workspace-dir")
	defer dir.Close()

	names, err := dir.Readdirnames(MaxTreeEntries + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if len(names) > MaxTreeEntries {
		return nil, fmt.Errorf("directory exceeds maximum entry limit of %d", MaxTreeEntries)
	}

	entries := make([]TreeEntry, 0, len(names))
	for _, name := range names {
		childRel := name
		if rel != "." {
			childRel = path.Join(rel, name)
		}
		if !BusinessRelativePath(childRel, reserved) {
			continue
		}
		childFD, err := unix.Openat2(dirFD, name, &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
			Resolve: confinedResolveFlags,
		})
		if err != nil {
			if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EXDEV) {
				continue
			}
			return nil, classifyOpenError(err)
		}
		var info unix.Stat_t
		statErr := unix.Fstat(childFD, &info)
		_ = unix.Close(childFD)
		if statErr != nil {
			return nil, statErr
		}
		kind := ""
		switch info.Mode & unix.S_IFMT {
		case unix.S_IFDIR:
			kind = "dir"
		case unix.S_IFREG:
			if !unaliasedRegularFile(info) {
				continue
			}
			kind = "file"
		default:
			continue
		}
		entries = append(entries, TreeEntry{
			Name:        name,
			Relative:    childRel,
			Kind:        kind,
			Size:        info.Size,
			Mode:        info.Mode & 0o777,
			ModifiedAt:  time.Unix(info.Mtim.Sec, info.Mtim.Nsec).UTC(),
			HasChildren: kind == "dir",
		})
	}
	sort.Slice(entries, func(i, j int) bool {
		if (entries[i].Kind == "dir") != (entries[j].Kind == "dir") {
			return entries[i].Kind == "dir"
		}
		return entries[i].Name < entries[j].Name
	})
	return entries, nil
}

// WriteFile atomically creates or replaces a regular unaliased file under root
// using a temporary file in the pinned parent directory and renameat2.
func WriteFile(root *os.File, rel string, data []byte, mode uint32, mkdirParents bool, reserved []string) (TreeEntry, error) {
	if root == nil || !BusinessRelativePath(rel, reserved) || rel == "." || int64(len(data)) > MaxWriteBytes {
		return TreeEntry{}, ErrProtected
	}
	parentRel, leaf := path.Dir(rel), path.Base(rel)
	if !validSingleLeaf(leaf, reserved) {
		return TreeEntry{}, ErrProtected
	}
	var result TreeEntry
	err := withVolume(root, func(rootFD int) error {
		parentFD, err := openDirConfined(rootFD, parentRel, mkdirParents, 0o755)
		if err != nil {
			return err
		}
		defer unix.Close(parentFD)

		existingInfo, statErr := statEntryConfined(parentFD, leaf)
		switch {
		case statErr == nil:
			if existingInfo.Mode&unix.S_IFMT == unix.S_IFDIR {
				return ErrIsDirectory
			}
			if !unaliasedRegularFile(existingInfo) {
				return ErrProtected
			}
		case !errors.Is(statErr, unix.ENOENT):
			return classifyOpenError(statErr)
		}
		effectiveMode := mode & 0o777
		if effectiveMode == 0 {
			if statErr == nil {
				effectiveMode = existingInfo.Mode & 0o777
			}
			if effectiveMode == 0 {
				effectiveMode = 0o644
			}
		}

		tmpName, err := tempFileName()
		if err != nil {
			return err
		}
		tmpFD, err := unix.Openat2(parentFD, tmpName, &unix.OpenHow{
			Flags:   unix.O_WRONLY | unix.O_CREAT | unix.O_EXCL | unix.O_NOFOLLOW | unix.O_CLOEXEC,
			Mode:    0o600,
			Resolve: confinedResolveFlags,
		})
		if err != nil {
			return classifyOpenError(err)
		}
		tmpFile := os.NewFile(uintptr(tmpFD), tmpName)
		cleaned := false
		defer func() {
			_ = tmpFile.Close()
			if !cleaned {
				_ = unix.Unlinkat(parentFD, tmpName, 0)
			}
		}()

		if n, err := tmpFile.Write(data); err != nil || n != len(data) {
			return errors.Join(err, io.ErrShortWrite)
		}
		if err := unix.Fchmod(tmpFD, effectiveMode); err != nil {
			return err
		}
		if err := tmpFile.Sync(); err != nil {
			return err
		}
		var staged unix.Stat_t
		if err := unix.Fstat(tmpFD, &staged); err != nil || staged.Size != int64(len(data)) || !unaliasedRegularFile(staged) {
			return ErrProtected
		}

		var flags uint
		if errors.Is(statErr, unix.ENOENT) {
			flags = unix.RENAME_NOREPLACE
		}
		if err := unix.Renameat2(parentFD, tmpName, parentFD, leaf, flags); err != nil {
			return classifyOpenError(err)
		}
		cleaned = true
		_ = unix.Fsync(parentFD)

		result = TreeEntry{
			Name:       leaf,
			Relative:   rel,
			Kind:       "file",
			Size:       staged.Size,
			Mode:       staged.Mode & 0o777,
			ModifiedAt: time.Unix(staged.Mtim.Sec, staged.Mtim.Nsec).UTC(),
		}
		return nil
	})
	return result, err
}

// WriteDirectFile overwrites a single mounted business file in place after
// verifying that it is an unaliased regular file with no symlink components.
// Single-file subPath mounts cannot be atomically renamed across mount points.
func WriteDirectFile(mountPath string, data []byte, mode uint32) (TreeEntry, error) {
	if !ValidMountRoot(mountPath) || int64(len(data)) > MaxWriteBytes {
		return TreeEntry{}, ErrProtected
	}
	fd, err := openMountNoSymlinks(mountPath, unix.O_PATH|unix.O_CLOEXEC)
	if err != nil {
		return TreeEntry{}, classifyOpenError(err)
	}
	defer unix.Close(fd)
	var pinned unix.Stat_t
	if err := unix.Fstat(fd, &pinned); err != nil {
		return TreeEntry{}, err
	}
	if pinned.Mode&unix.S_IFMT == unix.S_IFDIR {
		return TreeEntry{}, ErrIsDirectory
	}
	if !unaliasedRegularFile(pinned) {
		return TreeEntry{}, ErrProtected
	}
	writeFD, err := unix.Open(fmt.Sprintf("/proc/self/fd/%d", fd), unix.O_WRONLY|unix.O_CLOEXEC|unix.O_TRUNC, 0)
	if err != nil {
		return TreeEntry{}, err
	}
	file := os.NewFile(uintptr(writeFD), path.Base(mountPath))
	defer file.Close()
	var opened unix.Stat_t
	if err := unix.Fstat(writeFD, &opened); err != nil || opened.Dev != pinned.Dev || opened.Ino != pinned.Ino || !unaliasedRegularFile(opened) {
		return TreeEntry{}, ErrProtected
	}
	if n, err := file.Write(data); err != nil || n != len(data) {
		return TreeEntry{}, errors.Join(err, io.ErrShortWrite)
	}
	if mode != 0 {
		if err := unix.Fchmod(writeFD, mode&0o777); err != nil {
			return TreeEntry{}, err
		}
	}
	if err := file.Sync(); err != nil {
		return TreeEntry{}, err
	}
	var final unix.Stat_t
	if err := unix.Fstat(writeFD, &final); err != nil {
		return TreeEntry{}, err
	}
	return TreeEntry{
		Name:       path.Base(mountPath),
		Relative:   ".",
		Kind:       "file",
		Size:       final.Size,
		Mode:       final.Mode & 0o777,
		ModifiedAt: time.Unix(final.Mtim.Sec, final.Mtim.Nsec).UTC(),
	}, nil
}

// CreateDir creates a directory under root using confined openat2/mkdirat.
func CreateDir(root *os.File, rel string, mode uint32, parents bool, reserved []string) (TreeEntry, error) {
	if root == nil || !BusinessRelativePath(rel, reserved) || rel == "." {
		return TreeEntry{}, ErrProtected
	}
	if mode == 0 {
		mode = 0o755
	}
	mode &= 0o777
	parentRel, leaf := path.Dir(rel), path.Base(rel)
	if !validSingleLeaf(leaf, reserved) {
		return TreeEntry{}, ErrProtected
	}
	var result TreeEntry
	err := withVolume(root, func(rootFD int) error {
		parentFD, err := openDirConfined(rootFD, parentRel, parents, 0o755)
		if err != nil {
			return err
		}
		defer unix.Close(parentFD)

		err = unix.Mkdirat(parentFD, leaf, mode)
		if err != nil {
			if errors.Is(err, unix.EEXIST) {
				info, statErr := statEntryConfined(parentFD, leaf)
				if statErr != nil {
					return classifyOpenError(statErr)
				}
				if info.Mode&unix.S_IFMT != unix.S_IFDIR {
					return ErrNotDirectory
				}
				if !parents {
					return ErrConflict
				}
				result = TreeEntry{
					Name:        leaf,
					Relative:    rel,
					Kind:        "dir",
					Size:        info.Size,
					Mode:        info.Mode & 0o777,
					ModifiedAt:  time.Unix(info.Mtim.Sec, info.Mtim.Nsec).UTC(),
					HasChildren: true,
				}
				return nil
			}
			return classifyOpenError(err)
		}
		dirFD, err := unix.Openat2(parentFD, leaf, &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NONBLOCK,
			Resolve: confinedResolveFlags,
		})
		if err != nil {
			return classifyOpenError(err)
		}
		defer unix.Close(dirFD)
		_ = unix.Fchmod(dirFD, mode)
		var info unix.Stat_t
		if err := unix.Fstat(dirFD, &info); err != nil {
			return err
		}
		_ = unix.Fsync(dirFD)
		_ = unix.Fsync(parentFD)
		result = TreeEntry{
			Name:        leaf,
			Relative:    rel,
			Kind:        "dir",
			Size:        info.Size,
			Mode:        info.Mode & 0o777,
			ModifiedAt:  time.Unix(info.Mtim.Sec, info.Mtim.Nsec).UTC(),
			HasChildren: true,
		}
		return nil
	})
	return result, err
}

// DeletePath removes a file, symlink, or directory under root using pinned
// directory FDs and confined openat2/unlinkat. It never follows symlinks or
// crosses mounts.
func DeletePath(root *os.File, rel string, recursive bool, reserved []string) error {
	if root == nil || !BusinessRelativePath(rel, reserved) || rel == "." {
		return ErrProtected
	}
	parentRel, leaf := path.Dir(rel), path.Base(rel)
	if !validSingleLeaf(leaf, reserved) {
		return ErrProtected
	}
	return withVolume(root, func(rootFD int) error {
		parentFD, err := openDirConfined(rootFD, parentRel, false, 0)
		if err != nil {
			return err
		}
		defer unix.Close(parentFD)
		return deleteEntryConfined(parentFD, leaf, recursive, reserved, 0)
	})
}

func deleteEntryConfined(parentFD int, leaf string, recursive bool, reserved []string, depth int) error {
	if depth > MaxPathDepth || !validSingleLeaf(leaf, reserved) {
		return ErrProtected
	}
	info, err := statEntryConfined(parentFD, leaf)
	if err != nil {
		return classifyOpenError(err)
	}
	switch info.Mode & unix.S_IFMT {
	case unix.S_IFREG, unix.S_IFLNK:
		if err := unix.Unlinkat(parentFD, leaf, 0); err != nil {
			return classifyOpenError(err)
		}
		_ = unix.Fsync(parentFD)
		return nil
	case unix.S_IFDIR:
		if recursive {
			dirFD, err := unix.Openat2(parentFD, leaf, &unix.OpenHow{
				Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NONBLOCK,
				Resolve: confinedResolveFlags,
			})
			if err != nil {
				return classifyOpenError(err)
			}
			dir := os.NewFile(uintptr(dirFD), leaf)
			names, readErr := dir.Readdirnames(-1)
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				_ = dir.Close()
				return readErr
			}
			for _, child := range names {
				if err := deleteEntryConfined(dirFD, child, true, reserved, depth+1); err != nil {
					_ = dir.Close()
					return err
				}
			}
			_ = dir.Close()
		}
		if err := unix.Unlinkat(parentFD, leaf, unix.AT_REMOVEDIR); err != nil {
			return classifyOpenError(err)
		}
		_ = unix.Fsync(parentFD)
		return nil
	default:
		return ErrProtected
	}
}

func openMountNoSymlinks(mountPath string, finalFlags uint64) (int, error) {
	parts := strings.Split(strings.TrimPrefix(mountPath, "/"), "/")
	curFD, err := unix.Open("/", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, err
	}
	for i, part := range parts {
		if part == "" || part == "." || part == ".." {
			_ = unix.Close(curFD)
			return -1, ErrProtected
		}
		flags := uint64(unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NONBLOCK)
		if i == len(parts)-1 {
			flags = finalFlags
		}
		nextFD, err := unix.Openat2(curFD, part, &unix.OpenHow{
			Flags:   flags,
			Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_BENEATH,
		})
		_ = unix.Close(curFD)
		if err != nil {
			return -1, err
		}
		curFD = nextFD
	}
	return curFD, nil
}

func openDirConfined(rootFD int, rel string, createParents bool, mode uint32) (int, error) {
	fd, err := unix.Openat2(rootFD, rel, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NONBLOCK,
		Resolve: confinedResolveFlags,
	})
	if err == nil {
		return fd, nil
	}
	if !createParents {
		if errors.Is(err, unix.ENOENT) {
			return -1, ErrParentMissing
		}
		return -1, classifyOpenError(err)
	}
	if !errors.Is(err, unix.ENOENT) {
		return -1, classifyOpenError(err)
	}
	current, err := unix.Openat2(rootFD, ".", &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NONBLOCK,
		Resolve: confinedResolveFlags,
	})
	if err != nil {
		return -1, classifyOpenError(err)
	}
	for _, part := range strings.Split(rel, "/") {
		if part == "" || part == "." {
			continue
		}
		next, err := unix.Openat2(current, part, &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NONBLOCK,
			Resolve: confinedResolveFlags,
		})
		if errors.Is(err, unix.ENOENT) {
			if mkErr := unix.Mkdirat(current, part, mode); mkErr != nil && !errors.Is(mkErr, unix.EEXIST) {
				_ = unix.Close(current)
				return -1, classifyOpenError(mkErr)
			}
			next, err = unix.Openat2(current, part, &unix.OpenHow{
				Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NONBLOCK,
				Resolve: confinedResolveFlags,
			})
		}
		_ = unix.Close(current)
		if err != nil {
			return -1, classifyOpenError(err)
		}
		current = next
	}
	return current, nil
}

func statEntryConfined(parentFD int, leaf string) (unix.Stat_t, error) {
	var info unix.Stat_t
	fd, err := unix.Openat2(parentFD, leaf, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: confinedResolveFlags,
	})
	if err != nil {
		return info, err
	}
	defer unix.Close(fd)
	err = unix.Fstat(fd, &info)
	return info, err
}

func unaliasedRegularFile(info unix.Stat_t) bool {
	return info.Mode&unix.S_IFMT == unix.S_IFREG && info.Nlink == 1
}

func validSingleLeaf(leaf string, reserved []string) bool {
	if leaf == "" || leaf == "." || leaf == ".." || strings.ContainsAny(leaf, "/\\\x00") {
		return false
	}
	for _, denied := range reserved {
		if denied != "" && leaf == denied {
			return false
		}
	}
	return true
}

func tempFileName() (string, error) {
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	return ".fugue-fs-tmp-" + hex.EncodeToString(nonce[:]), nil
}

func classifyOpenError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, unix.ENOENT):
		return ErrNotFound
	case errors.Is(err, unix.ENOTDIR):
		return ErrNotDirectory
	case errors.Is(err, unix.EISDIR):
		return ErrIsDirectory
	case errors.Is(err, unix.ELOOP), errors.Is(err, unix.EXDEV), errors.Is(err, unix.EAGAIN):
		return ErrProtected
	case errors.Is(err, unix.ENOTEMPTY), errors.Is(err, unix.EEXIST):
		return ErrConflict
	default:
		return err
	}
}

func withVolume(root *os.File, fn func(int) error) error {
	conn, err := root.SyscallConn()
	if err != nil {
		return err
	}
	var result error
	if err := conn.Control(func(fd uintptr) { result = fn(int(fd)) }); err != nil {
		return err
	}
	return result
}
