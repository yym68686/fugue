//go:build linux

// Package workspacefs implements file reads for a trusted filesystem helper.
// The helper must run outside the workload's process namespace and mount only
// a platform-selected business volume. It must not mount secret or internal
// platform storage. This package is not an authorization layer.
package workspacefs

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"strings"

	"golang.org/x/sys/unix"
)

var ErrProtected = errors.New("workspace path not accessible")

// ReadFile opens a regular, unaliased file under an already-open business
// volume. Mount crossing and link resolution are prohibited by the same
// kernel operation that acquires the handle. There is no path-based fallback.
func ReadFile(root *os.File, name string, limit int64, reserved []string) ([]byte, fs.FileInfo, error) {
	if root == nil || !BusinessRelativePath(name, reserved) || name == "." || limit < 1 || limit > 10*1024*1024 {
		return nil, nil, ErrProtected
	}
	var fd int
	err := withVolume(root, func(rootFD int) error {
		var err error
		fd, err = unix.Openat2(rootFD, name, &unix.OpenHow{
			Flags: unix.O_PATH | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS |
				unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
		})
		return err
	})
	if err != nil {
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EXDEV) || errors.Is(err, unix.EAGAIN) {
			return nil, nil, ErrProtected
		}
		return nil, nil, err
	}
	defer unix.Close(fd)

	var pinned unix.Stat_t
	if err := unix.Fstat(fd, &pinned); err != nil {
		return nil, nil, err
	}
	if pinned.Mode&unix.S_IFMT != unix.S_IFREG || pinned.Nlink != 1 {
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
	if opened.Dev != pinned.Dev || opened.Ino != pinned.Ino || opened.Mode&unix.S_IFMT != unix.S_IFREG || opened.Nlink != 1 {
		return nil, nil, ErrProtected
	}
	info, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}
	data, err := io.ReadAll(io.LimitReader(file, limit))
	return data, info, err
}

// BusinessRelativePath rejects aliases and protected components before the
// request reaches the kernel. The caller supplies its platform-owned list of
// reserved components; refusing symlinks does not secure mixed-content roots.
func BusinessRelativePath(name string, reserved []string) bool {
	if !fs.ValidPath(name) || strings.ContainsRune(name, 0) {
		return false
	}
	for _, component := range strings.Split(name, "/") {
		for _, denied := range reserved {
			if component == denied {
				return false
			}
		}
	}
	return true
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
