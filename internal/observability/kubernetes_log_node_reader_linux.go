//go:build linux

package observability

import (
	"context"
	"errors"
	"io"
	"os"
	"reflect"
	"strings"

	"golang.org/x/sys/unix"
)

type nodeLogReader struct {
	node string
	root *os.File
}

// Open the configured read-only CRI root once. Every later open is confined
// to that mount and rejects symlinks; names come from authorized Pod metadata.
func newNodeLogReader(path, node string) (*nodeLogReader, error) {
	if node == "" || !strings.HasPrefix(path, "/") || path == "/" || strings.Contains(path, "/../") || strings.HasSuffix(path, "/..") {
		return nil, errors.New("a dedicated absolute CRI log root and an exact node identity are required")
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	return &nodeLogReader{node: node, root: os.NewFile(uintptr(fd), path)}, nil
}

func (s *nodeLogReader) Close() error { return s.root.Close() }

func openNodeLogChild(root *os.File, path string, flags uint64) (*os.File, error) {
	fd, err := unix.Openat2(int(root.Fd()), path, &unix.OpenHow{
		Flags:   flags | unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NONBLOCK,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

func (s *nodeLogReader) open(ctx context.Context, target kubernetesLogTarget, maxLine int) (*rotationLogReader, error) {
	if s.node != target.pod.Spec.NodeName {
		return nil, rotationFailure("rotation_identity_invalid", "CRI log source does not belong to this node")
	}
	path, prefix, ok := rotationLogIdentity(target)
	if !ok {
		return nil, rotationFailure("rotation_identity_invalid", "CRI log source identity is unavailable")
	}
	dir, err := openNodeLogChild(s.root, path, unix.O_DIRECTORY)
	if err != nil {
		return nil, err
	}
	ok = false
	defer func() {
		if !ok {
			_ = dir.Close()
		}
	}()
	list := func() ([]rotationLogFile, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entry, err := openNodeLogChild(dir, ".", unix.O_DIRECTORY)
		if err != nil {
			return nil, err
		}
		defer entry.Close()
		names, err := entry.Readdirnames(513)
		if err != nil && err != io.EOF {
			return nil, err
		}
		if len(names) > 512 {
			return nil, rotationFailure("rotation_inventory_limit", "CRI directory inventory exceeds bound")
		}
		return selectRotationLogFiles(names, prefix)
	}
	get := func(name string) (*os.File, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		f, err := openNodeLogChild(dir, name, 0)
		if err != nil {
			return nil, err
		}
		info, err := f.Stat()
		if err != nil || !info.Mode().IsRegular() {
			_ = f.Close()
			return nil, rotationFailure("rotation_file_unavailable", "CRI log is not a regular file")
		}
		return f, nil
	}
	before, err := list()
	if err != nil {
		return nil, err
	}
	current, err := get(prefix)
	if err != nil {
		return nil, err
	}
	after, err := list()
	if err != nil || !reflect.DeepEqual(before, after) {
		_ = current.Close()
		if err != nil {
			return nil, err
		}
		return nil, rotationFailure("rotation_inventory_changed", "CRI log inventory changed")
	}
	ok = true
	return &rotationLogReader{files: after, current: current, get: func(name string) (io.ReadCloser, error) {
		f, err := get(name)
		if err != nil {
			return nil, err
		}
		return f, nil
	}, maxLine: maxLine, partial: map[string]*rotationCRIRecord{}, release: dir.Close}, nil
}
