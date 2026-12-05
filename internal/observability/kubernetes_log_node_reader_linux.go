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
	"k8s.io/apimachinery/pkg/util/validation"
)

type nodeLogReader struct {
	node string
	root *os.File
}

// Open the configured read-only CRI root once. Every later open is confined
// to that mount and rejects symlinks; names come from authorized Pod metadata.
func newNodeLogReader(path, node string) (*nodeLogReader, error) {
	if len(validation.IsDNS1123Subdomain(node)) != 0 || !strings.HasPrefix(path, "/") || path == "/" || strings.Contains(path, "/../") || strings.HasSuffix(path, "/..") {
		return nil, errors.New("a dedicated absolute CRI log root and an exact node identity are required")
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	root := os.NewFile(uintptr(fd), path)
	probe, err := openNodeLogChild(root, ".", unix.O_DIRECTORY)
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	_ = probe.Close()
	return &nodeLogReader{node: node, root: root}, nil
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

func (s *nodeLogReader) directory(target kubernetesLogTarget) (*os.File, string, error) {
	if s.node != target.pod.Spec.NodeName {
		return nil, "", rotationFailure("rotation_identity_invalid", "CRI log source does not belong to this node")
	}
	path, prefix, ok := rotationLogIdentity(target)
	if !ok {
		return nil, "", rotationFailure("rotation_identity_invalid", "CRI log source identity is unavailable")
	}
	dir, err := openNodeLogChild(s.root, path, unix.O_DIRECTORY)
	if err != nil {
		return nil, "", err
	}
	return dir, prefix, nil
}

func openNodeRegularLog(ctx context.Context, dir *os.File, name string) (io.ReadCloser, error) {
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
	return nodeLogStream{ReadCloser: f, ctx: ctx}, nil
}

// Regular files are read a bounded chunk at a time. Check the deadline on
// every read, including a decoded file that never produces a usable record.
type nodeLogStream struct {
	io.ReadCloser
	ctx context.Context
}

func (f nodeLogStream) Read(p []byte) (int, error) {
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	return f.ReadCloser.Read(p)
}

func (s *nodeLogReader) openCurrent(ctx context.Context, target kubernetesLogTarget, maxLine int) (io.ReadCloser, error) {
	dir, prefix, err := s.directory(target)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	current, err := openNodeRegularLog(ctx, dir, prefix)
	if err != nil {
		return nil, err
	}
	return &rotationLogReader{
		files: []rotationLogFile{{prefix, prefix}}, current: current,
		maxLine: maxLine, partial: map[string]*rotationCRIRecord{},
	}, nil
}

func (s *nodeLogReader) open(ctx context.Context, target kubernetesLogTarget, maxLine int) (*rotationLogReader, error) {
	dir, prefix, err := s.directory(target)
	if err != nil {
		return nil, err
	}
	ok := false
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
	get := func(name string) (io.ReadCloser, error) {
		return openNodeRegularLog(ctx, dir, name)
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
	return &rotationLogReader{files: after, current: current, get: get,
		maxLine: maxLine, partial: map[string]*rotationCRIRecord{}, release: dir.Close}, nil
}
