//go:build linux

package nodefile

import (
	"context"
	"errors"
	"io"
	"os"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

// ReadMountResolver returns an owned directory FD for the exact, still-live
// Target and MountID in the binding. The resolver must obtain it from trusted
// runtime metadata, never from a client-supplied host path.
type ReadMountResolver interface {
	OpenReadMount(context.Context, Target, string) (*os.File, error)
}

// ReadMountExecutor is intentionally read-only. It only supports the typed
// Read operation; it never launches a process or traverses another mount.
type ReadMountExecutor struct {
	Resolver        ReadMountResolver
	ReservedTopDirs []string
}

func (e ReadMountExecutor) ExecuteFile(ctx context.Context, b Binding, data []byte) ([]byte, error) {
	req := b.Request
	if e.Resolver == nil || b.MountID == "" || data != nil || !validTarget(b.Target) || req.Operation != Read ||
		!validRequest(req, e.ReservedTopDirs) || ctx.Err() != nil || b.ExpiresAt.IsZero() ||
		!b.ExpiresAt.After(time.Now()) || b.ExpiresAt.Sub(b.IssuedAt) > MaxGrantLifetime {
		return nil, ErrUnauthorized
	}
	ctx, cancel := context.WithDeadline(ctx, b.ExpiresAt)
	defer cancel()
	root, err := e.Resolver.OpenReadMount(ctx, b.Target, b.MountID)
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
	fd, err := unix.Openat2(int(root.Fd()), req.Path, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, err
	}
	pinned := os.NewFile(uintptr(fd), "authorized-node-file")
	defer pinned.Close()
	info, err = pinned.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("node file read requires a regular file")
	}
	// Open the pinned regular inode, not the mutable pathname. O_PATH did
	// not read from a device or wait for a peer on a FIFO.
	f, err := os.Open("/proc/self/fd/" + strconv.Itoa(fd))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return nil, ErrUnauthorized
	}
	buf := make([]byte, req.Options.ReadMaxBytes)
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
	return buf[:read], nil
}
