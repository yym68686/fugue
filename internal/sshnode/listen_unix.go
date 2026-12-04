//go:build linux || darwin

package sshnode

import (
	"errors"
	"net"
	"os"
	"path/filepath"

	"fugue/internal/managedssh"

	"golang.org/x/sys/unix"
)

// ListenLocal owns a dedicated platform directory, never a tenant mount.
// The process lock fences both stale-file cleanup and the active listener.
func ListenLocal(path string) (net.Listener, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || len(path) > 103 {
		return nil, managedssh.ErrConfiguration
	}
	fd, err := unix.Open(path+".lock", unix.O_CREAT|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_RDONLY|unix.O_NONBLOCK, 0o600)
	if err != nil {
		return nil, err
	}
	defer func() {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
	}()
	var state unix.Stat_t
	if err := unix.Fstat(fd, &state); err != nil || state.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, managedssh.ErrConfiguration
	}
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, err
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode().Type() != os.ModeSocket {
			return nil, managedssh.ErrConfiguration
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = listener.Close()
		return nil, err
	}
	owned := &localListener{UnixListener: listener, fd: fd}
	fd = -1
	return owned, nil
}

type localListener struct {
	*net.UnixListener
	fd int
}

func (listener *localListener) Close() error {
	// Server.Serve and its caller may both close. Release the lock only when
	// the first Close succeeds and the socket path has been unlinked.
	err := listener.UnixListener.Close()
	if err == nil {
		_ = unix.Close(listener.fd)
	}
	return err
}
