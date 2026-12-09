//go:build linux || darwin

package sshnode

import (
	"fugue/internal/testkit"
	"net"
	"os"
	"path/filepath"
	"testing"
)

func TestLocalListenerFencesItsSocket(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "fugue-ssh-test-socket-")
	testkit.NoErr(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "exec.sock")
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	testkit.NoErr(t, err)
	stale.SetUnlinkOnClose(false)
	_ = stale.Close()
	listener, err := ListenLocal(path)
	testkit.Require(t, err == nil, "stale socket was not recovered", err)
	defer listener.Close()
	info, err := os.Lstat(path)
	testkit.Require(t, !(err != nil || info.Mode().Perm() != 0o600), "unsafe socket mode", err)
	if unexpected, err := ListenLocal(path); err == nil {
		unexpected.Close()
		t.Fatal("second listener replaced active socket")
	}
	client, err := net.Dial("unix", path)
	testkit.Require(t, err == nil, "active socket was disturbed", err)
	_ = client.Close()
	testkit.NoErr(t, listener.Close())
	testkit.NoErr(t, os.WriteFile(path, []byte("foreign"), 0o600))
	if unexpected, err := ListenLocal(path); err == nil {
		unexpected.Close()
		t.Fatal("listener replaced nonsocket path")
	}
	if info, err := os.Lstat(path); err != nil || !info.Mode().IsRegular() {
		t.Fatal("foreign path was changed", err)
	}
}
