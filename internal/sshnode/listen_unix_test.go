//go:build linux || darwin

package sshnode

import (
	"net"
	"os"
	"path/filepath"
	"testing"
)

func TestLocalListenerFencesItsSocket(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "fugue-ssh-test-socket-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "exec.sock")
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	stale.SetUnlinkOnClose(false)
	_ = stale.Close()
	listener, err := ListenLocal(path)
	if err != nil {
		t.Fatal("stale socket was not recovered", err)
	}
	defer listener.Close()
	info, err := os.Lstat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatal("unsafe socket mode", err)
	}
	if unexpected, err := ListenLocal(path); err == nil {
		unexpected.Close()
		t.Fatal("second listener replaced active socket")
	}
	client, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal("active socket was disturbed", err)
	}
	_ = client.Close()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("foreign"), 0o600); err != nil {
		t.Fatal(err)
	}
	if unexpected, err := ListenLocal(path); err == nil {
		unexpected.Close()
		t.Fatal("listener replaced nonsocket path")
	}
	if info, err := os.Lstat(path); err != nil || !info.Mode().IsRegular() {
		t.Fatal("foreign path was changed", err)
	}
}
