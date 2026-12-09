//go:build linux

package runtimeprofile

import (
	"fugue/internal/testkit"
	"net"
	"os"
	"testing"
)

func TestRuntimeProfileRejectsOtherUsersAndNonUnixPeers(t *testing.T) {
	for _, row := range []struct {
		uid, owner uint32
		allowed    bool
	}{{0, 65532, true}, {65532, 65532, true}, {1000, 65532, false}, {65532, 0, false}, {0, 0, true}} {
		testkit.Requiref(t, runtimeUIDAllowed(row.uid, row.owner) == row.allowed, "unexpected peer authorization: %+v", row)
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	testkit.Require(t, !runtimePeerAllowed(a, uint32(os.Geteuid())), "non-Unix peer bypassed kernel credential check")
}

func TestRuntimeProfileChecksActualKernelPeer(t *testing.T) {
	socket, err := net.ListenUnix("unix", &net.UnixAddr{Name: t.TempDir() + "/profile.sock", Net: "unix"})
	testkit.NoErr(t, err)
	defer socket.Close()
	client, err := net.DialUnix("unix", nil, socket.Addr().(*net.UnixAddr))
	testkit.NoErr(t, err)
	defer client.Close()
	server, err := socket.AcceptUnix()
	testkit.NoErr(t, err)
	defer server.Close()
	uid := uint32(os.Geteuid())
	testkit.Require(t, runtimePeerAllowed(server, uid), "kernel-authenticated owner was rejected")
	testkit.Require(t, !(uid != 0 && runtimePeerAllowed(server, uid+1)), "another UID bypassed socket authentication")
}
