package runtimeprofile

import (
	"context"
	"encoding/json"
	"fugue/internal/testkit"
	"io"
	"net"
	"net/http"
	"os"
	"testing"
	"time"
)

func TestRuntimeEndpointUsesLocalAuthenticatedSocketAndServesProfiles(t *testing.T) {
	temporary := testkit.Must(os.CreateTemp("/tmp", "fugue-diagnostics-*.sock"))(t)
	socketPath := temporary.Name()
	testkit.NoErr(t, temporary.Close())
	testkit.NoErr(t, os.Remove(socketPath))
	t.Cleanup(func() { _ = os.Remove(socketPath) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	testkit.NoErr(t, startRuntimeEndpointAt(ctx, "api", socketPath))
	info := testkit.Must(os.Stat(socketPath))(t)
	testkit.Requiref(t, info.Mode().Perm() == runtimeSocketMode(), "socket permissions=%o, want %o", info.Mode().Perm(), runtimeSocketMode())
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "unix", socketPath)
	}}
	client := &http.Client{Transport: transport, Timeout: 2 * time.Second}
	defer transport.CloseIdleConnections()

	response := testkit.Must(client.Get("http://runtime/v1/status"))(t)
	defer response.Body.Close()
	var status map[string]any
	testkit.NoErr(t, json.NewDecoder(response.Body).Decode(&status))
	testkit.Requiref(t, status["component"] == "api", "unexpected status: %+v", status)

	profileResponse := testkit.Must(client.Get("http://runtime/v1/profile/heap"))(t)
	defer profileResponse.Body.Close()
	profile := testkit.Must(io.ReadAll(io.LimitReader(profileResponse.Body, 4<<20)))(t)
	testkit.Requiref(t, !(profileResponse.StatusCode != http.StatusOK || len(profile) == 0), "heap profile status=%d bytes=%d", profileResponse.StatusCode, len(profile))

	cancel()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(socketPath); os.IsNotExist(err) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("runtime socket was not removed after shutdown")
}
