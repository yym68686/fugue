package runtimeobservation

import (
	"context"
	"fugue/internal/testkit"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPrivateObservationProvidersRejectMutationAndCleanUp(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "obs-")
	testkit.NoErr(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "obs.sock")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	providers := map[string]Provider{"queue": func(context.Context) (any, error) { return map[string]int{"depth": 3}, nil }}
	testkit.NoErr(t, StartAt(ctx, "worker", path, providers))
	info, err := os.Stat(path)
	testkit.Requiref(t, !(err != nil || info.Mode().Perm() != 0600), "bad socket permissions %v %v", info, err)
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: time.Second}
	for _, row := range []struct {
		method, path string
		want         int
	}{{"GET", "/v1/status", 200}, {"GET", "/v1/snapshots/queue", 200}, {"POST", "/v1/snapshots/queue", 405}, {"GET", "/v1/snapshots/unknown", 404}, {"GET", "/v1/snapshots/queue?mutate=1", 400}} {
		req, _ := http.NewRequest(row.method, "http://runtime"+row.path, nil)
		resp, err := client.Do(req)
		testkit.NoErr(t, err)
		resp.Body.Close()
		testkit.Requiref(t, resp.StatusCode == row.want, "%s: %d", row.path, resp.StatusCode)
	}
	if err := startAt(ctx, "other", path, providers); err == nil {
		t.Fatal("replaced an active socket")
	}
	cancel()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); os.IsNotExist(err) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("socket remained after shutdown")
}

func TestStartAtRejectsAmbiguousPathsWithoutFilesystemChanges(t *testing.T) {
	for _, path := range []string{"", "relative.sock", "/tmp/../observation.sock", "/tmp//observation.sock"} {
		if err := StartAt(context.Background(), "worker", path, map[string]Provider{"queue": func(context.Context) (any, error) { return nil, nil }}); err == nil {
			t.Fatalf("accepted ambiguous socket path %q", path)
		}
	}
}
