package diagnosticprobe

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"fugue/internal/livediagnostics"
	"fugue/internal/runtimeobservation"
	"fugue/internal/testkit"
)

func TestRuntimeJSONReadsOnlySelectedMetadataOnUnixSocket(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "runtime-reader-")
	testkit.NoErr(t, err)
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "obs.sock")
	ln, err := net.Listen("unix", socket)
	testkit.NoErr(t, err)
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Check(t, !(r.Method != "GET" || r.URL.Path != "/v1/snapshots/queue" || r.Header.Get("Authorization") != ""), "unexpected runtime request")
		fmt.Fprint(w, `{"count":9007199254740993,"secret":"private","unselected":"private"}`)
	})}
	go server.Serve(ln)
	defer server.Close()
	v, err := runtimeJSONAt(context.Background(), socket, Collector{Path: "/v1/snapshots/queue", Fields: []string{"count", "secret"}})
	testkit.Requiref(t, !(err != nil || fmt.Sprint(v["count"]) != "9007199254740993" || v["secret"] != "[REDACTED]" || v["unselected"] != nil), "incorrect runtime projection: %v %v", v, err)
	for _, path := range []string{"/v1/snapshots/../mutate", "/v1/snapshots/queue?token=x", "/admin"} {
		if _, err := runtimeJSON(context.Background(), livediagnostics.ProbeRequest{}, Collector{Path: path, Fields: []string{"count"}}); err == nil {
			t.Fatalf("unsafe runtime path %s", path)
		}
	}
}

func TestRuntimeJSONDeduplicatesHelpersAndVerifiesActualProvider(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("requires Unix peer credentials")
	}
	dir, err := os.MkdirTemp("/tmp", "runtime-peers-")
	testkit.NoErr(t, err)
	defer os.RemoveAll(dir)
	root, proc := filepath.Join(dir, "shared"), filepath.Join(dir, "proc")
	socket := filepath.Join(root, runtimeobservation.SocketPath)
	testkit.NoErr(t, os.MkdirAll(filepath.Dir(socket), 0700))
	pid := os.Getpid()
	before := map[int]string{pid: "42", pid + 1: "43", pid + 2: "44"}
	for _, n := range []int{pid, pid + 1} {
		path := filepath.Join(proc, strconv.Itoa(n))
		testkit.NoErr(t, os.MkdirAll(path, 0700))
		testkit.NoErr(t, os.Symlink(root, filepath.Join(path, "root")))
	}
	writeStat := func(start string) {
		t.Helper()
		fields := strings.Fields("S 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 1 0 " + start)
		testkit.NoErr(t, os.WriteFile(filepath.Join(proc, strconv.Itoa(pid), "stat"), []byte(fmt.Sprintf("%d (runtime) %s", pid, strings.Join(fields, " "))), 0600))
	}
	writeStat("42")
	ln, err := net.Listen("unix", socket)
	testkit.NoErr(t, err)
	var truncated atomic.Bool
	var dropped atomic.Bool
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"count":1,"truncated":%t,"overwritten":%t,"dropped_events":%d}`, truncated.Load(), dropped.Load(), map[bool]int{false: 0, true: 1}[dropped.Load()])
	})}
	go server.Serve(ln)
	defer server.Close()
	c := Collector{Path: "/v1/snapshots/queue", Fields: []string{"count", "truncated", "overwritten", "dropped_events"}}
	v, err := runtimeJSONForProcesses(context.Background(), c, proc, before)
	testkit.NoErr(t, err)
	result, ok := v.(map[string]any)
	testkit.Requiref(t, ok, "helpers incorrectly degraded provider: %#v", v)
	rows := result["processes"].([]any)
	testkit.Requiref(t, !(len(rows) != 1 || result["skipped_processes"] != 2 || rows[0].(map[string]any)["pid"] != pid), "provider was not deduplicated and attributed to its actual peer: %#v", result)
	truncated.Store(true)
	v, _ = runtimeJSONForProcesses(context.Background(), c, proc, before)
	partial, ok := v.(partialValue)
	testkit.Require(t, !(!ok || !partial.Truncated), "provider truncation was not propagated to report quality")
	truncated.Store(false)
	dropped.Store(true)
	v, _ = runtimeJSONForProcesses(context.Background(), c, proc, before)
	if partial, ok := v.(partialValue); !ok || len(partial.Gaps) < 2 {
		t.Fatal("dropped and overwritten events not reported")
	}
	dropped.Store(false)
	writeStat("999")
	v, _ = runtimeJSONForProcesses(context.Background(), c, proc, before)
	if _, ok := v.(partialValue); !ok {
		t.Fatal("changed provider identity was accepted")
	}
	writeStat("42")
	v, _ = runtimeJSONForProcesses(context.Background(), c, proc, map[int]string{pid + 1: "43"})
	partial, ok = v.(partialValue)
	testkit.Require(t, !(!ok || len(partial.Value.(map[string]any)["processes"].([]any)) != 0), "socket peer outside frozen process set was accepted")
	v, _ = runtimeJSONForProcesses(context.Background(), c, proc, map[int]string{pid + 2: "44"})
	if _, ok := v.(partialValue); !ok {
		t.Fatal("missing observation socket was treated as complete")
	}
}
