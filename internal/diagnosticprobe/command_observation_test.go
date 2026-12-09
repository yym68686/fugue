package diagnosticprobe

import (
	"context"
	"fmt"
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestCommandMemoryOnlyExportsBoundedProcessFacts(t *testing.T) {
	root := t.TempDir()
	for _, pid := range []int{20, 21} {
		dir := filepath.Join(root, fmt.Sprint(pid))
		testkit.NoErr(t, os.MkdirAll(filepath.Join(dir, "task", fmt.Sprint(pid)), 0700))
		files := map[string]string{"stat": fmt.Sprintf("%d (perf) S 1 2 3 4 5 6 7 8 9 10 111 222 13 14 15 16 7 18 9000 20", pid), "status": "VmRSS:\t4096 kB\n", "cmdline": "perf\x00report\x00credential=must-not-export\x00"}
		for name, data := range files {
			testkit.NoErr(t, os.WriteFile(filepath.Join(dir, name), []byte(data), 0600))
		}
		children := ""
		if pid == 20 {
			children = "21"
		}
		testkit.NoErr(t, os.WriteFile(filepath.Join(dir, "task", fmt.Sprint(pid), "children"), []byte(children), 0600))
	}
	// Go can launch children from a thread other than the process leader.
	testkit.NoErr(t, os.MkdirAll(filepath.Join(root, "20/task/22"), 0700))
	testkit.NoErr(t, os.WriteFile(filepath.Join(root, "20/task/20/children"), nil, 0600))
	testkit.NoErr(t, os.WriteFile(filepath.Join(root, "20/task/22/children"), []byte("21"), 0600))
	sample, err := commandMemoryAt(root, 20)
	testkit.Requiref(t, !(err != nil || len(sample.Processes) != 2 || sample.RSSBytes != 8<<20 || sample.Processes[1].Stage != "report"), "incorrect memory facts: %+v %v", sample, err)
	testkit.Require(t, !strings.Contains(fmt.Sprint(sample), "credential"), "command arguments leaked")
}

func TestObservedCommandStopsOnlyOwnedProcessGroupAtMemoryBudget(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires proc process RSS")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, _, obs, err := observedCommand(ctx, 1024, 1, "sh", "-c", "sleep 20 & wait")
	testkit.Requiref(t, !(err == nil || !obs.StoppedForMemory || obs.PeakRSSBytes == 0 || len(obs.Samples) == 0), "memory supervisor did not stop sampler: %+v %v", obs, err)
}

func TestObservedCommandMemorySettingIsChildOnly(t *testing.T) {
	old := os.Getenv("GOMEMLIMIT")
	raw, _, _, err := observedCommandEnvironment(context.Background(), 128, 192<<20, []string{"GOMEMLIMIT=128MiB"}, "sh", "-c", "printf %s \"$GOMEMLIMIT\"")
	testkit.Requiref(t, !(err != nil || string(raw) != "128MiB" || os.Getenv("GOMEMLIMIT") != old), "child environment affected supervisor: %q %v", raw, err)
}
