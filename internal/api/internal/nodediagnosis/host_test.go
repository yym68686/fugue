package nodediagnosis

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestClusterNodeHotPathsScriptDrainsLargeInventory(t *testing.T) {
	t.Parallel()
	// Exceed pipe buffers and include duplicates so that premature downstream
	// closure and a limit applied before deduplication both fail this test.
	output, err := runNodeDiagnosisScriptFixture(t, clusterNodeDiagnosisHotPathsScript, map[string]string{
		"chroot": `#!/bin/sh
[ "$4" = 'exec flock -n -E 75 9' ] && exit 0
[ "$4" = 'exec timeout -k 1s 5s nice -n 10 /bin/sh -ec "$1"' ] || exit 97
[ "$#" -eq 6 ] && /bin/sh -n -c "$6" || exit 99
case "$6" in *'ulimit -v 65536'*) ;; *) exit 98;; esac
awk 'BEGIN {
  for (i=1; i<=50000; i++) {
    printf "%d\t/var/lib/fixture/%08d\n",i,i
    printf "%d\t/var/lib/fixture/%08d\n",i-1,i
  }
  printf "50000\t/var/lib/fixture/00050000\n"
  printf "49997\t/var/lib/fixture/00040000\n"
}'
`,
	})
	if err != nil {
		t.Fatalf("inventory failed: %v\n%s", err, output)
	}
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	if len(lines) != clusterNodeDiagnosisHotPathLimit {
		t.Fatalf("got %d rows, want %d", len(lines), clusterNodeDiagnosisHotPathLimit)
	}
	for i, line := range lines {
		value, path := 50000-i, 50000-i
		if i == 3 {
			path = 40000
		} else if i > 3 {
			value, path = value+1, path+1
		}
		want := fmt.Sprintf("%d\t/var/lib/fixture/%08d", value, path)
		if line != want {
			t.Fatalf("row %d: got %q, want %q", i, line, want)
		}
	}
}

func TestClusterNodeHotPathsScriptPreservesCollectionFailure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		lock     int
		status   int
		wantExit int
	}{
		{"busy", 75, 75, 75},
		{"traversal failure", 0, 7, 7},
		{"remote deadline", 0, 124, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output, err := runNodeDiagnosisScriptFixture(t, clusterNodeDiagnosisHotPathsScript, map[string]string{
				"chroot": fmt.Sprintf(`#!/bin/sh
[ "$4" = 'exec flock -n -E 75 9' ] && exit %d
printf '123\t/var/lib/fixture\n'
exit %d
`, tc.lock, tc.status),
			})
			if tc.wantExit == 0 {
				if err != nil || string(output) != "123\t/var/lib/fixture\n"+hotPathTimeoutMarker+"\n" {
					t.Fatalf("expected framed partial inventory, got exit=%v output=%q", err, output)
				}
				return
			}
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != tc.wantExit || strings.Contains(string(output), "/var/lib/fixture") ||
				(tc.lock != 0 && !strings.Contains(string(output), "another disk scan is already running")) {
				t.Fatalf("got exit=%v output=%q, want status %d and no path rows", err, output, tc.wantExit)
			}
		})
	}
}

func TestCaptureReportsTimedOutInventory(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, rows, warning string
		wantPaths           int
	}{
		{"partial", "123\t/var/lib/fixture\n", "inventory is incomplete", 1},
		{"empty", "", "before collecting any paths", 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ev := Capture(t.Context(), ScopeDisk, func(_ context.Context, script string) ([]byte, error) {
				if script == clusterNodeDiagnosisHotPathsScript {
					return []byte(tt.rows + hotPathTimeoutMarker + "\n"), nil
				}
				return nil, nil
			})
			if len(ev.HotPaths) != tt.wantPaths || len(ev.Warnings) != 1 || !strings.Contains(ev.Warnings[0], tt.warning) {
				t.Fatalf("unexpected disk evidence: %+v", ev)
			}
			if tt.wantPaths == 1 && ev.HotPaths[0] != (PathUsage{Path: "/var/lib/fixture", Bytes: 123}) {
				t.Fatalf("incorrect partial path: %+v", ev.HotPaths[0])
			}
		})
	}
}

func TestCaptureIsolatesCollectors(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		scope Scope
		want  []string
	}{
		{ScopeJournal, []string{clusterNodeDiagnosisJournalScript, clusterNodeControlPlaneIncidentScript}},
		{ScopeMetrics, []string{clusterNodeDiagnosisJournalScript}},
		{ScopeDisk, []string{clusterNodeDiagnosisFilesystemScript, clusterNodeDiagnosisHotPathsScript}},
		{ScopeAll, []string{clusterNodeDiagnosisJournalScript, clusterNodeControlPlaneIncidentScript, clusterNodeDiagnosisFilesystemScript, clusterNodeDiagnosisHotPathsScript}},
	} {
		t.Run(string(tt.scope), func(t *testing.T) {
			var calls []string
			var previous context.Context
			ev := Capture(t.Context(), tt.scope, func(ctx context.Context, script string) ([]byte, error) {
				if previous != nil && previous.Err() == nil {
					t.Fatal("previous collector context was not closed")
				}
				previous = ctx
				calls = append(calls, script)
				deadline, ok := ctx.Deadline()
				budget := quickCollectorBudget
				if script == clusterNodeDiagnosisHotPathsScript {
					budget = hotPathCollectorBudget
				}
				if !ok || time.Until(deadline) <= 0 || time.Until(deadline) > budget {
					t.Fatalf("invalid collector deadline %v", deadline)
				}
				switch script {
				case clusterNodeDiagnosisJournalScript:
					return []byte("2026-04-16T00:00:00Z eviction manager: attempting to reclaim ephemeral-storage\n"), nil
				case clusterNodeDiagnosisFilesystemScript:
					return []byte("/dev/sda\t100\t10\t90\t10%\t/var/lib\n"), nil
				case clusterNodeControlPlaneIncidentScript:
					return nil, nil
				default:
					return []byte("123\t/var/lib/partial\n"), context.DeadlineExceeded
				}
			})
			if !reflect.DeepEqual(calls, tt.want) {
				t.Fatalf("incorrect collectors or execution order for %s", tt.scope)
			}
			wantJournal := tt.scope != ScopeDisk
			wantDisk := tt.scope == ScopeDisk || tt.scope == ScopeAll
			if (len(ev.Journal) > 0) != wantJournal || (len(ev.Filesystems) > 0) != wantDisk || len(ev.HotPaths) != 0 {
				t.Fatalf("unexpected evidence: %+v", ev)
			}
			if (len(ev.Warnings) > 0) != wantDisk || (wantDisk && !strings.Contains(ev.Warnings[0], "bounded hot-path inventory unavailable")) {
				t.Fatalf("unexpected warnings: %v", ev.Warnings)
			}
		})
	}
}

func TestClusterNodeJournalScriptIncludesImageGCFailures(t *testing.T) {
	// This fixture launches a shell pipeline with a bounded process budget.
	// Run before the package's parallel integration fixtures: CPU/process-start
	// contention must not turn successful journal output into a timeout.
	output, err := runNodeDiagnosisScriptFixture(t, clusterNodeDiagnosisJournalScript, map[string]string{
		"chroot": "#!/bin/sh\nexec /bin/sh -c \"$4\"\n",
		"journalctl": `#!/bin/sh
# Model journalctl's matching-before-limit semantics. The old command only
# selected the last 400 unfiltered records and lost every failure below.
limit=400
pattern=.
while [ "$#" -gt 0 ]; do
  case "$1" in
    -n) limit="$2"; shift ;;
    --grep) pattern="$2"; shift ;;
  esac
  shift
done
cat <<'LOG' | grep -Ei "$pattern" | tail -n "$limit"
2026-01-01T00:00:00Z image_gc_manager.go: Disk usage on image filesystem is over the high threshold
2026-01-01T00:00:01Z Image garbage collection failed multiple times in a row
2026-01-01T00:00:02Z Insufficient free disk space on the node's image filesystem
2026-01-01T00:00:03Z FreeDiskSpaceFailed: freed 0 bytes
2026-01-01T00:00:04Z ImageGCFailed
2026-01-01T00:00:05Z eviction manager: attempting to reclaim ephemeral-storage
2026-01-01T00:00:06Z ordinary unrelated message
` + strings.Repeat("2026-01-01T00:01:00Z ordinary unrelated message\n", 500) + `LOG
`,
	})
	if err != nil {
		t.Fatalf("journal collection failed: %v\n%s", err, output)
	}
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	if len(lines) != 6 || strings.Contains(string(output), "ordinary unrelated") {
		t.Fatalf("unexpected filtered journal: %s", output)
	}
}

func TestClusterNodeJournalScriptDistinguishesEmptyAndUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		wantError  bool
	}{
		{"no matches", "exit 1", false},
		{"journal read failure", "echo 'journal unreadable' >&2; exit 1", true},
		{"missing journalctl", "exit 127", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output, err := runNodeDiagnosisScriptFixture(t, clusterNodeDiagnosisJournalScript, map[string]string{
				"chroot":     "#!/bin/sh\nexec /bin/sh -c \"$4\"\n",
				"journalctl": "#!/bin/sh\n" + tc.body + "\n",
			})
			if (err != nil) != tc.wantError {
				t.Fatalf("got err=%v, output=%q", err, output)
			}
		})
	}
}

func runNodeDiagnosisScriptFixture(t *testing.T, script string, programs map[string]string) ([]byte, error) {
	t.Helper()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash unavailable")
	}
	dir := t.TempDir()
	for name, contents := range programs {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	// This is a fixture process/startup deadline, not the production collection
	// timeout. Loaded development hosts can spend >10s starting its shell tools.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bash, "-c", script)
	cmd.Env = append(os.Environ(), "TMPDIR="+dir, "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return cmd.CombinedOutput()
}
