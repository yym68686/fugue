package diagnosticprobe

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"fugue/internal/livediagnostics"
	"fugue/internal/testkit"
)

func TestExecutableIdentityReadsActualGoELFWithoutExecutingIt(t *testing.T) {
	if testing.Short() {
		t.Skip("building a Linux ELF fixture")
	}
	dir := t.TempDir()
	source := filepath.Join(dir, "main.go")
	testkit.NoErr(t, os.WriteFile(source, []byte("package main\nfunc main(){}\n"), 0600))
	output := filepath.Join(dir, "fixture")
	cmd := exec.Command("go", "build", "-o", output, source)
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
	if raw, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build ELF fixture: %v %s", err, raw)
	}
	result, err := executableIdentity(output)
	testkit.NoErr(t, err)
	testkit.Requiref(t, strings.HasPrefix(result["go_version"].(string), "go"), "missing build identity: %+v", result)
	lineTable := false
	for _, section := range result["sections"].([]map[string]any) {
		if section["name"] == ".gopclntab" {
			lineTable = true
			testkit.Require(t, !(section["go_text_start"] == nil || section["header_hex"] == nil), "missing declared Go text origin")
		}
	}
	testkit.Requiref(t, lineTable, "missing actual Go line table metadata: %+v", result)
	procRoot := filepath.Join(dir, "proc")
	process := filepath.Join(procRoot, "42")
	testkit.NoErr(t, os.MkdirAll(process, 0700))
	testkit.NoErr(t, os.Symlink(output, filepath.Join(process, "exe")))
	for name, value := range map[string]string{
		"stat":   "42 (fixture) S 1 2 3 4 5 6 7 8 9 10 111 222 13 14 15 16 7 18 9000 20",
		"cgroup": "0::/service", "maps": "", "schedstat": "1 2 3",
	} {
		testkit.NoErr(t, os.WriteFile(filepath.Join(process, name), []byte(value), 0600))
	}
	value, err := processIdentities(context.Background(), livediagnostics.ProbeRequest{Target: livediagnostics.Target{ProcessName: "fixture"}}, procRoot, "example.org/missing")
	partial, ok := value.(partialValue)
	testkit.Requiref(t, !(err != nil || !ok || !strings.Contains(strings.Join(partial.Gaps, " "), "requested Go dependency unavailable")), "missing embedded dependency was treated as complete: %v %v", value, err)
	testkit.NoErr(t, os.WriteFile(output, []byte("not an ELF executable"), 0600))
	if _, err := executableIdentity(output); err == nil {
		t.Fatal("invalid executable was treated as symbol evidence")
	}
}

func TestExecutableCollectorRequiresFrozenTarget(t *testing.T) {
	if _, err := processIdentities(context.Background(), livediagnostics.ProbeRequest{}, t.TempDir()); err == nil {
		t.Fatal("node-wide executable reads were accepted without a process target")
	}
}
