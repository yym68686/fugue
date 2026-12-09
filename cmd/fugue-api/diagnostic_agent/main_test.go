package main

import (
	"bytes"
	"debug/elf"
	"encoding/binary"
	"fmt"
	"fugue/internal/testkit"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"testing"
)

func TestPprofTopReadsRuntimeHeapProfile(t *testing.T) {
	directory := t.TempDir()
	pprofPath := filepath.Join(directory, "pprof")
	command := exec.Command("go", "build", "-o", pprofPath, "cmd/pprof")
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("build standalone pprof: %v: %s", err, output)
	}
	t.Setenv("FUGUE_DIAGNOSTIC_PPROF_BINARY", pprofPath)
	profilePath := filepath.Join(directory, "heap.pb.gz")
	file, err := os.Create(profilePath)
	testkit.NoErr(t, err)
	if err := pprof.Lookup("heap").WriteTo(file, 0); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	testkit.NoErr(t, file.Close())
	top, err := pprofTop("inuse_space", "", profilePath)
	testkit.NoErr(t, err)
	testkit.Requiref(t, strings.Contains(top, "Showing nodes accounting for"), "unexpected pprof output: %s", top)
}

func TestSampledFunctionsSeparatesLeafAndCumulativeFrames(t *testing.T) {
	raw := []byte("\n          513920 encoding/json.appendString+0x40 (/app/service)\n          5042a5 service.Proxy+0x35 (/app/service)\n          5042a5 service.Proxy+0x35 (/app/service)\n          ffffffff12345678 entry_SYSCALL_64 ([kernel.kallsyms])\n\n          ffffffff87654321 schedule ([kernel.kallsyms])\n          4788b7 runtime.park_m+0x17 (/app/service)\n\n")
	leaves, cumulative, samples, users, kernel := sampledFunctions(raw)
	testkit.Requiref(t, !(samples != 2 || users != 1 || kernel != 1), "unexpected counts samples=%d user=%d kernel=%d", samples, users, kernel)
	testkit.Requiref(t, !(leaves[0].Function != "encoding/json.appendString+0x40 (/app/service)" || leaves[0].Samples != 1), "unexpected leaf addresses: %+v", leaves)
	testkit.Requiref(t, !(len(cumulative) != 5 || cumulative[1].Samples != 1), "unexpected cumulative addresses: %+v", cumulative)
}

func TestCPUUsageDelta(t *testing.T) {
	before := cgroupSnapshot{UsageUsec: 1_000_000, UserUsec: 700_000, SystemUsec: 300_000, Throttled: 4, ThrottledUsec: 20_000}
	after := cgroupSnapshot{UsageUsec: 2_500_000, UserUsec: 1_800_000, SystemUsec: 700_000, Throttled: 6, ThrottledUsec: 50_000}
	usage := cpuUsageDelta(before, after, 10_000_000_000)
	testkit.Requiref(t, !(usage.CPUSeconds != 1.5 || usage.AverageMillicores != 150 || usage.ThrottledPeriods != 2 || usage.ThrottledSeconds != 0.03), "unexpected CPU usage delta: %+v", usage)
}

func TestReadCgroupSnapshotIncludesMemoryBoundaries(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"cpu.stat":       "usage_usec 10\nuser_usec 7\nsystem_usec 3\n",
		"memory.current": "100\n", "memory.peak": "150\n", "memory.max": "1610612736\n", "memory.high": "max\n",
		"memory.swap.current": "20\n", "memory.swap.max": "0\n", "pids.current": "4\n",
	}
	for name, contents := range files {
		testkit.NoErr(t, os.WriteFile(filepath.Join(root, name), []byte(contents), 0o600))
	}
	snapshot, err := readCgroupSnapshot(root)
	testkit.NoErr(t, err)
	testkit.Requiref(t, !(snapshot.MemoryBytes != 100 || snapshot.MemoryPeak != 150 || snapshot.MemoryLimit != "1610612736" || snapshot.MemoryHigh != "max" || snapshot.SwapBytes != 20 || snapshot.SwapLimit != "0"), "unexpected memory boundaries: %+v", snapshot)
}

func TestCgroupV2Path(t *testing.T) {
	value := []byte("0::/kubepods.slice/pod123/container456\n")
	if got := cgroupV2Path(value); got != "/kubepods.slice/pod123/container456" {
		t.Fatalf("unexpected cgroup path %q", got)
	}
}

func TestParseLostSamples(t *testing.T) {
	if got := parseLostSamples([]byte("# Samples: 12\n# Total Lost Samples: 3\n")); got != 3 {
		t.Fatalf("expected 3 lost samples, got %d", got)
	}
}

func TestParsePerfMachineReportPreservesEverySample(t *testing.T) {
	raw := []byte(strings.Join([]string{
		"# Samples: 4  of event 'cpu-clock'",
		"75.00%" + perfFieldSeparator + "3" + perfFieldSeparator + "0.00%" + perfFieldSeparator + "75.00%" + perfFieldSeparator + "123" + perfFieldSeparator + "service" + perfFieldSeparator + "service" + perfFieldSeparator + "[.] runtime.execute" + perfFieldSeparator + "- -",
		"25.00%" + perfFieldSeparator + "1" + perfFieldSeparator + "25.00%" + perfFieldSeparator + "0.00%" + perfFieldSeparator + "123" + perfFieldSeparator + "service" + perfFieldSeparator + "[unknown]" + perfFieldSeparator + "[k] 0xffffffff12345678" + perfFieldSeparator + "- -",
	}, "\n"))
	entries, expected, err := parsePerfMachineReport(raw)
	testkit.NoErr(t, err)
	testkit.Requiref(t, !(expected != 4 || len(entries) != 2), "unexpected parsed report expected=%d entries=%+v", expected, entries)
	functions, samples, users, kernel, other, resolvedUsers, resolvedKernel := summarizePerfEntries(entries, nil)
	testkit.Requiref(t, !(samples != 4 || users != 3 || kernel != 1 || other != 0 || resolvedUsers != 3 || resolvedKernel != 0), "unexpected summary samples=%d users=%d kernel=%d other=%d resolved_users=%d resolved_kernel=%d", samples, users, kernel, other, resolvedUsers, resolvedKernel)
	testkit.Requiref(t, !(functions[0].Function != "runtime.execute" || functions[0].Samples != 3 || functions[0].Mode != "user" || functions[0].Percent != 75), "unexpected functions: %+v", functions)
}

func TestParsePerfMachineReportRejectsMissingRows(t *testing.T) {
	_, _, err := parsePerfMachineReport([]byte("# Samples: 2  of event 'cpu-clock'\n"))
	testkit.Require(t, err != nil, "expected a non-empty report without histogram rows to fail")
	for _, invalid := range []string{"", "Error: unknown sort key", "Usage: perf report"} {
		if _, _, err := parsePerfMachineReport([]byte(invalid)); err == nil {
			t.Fatalf("tool failure became zero samples: %q", invalid)
		}
	}
}

func TestLeafSummaryKeepsEverySampleAcrossManyThreads(t *testing.T) {
	entries := make([]perfReportEntry, 250)
	for i := range entries {
		entries[i] = perfReportEntry{Samples: 1, PID: i + 100, Mode: "user", DSO: "worker", Symbol: "work"}
	}
	functions, total, _, _, _, _, _ := summarizePerfEntries(entries, nil)
	sum := 0
	for _, row := range functions {
		sum += row.Samples
	}
	testkit.Requiref(t, !(total != 250 || sum != total || len(functions) != 250), "lost leaf evidence: total=%d represented=%d rows=%d", total, sum, len(functions))
}

func TestGoSymbolizerResolvesStrippedExecutableOffset(t *testing.T) {
	executable := os.Getenv("FUGUE_DIAGNOSTIC_SYMBOL_FIXTURE")
	wantedSuffix := ""
	if executable == "" {
		dir := t.TempDir()
		sourcePath := filepath.Join(dir, "fixture.go")
		source := "package main\n\n//go:noinline\nfunc diagnosticFixture() int { return 42 }\nfunc main() { println(diagnosticFixture()) }\n"
		testkit.NoErr(t, os.WriteFile(sourcePath, []byte(source), 0o600))
		executable = filepath.Join(dir, "fixture")
		command := exec.Command("go", "build", "-trimpath", "-ldflags=-s -w", "-o", executable, sourcePath)
		command.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH=amd64", "GOCACHE="+filepath.Join(dir, "go-cache"))
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("build fixture: %v: %s", err, output)
		}
		wantedSuffix = ".diagnosticFixture"
	}
	resolver, err := newGoSymbolizer(executable)
	testkit.NoErr(t, err)
	metadata, err := elf.Open(executable)
	testkit.NoErr(t, err)
	defer metadata.Close()
	section := metadata.Section(".gopclntab")
	bounded, err := readSymbolSection(section, section.Size)
	testkit.NoErr(t, err)
	reference, err := section.Data()
	testkit.Require(t, !(err != nil || !bytes.Equal(bounded, reference)), "bounded symbol read changed section data")
	if _, err := readSymbolSection(section, section.Size-1); err == nil {
		t.Fatal("symbol section exceeded memory budget")
	}
	var entry uint64
	wantedName := ""
	for _, function := range resolver.table.Funcs {
		if function.Entry >= resolver.loadBase && (wantedSuffix == "" || strings.HasSuffix(function.Name, wantedSuffix)) {
			entry = function.Entry
			wantedName = function.Name
			break
		}
	}
	testkit.Requiref(t, entry >= resolver.loadBase, "fixture function entry %#x is below load base %#x", entry, resolver.loadBase)
	name, file, line, ok := resolver.ResolveDSOOffset(entry - resolver.loadBase)
	testkit.Requiref(t, !(!ok || name != wantedName || file == "" || line <= 0), "unexpected symbolization ok=%t name=%q file=%q line=%d", ok, name, file, line)
	stack := []byte(fmt.Sprintf("\t%x [unknown] (/app/sample)\n\t%x [unknown] (/app/other)\n", entry-resolver.loadBase, entry-resolver.loadBase))
	resolved := string(resolveUnknownGoStackFrames(stack, map[int]processGoSymbolizer{1: {DSO: "sample", Resolver: resolver}}))
	testkit.Requiref(t, !(!strings.Contains(resolved, wantedName+" (/app/sample)") || !strings.Contains(resolved, "[unknown] (/app/other)")), "stack resolution ignored executable identity: %s", resolved)
	ambiguous := resolveUnknownGoStackFrames(stack, map[int]processGoSymbolizer{1: {DSO: "sample", Resolver: resolver}, 2: {DSO: "sample", Resolver: &goSymbolizer{table: resolver.table, loadBase: resolver.loadBase}}})
	testkit.Require(t, bytes.Equal(ambiguous, stack), "stack without PID resolved an ambiguous executable name")
	// Resolve the actual process executable and share large line tables between
	// processes backed by the same inode, even without a visible root pathname.
	proc := t.TempDir()
	for _, pid := range []string{"10", "11"} {
		testkit.NoErr(t, os.MkdirAll(filepath.Join(proc, pid), 0700))
		testkit.NoErr(t, os.Symlink(executable, filepath.Join(proc, pid, "exe")))
	}
	loaded := loadProcessGoSymbolizersAt(proc, []int{10, 11})
	testkit.Require(t, !(len(loaded) != 2 || loaded[10].Resolver != loaded[11].Resolver), "shared executable line tables were parsed twice")
}

func TestGoTextStartValidatesExplicitOrigin(t *testing.T) {
	section := &elf.Section{SectionHeader: elf.SectionHeader{Addr: 0x1000, Size: 0x10000}}
	for _, order := range []binary.ByteOrder{binary.LittleEndian, binary.BigEndian} {
		for _, width := range []int{4, 8} {
			header := make([]byte, 8+3*width)
			order.PutUint32(header, 0xfffffff1)
			header[7] = byte(width)
			if width == 4 {
				order.PutUint32(header[8+2*width:], 0x1200)
			} else {
				order.PutUint64(header[8+2*width:], 0x1200)
			}
			if got, err := goTextStart(header, section); err != nil || got != 0x1200 {
				t.Fatalf("explicit text origin: got=%#x err=%v", got, err)
			}
			if _, err := goTextStart(header[:len(header)-1], section); err == nil {
				t.Fatal("accepted truncated header")
			}
			if _, err := goTextStart(header, &elf.Section{SectionHeader: elf.SectionHeader{Addr: 0x2000, Size: 0x10000}}); err == nil {
				t.Fatal("accepted unrelocated or invalid origin")
			}
		}
	}
}

func TestGoSymbolizerMatchesExternalLinkerSymbol(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("external ELF fixture requires a native Linux C linker")
	}
	dir := t.TempDir()
	sourcePath := filepath.Join(dir, "fixture.go")
	source := "package main\nimport \"C\"\n//go:noinline\nfunc diagnosticFixture() int { return 42 }\nfunc main() { println(diagnosticFixture()) }\n"
	testkit.NoErr(t, os.WriteFile(sourcePath, []byte(source), 0600))
	executable := filepath.Join(dir, "fixture")
	command := exec.Command("go", "build", "-ldflags=-linkmode=external", "-o", executable, sourcePath)
	command.Env = append(os.Environ(), "CGO_ENABLED=1")
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("external fixture: %v: %s", err, output)
	}
	metadata, err := elf.Open(executable)
	testkit.NoErr(t, err)
	defer metadata.Close()
	symbols, err := metadata.Symbols()
	testkit.NoErr(t, err)
	resolver, err := newGoSymbolizer(executable)
	testkit.NoErr(t, err)
	for _, symbol := range symbols {
		if symbol.Name != "main.diagnosticFixture" {
			continue
		}
		name, _, _, ok := resolver.ResolveDSOOffset(symbol.Value - resolver.loadBase)
		testkit.Requiref(t, !(!ok || name != symbol.Name), "ELF symbol at %#x resolved to %q (ok=%t)", symbol.Value, name, ok)
		return
	}
	t.Fatal("independent ELF symbol was not found")
}

func TestKernelSymbolizerResolvesNearestVisibleSymbol(t *testing.T) {
	resolver, err := parseKernelSymbols(strings.NewReader(strings.Join([]string{
		"0000000000000000 A hidden",
		"ffffffff81000100 T start_kernel",
		"ffffffff81000140 t worker [sample_module]",
	}, "\n")))
	testkit.NoErr(t, err)
	name, dso, ok := resolver.Resolve(0xffffffff81000118)
	testkit.Requiref(t, !(!ok || name != "start_kernel+0x18" || dso != "[kernel.kallsyms]"), "unexpected core kernel resolution ok=%t name=%q dso=%q", ok, name, dso)
	name, dso, ok = resolver.Resolve(0xffffffff81000145)
	testkit.Requiref(t, !(!ok || name != "worker+0x5" || dso != "[sample_module]"), "unexpected module resolution ok=%t name=%q dso=%q", ok, name, dso)
}

func TestResolveCgroupRootFallsBackToContainerID(t *testing.T) {
	root := t.TempDir()
	containerID := "abcdef1234567890"
	resolved := filepath.Join(root, "kubepods.slice", "cri-containerd-"+containerID+".scope")
	testkit.NoErr(t, os.MkdirAll(resolved, 0o755))
	testkit.NoErr(t, os.WriteFile(filepath.Join(resolved, "cpu.stat"), []byte("usage_usec 1\n"), 0o600))
	gotRoot, gotPath, err := resolveCgroupRootAt(root, "/missing/"+containerID, containerID)
	testkit.NoErr(t, err)
	testkit.Requiref(t, !(gotRoot != resolved || gotPath != "/kubepods.slice/cri-containerd-"+containerID+".scope"), "unexpected cgroup resolution root=%q path=%q", gotRoot, gotPath)
}

func TestResolveHostProcessCgroupUsesPIDMembershipWhenReportedPathIsNamespaceRelative(t *testing.T) {
	root := t.TempDir()
	cgroup := filepath.Join(root, "kubepods.slice", "pod.slice", "cri-containerd-test.scope")
	testkit.NoErr(t, os.MkdirAll(cgroup, 0o755))
	for name, contents := range map[string]string{
		"cpu.stat":       "usage_usec 1\n",
		"memory.current": "2\n",
		"cgroup.procs":   "123\n456\n",
	} {
		testkit.NoErr(t, os.WriteFile(filepath.Join(cgroup, name), []byte(contents), 0o600))
	}
	gotRoot, gotPath, err := resolveHostProcessCgroupRootAt(root, "/", []int{123, 456})
	testkit.NoErr(t, err)
	testkit.Requiref(t, !(gotRoot != cgroup || gotPath != "/kubepods.slice/pod.slice/cri-containerd-test.scope"), "unexpected host process cgroup root=%q path=%q", gotRoot, gotPath)
}

func TestResolveHostProcessCgroupRejectsPartialPIDMembership(t *testing.T) {
	root := t.TempDir()
	cgroup := filepath.Join(root, "service.scope")
	testkit.NoErr(t, os.MkdirAll(cgroup, 0o755))
	for name, contents := range map[string]string{
		"cpu.stat":       "usage_usec 1\n",
		"memory.current": "2\n",
		"cgroup.procs":   "123\n",
	} {
		testkit.NoErr(t, os.WriteFile(filepath.Join(cgroup, name), []byte(contents), 0o600))
	}
	if _, _, err := resolveHostProcessCgroupRootAt(root, "/", []int{123, 456}); err == nil {
		t.Fatal("partial cgroup membership was accepted")
	}
}

func TestHexAddressValidation(t *testing.T) {
	for _, value := range []string{"513920", "ffffffff12345678", "ABCDEF"} {
		testkit.Requiref(t, isHexAddress(value), "expected valid hexadecimal address %q", value)
	}
	for _, value := range []string{"", "0x123", "123g", "symbol"} {
		testkit.Requiref(t, !isHexAddress(value), "expected invalid hexadecimal address %q", value)
	}
}

func TestHostProcessMatchesTargetUsesAllowlistedCommandLineFallback(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		target     string
		executable string
		cmdline    []byte
		want       bool
	}{
		{name: "exact executable", target: "fugue-agent", executable: "/usr/local/bin/fugue-agent", want: true},
		{name: "cmdline fallback", target: "fugue-mesh-agent", cmdline: []byte("/usr/local/bin/fugue-mesh-agent\x00"), want: true},
		{name: "different executable", target: "fugue-agent", cmdline: []byte("/usr/local/bin/bash\x00"), want: false},
		{name: "k3s server", target: "k3s", cmdline: []byte("/var/lib/rancher/k3s/data/hash/bin/k3s\x00server\x00"), want: true},
		{name: "k3s rewritten process title", target: "k3s", cmdline: []byte("/usr/local/bin/k3s server\x00\x00"), want: true},
		{name: "k3s server rejects agent", target: "k3s", cmdline: []byte("/var/lib/rancher/k3s/data/hash/bin/k3s\x00agent\x00"), want: false},
		{name: "k3s agent", target: "k3s-agent", cmdline: []byte("/usr/local/bin/k3s\x00agent\x00"), want: true},
		{name: "k3s requires subcommand", target: "k3s", executable: "/usr/local/bin/k3s", want: false},
		{name: "not allowlisted", target: "bash", executable: "/usr/bin/bash", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := hostProcessMatchesTarget(tt.target, tt.executable, tt.cmdline); got != tt.want {
				t.Fatalf("hostProcessMatchesTarget(%q, %q, %q) = %v, want %v", tt.target, tt.executable, tt.cmdline, got, tt.want)
			}
		})
	}
}
