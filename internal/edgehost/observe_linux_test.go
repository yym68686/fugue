package edgehost

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSocketOwnerIncludesBackendPIDAndBootTicks(t *testing.T) {
	main := task{pid: 23, started: 152, binary: "worker", sockets: map[string]bool{"4": true}}
	proxy := task{pid: 24, started: 153, binary: "proxy", sockets: map[string]bool{"7": true, "9": true}}
	active := map[port][]string{{"tcp", 80}: {"4"}, {"tcp", 443}: {"7"}, {"udp", 443}: {"9"}}
	before, err := socketDigest("edge", "haproxy", active, main, proxy)
	if err != nil {
		t.Fatal(err)
	}
	proxy.started++
	after, err := socketDigest("edge", "haproxy", active, main, proxy)
	if err != nil || before == after {
		t.Fatal("proxy change not observed")
	}
	active[port{"udp", 443}] = []string{"9", "10"}
	if _, err := socketDigest("edge", "haproxy", active, main, proxy); err == nil {
		t.Fatal("foreign UDP listener accepted")
	}
	delete(active, port{"udp", 443})
	if _, err := socketDigest("edge", "haproxy", active, main, proxy); err == nil {
		t.Fatal("absent H3 accepted")
	}
}

func TestLinuxProcessAndTables(t *testing.T) {
	if n, err := startTicks("/proc/self"); err != nil || n == 0 {
		t.Fatalf("start %d %v", n, err)
	}
	if _, err := listeners("/proc", "edge"); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "net"), 0755); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"tcp", "udp", "tcp6", "udp6"} {
		row := "sl local_address\n"
		if table == "udp6" {
			row += "1: 00000000000000000000000000000000:0035 00000000:0000 07 0:0 0:0 0 0 0 4242\n"
		}
		if err := os.WriteFile(filepath.Join(root, "net", table), []byte(row), 0600); err != nil {
			t.Fatal(err)
		}
	}
	found, err := listeners(root, "dns")
	if err != nil || len(found[port{"udp", 53}]) != 1 {
		t.Fatalf("ipv6 UDP listener missing %v %v", found, err)
	}
}

func TestFenceCoversRebootAndRestoreButNotIndependentDNS(t *testing.T) {
	root := t.TempDir()
	actions := []string{"check-selected", "apply", "plan", "resolve"}
	for _, action := range actions {
		if err := checkFence("edge", action, root); err == nil {
			t.Errorf("allowed Edge %s with cluster execution enabled", action)
		}
		if err := checkFence("dns", action, root); err != nil {
			t.Errorf("blocked independent DNS %s: %v", action, err)
		}
	}
	for _, action := range []string{"observe", "stage"} {
		if err := checkFence("edge", action, root); err != nil {
			t.Errorf("unexpected %s failure: %v", action, err)
		}
	}
	marker := filepath.Join(root, "cluster.fenced")
	if err := os.Symlink("/dev/null", marker); err != nil {
		t.Fatal(err)
	}
	if err := checkFence("edge", "check-selected", root); err == nil {
		t.Fatal("symlink accepted as host fence")
	}
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(marker, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(marker, 0666); err != nil {
		t.Fatal(err)
	}
	if err := checkFence("edge", "check-selected", root); err == nil {
		t.Fatal("writable marker accepted as host fence")
	}
	if err := os.Chmod(marker, 0600); err != nil {
		t.Fatal(err)
	}
	if err := checkFence("edge", "check-selected", root); (err == nil) != (os.Geteuid() == 0) {
		t.Fatalf("root ownership check failed: %v", err)
	}
}

func TestFirstStartUsesOnlyPersistentlyInstallableHostUnits(t *testing.T) {
	for _, role := range []string{"edge", "dns"} {
		owner := linuxOwner{role: role}
		base := "LoadState=loaded\nFragmentPath=/etc/systemd/system/" + owner.unit() +
			"\nDropInPaths=" + owner.dropIn() + "\nNeedDaemonReload=no\nActiveState=inactive\nMainPID=0\n"
		for _, install := range []string{"disabled", "enabled"} {
			u, err := owner.parseUnitStatus(base + "UnitFileState=" + install + "\n")
			if err != nil || u.install != install {
				t.Errorf("%s %s service could not be inspected before first start: %v", role, install, err)
			}
		}
		for _, extra := range []string{"", "UnitFileState=masked", "UnitFileState=enabled-runtime",
			"UnitFileState=enabled\nJob=42", "UnitFileState=disabled\nDropInPaths=/tmp/other.conf"} {
			if _, err := owner.parseUnitStatus(base + extra + "\n"); err == nil {
				t.Errorf("%s accepted unsafe unit state %q", role, extra)
			}
		}
	}
}
