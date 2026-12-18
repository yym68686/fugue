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
