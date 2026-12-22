package storageroot

import (
	"bufio"
	"encoding/json"
	"os"
	"strings"
	"testing"

	sc "fugue/internal/storagecapacity"
)

// Validate guest evidence as received, including the exact Python digest.
// Replay the observation time only for the isolated historical recording.
func TestKernelEvidence(t *testing.T) {
	path := os.Getenv("FUGUE_ROOT_LAB_LOG")
	if path == "" {
		t.Skip("set FUGUE_ROOT_LAB_LOG to a completed guest run")
	}
	log, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	scan := bufio.NewScanner(log)
	var phases, count int
	var device, backend string
	for scan.Scan() {
		line := strings.TrimSpace(scan.Text())
		if strings.HasPrefix(line, "PASS ") {
			phases++
		}
		raw, found := strings.CutPrefix(line, "INVENTORY ")
		if !found {
			continue
		}
		var part sc.InventoryPart
		if err := json.Unmarshal([]byte(raw), &part); err != nil {
			t.Fatal(err)
		}
		now := part.Snapshot.At
		if err := part.Validate(now); err != nil {
			t.Fatal(err)
		}
		d, o := part.Device, part.Snapshot
		if d.Root == nil || !d.Root.MatchesHost("01234567-89ab-cdef-0123-456789abcdef") || o.Root == nil ||
			len(o.Volumes) != 1 || o.Volumes[0].Project != 10000 || o.Root.Bytes < 4096 || o.Root.Bytes > 1<<20 ||
			o.Root.Inodes != 2 || o.Volumes[0].Limit != 8<<20 || part.Revisions[o.Volumes[0].PVC] != 2 {
			t.Fatal("unexpected guest media, grant or filesystem usage")
		}
		p := sc.NodePool{Device: d, Fingerprint: sc.Digest(d), Snapshot: &o, State: "ready", Attached: true,
			Allocation: part.Allocation, Count: 1, Pressure: "normal", Limits: sc.PoolLimits{
				Device: o.Device, Logical: d.Root.Budget, Inodes: d.Root.Inodes, MaxVolumes: 1}}
		if _, err := sc.Assemble([]sc.InventoryPart{part}, p, now); err != nil {
			t.Fatal(err)
		}
		if err := p.Fresh(now); err != nil {
			t.Fatal(err)
		}
		if err := p.CanGrow(sc.BlockUnit); err != nil {
			t.Fatal(err)
		}
		if count > 0 && (device != p.Fingerprint || backend != o.Volumes[0].Backend) {
			t.Fatal("identity drift on cold boot")
		}
		count++
		device, backend = p.Fingerprint, o.Volumes[0].Backend
		t.Logf("cold boot %d verified project %d with %d bytes and %d inodes", count, o.Volumes[0].Project, o.Root.Bytes, o.Root.Inodes)
	}
	if err := scan.Err(); err != nil {
		t.Fatal(err)
	}
	if phases != 5 || count != 2 {
		t.Fatalf("incomplete lab: %d passes, %d readings", phases, count)
	}
}
