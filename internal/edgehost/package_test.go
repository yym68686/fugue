package edgehost

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestPackageRejectsAlteredBinaryAndManifest(t *testing.T) {
	dir := t.TempDir()
	m := Manifest{Schema: "fugue.edge-host-package/v1", Revision: strings.Repeat("a", 40), Arch: runtime.GOARCH, Files: map[string]string{}}
	for _, name := range allowedFiles {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(name), 0755); err != nil {
			t.Fatal(err)
		}
		m.Files[name] = digest([]byte(name))
	}
	raw, _ := json.Marshal(m)
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0644); err != nil {
		t.Fatal(err)
	}
	if v, err := VerifyPackage(dir, m.Revision); err != nil || v != digest(raw) {
		t.Fatalf("qualified package: %v", err)
	}
	if _, err := VerifyPackage(dir, strings.Repeat("b", 40)); err == nil {
		t.Fatal("different source accepted")
	}
	p := filepath.Join(dir, "bin/haproxy")
	if err := os.WriteFile(p, []byte("altered"), 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyPackage(dir, m.Revision); err == nil {
		t.Fatal("modified executable accepted")
	}
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../manifest.json", p); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyPackage(dir, m.Revision); err == nil {
		t.Fatal("linked executable accepted")
	}
}

func TestSignedRoleChangeAndReadBack(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	before := Observation{Machine: "machine", Boot: "boot", Role: "edge", Current: Selection{Generation: 3, Engine: "worker"}, Invocation: "old", Started: 53, Executable: digest([]byte("worker")), Sockets: digest([]byte("listeners"))}
	r := Release{Schema: ReleaseSchema, Machine: before.Machine, Boot: before.Boot, Role: "edge", Generation: 4, Engine: "haproxy", Revision: strings.Repeat("a", 40), Manifest: digest([]byte("manifest")), Configuration: digest([]byte("configuration")), Predecessor: before.Digest(), Withdrawal: digest([]byte("withdrawn")), Issued: now, Expires: now.Add(5 * time.Minute)}
	sign := func(v Release) Release { v.Signature = hex.EncodeToString(ed25519.Sign(priv, v.message())); return v }
	stage := r
	stage.Withdrawal = ""
	stage = sign(stage)
	if err := stage.verifyStage(pub, before.Machine, before.Boot, now); err != nil {
		t.Fatal(err)
	}
	if _, err := PrepareRelease(stage, pub, before, "", now); err == nil {
		t.Fatal("activated a disk-only staging authorization")
	}
	dormant := Journal{Before: before, After: stage.target(), Phase: Committed, Transaction: digest(stage.message())}
	if err := dormant.permits(stage, pub, before.Machine); err == nil {
		t.Fatal("restarted a disk-only staging authorization")
	}
	r = sign(r)
	j, err := PrepareRelease(r, pub, before, r.Withdrawal, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.permits(r, pub, before.Machine); err == nil {
		t.Fatal("staging alone authorized a service launch")
	}
	committed := j
	committed.Phase = Committed
	if err := committed.permits(r, pub, before.Machine); err != nil {
		t.Fatal(err)
	}
	if err := r.Verify(pub, before.Machine, "second-boot", r.Expires); err == nil {
		t.Fatal("accepted a new handoff using an old boot and expired release")
	}
	changed := r
	changed.Boot = "second-boot"
	if err := committed.permits(sign(changed), pub, before.Machine); err == nil {
		t.Fatal("a different authorization replaced the selected release")
	}
	committed.Phase = Reverted
	if err := committed.permits(r, pub, before.Machine); err == nil {
		t.Fatal("reverted target launched after restart")
	}
	for name, change := range map[string]func(*Observation){
		"reboot":           func(v *Observation) { v.Boot = "new" },
		"PID reuse":        func(v *Observation) { v.Started++ },
		"other role":       func(v *Observation) { v.Role = "dns" },
		"listener changed": func(v *Observation) { v.Sockets = digest(nil) },
	} {
		v := before
		change(&v)
		if _, err := PrepareRelease(r, pub, v, r.Withdrawal, now); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
	if _, err := PrepareRelease(r, pub, before, r.Withdrawal, r.Expires); err == nil {
		t.Fatal("expired release accepted")
	}
	if _, err := PrepareRelease(r, pub, before, digest(nil), now); err == nil {
		t.Fatal("stale withdrawal accepted")
	}
	changed = r
	changed.Engine = "off"
	if _, err := PrepareRelease(changed, pub, before, r.Withdrawal, now); err == nil {
		t.Fatal("unsigned role disable accepted")
	}
	inactive := before
	inactive.Current.Engine = "off"
	changed = r
	changed.Predecessor = inactive.Digest()
	if _, err := PrepareRelease(sign(changed), pub, inactive, r.Withdrawal, now); err == nil {
		t.Fatal("skipped host Worker")
	}
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "generations", "4"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := j.save(dir); err != nil {
		t.Fatal(err)
	}
	if err := j.Select(dir, j.After); err == nil {
		t.Fatal("preparation moved the listener")
	}
	j.Phase = Switching
	if err := j.save(dir); err != nil {
		t.Fatal(err)
	}
	if err := j.Select(dir, j.After); err != nil {
		t.Fatal(err)
	}
	var disk Journal
	if _, err := readDocument(filepath.Join(dir, "handoff.json"), &disk); err != nil {
		t.Fatal(err)
	}
	next := before
	next.Current = j.After
	next.Started++
	next.Invocation = "new"
	next.Boot = "newboot"
	if disk.ReadBack(next) != Observing || disk.ReadBack(before) != Reverted {
		t.Fatal("uncertain handoff cannot be replayed")
	}
	next.Current.Generation++
	if disk.ReadBack(next) != Unknown {
		t.Fatal("foreign generation promoted")
	}
	dns := before
	dns.Role = "dns"
	dns.Current.Engine = "dns"
	changed = r
	changed.Role = "dns"
	changed.Engine = "off"
	changed.Predecessor = dns.Digest()
	if _, err := PrepareRelease(sign(changed), pub, dns, r.Withdrawal, now); err != nil {
		t.Fatal("independent DNS withdrawal", err)
	}
}
