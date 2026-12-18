package edgehost

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type testOwner struct {
	live                                Observation
	starts, stops                       int
	lostStart, foreignPort, failedStart bool
}

func (o *testOwner) observe() (Observation, error) {
	if o.foreignPort {
		return Observation{}, errors.New("unknown receiver")
	}
	return o.live, nil
}
func (o *testOwner) verify(Selection) error { return nil }
func (o *testOwner) stop(from Observation) error {
	if o.live != from {
		return errors.New("changed")
	}
	o.stops++
	o.live.Vacant = true
	return nil
}
func (o *testOwner) vacant() error {
	if o.foreignPort || (!o.live.Vacant && o.live.Current.Engine != "off") {
		return errors.New("in use")
	}
	return nil
}
func (o *testOwner) start(target Selection) error {
	o.starts++
	o.live.Current = target
	if o.failedStart {
		return errors.New("start failed")
	}
	o.live.Vacant = false
	o.live.Invocation += "."
	o.live.Started++
	o.live.Sockets = digest([]byte(o.live.Invocation))
	o.live.Executable = digest([]byte(target.Manifest))
	if o.lostStart {
		return errors.New("response lost")
	}
	return nil
}

func TestManagerSurvivesUnknownHandoffWithoutReplaying(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	owner := &testOwner{live: Observation{Machine: "machine", Boot: "boot", Role: "edge", Current: Selection{Engine: "off"}}}
	m := manager{dir: t.TempDir(), key: pub, now: func() time.Time { return now }, owner: owner}
	for _, name := range []string{"1", "2", "3", "4"} {
		if err := os.MkdirAll(filepath.Join(m.dir, "generations", name), 0755); err != nil {
			t.Fatal(err)
		}
	}
	issue := func(g uint64, engine string) Release {
		r := Release{Schema: ReleaseSchema, Machine: owner.live.Machine, Boot: owner.live.Boot, Role: "edge", Generation: g, Engine: engine, Revision: strings.Repeat("1", 40), Manifest: digest([]byte("archive")), Configuration: digest([]byte("settings")), Predecessor: owner.live.Digest(), Withdrawal: digest([]byte("withdrawal")), Issued: now, Expires: now.Add(time.Minute)}
		r.Signature = hex.EncodeToString(ed25519.Sign(priv, r.message()))
		return r
	}
	evidence := func(action string) Evidence {
		s, _, err := m.read()
		if err != nil {
			t.Fatal(err)
		}
		e := Evidence{Schema: evidenceSchema, Transaction: s.Transaction, Observation: s.Digest, Action: action, At: now, Report: digest([]byte("independent probe"))}
		e.Signature = hex.EncodeToString(ed25519.Sign(priv, e.message()))
		return e
	}
	phase := func(want string) {
		t.Helper()
		got, _, err := m.read()
		if err != nil || got.State != want {
			t.Fatalf("readback=%q, want %q (%v)", got.State, want, err)
		}
	}
	phase("unassigned")
	first := issue(1, "worker")
	if err := m.apply(first, first.Withdrawal); err != nil {
		t.Fatal(err)
	}
	phase(Observing)
	confirm := evidence("confirm")
	altered := confirm
	altered.Action = "restore"
	if m.resolve(altered) == nil {
		t.Fatal("changed probe action accepted")
	}
	if err := m.resolve(confirm); err != nil {
		t.Fatal(err)
	}
	phase(Committed)
	owner.live.Invocation = "replacement"
	phase(Observing)
	if m.resolve(confirm) == nil {
		t.Fatal("previous probe confirmed replacement PID")
	}
	if err := m.resolve(evidence("confirm")); err != nil {
		t.Fatal(err)
	}
	owner.lostStart = true
	next := issue(2, "haproxy")
	if m.apply(next, next.Withdrawal) == nil {
		t.Fatal("expected lost response")
	}
	phase(Observing)
	if m.apply(next, next.Withdrawal) == nil || owner.starts != 2 || owner.stops != 1 {
		t.Fatal("repeated uncertain switch")
	}
	owner.lostStart = false
	restore := evidence("restore")
	owner.foreignPort = true
	if m.resolve(restore) == nil || owner.stops != 1 {
		t.Fatal("stopped unrelated receiver")
	}
	owner.foreignPort = false
	if err := m.resolve(restore); err != nil {
		t.Fatal(err)
	}
	phase(Reverted)
	if err := m.resolve(evidence("confirm")); err != nil {
		t.Fatal(err)
	}
	if owner.live.Current != first.target() {
		t.Fatal("previous generation not restored")
	}
	if _, err := m.plan(issue(2, "haproxy"), next.Withdrawal); err == nil {
		t.Fatal("consumed generation reused")
	}
	owner.failedStart = true
	third := issue(3, "haproxy")
	if m.apply(third, third.Withdrawal) == nil {
		t.Fatal("failed start not reported")
	}
	phase(Interrupted)
	if m.resolve(evidence("confirm")) == nil {
		t.Fatal("stopped service accepted")
	}
	owner.failedStart = false
	if err := m.resolve(evidence("restore")); err != nil {
		t.Fatal(err)
	}
	phase(Reverted)
	if owner.stops != 3 {
		t.Fatal("repeat stop during rollback")
	}
	if err := m.resolve(evidence("confirm")); err != nil {
		t.Fatal(err)
	}
	fourth := issue(4, "haproxy")
	if err := m.apply(fourth, fourth.Withdrawal); err != nil {
		t.Fatal(err)
	}
	if err := m.resolve(evidence("confirm")); err != nil {
		t.Fatal(err)
	}
	owner.live.Boot = "another-boot"
	phase(Observing)
}
