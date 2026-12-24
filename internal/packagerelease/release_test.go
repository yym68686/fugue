package packagerelease

import (
	"strings"
	"testing"
	"time"
)

var now = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func sample() Action {
	return Action{Action: "enqueue", Repository: "example/tool", Revision: strings.Repeat("a", 40), Version: "1.0.9", Targets: []string{"linux-x64", "windows-x64"}}
}
func artifact(name string) Artifact {
	return Artifact{name, 12, strings.Repeat("a", 64), "https://cdn.example.org/public/" + name}
}
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func claim(t *testing.T, r *Record, target string, at time.Time) Worker {
	t.Helper()
	w := Worker{Action: "claim", Target: target, Repository: r.Release.Repository}
	a, err := r.Work(w, "node", at)
	must(t, err)
	if a.Lease == "" {
		t.Fatal("missing assignment")
	}
	w.Version = r.Release.Version
	w.Lease = a.Lease
	w.Action = "complete"
	return w
}
func TestVersionAndEvidence(t *testing.T) {
	var r Record
	a := sample()
	must(t, r.Manage(a, now))
	for _, target := range a.Targets {
		w := claim(t, &r, target, now)
		for _, url := range []string{"http://example.org/a", "https://u:p@example.org/a", "https://example.org/a?k=x", "https://example.org/a#id", "file:///a"} {
			invalid := artifact("a")
			invalid.URL = url
			w.Artifacts = []Artifact{invalid}
			if _, err := r.Work(w, "node", now); err != Invalid {
				t.Fatalf("bad artifact accepted: %v", err)
			}
		}
		w.Artifacts = []Artifact{artifact(target)}
		if _, err := r.Work(w, "other", now); err != Conflict {
			t.Fatal("foreign lease")
		}
		_, err := r.Work(w, "node", now)
		must(t, err)
		must(t, r.Manage(a, now))
	}
	if r.Release.State != "ready" {
		t.Fatal(r.Release.State)
	}
	must(t, r.Manage(Action{Action: "publish", Version: a.Version}, now))
	w := claim(t, &r, "publish", now)
	w.Artifacts = []Artifact{artifact("linux-x64")}
	if _, err := r.Work(w, "node", now); err != Conflict {
		t.Fatal("partial set accepted")
	}
	w.Artifacts = append(w.Artifacts, artifact("windows-x64"))
	w.Artifacts[1].Size++
	if _, err := r.Work(w, "node", now); err != Conflict {
		t.Fatal("changed bytes accepted")
	}
	w.Artifacts[1].Size--
	_, err := r.Work(w, "node", now)
	must(t, err)
	if r.Release.State != "published" {
		t.Fatal(r.Release.State)
	}
	a.Revision = strings.Repeat("b", 40)
	if r.Manage(a, now) != Conflict {
		t.Fatal("version reused")
	}
	a.Version = "1.0.10"
	must(t, r.Manage(a, now))
}
func TestRecovery(t *testing.T) {
	a := sample()
	a.Automatic = true
	var r Record
	must(t, r.Manage(a, now))
	first := claim(t, &r, "linux-x64", now)
	second := claim(t, &r, "windows-x64", now)
	first.Artifacts = []Artifact{artifact("app")}
	_, err := r.Work(first, "node", now)
	must(t, err)
	next := now.Add(6 * time.Minute)
	second.Artifacts = []Artifact{artifact("setup")}
	if _, err = r.Work(second, "node", next); err != Conflict {
		t.Fatal("expired claim")
	}
	must(t, r.Manage(Action{Action: "retry", Version: a.Version}, next))
	replacement := claim(t, &r, "windows-x64", next)
	if _, err = r.Work(second, "node", next); err != Conflict {
		t.Fatal("stale claim")
	}
	replacement.Artifacts = second.Artifacts
	_, err = r.Work(replacement, "node", next)
	must(t, err)
	if r.Release.State != "publishing" || r.Release.Jobs[0].Attempt != 1 || r.Release.Jobs[1].Attempt != 2 {
		t.Fatal(r.Release)
	}
	pub := claim(t, &r, "publish", next)
	pub.Action = "fail"
	pub.Reason = "upload"
	_, err = r.Work(pub, "node", next)
	must(t, err)
	if r.Manage(Action{Action: "cancel", Version: a.Version}, next) != Conflict {
		t.Fatal("uncertain publish discarded")
	}
	must(t, r.Manage(Action{Action: "retry", Version: a.Version}, next))
	if r.Release.Jobs[0].Artifacts[0].Name != "app" || r.Release.State != "publishing" {
		t.Fatal("inputs lost")
	}
}
func TestInvalidRelease(t *testing.T) {
	for _, change := range []func(*Action){
		func(a *Action) { a.Version = "1.01.1" }, func(a *Action) { a.Repository = "../other" }, func(a *Action) { a.Revision = "main" },
		func(a *Action) { a.Targets = []string{"publish"} }, func(a *Action) { a.Targets = []string{"linux-x64", "linux-x64"} },
	} {
		a := sample()
		change(&a)
		var rec Record
		if rec.Manage(a, now) != Invalid {
			t.Fatal(a)
		}
	}
}
