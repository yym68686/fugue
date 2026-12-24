// Package packagerelease defines the state machine for project build workers.
// The control plane accepts evidence, never shell commands or signing material.
package packagerelease

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

var (
	Invalid  = errors.New("invalid package release input")
	Conflict = errors.New("package release transition refused")
	repo     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9_][A-Za-z0-9_.-]{0,99}$`)
	revision = regexp.MustCompile(`^[a-f0-9]{40}$`)
	version  = regexp.MustCompile(`^(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})$`)
	target   = regexp.MustCompile(`^(linux|windows|darwin)-(x64|arm64)$`)
	fileName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._+-]{0,179}$`)
	digest   = regexp.MustCompile(`^[a-f0-9]{64}$`)
)

type Artifact struct {
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
	URL    string `json:"url"`
}
type Job struct {
	Target    string     `json:"target"`
	State     string     `json:"state"`
	Attempt   int        `json:"attempt"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	Artifacts []Artifact `json:"artifacts,omitempty"`
}
type Event struct {
	At     time.Time `json:"at"`
	Event  string    `json:"event"`
	Target string    `json:"target,omitempty"`
}
type Release struct {
	Repository string    `json:"repository"`
	Revision   string    `json:"revision"`
	Version    string    `json:"version"`
	Automatic  bool      `json:"automatic"`
	State      string    `json:"state"`
	Jobs       []Job     `json:"jobs"`
	Events     []Event   `json:"events"`
	CreatedAt  time.Time `json:"created_at"`
}

// Record is persisted only. Never send lease hashes or worker identities to clients.
type Record struct {
	Release Release           `json:"release"`
	Owners  map[string]string `json:"owners"`
}
type Action struct {
	Action     string   `json:"action"`
	Version    string   `json:"version"`
	Repository string   `json:"repository"`
	Revision   string   `json:"revision"`
	Automatic  bool     `json:"automatic"`
	Targets    []string `json:"targets"`
}
type Worker struct {
	Action     string     `json:"action"`
	Repository string     `json:"repository"`
	Target     string     `json:"target"`
	Version    string     `json:"version"`
	Lease      string     `json:"lease"`
	Reason     string     `json:"reason"`
	Artifacts  []Artifact `json:"artifacts"`
}
type Assignment struct {
	Release *Release `json:"release,omitempty"`
	Lease   string   `json:"lease,omitempty"`
}

func (r *Release) event(now time.Time, event, target string) {
	r.Events = append(r.Events, Event{now, event, target})
	if len(r.Events) > 120 {
		r.Events = r.Events[len(r.Events)-120:]
	}
}
func (r *Release) terminal() bool { return r.State == "published" || r.State == "cancelled" }
func newer(a, b string) bool {
	if b == "" {
		return true
	}
	prior := strings.Split(b, ".")
	for i, v := range strings.Split(a, ".") {
		x, _ := strconv.Atoi(v)
		y, _ := strconv.Atoi(prior[i])
		if x != y {
			return x > y
		}
	}
	return false
}
func (rec *Record) enqueue(a Action, now time.Time) error {
	if !repo.MatchString(a.Repository) || !revision.MatchString(a.Revision) || len(a.Targets) < 1 || len(a.Targets) > 8 {
		return Invalid
	}
	slices.Sort(a.Targets)
	jobs := make([]Job, len(a.Targets))
	for i, t := range a.Targets {
		if !target.MatchString(t) || (i > 0 && a.Targets[i-1] == t) {
			return Invalid
		}
		jobs[i] = Job{Target: t, State: "queued"}
	}
	old := rec.Release
	if a.Version == old.Version && a.Repository == old.Repository && old.Revision == a.Revision && old.Automatic == a.Automatic {
		var existing []string
		for _, j := range old.Jobs {
			if j.Target != "publish" {
				existing = append(existing, j.Target)
			}
		}
		if slices.Equal(existing, a.Targets) {
			return nil
		}
	}
	if old.Version != "" && (!old.terminal() || !newer(a.Version, old.Version)) {
		return Conflict
	}
	rec.Release = Release{Repository: a.Repository, Version: a.Version, Revision: a.Revision, Automatic: a.Automatic, Jobs: jobs, State: "building", CreatedAt: now}
	rec.Owners = map[string]string{}
	rec.Release.event(now, "enqueued", "")
	return nil
}
func (r *Release) publish(now time.Time) {
	r.Jobs = append(r.Jobs, Job{Target: "publish", State: "queued"})
	r.State = "publishing"
	r.event(now, "approved", "publish")
}
func (r *Release) update(now time.Time) {
	if r.terminal() {
		return
	}
	pending := false
	for i := range r.Jobs {
		j := &r.Jobs[i]
		if j.State == "running" && j.ExpiresAt != nil && !now.Before(*j.ExpiresAt) {
			j.State = "expired"
			r.event(now, "lease_expired", j.Target)
		}
		if j.State == "failed" || j.State == "expired" {
			r.State = "failed"
			continue
		}
		if j.State != "succeeded" {
			pending = true
		}
	}
	if r.State == "failed" {
		return
	}
	if r.Jobs[len(r.Jobs)-1].Target == "publish" {
		if pending {
			r.State = "publishing"
		} else {
			r.State = "published"
		}
	} else if pending {
		r.State = "building"
	} else if r.Automatic {
		r.publish(now)
	} else {
		r.State = "ready"
	}
}

// Observe computes expiration without silently dispatching a second writer.
func (r *Release) Observe(now time.Time) {
	if r.Version != "" {
		r.update(now)
	}
}
func (rec *Record) Manage(a Action, now time.Time) error {
	if !version.MatchString(a.Version) {
		return Invalid
	}
	if a.Action == "enqueue" {
		return rec.enqueue(a, now)
	}
	r := &rec.Release
	if r.Version != a.Version || r.terminal() {
		return Conflict
	}
	r.update(now)
	switch a.Action {
	case "publish":
		if r.State != "ready" {
			return Conflict
		}
		r.publish(now)
	case "retry":
		if r.State != "failed" {
			return Conflict
		}
		for i := range r.Jobs {
			j := &r.Jobs[i]
			if j.State == "failed" || j.State == "expired" {
				// Publishing may have completed outside the control plane. Reuse the
				// same version and inputs; the publisher must reconcile before writing.
				delete(rec.Owners, j.Target)
				j.State = "queued"
				j.ExpiresAt = nil
			}
		}
		r.State = "building"
		r.event(now, "retried", "")
		r.update(now)
	case "cancel":
		for _, j := range r.Jobs {
			if j.Target == "publish" && j.Attempt > 0 {
				return Conflict
			}
		}
		for i := range r.Jobs {
			if r.Jobs[i].State != "succeeded" {
				r.Jobs[i].State = "cancelled"
				r.Jobs[i].ExpiresAt = nil
			}
		}
		rec.Owners = nil
		r.State = "cancelled"
		r.event(now, "cancelled", "")
	default:
		return Invalid
	}
	return nil
}
func (w Worker) ValidTarget() bool { return target.MatchString(w.Target) || w.Target == "publish" }
func validateEvidence(r *Release, w Worker) error {
	if len(w.Artifacts) < 1 || len(w.Artifacts) > 16 {
		return Invalid
	}
	names := map[string]bool{}
	for _, a := range w.Artifacts {
		u, err := url.Parse(a.URL)
		if !fileName.MatchString(a.Name) || !digest.MatchString(a.SHA256) || a.Size <= 0 || a.Size > 1<<40 || len(a.URL) > 1024 || err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || !strings.HasSuffix(u.Path, "/"+a.Name) || names[a.Name] {
			return Invalid
		}
		names[a.Name] = true
	}
	for _, j := range r.Jobs {
		for _, input := range j.Artifacts {
			if w.Target == "publish" {
				if !slices.ContainsFunc(w.Artifacts, func(a Artifact) bool { return a.Name == input.Name && a.Size == input.Size && a.SHA256 == input.SHA256 }) {
					return Conflict
				}
			} else if names[input.Name] {
				return Conflict
			}
		}
	}
	return nil
}
func owner(id, lease string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(id+"\x00"+lease))) }
func (rec *Record) Work(w Worker, id string, now time.Time) (Assignment, error) {
	var result Assignment
	if !w.ValidTarget() || !repo.MatchString(w.Repository) || id == "" {
		return result, Invalid
	}
	r := &rec.Release
	if r.Version == "" || r.Repository != w.Repository || r.terminal() {
		if w.Action == "claim" {
			return result, nil
		}
		return result, Conflict
	}
	r.update(now)
	index := slices.IndexFunc(r.Jobs, func(j Job) bool { return j.Target == w.Target })
	if index < 0 {
		if w.Action == "claim" {
			return result, nil
		}
		return result, Conflict
	}
	j := &r.Jobs[index]
	expiry := now.Add(5 * time.Minute)
	if w.Action == "claim" {
		if j.State != "queued" || r.State == "failed" || (w.Version != "" && w.Version != r.Version) {
			return result, nil
		}
		var token [32]byte
		if _, err := rand.Read(token[:]); err != nil {
			return result, err
		}
		result.Lease = hex.EncodeToString(token[:])
		rec.Owners[w.Target] = owner(id, result.Lease)
		j.Attempt++
		j.State = "running"
		j.ExpiresAt = &expiry
		r.event(now, "claimed", w.Target)
	} else {
		if r.Version != w.Version || j.State != "running" || subtle.ConstantTimeCompare([]byte(rec.Owners[w.Target]), []byte(owner(id, w.Lease))) != 1 {
			return result, Conflict
		}
		switch w.Action {
		case "heartbeat":
			j.ExpiresAt = &expiry
		case "complete":
			if err := validateEvidence(r, w); err != nil {
				return result, err
			}
			j.Artifacts = w.Artifacts
			j.State = "succeeded"
			r.event(now, "succeeded", w.Target)
		case "fail":
			if !slices.Contains([]string{"source", "build", "test", "verify", "upload", "publish", "timeout", "interrupted"}, w.Reason) {
				return result, Invalid
			}
			j.State = "failed"
			r.event(now, w.Reason+"_failed", w.Target)
		default:
			return result, Invalid
		}
		if j.State != "running" {
			delete(rec.Owners, w.Target)
			j.ExpiresAt = nil
		}
	}
	r.update(now)
	result.Release = r
	return result, nil
}
