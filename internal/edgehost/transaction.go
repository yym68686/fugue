package edgehost

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"fugue/internal/lkgcache"
)

// One role has one persistent transaction. A recorded intent is never
// evidence that a process has stopped or that an activation has succeeded.
type Selection struct {
	Generation    uint64 `json:"generation"`
	Engine        string `json:"engine"`
	Revision      string `json:"revision"`
	Manifest      string `json:"manifest"`
	Configuration string `json:"configuration"`
}

type Observation struct {
	Machine    string    `json:"machine"`
	Boot       string    `json:"boot"`
	Role       string    `json:"role"`
	Current    Selection `json:"current"`
	Invocation string    `json:"invocation"`
	Started    uint64    `json:"started"`
	Executable string    `json:"executable"`
	Sockets    string    `json:"sockets"`
	Vacant     bool      `json:"vacant,omitempty"`
}

func (v Observation) Digest() string {
	raw, _ := json.Marshal(v)
	return digest(raw)
}

type Journal struct {
	Phase       string      `json:"phase"`
	Before      Observation `json:"before"`
	After       Selection   `json:"after"`
	Transaction string      `json:"transaction"`
	Verified    string      `json:"verified,omitempty"`
	Report      string      `json:"report,omitempty"`
}

const (
	Prepare     = "prepared"
	Switching   = "switching"
	Observing   = "awaiting_external_proof"
	Committed   = "committed"
	Reverted    = "restored"
	Unknown     = "observe_ownership"
	Interrupted = "stopped_during_handoff"
)

func (r Release) target() Selection {
	return Selection{r.Generation, r.Engine, r.Revision, r.Manifest, r.Configuration}
}

// PrepareRelease is pure. Planning and applying both compare the actual
// predecessor including the current boot, service invocation and sockets.
func PrepareRelease(r Release, pub ed25519.PublicKey, live Observation, withdrawal string, now time.Time) (Journal, error) {
	if err := r.Verify(pub, live.Machine, live.Boot, now); err != nil {
		return Journal{}, err
	}
	if live.Vacant || r.Role != live.Role || r.Predecessor != live.Digest() || r.Withdrawal != withdrawal || r.Generation <= live.Current.Generation {
		return Journal{}, errors.New("predecessor, generation or withdrawal does not match")
	}
	if live.Current.Engine != "off" && (live.Started == 0 || live.Invocation == "" || !digestPattern.MatchString(live.Executable) || !digestPattern.MatchString(live.Sockets)) {
		return Journal{}, errors.New("active role has no live process or socket proof")
	}
	if r.Engine == "haproxy" && live.Current.Engine != "worker" && live.Current.Engine != "haproxy" {
		return Journal{}, errors.New("a verified host Worker must precede HAProxy")
	}
	return Journal{Phase: Prepare, Before: live, After: r.target(), Transaction: digest(r.message())}, nil
}

// Recovery only reads back. It cannot repeat a switch, promote an
// unobserved process, or infer that an unreachable predecessor stopped.
func (j Journal) ReadBack(live Observation) string {
	if live.Role != j.Before.Role || live.Machine != j.Before.Machine || live.Boot == "" {
		return Unknown
	}
	if live.Vacant && (live.Current == j.Before.Current || live.Current == j.After) {
		return Interrupted
	}
	if live.Current.Engine != "off" && (live.Started == 0 || live.Invocation == "" || !digestPattern.MatchString(live.Executable) || !digestPattern.MatchString(live.Sockets)) {
		return Unknown
	}
	switch live.Current {
	case j.After:
		if j.Phase == Committed && live.Digest() == j.Verified && digestPattern.MatchString(j.Report) {
			return Committed
		}
		return Observing
	case j.Before.Current:
		if live == j.Before && j.Phase == Prepare {
			return Prepare
		}
		return Reverted
	}
	return Unknown
}

// A launch is permitted only for a participant in the on-disk handoff.
// A previous boot's signature authorizes restarting a selected generation,
// never a new handoff. After resolution the other slot stays dormant.
func (j Journal) permits(r Release, pub ed25519.PublicKey, machine string) error {
	if err := r.verifyIdentity(pub, machine); err != nil {
		return err
	}
	if r.Withdrawal == "" {
		return errors.New("staging never authorizes launch")
	}
	if j.Before.Machine != machine || j.Before.Role != r.Role || !digestPattern.MatchString(j.Transaction) || r.Engine == "off" {
		return errors.New("wrong launch journal")
	}
	if r.target() == j.Before.Current && (j.Phase == Prepare || j.Phase == Switching || j.Phase == Observing || j.Phase == Reverted) {
		return nil
	}
	if r.target() == j.After && j.Transaction == digest(r.message()) && (j.Phase == Switching || j.Phase == Observing || j.Phase == Committed) {
		return nil
	}
	return errors.New("generation not selected for launch")
}

func (j Journal) save(dir string) error {
	raw, err := json.Marshal(j)
	if err != nil {
		return err
	}
	if err = lkgcache.AtomicWriteFile(filepath.Join(dir, "handoff.json"), raw, 0644); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Keep an immutable directory per generation. Only the root-owned symlink
// changes. No unit files or running processes are modified by staging.
func (j Journal) Select(dir string, desired Selection) error {
	if j.Phase != Switching || (desired != j.After && desired != j.Before.Current) {
		return errors.New("selection outside the pending transaction")
	}
	dest := filepath.Join("generations", fmt.Sprint(desired.Generation))
	if desired.Engine == "off" && desired.Generation == 0 {
		if err := os.Remove(filepath.Join(dir, "selected")); err != nil && !os.IsNotExist(err) {
			return err
		}
		return syncDir(dir)
	}
	fi, err := os.Lstat(filepath.Join(dir, dest))
	if err != nil || !fi.IsDir() || fi.Mode().Perm()&0022 != 0 {
		return errors.New("unverified selection directory")
	}
	pending := filepath.Join(dir, ".select-"+j.Transaction)
	// A crash before rename can leave this transaction's temporary link.
	if _, err := os.Readlink(pending); err == nil {
		if err := os.Remove(pending); err != nil {
			return err
		}
	}
	if err := os.Symlink(dest, pending); err != nil {
		return err
	}
	defer os.Remove(pending)
	if err := os.Rename(pending, filepath.Join(dir, "selected")); err != nil {
		return err
	}
	return syncDir(dir)
}
