package edgehost

import (
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// A single call runs under the node ownership lock. Only the system
// boundary is replaceable, so crash tests run the real journal, checks
// and atomic selection on disk.
type runtimeOwner interface {
	observe() (Observation, error)
	verify(Selection) error
	stop(Observation) error
	vacant() error
	start(Selection) error
}

type manager struct {
	dir   string
	owner runtimeOwner
	key   ed25519.PublicKey
	now   func() time.Time
}

type Status struct {
	State       string      `json:"state"`
	Transaction string      `json:"transaction,omitempty"`
	Live        Observation `json:"live"`
	Digest      string      `json:"digest"`
}

// Evidence binds the independent probe to a particular observed listener.
// The signing process and the probed machine do not share a private key.
// A signed restore is permitted while the new listener is still withdrawn.
type Evidence struct {
	Schema      string    `json:"schema"`
	Transaction string    `json:"transaction"`
	Observation string    `json:"observation"`
	Action      string    `json:"action"`
	Report      string    `json:"report"`
	At          time.Time `json:"at"`
	Signature   string    `json:"signature"`
}

const evidenceSchema = "fugue.edge-host-observation/v1"

func (e Evidence) message() []byte {
	e.Signature = ""
	data, _ := json.Marshal(e)
	return append([]byte(evidenceSchema+"\n"), data...)
}

func (m manager) read() (Status, Journal, error) {
	var j Journal
	state := Status{State: Unknown}
	live, err := m.owner.observe()
	if err != nil {
		return state, j, err
	}
	state.Live, state.Digest = live, live.Digest()
	_, err = readDocument(filepath.Join(m.dir, "handoff.json"), &j)
	if errors.Is(err, os.ErrNotExist) && live.Current == (Selection{Engine: "off"}) {
		state.State = "unassigned"
		return state, Journal{}, nil
	}
	if err != nil {
		return state, j, err
	}
	if !digestPattern.MatchString(j.Transaction) || j.Before.Machine != live.Machine || j.Before.Role != live.Role {
		return state, j, errors.New("invalid handoff identity")
	}
	state.State = j.ReadBack(live)
	state.Transaction = j.Transaction
	return state, j, nil
}

func (m manager) plan(r Release, withdrawal string) (Journal, error) {
	state, previous, err := m.read()
	if err != nil {
		return Journal{}, err
	}
	j, err := PrepareRelease(r, m.key, state.Live, withdrawal, m.now())
	if err != nil {
		return Journal{}, err
	}
	if state.State == Prepare && previous.Transaction == j.Transaction {
		return previous, m.owner.verify(j.After)
	}
	if state.State != "unassigned" && state.State != Committed && !(state.State == Reverted && previous.Phase == Reverted && previous.Verified == state.Digest) {
		return Journal{}, errors.New("previous handoff needs observation or recovery")
	}
	if r.Generation <= previous.After.Generation {
		return Journal{}, errors.New("generation already consumed")
	}
	return j, m.owner.verify(j.After)
}

// A failed or timed-out service command never implies a failed switch.
// Return to the observer. It is the only authority to decide what ran.
func (m manager) apply(r Release, withdrawal string) error {
	j, err := m.plan(r, withdrawal)
	if err != nil {
		return err
	}
	if err = j.save(m.dir); err != nil {
		return err
	}
	return m.move(&j, j.Before, j.After, r.Expires)
}

func (m manager) move(j *Journal, from Observation, to Selection, until time.Time) error {
	if err := m.owner.verify(to); err != nil {
		return err
	}
	live, err := m.owner.observe()
	if err != nil {
		return err
	}
	if live != from || !m.now().Before(until) {
		return errors.New("stale handoff before stop")
	}
	j.Phase = Switching
	j.Verified = ""
	if err = j.save(m.dir); err != nil {
		return err
	}
	if !from.Vacant && from.Current.Engine != "off" {
		if err = m.owner.stop(from); err != nil {
			return fmt.Errorf("observe after stop: %w", err)
		}
	}
	if err = m.owner.vacant(); err != nil {
		return err
	}
	if err = j.Select(m.dir, to); err != nil {
		return err
	}
	if to.Engine != "off" {
		if err = m.owner.start(to); err != nil {
			return fmt.Errorf("observe after start: %w", err)
		}
	}
	j.Phase = Observing
	return j.save(m.dir)
}

// VerifySignature is shared by the manager at handoff and by Core when
// authenticating a historical receipt. Only the manager can assess liveness.
func (e Evidence) VerifySignature(pub ed25519.PublicKey) error {
	sig, err := hex.DecodeString(e.Signature)
	if err != nil || len(pub) != ed25519.PublicKeySize || !ed25519.Verify(pub, e.message(), sig) || e.Schema != evidenceSchema || !digestPattern.MatchString(e.Report) {
		return errors.New("invalid external verification")
	}
	return nil
}

func (m manager) resolve(e Evidence) error {
	if err := e.VerifySignature(m.key); err != nil {
		return err
	}
	state, j, err := m.read()
	if err != nil {
		return err
	}
	now := m.now()
	if e.Transaction != j.Transaction || e.Observation != state.Digest || e.At.After(now) || now.Sub(e.At) >= 2*time.Minute {
		return errors.New("stale observation")
	}
	switch e.Action {
	case "confirm":
		if state.State != Observing && state.State != Reverted && state.State != Prepare {
			return errors.New("no observed selection to confirm")
		}
		j.Verified = state.Digest
		j.Report = e.Report
		j.Phase = Committed
		if state.State == Reverted || state.State == Prepare {
			j.Phase = Reverted
		}
		return j.save(m.dir)
	case "restore":
		if state.State != Observing && state.State != Interrupted {
			return errors.New("cannot restore over an unrecognized or committed listener")
		}
		return m.move(&j, state.Live, j.Before.Current, e.At.Add(2*time.Minute))
	default:
		return errors.New("unknown observation action")
	}
}
