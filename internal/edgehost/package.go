// Package edgehost verifies the artifacts and release choices consumed by
// standalone systemd units. Nothing in a package can authorize a transition.
package edgehost

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"time"

	contract "fugue/internal/staticedgecontract"
)

const ReleaseSchema = "fugue.edge-host-release/v1"

var (
	revisionPattern = regexp.MustCompile("^[0-9a-f]{40}$")
	digestPattern   = regexp.MustCompile("^[0-9a-f]{64}$")
	allowedFiles    = []string{"bin/fugue-edge", "bin/fugue-dns", "bin/fugue-edge-host", "bin/haproxy", "units/fugue-host-edge.service", "units/fugue-host-dns.service"}
)

type Manifest struct {
	Schema   string            `json:"schema"`
	Revision string            `json:"revision"`
	Arch     string            `json:"arch"`
	Files    map[string]string `json:"files"`
}

func digest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

func fileHash(name string, limit int64) (string, error) {
	f, err := os.Open(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > limit || info.Mode().Perm()&0022 != 0 {
		return "", fmt.Errorf("unsafe or oversized file %s", filepath.Base(name))
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, limit+1))
	if err != nil || n != info.Size() {
		return "", errors.New("file changed while reading")
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func readDocument(path string, out any) (string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0022 != 0 || info.Size() < 1 || info.Size() > 128<<10 {
		return "", errors.New("unsafe document")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	if err = contract.StrictJSON(raw, out); err != nil {
		return "", err
	}
	return digest(raw), nil
}

// VerifyPackage is also used by the builder, before it seals the archive.
func VerifyPackage(dir, revision string) (string, error) {
	var m Manifest
	hash, err := readDocument(filepath.Join(dir, "manifest.json"), &m)
	if err != nil {
		return "", err
	}
	if m.Schema != "fugue.edge-host-package/v1" || !revisionPattern.MatchString(revision) || m.Revision != revision || m.Arch != runtime.GOARCH || len(m.Files) != len(allowedFiles) {
		return "", errors.New("package does not match the expected revision, architecture and file set")
	}
	for _, folder := range []string{".", "units", "bin"} {
		fi, err := os.Lstat(filepath.Join(dir, folder))
		if err != nil || !fi.IsDir() || fi.Mode().Perm()&0022 != 0 {
			return "", errors.New("unsafe package directory")
		}
	}
	for _, name := range allowedFiles {
		path := filepath.Join(dir, name)
		fi, err := os.Lstat(path)
		if err != nil || !fi.Mode().IsRegular() || filepath.Dir(name) == "bin" && fi.Mode().Perm()&0111 == 0 {
			return "", fmt.Errorf("missing regular package file %s", name)
		}
		got, err := fileHash(path, 256<<20)
		if err != nil || got != m.Files[name] {
			return "", fmt.Errorf("package file digest mismatch for %s", name)
		}
	}
	return hash, nil
}

// Each signed change moves exactly one role. Disabled roles keep their
// generation and rollback history. Revision is the package source, not the
// later commit containing Fleet intent.
type Release struct {
	Schema        string    `json:"schema"`
	Machine       string    `json:"machine"`
	Boot          string    `json:"boot"`
	Role          string    `json:"role"`
	Generation    uint64    `json:"generation"`
	Engine        string    `json:"engine"`
	Revision      string    `json:"revision"`
	Manifest      string    `json:"manifest"`
	Configuration string    `json:"configuration"`
	Predecessor   string    `json:"predecessor"`
	Withdrawal    string    `json:"withdrawal"`
	Issued        time.Time `json:"issued"`
	Expires       time.Time `json:"expires"`
	Signature     string    `json:"signature"`
}

func (r Release) message() []byte {
	r.Signature = ""
	data, _ := json.Marshal(r)
	return append([]byte(ReleaseSchema+"\n"), data...)
}

func (r Release) equal(other Release) bool {
	return r.Signature == other.Signature && digest(r.message()) == digest(other.message())
}

func (r Release) Verify(pub ed25519.PublicKey, machine, boot string, now time.Time) error {
	if r.Withdrawal == "" {
		return errors.New("activation requires withdrawal evidence")
	}
	return r.verifyStage(pub, machine, boot, now)
}

// A release can be prepositioned while the old runtime is still serving.
// No withdrawal exists yet. Activation and relaunch require a new signature
// over the actual report, even when the package and target are unchanged.
func (r Release) verifyStage(pub ed25519.PublicKey, machine, boot string, now time.Time) error {
	if err := r.verifyIdentity(pub, machine); err != nil {
		return err
	}
	if r.Boot != boot || r.Issued.After(now) || !r.Expires.After(now) {
		return errors.New("outside host release boot or window")
	}
	return nil
}

func (r Release) verifyIdentity(pub ed25519.PublicKey, machine string) error {
	sig, err := hex.DecodeString(r.Signature)
	if err != nil || len(pub) != ed25519.PublicKeySize || !ed25519.Verify(pub, r.message(), sig) {
		return errors.New("invalid host release signature")
	}
	if r.Schema != ReleaseSchema || r.Machine != machine || r.Boot == "" || machine == "" || r.Generation == 0 ||
		!revisionPattern.MatchString(r.Revision) || !digestPattern.MatchString(r.Manifest) || !digestPattern.MatchString(r.Configuration) ||
		!digestPattern.MatchString(r.Predecessor) || (r.Withdrawal != "" && !digestPattern.MatchString(r.Withdrawal)) {
		return errors.New("incomplete or mismatched host identity or release evidence")
	}
	if r.Issued.IsZero() || !r.Expires.After(r.Issued) || r.Expires.Sub(r.Issued) > 30*time.Minute {
		return errors.New("outside host release window")
	}
	switch r.Role {
	case "edge":
		if !slices.Contains([]string{"worker", "haproxy", "off"}, r.Engine) {
			return errors.New("invalid Edge selection")
		}
	case "dns":
		if r.Engine != "dns" && r.Engine != "off" {
			return errors.New("invalid DNS selection")
		}
	default:
		return errors.New("unknown host role")
	}
	return nil
}
