// Package hostenrollment validates the first trust installation. No task
// can select a shell command, key, filesystem destination or service unit.
package hostenrollment

import (
	"bytes"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"time"
)

const Task = "reconcile-edge-host"
const IssuerEnv = "FUGUE_EDGE_HOST_ISSUER_SPKI"

var (
	id         = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$")
	repository = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9-]{0,38}/[a-zA-Z0-9][a-zA-Z0-9_.-]{0,99}$")
	digest     = regexp.MustCompile("^[a-f0-9]{64}$")
	commit     = regexp.MustCompile("^[a-f0-9]{40}$")
	boot       = regexp.MustCompile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
)

// Empty/malformed configuration disables host enrollment on this API.
// The public key travels in the authenticated installer, never the payload.
func Issuer() string {
	value := os.Getenv(IssuerEnv)
	if _, err := key(value); err != nil {
		return ""
	}
	return value
}

func key(value string) (ed25519.PublicKey, error) {
	der, err := base64.StdEncoding.Strict().DecodeString(value)
	if err != nil || base64.StdEncoding.EncodeToString(der) != value {
		return nil, errors.New("invalid host issuer encoding")
	}
	pub, err := x509.ParsePKIXPublicKey(der)
	k, ok := pub.(ed25519.PublicKey)
	if err != nil || !ok {
		return nil, errors.New("missing Ed25519 host issuer")
	}
	return k, nil
}

// The issuer and the installer use sorted, compact JSON with integer times.
type Statement struct {
	Action      string `json:"action"`
	Arch        string `json:"arch"`
	Archive     string `json:"archive"`
	Boot        string `json:"boot"`
	Expires     int64  `json:"expires"`
	Head        string `json:"head"`
	Issued      int64  `json:"issued"`
	Machine     string `json:"machine"`
	Manager     string `json:"manager"`
	Manifest    string `json:"manifest"`
	Node        string `json:"node"`
	Predecessor string `json:"predecessor"`
	Repository  string `json:"repository"`
	Revision    string `json:"revision"`
	Schema      string `json:"schema"`
	Updater     string `json:"updater"`
}

func Validate(payload map[string]string, updater, machine, node string, now time.Time) error {
	if len(payload) != 2 || len(payload["statement"]) > 4096 || len(payload["signature"]) != 2*ed25519.SignatureSize {
		return errors.New("expected exactly a host statement and signature")
	}
	pub, err := key(os.Getenv(IssuerEnv))
	if err != nil {
		return err
	}
	data, err := base64.StdEncoding.Strict().DecodeString(payload["statement"])
	if err != nil || base64.StdEncoding.EncodeToString(data) != payload["statement"] {
		return errors.New("invalid host statement encoding")
	}
	sig, err := hex.DecodeString(payload["signature"])
	if err != nil || hex.EncodeToString(sig) != payload["signature"] || !ed25519.Verify(pub, data, sig) {
		return errors.New("invalid host statement signature")
	}
	var p Statement
	if json.Unmarshal(data, &p) != nil {
		return errors.New("invalid host statement")
	}
	canonical, err := json.Marshal(p)
	if err != nil || !bytes.Equal(canonical, data) || p.Schema != "fugue.edge-host-command/v1" || (p.Action != "inspect" && p.Action != "enroll") || p.Predecessor != "absent" {
		return errors.New("unknown host operation or predecessor")
	}
	if p.Updater != updater || p.Machine != machine || p.Node != node || !id.MatchString(updater) || !id.MatchString(machine) || !id.MatchString(node) || !boot.MatchString(p.Boot) {
		return errors.New("host command targets another registration")
	}
	if !repository.MatchString(p.Repository) || !commit.MatchString(p.Head) || !commit.MatchString(p.Revision) || (p.Arch != "amd64" && p.Arch != "arm64") || !digest.MatchString(p.Archive) || !digest.MatchString(p.Manifest) || !digest.MatchString(p.Manager) {
		return errors.New("invalid host release source or digests")
	}
	if p.Issued < now.Unix()-900 || p.Issued > now.Unix() || p.Expires <= now.Unix() || p.Expires > p.Issued+900 {
		return errors.New("host enrollment expired or outside the signing window")
	}
	return nil
}
