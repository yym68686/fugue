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

	"fugue/internal/staticedgecontract"
)

const Task = "reconcile-edge-host"
const Prepare = "prepare-edge-host"

func IsTask(kind string) bool {
	return kind == Task || kind == Prepare || kind == Gateway || kind == Operation
}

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

// The issuer and updater use recursively sorted compact JSON. Re-encode
// the typed statement so unknown, repeated and explicitly omitted fields
// cannot survive validation. The signature always covers the original bytes.
func canonicalStatement(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return staticedgecontract.CanonicalJSON(raw)
}

func decodeStatement(data []byte, target any) bool {
	if json.Unmarshal(data, target) != nil {
		return false
	}
	want, err := canonicalStatement(target)
	return err == nil && bytes.Equal(data, want)
}

type Statement struct {
	Action      string `json:"action"`
	Arch        string `json:"arch"`
	Archive     string `json:"archive"`
	Boot        string `json:"boot"`
	Budget      int64  `json:"budget,omitempty"`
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
	Role        string `json:"role,omitempty"`
	Schema      string `json:"schema"`
	Updater     string `json:"updater"`
}

func Validate(kind string, payload map[string]string, updater, machine, node string, now time.Time) error {
	pub, err := key(os.Getenv(IssuerEnv))
	if err != nil {
		return err
	}
	return validateWithIssuer(pub, kind, payload, updater, machine, node, now)
}

func validateWithIssuer(pub ed25519.PublicKey, kind string, payload map[string]string, updater, machine, node string, now time.Time) error {
	limit := 4096
	if kind == Operation {
		limit = 16384
	}
	data, err := signedStatement(pub, payload, limit)
	if err != nil {
		return err
	}
	if kind == Operation {
		return validateOperation(data, updater, machine, node, now)
	}
	if kind == Gateway {
		return validateGateway(data, updater, machine, node, now)
	}
	var p Statement
	if !decodeStatement(data, &p) || p.Schema != "fugue.edge-host-command/v1" {
		return errors.New("unknown host operation or predecessor")
	}
	switch kind {
	case Task:
		validManager := p.Predecessor == "absent" || (digest.MatchString(p.Predecessor) && p.Predecessor != p.Manager)
		if (p.Action != "inspect" && p.Action != "enroll") || !validManager || p.Budget != 0 || p.Role != "" {
			return errors.New("incorrect host enrollment or predecessor")
		}
	case Prepare:
		if (p.Action != "check-role" && p.Action != "prepare-role") || !digest.MatchString(p.Predecessor) || p.Budget <= 0 || (p.Role != "edge" && p.Role != "dns") {
			return errors.New("incorrect host preparation, budget or predecessor")
		}
	default:
		return errors.New("unsupported host task")
	}
	if !repository.MatchString(p.Repository) || !commit.MatchString(p.Head) || !commit.MatchString(p.Revision) || (p.Arch != "amd64" && p.Arch != "arm64") || !digest.MatchString(p.Archive) || !digest.MatchString(p.Manifest) || !digest.MatchString(p.Manager) {
		return errors.New("invalid host release source or digests")
	}
	return validateOwner(p.Updater, p.Machine, p.Node, p.Boot, p.Issued, p.Expires, updater, machine, node, now)
}

func validateOwner(target, host, name, session string, issued, expires int64, updater, machine, node string, now time.Time) error {
	if target != updater || host != machine || name != node || !id.MatchString(updater) || !id.MatchString(machine) || !id.MatchString(node) || !boot.MatchString(session) {
		return errors.New("host command targets another registration")
	}
	if issued < now.Unix()-900 || issued > now.Unix() || expires <= now.Unix() || expires > issued+900 {
		return errors.New("host enrollment expired or outside the signing window")
	}
	return nil
}

func signedStatement(pub ed25519.PublicKey, payload map[string]string, limit int) ([]byte, error) {
	if len(payload) != 2 || len(payload["statement"]) > limit || len(payload["signature"]) != 2*ed25519.SignatureSize {
		return nil, errors.New("expected exactly a host statement and signature")
	}
	data, err := base64.StdEncoding.Strict().DecodeString(payload["statement"])
	if err != nil || base64.StdEncoding.EncodeToString(data) != payload["statement"] {
		return nil, errors.New("invalid host statement encoding")
	}
	sig, err := hex.DecodeString(payload["signature"])
	if err != nil || hex.EncodeToString(sig) != payload["signature"] || !ed25519.Verify(pub, data, sig) {
		return nil, errors.New("invalid host statement signature")
	}
	return data, nil
}
