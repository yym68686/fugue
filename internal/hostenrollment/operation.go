package hostenrollment

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/netip"
	"time"

	"fugue/internal/edgehost"
)

const Operation = "operate-edge-host"

// A platform identity is obtained only from the active local Worker
// projection or the already selected host generation.
type PlatformIdentity struct {
	Certificate string `json:"certificate"`
	Source      string `json:"source"`
}

// Launch inputs select immutable local projections. The caller has no way
// to send an environment file, a path, a command line, or private keys.
type LaunchInputs struct {
	Arch       string            `json:"arch"`
	Archive    string            `json:"archive"`
	CoreIP     string            `json:"core_ip"`
	Engine     string            `json:"engine"`
	Gateway    string            `json:"gateway"`
	Generation uint64            `json:"generation"`
	Group      string            `json:"group"`
	Listen     string            `json:"listen"`
	Manifest   string            `json:"manifest"`
	Platform   *PlatformIdentity `json:"platform,omitempty"`
	Repository string            `json:"repository"`
	Revision   string            `json:"revision"`
}

func usableAddress(text string) bool {
	a, err := netip.ParseAddr(text)
	return err == nil && a.IsGlobalUnicast() && a.Zone() == "" && !a.Is4In6() && a.String() == text
}

func (in LaunchInputs) valid() bool {
	if p := in.Platform; p != nil {
		if !digest.MatchString(p.Certificate) || p.Source != "selected" && !boot.MatchString(p.Source) {
			return false
		}
	}
	return usableAddress(in.CoreIP) && usableAddress(in.Listen) && in.CoreIP != in.Listen &&
		(in.Arch == "amd64" || in.Arch == "arm64") && digest.MatchString(in.Archive) &&
		digest.MatchString(in.Manifest) && repository.MatchString(in.Repository) && commit.MatchString(in.Revision) &&
		(in.Engine == "haproxy" || in.Engine == "worker") && digest.MatchString(in.Gateway) && id.MatchString(in.Group) && in.Generation > 0
}

type OperationStatement struct {
	Action  string        `json:"action"`
	Boot    string        `json:"boot"`
	Command string        `json:"command,omitempty"`
	Expires int64         `json:"expires"`
	Head    string        `json:"head"`
	Inputs  *LaunchInputs `json:"inputs,omitempty"`
	Issued  int64         `json:"issued"`
	Machine string        `json:"machine"`
	Manager string        `json:"manager"`
	Node    string        `json:"node"`
	Role    string        `json:"role"`
	Schema  string        `json:"schema"`
	Updater string        `json:"updater"`
}

func validateOperation(data []byte, updater, machine, node string, now time.Time) error {
	var op OperationStatement
	if json.Unmarshal(data, &op) != nil {
		return errors.New("invalid host operation")
	}
	canonical, _ := json.Marshal(op)
	if !bytes.Equal(data, canonical) || op.Schema != "fugue.edge-host-operation/v1" ||
		!commit.MatchString(op.Head) || !digest.MatchString(op.Manager) ||
		(op.Role != "edge" && op.Role != "dns") {
		return errors.New("noncanonical or incomplete host operation")
	}
	if err := validateOwner(op.Updater, op.Machine, op.Node, op.Boot, op.Issued, op.Expires, updater, machine, node, now); err != nil {
		return err
	}
	project := op.Role == "edge" && (op.Action == "inspect-inputs" || op.Action == "inspect-exit" || op.Action == "stage")
	if project != (op.Inputs != nil) || (project && !op.Inputs.valid()) {
		return errors.New("missing or unexpected host launch inputs")
	}
	switch op.Action {
	case "observe", "maintain", "inspect-inputs", "inspect-exit":
		if op.Command != "" || (op.Action != "observe" && op.Action != "maintain" && !project) {
			return errors.New("unexpected command on observation")
		}
		return nil
	case "stage", "plan", "apply", "resolve":
	default:
		return errors.New("unsupported host operation")
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(op.Command)
	if err != nil || base64.StdEncoding.EncodeToString(raw) != op.Command {
		return errors.New("invalid embedded host operation")
	}
	c, err := edgehost.DecodeCommand(bytes.NewReader(raw))
	if err != nil || c.Machine != op.Machine || c.Role != op.Role || c.Action != op.Action {
		return errors.New("manager command does not match signed target")
	}
	if c.Release != nil && c.Release.Boot != op.Boot {
		return errors.New("release targets another boot")
	}
	if project {
		r, in := c.Release, op.Inputs
		if r.Withdrawal != "" || r.Engine != in.Engine || r.Generation != in.Generation || r.Manifest != in.Manifest || r.Revision != in.Revision {
			return errors.New("staging command does not match projected inputs")
		}
	}
	return nil
}
