package hostenrollment

import (
	"errors"
	"time"

	"fugue/internal/model"
)

// The signer names the listener and both publication fences, never policy
// content. The API derives the candidate from the predecessor it verifies.
type DNSMaintenance struct {
	Schema       string                                `json:"schema"`
	Action       string                                `json:"action"`
	Head         string                                `json:"head"`
	Machine      string                                `json:"machine"`
	Updater      string                                `json:"updater"`
	Node         string                                `json:"node"`
	Receiver     string                                `json:"receiver"`
	Boot         string                                `json:"boot"`
	Address      string                                `json:"address"`
	Group        string                                `json:"group"`
	Invocation   string                                `json:"invocation"`
	Issued       int64                                 `json:"issued"`
	Expires      int64                                 `json:"expires"`
	Precondition model.PlatformProducerReconfiguration `json:"precondition"`
}

func (d DNSMaintenance) Matches(s Selection) bool {
	return d.Boot == s.Boot && d.Address == s.Address && d.Group == s.Group && d.Invocation == s.Receiver.Invocation
}

func VerifyDNSMaintenance(payload map[string]string, g FleetGrant, now time.Time) (DNSMaintenance, error) {
	var d DNSMaintenance
	pub, err := key(Issuer())
	if err != nil {
		return d, err
	}
	data, err := signedStatement(pub, payload, 4096)
	if err != nil {
		return d, err
	}
	if !decodeStatement(data, &d) || d.Schema != "fugue.edge-dns-maintenance/v1" ||
		(d.Action != "exclude" && d.Action != "restore") || d.Precondition.Operation != "edge_offline" ||
		!commit.MatchString(d.Head) || !invocation.MatchString(d.Invocation) ||
		!g.Active() || d.Receiver != g.Receiver || d.Group == "" || d.Address == "" {
		return DNSMaintenance{}, errors.New("invalid Fleet DNS maintenance command")
	}
	return d, validateOwner(d.Updater, d.Machine, d.Node, d.Boot, d.Issued, d.Expires, g.Updater, g.Machine, g.Sender, now)
}
