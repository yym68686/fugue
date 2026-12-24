package hostenrollment

import (
	"errors"
	"regexp"
	"strings"

	"fugue/internal/model"
)

// A Fleet key identifies one publisher target. It confers no command signing
// authority. Admission and claim still authenticate the original statement.
type FleetGrant struct {
	Machine, Updater, Sender, Receiver string
}

const fleetPrefix = "fleet.host:"

var fleetID = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9_.-]{0,159}$")

func (g FleetGrant) Active() bool { return g.Updater != "" }

func (g FleetGrant) Matches(updater, machine, node string) bool {
	return g.Active() && g.Updater == updater && g.Machine == machine && g.Sender == node
}

// FleetAccess also rejects malformed and mixed scopes saved before this
// API version. They must never fall through to regular API key access.
func FleetAccess(p model.Principal) (FleetGrant, error) {
	for scope := range p.Scopes {
		if !strings.HasPrefix(scope, fleetPrefix) {
			continue
		}
		fields := strings.Split(scope, ":")
		if len(p.Scopes) != 1 || p.ActorType != model.ActorTypeAPIKey || p.TenantID != "" || len(fields) != 5 {
			return FleetGrant{}, errors.New("a Fleet host key requires one platform scope and two distinct Edge IDs")
		}
		if fields[3] == fields[4] || fields[3] != strings.ToLower(fields[3]) || fields[4] != strings.ToLower(fields[4]) {
			return FleetGrant{}, errors.New("Fleet requires distinct canonical Edge IDs")
		}
		for _, v := range fields[1:] {
			if !fleetID.MatchString(v) {
				return FleetGrant{}, errors.New("invalid Fleet host identity")
			}
		}
		return FleetGrant{Machine: fields[1], Updater: fields[2], Sender: fields[3], Receiver: fields[4]}, nil
	}
	return FleetGrant{}, nil
}

func MayIssueFleetKey(issuer model.Principal, tenant string, scopes []string) bool {
	p := model.Principal{ActorType: model.ActorTypeAPIKey, TenantID: tenant, Scopes: make(map[string]struct{}, len(scopes))}
	for _, s := range model.NormalizeScopes(scopes) {
		p.Scopes[s] = struct{}{}
	}
	g, err := FleetAccess(p)
	return err == nil && (!g.Active() || issuer.IsPlatformAdmin())
}
