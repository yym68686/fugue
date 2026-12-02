package workerpg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"fugue/internal/dnsobservation/decisions"
	"fugue/internal/passiveasn/observation"
	"fugue/internal/platformcontrol"
	"k8s.io/apimachinery/pkg/util/validation"
)

func (p Ports) ReadDNS(ctx context.Context, node string, reader *decisions.PublicReader) (observation.DNSRead, error) {
	if reader == nil {
		return observation.DNSRead{}, errors.New("DNS observation transport unavailable")
	}
	claims, err := p.SelectDNSBackend(ctx, node, reader.Inspect)
	if err != nil {
		return observation.DNSRead{}, err
	}
	return reader.ReadSelected(ctx, claims)
}

// SelectDNSBackend uses only current, scoped observation facts and the live
// transport inspector; it never receives the API's database or signing keys.
func (p Ports) SelectDNSBackend(ctx context.Context, node string, inspect func(context.Context, platformcontrol.PlatformComponentIdentityClaims) int) (platformcontrol.PlatformComponentIdentityClaims, error) {
	var empty platformcontrol.PlatformComponentIdentityClaims
	if len(validation.IsDNS1123Subdomain(node)) != 0 || inspect == nil {
		return empty, errors.New("invalid DNS observation query")
	}
	var raw []byte
	if err := p.conn.QueryRowContext(ctx, `SELECT candidates FROM fugue_passive_asn.dns_candidates_v1($1)`, node).Scan(&raw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return empty, errors.New("DNS node is not in the current observation mapping")
		}
		return empty, err
	}
	var candidates []decisions.Candidate
	if len(raw) > 1<<20 || json.Unmarshal(raw, &candidates) != nil || candidates == nil || len(candidates) > 64 {
		return empty, errors.New("invalid or over-budget DNS observation inventory")
	}
	return decisions.SelectCandidates(ctx, node, candidates, inspect)
}
