package observationstorage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"

	"fugue/internal/passiveasn/evidence"
	"fugue/internal/platformconfig"
)

const (
	PassiveASNAPIWriter         = "api"
	PassiveASNObservationWriter = "observation-worker"
)

var errPassiveASNInput = errors.New("invalid Passive ASN projection")

// PassiveASNInputs is the verified, redacted database projection. Missing or
// stale state is not an empty fleet or a signed empty mapping.
type PassiveASNInputs struct {
	Owner    string
	Nodes    []evidence.RouteNode
	Mappings []platformconfig.DNSClientPolicy
}

// ReadPassiveASNInputs is safe while the API owns writes. Read the owner and
// both projections in a read-only snapshot and never hand their caller a
// database transaction or an update capability.
func (s *Worker) ReadPassiveASNInputs(ctx context.Context) (PassiveASNInputs, bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return PassiveASNInputs{}, false, err
	}
	defer tx.Rollback()
	var owner string
	var rawNodes, rawMappings []byte
	err = tx.QueryRowContext(ctx, `
		SELECT fugue_passive_asn.owner_v1(),
		       (SELECT nodes FROM fugue_passive_asn.route_inventory_v1()),
		       (SELECT policies FROM fugue_passive_asn.client_mapping_v1())
	`).Scan(&owner, &rawNodes, &rawMappings)
	if err != nil {
		return PassiveASNInputs{}, false, err
	}
	inputs, ready, err := decodePassiveASNInputs(owner, rawNodes, rawMappings)
	if err != nil {
		return PassiveASNInputs{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return PassiveASNInputs{}, false, err
	}
	return inputs, ready, nil
}

// ReadPassiveASNDNSCandidates returns only currently admitted candidates for
// a mapped DNS node. It does not expose the consumer tables or credentials.
func (s *Worker) ReadPassiveASNDNSCandidates(ctx context.Context, node string) ([]evidence.DNSCandidate, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, "SELECT candidates FROM fugue_passive_asn.dns_candidates_v1($1)", node).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var rows []evidence.DNSCandidate
	if len(raw) > 1<<20 || !decodePassiveArray(raw, &rows) || len(rows) > 64 {
		return nil, errPassiveASNInput
	}
	return rows, nil
}

func decodePassiveASNInputs(owner string, rawNodes, rawMappings []byte) (PassiveASNInputs, bool, error) {
	if owner != PassiveASNAPIWriter && owner != PassiveASNObservationWriter {
		return PassiveASNInputs{}, false, errPassiveASNInput
	}
	if rawNodes == nil || rawMappings == nil {
		return PassiveASNInputs{Owner: owner}, false, nil
	}
	inputs := PassiveASNInputs{Owner: owner}
	if len(rawNodes) > 65536 || len(rawMappings) > 1048576 ||
		!decodePassiveArray(rawNodes, &inputs.Nodes) || len(inputs.Nodes) > 32 ||
		!decodePassiveArray(rawMappings, &inputs.Mappings) || len(inputs.Mappings) > 8 ||
		platformconfig.ValidateDNSClientPolicies(inputs.Mappings) != nil {
		return PassiveASNInputs{}, false, errPassiveASNInput
	}
	seen := make(map[string]struct{}, len(inputs.Nodes))
	for _, node := range inputs.Nodes {
		if _, duplicate := seen[node.ID]; node.ID == "" || duplicate {
			return PassiveASNInputs{}, false, errPassiveASNInput
		}
		seen[node.ID] = struct{}{}
	}
	return inputs, true, nil
}

func decodePassiveArray[T any](raw []byte, out *[]T) bool {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	return decoder.Decode(out) == nil && *out != nil && decoder.Decode(&struct{}{}) == io.EOF
}
