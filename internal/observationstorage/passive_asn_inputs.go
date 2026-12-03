package observationstorage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"time"

	"fugue/internal/model"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/platformconfig"
)

const (
	PassiveASNAPIWriter         = "api"
	PassiveASNObservationWriter = "observation-worker"
)

var errPassiveASNInput = errors.New("invalid Passive ASN projection")

const passiveASNComparisonByteBudget = 16 << 20

// PassiveASNInputs is the verified, redacted database projection. Missing or
// stale state is not an empty fleet or a signed empty mapping.
type PassiveASNInputs struct {
	Owner    string
	Nodes    []evidence.RouteNode
	Mappings []platformconfig.DNSClientPolicy
	Witness  *evidence.ClassificationWitness // available only from the comparison view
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
	inputs, ready, err := readPassiveASNInputs(ctx, tx)
	if err != nil {
		return PassiveASNInputs{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return PassiveASNInputs{}, false, err
	}
	return inputs, ready, nil
}

func readPassiveASNInputs(ctx context.Context, tx *sql.Tx) (PassiveASNInputs, bool, error) {
	var owner string
	var rawNodes, rawMappings []byte
	err := tx.QueryRowContext(ctx, `
		SELECT fugue_passive_asn.owner_v1(),
		       (SELECT nodes FROM fugue_passive_asn.route_inventory_v1()),
		       (SELECT policies FROM fugue_passive_asn.client_mapping_v1())
	`).Scan(&owner, &rawNodes, &rawMappings)
	if err != nil {
		return PassiveASNInputs{}, false, err
	}
	return decodePassiveASNInputs(owner, rawNodes, rawMappings)
}

// ReadPassiveASNComparisonInputs obtains both windows from one MVCC view
// with the verified inventory and the signed mapping projection. A shadow
// can base a comparison on this view, but cannot commit it or mint samples.
// It can only read sample rows for eligible nodes in that same view.
func (s *Worker) ReadPassiveASNComparisonInputs(ctx context.Context, now time.Time) (PassiveASNInputs, evidence.ClosedWindows, bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return PassiveASNInputs{}, evidence.ClosedWindows{}, false, err
	}
	defer tx.Rollback()
	inputs, ready, err := readPassiveASNInputs(ctx, tx)
	if err != nil || !ready || inputs.Owner != PassiveASNAPIWriter {
		return inputs, evidence.ClosedWindows{}, false, err
	}
	var raw []byte
	if err := tx.QueryRowContext(ctx, "SELECT fugue_passive_asn.classification_witness_v1()").Scan(&raw); err != nil {
		return PassiveASNInputs{}, evidence.ClosedWindows{}, false, err
	}
	witness, err := decodeClassificationWitness(raw, now)
	if err != nil {
		return PassiveASNInputs{}, evidence.ClosedWindows{}, false, err
	}
	if witness == nil {
		return inputs, evidence.ClosedWindows{}, true, nil // no row or stale/old API: transport smoke only
	}
	inputs.Witness = witness
	edges := make([]string, 0, len(inputs.Nodes))
	for _, projected := range inputs.Nodes {
		if node := projected.ObservationNode(); evidence.EligibleFront(node, witness.ObservedAt) {
			edges = append(edges, node.ID)
		}
	}
	remainingBytes := passiveASNComparisonByteBudget
	windows, err := evidence.ReadClosedWindows(ctx, witness.ObservedAt, edges, func(ctx context.Context, edges []string, since, before time.Time, limit int) ([]model.EdgeNetworkSample, error) {
		if len(edges) == 0 {
			return nil, nil
		}
		return readPassiveASNSamples(ctx, tx, edges, witness.ObservedAt, since, before, limit, &remainingBytes)
	})
	if err != nil {
		return PassiveASNInputs{}, evidence.ClosedWindows{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return PassiveASNInputs{}, evidence.ClosedWindows{}, false, err
	}
	return inputs, windows, true, nil
}

func decodeClassificationWitness(raw []byte, now time.Time) (*evidence.ClassificationWitness, error) {
	if raw == nil {
		return nil, nil
	}
	if len(raw) > 1024 {
		return nil, errPassiveASNInput
	}
	var witness evidence.ClassificationWitness
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&witness) != nil || decoder.Decode(&struct{}{}) != io.EOF || !witness.Valid() {
		return nil, errPassiveASNInput
	}
	if witness.ObservedAt.After(now) || now.Sub(witness.ObservedAt) > 6*time.Minute {
		return nil, nil
	}
	return &witness, nil
}

func readPassiveASNSamples(ctx context.Context, tx *sql.Tx, edges []string, reference, since, before time.Time, limit int, remainingBytes *int) ([]model.EdgeNetworkSample, error) {
	rows, err := tx.QueryContext(ctx, "SELECT sample FROM fugue_passive_asn.classification_samples_v1($1,$2,$3)", edges, reference.UTC().Format(time.RFC3339Nano), before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.EdgeNetworkSample
	for rows.Next() {
		var raw []byte
		var sample model.EdgeNetworkSample
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		// Reserve space for decoded Go objects too. One cumulative budget
		// covers both windows so a full prior window cannot double it.
		*remainingBytes -= len(raw) + 512
		if *remainingBytes < 0 || len(raw) > 64<<10 || json.Unmarshal(raw, &sample) != nil || sample.ID == "" ||
			!slices.Contains(edges, sample.EdgeID) ||
			sample.ObservedAt.Before(since) || !sample.ObservedAt.Before(before) ||
			(sample.Source != model.EdgeNetworkPassiveFrontSource && sample.Source != "public_front_tcp_info_v1") ||
			len(out) >= len(edges)*limit {
			return nil, errPassiveASNInput
		}
		out = append(out, sample)
	}
	return out, rows.Err()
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
