// Package workerpg connects the Passive ASN observer to its restricted SQL
// entry points. It neither installs those functions nor changes ownership.
package workerpg

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"time"

	"fugue/internal/dnsobservation/decisions"
	"fugue/internal/model"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/passiveasn/observation"
	"fugue/internal/platformconfig"
)

type queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type Observer struct {
	db *sql.DB
}

// New takes a pool for the restricted observation login, not the API pool.
func New(db *sql.DB) Observer { return Observer{db: db} }

// ListNodes reads only the bounded, current-generation projection. A missing
// snapshot is unavailable, not the same thing as a verified empty inventory.
func (o Observer) ListNodes(ctx context.Context) ([]model.EdgeNode, error) {
	return listNodes(ctx, o.db)
}

func listNodes(ctx context.Context, db queryer) ([]model.EdgeNode, error) {
	var raw []byte
	if err := db.QueryRowContext(ctx, `SELECT nodes FROM fugue_passive_asn.route_inventory_v1()`).Scan(&raw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errors.New("current passive ASN edge inventory unavailable")
		}
		return nil, err
	}
	var projected []evidence.RouteNode
	if err := json.Unmarshal(raw, &projected); err != nil || projected == nil || len(projected) > 32 {
		return nil, errors.New("invalid passive ASN edge inventory projection")
	}
	nodes := make([]model.EdgeNode, 0, len(projected))
	for _, node := range projected {
		nodes = append(nodes, node.ObservationNode())
	}
	return nodes, nil
}

// SignedMappings reads the admitted client mapping projection. A verified
// projection with no mappings is valid; a missing or stale projection is not.
func (o Observer) SignedMappings(ctx context.Context) ([]platformconfig.DNSClientPolicy, error) {
	return signedMappings(ctx, o.db)
}

func signedMappings(ctx context.Context, db queryer) ([]platformconfig.DNSClientPolicy, error) {
	var raw []byte
	if err := db.QueryRowContext(ctx, `SELECT policies FROM fugue_passive_asn.client_mapping_v1()`).Scan(&raw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errors.New("current passive ASN client mappings unavailable")
		}
		return nil, err
	}
	var policies []platformconfig.DNSClientPolicy
	if err := json.Unmarshal(raw, &policies); err != nil || policies == nil || len(policies) > 8 || platformconfig.ValidateDNSClientPolicies(policies) != nil {
		return nil, errors.New("invalid passive ASN client mappings projection")
	}
	return policies, nil
}

const schedulerKey = "edge-passive-asn-comparison/v1"

// CheckStandbyInputs observes the same input paths without the scheduler lock
// or any write adapter. It does not publish a checkpoint or claim ownership.
func (o Observer) CheckStandbyInputs(ctx context.Context, inputs observation.Pass, dns *decisions.PublicReader, now time.Time) (observation.StandbyInputs, error) {
	conn, err := o.db.Conn(ctx)
	if err != nil {
		return observation.StandbyInputs{}, err
	}
	defer conn.Close()
	inputs.SignedMappings = func(ctx context.Context) ([]platformconfig.DNSClientPolicy, error) { return signedMappings(ctx, conn) }
	inputs.ListNodes = func(ctx context.Context) ([]model.EdgeNode, error) { return listNodes(ctx, conn) }
	inputs.ReadDNS = func(ctx context.Context, node string) (observation.DNSRead, error) {
		return (Ports{conn: conn}).ReadDNS(ctx, node, dns)
	}
	return inputs.CheckStandbyInputs(ctx, now)
}

// Execute obtains verified inputs and keeps sample and checkpoint I/O on the
// admitted session. Callers cannot substitute an unverified projection.
func (o Observer) Execute(inputs observation.Pass, dns *decisions.PublicReader) observation.ExecuteWindow {
	return func(ctx context.Context, at time.Time) (observation.Window, bool, error) {
		var window observation.Window
		admitted, err := o.WithPass(ctx, func(p Ports) error {
			pass := inputs
			pass.SignedMappings = func(ctx context.Context) ([]platformconfig.DNSClientPolicy, error) {
				return signedMappings(ctx, p.conn)
			}
			pass.ListNodes = func(ctx context.Context) ([]model.EdgeNode, error) { return listNodes(ctx, p.conn) }
			pass.ReadSamples = p.ReadSamples
			pass.WriteSamples = p.WriteSamples
			pass.UpdateCheckpoint = p.UpdateCheckpoint
			pass.ReadDNS = func(ctx context.Context, node string) (observation.DNSRead, error) {
				return p.ReadDNS(ctx, node, dns)
			}
			var err error
			window, err = pass.Run(ctx, at)
			return err
		})
		return window, admitted, err
	}
}

// WithPass pins the scheduler lock and all writes to one connection. A lost
// connection cannot publish via another session after a replacement starts.
// Write entry points still check the transactional owner fence independently.
func (o Observer) WithPass(ctx context.Context, run func(Ports) error) (bool, error) {
	conn, err := o.db.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	var acquired bool
	if err := conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1,0))`, schedulerKey).Scan(&acquired); err != nil {
		discard(conn) // An interrupted acquisition might have locked the session.
		return false, err
	}
	if !acquired {
		return false, nil
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var released bool
		if err := conn.QueryRowContext(unlockCtx, `SELECT pg_advisory_unlock(hashtextextended($1,0))`, schedulerKey).Scan(&released); err != nil || !released {
			discard(conn)
		}
	}()
	var owner string
	if err := conn.QueryRowContext(ctx, `SELECT fugue_passive_asn.owner_v1()`).Scan(&owner); err != nil {
		return false, err
	}
	switch owner {
	case "api":
		return false, nil
	case "observation-worker":
		return true, run(Ports{conn})
	default:
		return false, errors.New("invalid passive ASN writer")
	}
}

func discard(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}

// Ports is valid inside its WithPass callback only, for serial SQL calls.
type Ports struct{ conn *sql.Conn }

func (p Ports) ReadSamples(ctx context.Context, edgeIDs []string, since, before time.Time, limit int) ([]model.EdgeNetworkSample, error) {
	samples := []model.EdgeNetworkSample{}
	if len(edgeIDs) == 0 {
		return samples, nil
	}
	rows, err := p.conn.QueryContext(ctx, `SELECT sample FROM fugue_passive_asn.samples_v1($1,$2,$3,$4)`, edgeIDs, since, before, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		var sample model.EdgeNetworkSample
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &sample); err != nil {
			return nil, err
		}
		samples = append(samples, sample)
	}
	return samples, rows.Err()
}

func (p Ports) WriteSamples(ctx context.Context, samples []model.EdgeNetworkSample) (bool, error) {
	if len(samples) > 128 {
		return false, errors.New("passive ASN sample batch exceeds bound")
	}
	for _, sample := range samples {
		if sample.Source != model.EdgeNetworkPassiveFrontSource {
			return false, errors.New("passive ASN worker cannot write other samples")
		}
		if err := model.ValidateEdgeNetworkSample(sample); err != nil {
			return false, err
		}
	}
	if samples == nil {
		samples = []model.EdgeNetworkSample{}
	}
	raw, err := json.Marshal(samples)
	if err != nil {
		return false, err
	}
	var ok bool
	err = p.conn.QueryRowContext(ctx, `SELECT fugue_passive_asn.record_samples_v1($1::jsonb)`, string(raw)).Scan(&ok)
	return ok, err
}

func (p Ports) UpdateCheckpoint(ctx context.Context, update func([]byte) ([]byte, error)) (bool, error) {
	tx, err := p.conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var ok bool
	var saved sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT admitted,checkpoint FROM fugue_passive_asn.claim_checkpoint_v1()`).Scan(&ok, &saved); err != nil || !ok {
		return false, err
	}
	next, err := update([]byte(saved.String))
	if err != nil {
		return true, err
	}
	if next != nil {
		if err := tx.QueryRowContext(ctx, `SELECT fugue_passive_asn.save_checkpoint_v1($1)`, string(next)).Scan(&ok); err != nil || !ok {
			return false, err
		}
	}
	return true, tx.Commit()
}
