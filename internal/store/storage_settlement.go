package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"fugue/internal/localpvsafety"
	sc "fugue/internal/storagecapacity"
)

type AdoptionSettlement struct {
	Stage          string `json:"stage"`
	Digest         string `json:"plan_digest"`
	PVC            string `json:"source_pvc_uid"`
	PV             string `json:"source_pv_uid"`
	Evidence       string `json:"evidence_reference"`
	Expected       int64  `json:"expected_reclaimed_bytes"`
	OtherAllocated int64  `json:"other_allocations_bytes"`
	OtherReleased  int64  `json:"other_releases_bytes"`
	Confirm        bool   `json:"confirm_release"`
}
type AdoptionReceipt struct {
	Operation string     `json:"operation_id"`
	State     string     `json:"state"`
	Baseline  time.Time  `json:"baseline_at"`
	Before    int64      `json:"baseline_free_bytes"`
	At        *time.Time `json:"observed_at,omitempty"`
	Free      *int64     `json:"observed_free_bytes,omitempty"`
	Count     int        `json:"independent_observations"`
	Returned  int64      `json:"reclaimed_bytes,omitempty"`
}
type adoptionMeasurement struct {
	Receipt                AdoptionReceipt
	VG, Updater, Inventory string
	Size                   int64
	Requests               []AdoptionSettlement
	First                  *AdoptionReceipt
}

func (r AdoptionSettlement) Validate() error {
	if r.Stage != "baseline" && r.Stage != "observe" || r.Stage == "baseline" && (r.Confirm || r.OtherAllocated != 0 || r.OtherReleased != 0) ||
		len(r.Digest) != 64 || r.PVC == "" || r.PV == "" || strings.TrimSpace(r.Evidence) == "" || len(r.Evidence) > 256 ||
		r.Expected <= 0 || r.Expected > sc.MaxCapacity || r.OtherAllocated < 0 || r.OtherAllocated > sc.MaxCapacity || r.OtherReleased < 0 || r.OtherReleased > sc.MaxCapacity {
		return ErrInvalidInput
	}
	return nil
}

func settlementSource(ctx context.Context, q sqlQueryer, op string, r AdoptionSettlement) (string, sc.LegacySource, error) {
	var tenant string
	var raw []byte
	err := q.QueryRowContext(ctx, `SELECT tenant_id,review FROM fugue_storage_adoptions WHERE operation_id=$1 AND source_pvc_uid=$2 AND source_pv_uid=$3
 AND retained_at IS NOT NULL AND failed_at IS NULL AND review->'approval'->>'plan_digest'=$4`, op, r.PVC, r.PV, r.Digest).Scan(&tenant, &raw)
	if err != nil {
		return "", sc.LegacySource{}, mapDBErr(err)
	}
	var review sc.Adoption
	if err = json.Unmarshal(raw, &review); err != nil {
		return "", review.Source, err
	}
	if !review.Source.Valid() || review.Source.PVC != r.PVC || review.Source.PV != r.PV {
		return "", review.Source, sc.RevisionChanged()
	}
	return tenant, review.Source, nil
}
func (s *Store) RetainedAdoptionSource(ctx context.Context, operation string, r AdoptionSettlement) (sc.LegacySource, error) {
	_, source, err := settlementSource(ctx, s.db, operation, r)
	return source, err
}

// The driver-specific destruction is deliberately outside this transaction.
// The only release here is the source budget hold. Previous samples never
// imply free space on a host filesystem or on another physical domain.
func (s *Store) SettleStorageAdoption(ctx context.Context, operation string, r AdoptionSettlement, observed sc.LegacySource) (AdoptionReceipt, error) {
	var m adoptionMeasurement
	if err := r.Validate(); err != nil {
		return m.Receipt, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return m.Receipt, err
	}
	defer tx.Rollback()
	tenant, source, err := settlementSource(ctx, tx, operation, r)
	if err != nil {
		return m.Receipt, err
	}
	if sc.Digest(observed) != sc.Digest(source) {
		return m.Receipt, sc.RevisionChanged()
	}
	if _, err = s.pgGetTenantBillingRecordTx(ctx, tx, tenant, true); err != nil {
		return m.Receipt, err
	}
	var saved []byte
	var app, volume, fingerprint string
	var retained time.Time
	err = tx.QueryRowContext(ctx, `SELECT a.settlement,a.app_id,a.volume_id,a.device_digest,a.retained_at FROM fugue_storage_adoptions a
 JOIN fugue_storage_bindings b ON (a.volume_id,a.generation)=(b.volume_id,b.generation)
 WHERE a.operation_id=$1 AND b.state='active' AND b.pv_uid IS NOT NULL AND b.pvc_uid IS NOT NULL
 AND a.failed_at IS NULL AND a.retained_at IS NOT NULL FOR UPDATE OF a`, operation).Scan(&saved, &app, &volume, &fingerprint, &retained)
	if err != nil {
		return m.Receipt, mapDBErr(err)
	}
	if len(saved) > 0 {
		if err = json.Unmarshal(saved, &m); err != nil {
			return m.Receipt, err
		}
		if m.Receipt.State == "released" {
			if len(m.Requests) == 3 && r == m.Requests[2] {
				return m.Receipt, nil
			}
			return m.Receipt, sc.RevisionChanged()
		}
	}
	current, err := readNodeAppPool(ctx, tx, tenant, app, true)
	if err != nil {
		return m.Receipt, err
	}
	if current.Node == nil || len(current.Bindings) != 1 {
		return m.Receipt, sc.RevisionChanged()
	}
	p, target := current.Node.Pool, current.Bindings[0]
	if !p.Attached || p.Device.NodeUID != source.UID || p.Fingerprint != fingerprint || p.Pressure != "normal" {
		return m.Receipt, sc.RevisionChanged()
	}
	if target.ID != volume || target.Generation != 1 || target.State != "active" || target.Placement.Source != "adoption" {
		return m.Receipt, sc.RevisionChanged()
	}
	sample, err := s.localPVInventory().LockNode(ctx, tx, source.Node)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return m.Receipt, err
	}
	// Retention and release are stamped by PostgreSQL. Evaluate both
	// inventories on that same clock after acquiring the last row lock.
	// Transaction start time can predate the report we just locked.
	var now time.Time
	if err = tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return m.Receipt, err
	}
	if _, err = current.VerifyBinding(target, now); err != nil {
		return m.Receipt, err
	}
	vg, updater, inventory := sample.VGName, sample.ReportedByNodeUpdaterID, sample.ID
	at, size, free := sample.ObservedAt, sample.PVSizeBytes, sample.PVFreeBytes
	present := slices.Contains(sample.LVNames, source.Handle) || slices.Contains(sample.LVNames, source.PVName)
	valid := vg != "" && inventory != "" && updater == p.Updater && updater != "" && sample.LVCount == len(sample.LVNames)
	fresh := at.After(retained) && !at.After(now) && localpvsafety.IsFresh(at, now, localpvsafety.DefaultInventoryTTL)
	if !valid || !fresh || size <= 0 || size > sc.MaxCapacity || free < 0 || free > size || present != (r.Stage == "baseline") {
		return m.Receipt, sc.Reject("storage_reclaim_unverified", "source LV identity or complete current inventory unavailable", "verify the original driver, LV and updater after business acceptance")
	}
	if r.Stage == "baseline" {
		if len(m.Requests) != 0 {
			if len(m.Requests) == 1 && r == m.Requests[0] {
				return m.Receipt, nil
			}
			return m.Receipt, sc.RevisionChanged()
		}
		m = adoptionMeasurement{VG: vg, Updater: updater, Inventory: inventory, Size: size, Receipt: AdoptionReceipt{Operation: operation, State: "retained", Before: free, Baseline: at}}
	} else {
		if len(m.Requests) < 1 || r.Expected != m.Requests[0].Expected || m.VG != vg || m.Inventory != inventory || m.Updater != updater || m.Size != size || !at.After(m.Receipt.Baseline) {
			return m.Receipt, sc.RevisionChanged()
		}
		if m.Receipt.At != nil && !at.After(*m.Receipt.At) {
			if r == m.Requests[len(m.Requests)-1] {
				return m.Receipt, nil
			}
			return m.Receipt, sc.Stale(at)
		}
		// VG growth, a replaced sampled device or an unattributed delta is a
		// reason to stop. We never estimate returned bytes from the claim size.
		if free-m.Receipt.Before+r.OtherAllocated-r.OtherReleased != r.Expected {
			return m.Receipt, sc.Reject("storage_reclaim_mismatch", "measured VG delta disagrees with the driver receipt", "reconcile unrelated allocations, frees and exact returned extents")
		}
		if r.Confirm != (m.Receipt.Count == 1) {
			return m.Receipt, ErrInvalidInput
		}
		m.Receipt.Count++
		m.Receipt.At = &at
		m.Receipt.Free = &free
		m.Receipt.State = "observing"
		if r.Confirm {
			m.Receipt.State = "released"
			m.Receipt.Returned = r.Expected
		} else {
			first := m.Receipt
			m.First = &first
		}
	}
	m.Requests = append(m.Requests, r)
	raw, err := json.Marshal(m)
	if err != nil {
		return m.Receipt, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_adoptions SET settlement=$2,
 released_at=CASE WHEN $3 THEN clock_timestamp() END,release_evidence=CASE WHEN $3 THEN $2::jsonb END
 WHERE operation_id=$1 AND released_at IS NULL`, operation, raw, r.Confirm)
	if err != nil {
		return m.Receipt, err
	}
	return m.Receipt, tx.Commit()
}
