// Package qualityevidence owns the optional foreground evidence pool.
package qualityevidence

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"sync/atomic"
	"time"

	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/platformconfig"
	"fugue/internal/schemamigrate"
	storecontract "fugue/internal/store/contract"
)

// Optional quality comparison history has no serving/rollback retention roots.
// Budgets count canonical payload bytes, not PostgreSQL relation allocation.
const QualityEvidenceBudgetBytes int64 = 1 << 30
const QualityEvidenceMaxObjectBytes = 64 << 20
const QualityEvidenceMaxObjects = 4096
const QualityEvidenceRetention = 14 * 24 * time.Hour
const qualityEvidenceLockID int64 = 315609238744329

type Pool struct {
	bytes, rows, attemptedAt, failed atomic.Int64
	deleted, skipped, misses         atomic.Uint64
}

func (p *Pool) WriteMetrics(w io.Writer) {
	for _, item := range []struct {
		name, help string
		value      float64
	}{
		{"payload_bytes", "Last observed pool payload bytes; max across replicas, not physical allocation.", float64(p.bytes.Load())},
		{"objects", "Last observed retained quality objects; max across replicas.", float64(p.rows.Load())},
		{"budget_bytes", "Independent quality evidence payload budget.", float64(QualityEvidenceBudgetBytes)},
		{"retention_seconds", "Maximum evidence-object age from the original input capture.", QualityEvidenceRetention.Seconds()},
		{"last_attempt_timestamp_seconds", "Last foreground evidence admission attempt.", float64(p.attemptedAt.Load())},
		{"last_run_failed", "Whether the last foreground evidence admission failed.", float64(p.failed.Load())},
		{"deleted_objects_total", "Objects removed only from the independent optional quality pool.", float64(p.deleted.Load())},
		{"skipped_objects_total", "Empty, expired or oversized optional quality objects not persisted.", float64(p.skipped.Load())},
		{"unavailable_reads_total", "Quality objects unavailable or invalid; never health evidence.", float64(p.misses.Load())},
	} {
		observability.WriteGaugeMetric(w, "fugue_platform_quality_evidence_"+item.name, item.help, nil, item.value)
	}
}

func (p *Pool) observeQualityPool(rows []model.PlatformQualityEvidence, incoming *model.PlatformQualityEvidence, victims []string) {
	drop := map[string]bool{}
	for _, digest := range victims {
		drop[digest] = true
	}
	var bytes, count int64
	for _, row := range rows {
		if !drop[row.ContentHash] {
			bytes += row.SizeBytes
			count++
		}
	}
	if incoming != nil {
		bytes += incoming.SizeBytes
		count++
	}
	p.bytes.Store(bytes)
	p.rows.Store(count)
	p.deleted.Add(uint64(len(victims)))
}

func qualityEvidenceObject(snapshot platformconfig.RuntimeSnapshot, digest string, now time.Time) (model.PlatformQualityEvidence, bool, error) {
	actual, err := platformconfig.RuntimeSnapshotDigest(snapshot)
	if err != nil || actual != digest {
		return model.PlatformQualityEvidence{}, false, storecontract.ErrConflict
	}
	if len(snapshot.DNSSelections) == 0 {
		return model.PlatformQualityEvidence{}, false, nil
	}
	raw, err := platformconfig.EncodeRuntimeSnapshot(snapshot)
	if err != nil {
		return model.PlatformQualityEvidence{}, false, err
	}
	if len(raw) > QualityEvidenceMaxObjectBytes {
		return model.PlatformQualityEvidence{}, false, nil // optional, never block independent live capture
	}
	// Replaying an old body never grants it a new history lifetime.
	at := now
	if snapshot.CapturedAt != nil && snapshot.CapturedAt.After(now) {
		return model.PlatformQualityEvidence{}, false, nil
	}
	if snapshot.CapturedAt != nil && snapshot.CapturedAt.Before(at) {
		at = *snapshot.CapturedAt
	}
	for _, fact := range snapshot.DNSSelections {
		if fact.ObservedAt.After(now) {
			return model.PlatformQualityEvidence{}, false, nil
		}
		if !fact.ObservedAt.IsZero() && fact.ObservedAt.Before(at) {
			at = fact.ObservedAt
		}
	}
	expires := at.Add(QualityEvidenceRetention)
	if !expires.After(now) || at.After(now) {
		return model.PlatformQualityEvidence{}, false, nil
	}
	return model.PlatformQualityEvidence{ContentHash: digest, Evidence: raw, SizeBytes: int64(len(raw)), CreatedAt: now, ExpiresAt: expires}, true, nil
}

func qualityEvidenceVictims(rows []model.PlatformQualityEvidence, incoming *model.PlatformQualityEvidence, now time.Time) []string {
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].CreatedAt.Equal(rows[j].CreatedAt) {
			return rows[i].ContentHash < rows[j].ContentHash
		}
		return rows[i].CreatedAt.Before(rows[j].CreatedAt)
	})
	var bytes int64
	count := 0
	var victims []string
	for _, row := range rows {
		if !row.ExpiresAt.After(now) {
			victims = append(victims, row.ContentHash)
			continue
		}
		bytes += row.SizeBytes
		count++
	}
	if incoming != nil {
		bytes += incoming.SizeBytes
		count++
	}
	for _, row := range rows {
		if bytes <= QualityEvidenceBudgetBytes && count <= QualityEvidenceMaxObjects {
			break
		}
		if row.ExpiresAt.After(now) {
			victims = append(victims, row.ContentHash)
			bytes -= row.SizeBytes
			count--
		}
	}
	return victims
}

type transactionStarter interface {
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}

func (p *Pool) Admit(ctx context.Context, db transactionStarter, snapshot platformconfig.RuntimeSnapshot, digest string, now time.Time) error {
	object, retain, err := qualityEvidenceObject(snapshot, digest, now)
	if err != nil {
		return err
	}
	if !retain {
		p.skipped.Add(1)
		return nil
	}
	return p.maintain(ctx, db, &object, now)
}

// maintain admits a new object or an immutable replay.
// Periodic expiry is the observation worker's responsibility.
func (p *Pool) maintain(ctx context.Context, db transactionStarter, incoming *model.PlatformQualityEvidence, now time.Time) (resultErr error) {
	if incoming == nil {
		return storecontract.ErrInvalidInput
	}
	defer func() {
		p.attemptedAt.Store(time.Now().Unix())
		failed := int64(0)
		if resultErr != nil {
			failed = 1
		}
		p.failed.Store(failed)
	}()

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, statement := range []string{`SET LOCAL lock_timeout='250ms'`, `SET LOCAL statement_timeout='5s'`, `SET LOCAL work_mem='4MB'`, `SET LOCAL max_parallel_workers_per_gather=0`} {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	if err := schemamigrate.EnforceCompilerInputZeroTemp(ctx, tx); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, qualityEvidenceLockID); err != nil {
		return err
	}
	// Tag only this transaction so the database fence can reject obsolete
	// timers without preventing foreground expiry and FIFO capacity checks.
	if _, err := tx.ExecContext(ctx, `SET LOCAL fugue.quality_evidence_admission = 'v1'`); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT content_hash,size_bytes,created_at,expires_at FROM fugue_platform_quality_evidence ORDER BY created_at,content_hash LIMIT $1`, QualityEvidenceMaxObjects+1)
	if err != nil {
		return err
	}
	var inventory []model.PlatformQualityEvidence
	for rows.Next() {
		var row model.PlatformQualityEvidence
		if err := rows.Scan(&row.ContentHash, &row.SizeBytes, &row.CreatedAt, &row.ExpiresAt); err != nil {
			rows.Close()
			return err
		}
		inventory = append(inventory, row)
		if incoming != nil && incoming.ContentHash == row.ContentHash {
			incoming = nil
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	if len(inventory) > QualityEvidenceMaxObjects {
		return storecontract.ErrConflict
	}
	victims := qualityEvidenceVictims(inventory, incoming, now)
	if len(victims) != 0 {
		if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_platform_quality_evidence WHERE content_hash=ANY($1::text[])`, victims); err != nil {
			return err
		}
	}
	if incoming != nil {
		if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_platform_quality_evidence(content_hash,evidence,size_bytes,created_at,expires_at) VALUES($1,$2,$3,$4,$5)`, incoming.ContentHash, []byte(incoming.Evidence), incoming.SizeBytes, incoming.CreatedAt, incoming.ExpiresAt); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	p.observeQualityPool(inventory, incoming, victims)
	return nil
}

func (p *Pool) RecordReadFailure() {
	p.misses.Add(1)
}

func (p *Pool) Read(ctx context.Context, db *sql.DB, digest, intent, policy string) (platformconfig.RuntimeSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var raw []byte
	err := db.QueryRowContext(ctx, `SELECT evidence FROM fugue_platform_quality_evidence WHERE content_hash=$1 AND expires_at>now() AND size_bytes<=$2`, digest, QualityEvidenceMaxObjectBytes).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		err = storecontract.ErrNotFound
	}
	if err != nil {
		return platformconfig.RuntimeSnapshot{}, err
	}
	var snapshot platformconfig.RuntimeSnapshot
	if len(raw) > QualityEvidenceMaxObjectBytes || json.Unmarshal(raw, &snapshot) != nil {
		return platformconfig.RuntimeSnapshot{}, storecontract.ErrConflict
	}
	actual, err := platformconfig.RuntimeSnapshotDigest(snapshot)
	if err != nil || actual != digest || snapshot.IntentGeneration != intent || snapshot.PolicyGeneration != policy {
		return platformconfig.RuntimeSnapshot{}, storecontract.ErrConflict
	}
	return snapshot, nil
}
