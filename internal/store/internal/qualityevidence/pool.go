// Package qualityevidence owns the optional foreground evidence pool.
package qualityevidence

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/platformconfig"
	"fugue/internal/schemamigrate"
	storecontract "fugue/internal/store/contract"
	"golang.org/x/sync/singleflight"
)

// Optional quality comparison history has no serving/rollback retention roots.
// Budgets count canonical payload bytes, not PostgreSQL relation allocation.
const QualityEvidenceBudgetBytes int64 = 1 << 30
const QualityEvidenceMaxObjectBytes = 64 << 20
const QualityEvidenceMaxObjects = 4096
const QualityEvidenceRetention = 14 * 24 * time.Hour
const qualityEvidenceLockID int64 = 315609238744329

const (
	qualityEvidenceCacheMaxEntries = 2
	qualityEvidenceCacheMaxBytes   = 128 << 20
)

type cachedQualityEvidence struct {
	digest   string
	snapshot platformconfig.RuntimeSnapshot
	size     int64
	lastUsed uint64
}

type Pool struct {
	bytes, rows, attemptedAt, failed atomic.Int64
	deleted, skipped, misses         atomic.Uint64

	cacheMu    sync.Mutex
	cache      map[string]*cachedQualityEvidence
	cacheBytes int64
	cacheSeq   uint64
	readFlight singleflight.Group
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

func (p *Pool) lookupCached(digest string) (platformconfig.RuntimeSnapshot, bool) {
	p.cacheMu.Lock()
	defer p.cacheMu.Unlock()
	entry, ok := p.cache[digest]
	if !ok {
		return platformconfig.RuntimeSnapshot{}, false
	}
	p.cacheSeq++
	entry.lastUsed = p.cacheSeq
	return entry.snapshot, true
}

func (p *Pool) evictCached(digest string) {
	p.cacheMu.Lock()
	defer p.cacheMu.Unlock()
	if entry, ok := p.cache[digest]; ok {
		p.cacheBytes -= entry.size
		delete(p.cache, digest)
	}
}

func (p *Pool) storeCached(digest string, snapshot platformconfig.RuntimeSnapshot, size int64) {
	if digest == "" || size <= 0 || size > qualityEvidenceCacheMaxBytes {
		return
	}
	p.cacheMu.Lock()
	defer p.cacheMu.Unlock()
	if p.cache == nil {
		p.cache = make(map[string]*cachedQualityEvidence, qualityEvidenceCacheMaxEntries)
	}
	if prev, ok := p.cache[digest]; ok {
		p.cacheBytes -= prev.size
		delete(p.cache, digest)
	}
	for len(p.cache) >= qualityEvidenceCacheMaxEntries || (len(p.cache) > 0 && p.cacheBytes+size > qualityEvidenceCacheMaxBytes) {
		var oldestKey string
		var oldestSeq uint64
		for k, v := range p.cache {
			if oldestKey == "" || v.lastUsed < oldestSeq {
				oldestKey, oldestSeq = k, v.lastUsed
			}
		}
		if oldestKey == "" {
			break
		}
		p.cacheBytes -= p.cache[oldestKey].size
		delete(p.cache, oldestKey)
	}
	p.cacheSeq++
	p.cache[digest] = &cachedQualityEvidence{
		digest:   digest,
		snapshot: snapshot,
		size:     size,
		lastUsed: p.cacheSeq,
	}
	p.cacheBytes += size
}

func (p *Pool) CheckAvailable(ctx context.Context, db *sql.DB, digest string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var present int
	err := db.QueryRowContext(ctx, `SELECT 1 FROM fugue_platform_quality_evidence WHERE content_hash=$1 AND expires_at>now() AND size_bytes<=$2`, digest, QualityEvidenceMaxObjectBytes).Scan(&present)
	if errors.Is(err, sql.ErrNoRows) {
		p.evictCached(digest)
		return storecontract.ErrNotFound
	}
	return err
}

func verifyQualityEvidenceDigest(raw []byte, snapshot platformconfig.RuntimeSnapshot, digest string) bool {
	// Fast path: qualityEvidenceObject stores canonical RuntimeSnapshot bytes,
	// so hashing raw bytes directly avoids a full 40-60 MiB re-serialization.
	// Fall back to canonical RuntimeSnapshotDigest if raw formatting differs.
	sum := sha256.Sum256(raw)
	if "sha256:"+hex.EncodeToString(sum[:]) == digest {
		return true
	}
	actual, err := platformconfig.RuntimeSnapshotDigest(snapshot)
	return err == nil && actual == digest
}

func (p *Pool) Read(ctx context.Context, db *sql.DB, digest, intent, policy string) (platformconfig.RuntimeSnapshot, error) {
	// Always verify row presence, expiry, and size limit against PostgreSQL.
	// Content is addressed by its verified SHA-256 digest, so a cached decoded
	// snapshot can be reused while the row stays live and unexpired.
	if cached, ok := p.lookupCached(digest); ok {
		checkCtx, checkCancel := context.WithTimeout(ctx, 5*time.Second)
		defer checkCancel()
		var present int
		err := db.QueryRowContext(checkCtx, `SELECT 1 FROM fugue_platform_quality_evidence WHERE content_hash=$1 AND expires_at>now() AND size_bytes<=$2`, digest, QualityEvidenceMaxObjectBytes).Scan(&present)
		if errors.Is(err, sql.ErrNoRows) {
			p.evictCached(digest)
			return platformconfig.RuntimeSnapshot{}, storecontract.ErrNotFound
		}
		if err != nil {
			return platformconfig.RuntimeSnapshot{}, err
		}
		if cached.IntentGeneration != intent || cached.PolicyGeneration != policy {
			return platformconfig.RuntimeSnapshot{}, storecontract.ErrConflict
		}
		return cached, nil
	}
	// Cold reads transfer and decode up to 64 MiB; allow enough time to finish
	// and populate the cache instead of timing out and retrying every cycle.
	readCtx, readCancel := context.WithTimeout(ctx, 15*time.Second)
	defer readCancel()
	value, err, _ := p.readFlight.Do(digest, func() (any, error) {
		if cached, ok := p.lookupCached(digest); ok {
			return cached, nil
		}
		var raw []byte
		err := db.QueryRowContext(readCtx, `SELECT evidence FROM fugue_platform_quality_evidence WHERE content_hash=$1 AND expires_at>now() AND size_bytes<=$2`, digest, QualityEvidenceMaxObjectBytes).Scan(&raw)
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
		if !verifyQualityEvidenceDigest(raw, snapshot, digest) {
			return platformconfig.RuntimeSnapshot{}, storecontract.ErrConflict
		}
		p.storeCached(digest, snapshot, int64(len(raw)))
		return snapshot, nil
	})
	if err != nil {
		return platformconfig.RuntimeSnapshot{}, err
	}
	snapshot := value.(platformconfig.RuntimeSnapshot)
	if snapshot.IntentGeneration != intent || snapshot.PolicyGeneration != policy {
		return platformconfig.RuntimeSnapshot{}, storecontract.ErrConflict
	}
	return snapshot, nil
}
