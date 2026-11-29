package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
	"fugue/internal/runtimeobservation"
	"fugue/internal/store/internal/artifactcontent"
)

type platformStateDB interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

// Publication verifies bounded signed member graphs and then rechecks fresh
// convergence/admission before commit. Its budget must cover that CPU work as
// well as SQL; the ordinary ten-second point-query budget can expire between
// successful validation and commit on a busy control plane. Scope locks remain
// bounded, and this does not extend any proof, heartbeat or LKG validity.
const platformPublicationTransactionTimeout = 30 * time.Second

func (s *Store) pgCreatePlatformArtifact(artifact model.PlatformArtifact) (model.PlatformArtifact, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	reference := s.artifactContentReferencesEnabled()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	defer tx.Rollback()
	artifact.GenerationSequence, err = pgNextPlatformArtifactGenerationSequence(
		ctx,
		tx,
		artifact.ArtifactKind,
		artifact.ScopeKey,
		artifact.UpdatedAt,
	)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	artifact, err = platformsafety.SignPlatformArtifact(artifact, s.platformArtifactSigningKeyring())
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	if _, err := pgUpsertPlatformArtifactContent(ctx, tx, buildPlatformArtifactContent(artifact)); err != nil {
		return model.PlatformArtifact{}, err
	}
	if reference {
		if err := pgAdmitPlatformArtifactContentReference(ctx, tx, artifact.ContentHash); err != nil {
			return model.PlatformArtifact{}, err
		}
	}
	out, err := pgInsertPlatformArtifact(ctx, tx, artifact, reference)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.PlatformArtifact{}, err
	}
	return out, nil
}

func (s *Store) pgEnsurePlatformArtifact(artifact model.PlatformArtifact) (model.PlatformArtifact, bool, error) {
	existing, err := s.pgGetPlatformArtifactByIdentity(artifact.ArtifactKind, artifact.ScopeKey, artifact.Generation)
	if err == nil {
		if err := ensurePlatformArtifactEquivalent(existing, artifact, s.platformArtifactSigningKeyring()); err != nil {
			return model.PlatformArtifact{}, false, err
		}
		return existing, false, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return model.PlatformArtifact{}, false, err
	}

	created, createErr := s.pgCreatePlatformArtifact(artifact)
	if createErr == nil {
		return created, true, nil
	}
	if !errors.Is(createErr, ErrConflict) {
		return model.PlatformArtifact{}, false, createErr
	}

	// A concurrent writer may have committed the same immutable generation
	// after our first lookup. Re-read that exact identity and compare it before
	// treating the uniqueness conflict as a successful idempotent ensure.
	existing, err = s.pgGetPlatformArtifactByIdentity(artifact.ArtifactKind, artifact.ScopeKey, artifact.Generation)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return model.PlatformArtifact{}, false, createErr
		}
		return model.PlatformArtifact{}, false, err
	}
	if err := ensurePlatformArtifactEquivalent(existing, artifact, s.platformArtifactSigningKeyring()); err != nil {
		return model.PlatformArtifact{}, false, err
	}
	return existing, false, nil
}

func (s *Store) pgGetPlatformArtifactByIdentity(kind, scopeKey, generation string) (model.PlatformArtifact, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	artifact, err := scanPlatformArtifact(s.db.QueryRowContext(ctx, `
SELECT id, artifact_kind, scope_key, scope_json, schema_version, generation, generation_sequence, status, content_hash,
	fugue_platform_artifact_body(content_hash, content_json), validation_results_json, compatibility_floor, metadata_json,
	created_by_type, created_by_id, provenance_json, created_at, updated_at
FROM fugue_platform_artifacts
WHERE artifact_kind = $1 AND scope_key = $2 AND generation = $3`, kind, scopeKey, generation))
	if err != nil {
		return model.PlatformArtifact{}, mapDBErr(err)
	}
	return artifact, nil
}

func pgNextPlatformArtifactGenerationSequence(
	ctx context.Context,
	db platformStateDB,
	kind string,
	scopeKey string,
	now time.Time,
) (int64, error) {
	if _, err := db.ExecContext(ctx, `
INSERT INTO fugue_platform_artifact_generation_sequences (
	artifact_kind, scope_key, last_sequence, updated_at
) VALUES ($1, $2, 0, $3)
ON CONFLICT (artifact_kind, scope_key) DO NOTHING`,
		kind, scopeKey, now); err != nil {
		return 0, mapDBErr(err)
	}
	var sequence int64
	// Only allocated sequences can advance the counter. Match the existing
	// partial index so recovering the high-water mark does not scan history.
	if err := db.QueryRowContext(ctx, `
UPDATE fugue_platform_artifact_generation_sequences
SET last_sequence = GREATEST(
		last_sequence,
		COALESCE((
			SELECT MAX(generation_sequence)
			FROM fugue_platform_artifacts
			WHERE artifact_kind = $1 AND scope_key = $2 AND generation_sequence > 0
		), 0)
	) + 1,
	updated_at = $3
WHERE artifact_kind = $1 AND scope_key = $2
RETURNING last_sequence`,
		kind, scopeKey, now).Scan(&sequence); err != nil {
		return 0, mapDBErr(err)
	}
	return sequence, nil
}

func pgUpsertPlatformArtifactContent(ctx context.Context, db platformStateDB, content model.PlatformArtifactContent) (model.PlatformArtifactContent, error) {
	contentJSON, err := marshalJSON(content.Content)
	if err != nil {
		return model.PlatformArtifactContent{}, err
	}
	out, err := scanPlatformArtifactContent(db.QueryRowContext(ctx, `
INSERT INTO fugue_platform_artifact_contents (
	content_hash, content_json, size_bytes, created_at, updated_at, content_kind
) VALUES (
	$1, $2::jsonb, $3, $4, $5, 'platform-artifact-v1'
) ON CONFLICT (content_hash) DO NOTHING
RETURNING content_hash, content_json, size_bytes, created_at, updated_at`,
		content.ContentHash, contentJSON, content.SizeBytes, content.CreatedAt, content.UpdatedAt))
	if errors.Is(err, ErrNotFound) {
		// A separate statement sees an equivalent concurrent insert after its
		// transaction commits. A CTE sharing the insert's snapshot can miss it.
		// Content-addressed bytes are immutable: neither rewrite TOAST/index
		// storage nor renew their timestamps when another generation reuses them.
		out, err = scanPlatformArtifactContent(db.QueryRowContext(ctx, `
SELECT content_hash, content_json, size_bytes, created_at, updated_at
FROM fugue_platform_artifact_contents WHERE content_hash = $1`, content.ContentHash))
	}
	if err != nil {
		return model.PlatformArtifactContent{}, mapDBErr(err)
	}
	if err := verifyReusedPlatformArtifactContent(out, content); err != nil {
		return model.PlatformArtifactContent{}, err
	}
	return out, nil
}

func pgInsertPlatformArtifact(ctx context.Context, db platformStateDB, artifact model.PlatformArtifact, reference ...bool) (model.PlatformArtifact, error) {
	scopeJSON, err := marshalJSON(artifact.Scope)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	contentJSON, err := marshalJSON(artifact.Content)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	var contentRef any
	if len(reference) > 0 && reference[0] {
		contentJSON = nil
		contentRef = artifact.ContentHash
	}
	validationJSON, err := marshalJSON(artifact.ValidationResults)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	metadataJSON, err := marshalJSON(artifact.Metadata)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	provenanceJSON, err := marshalJSON(artifact.Provenance)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	out, err := scanPlatformArtifact(db.QueryRowContext(ctx, `
INSERT INTO fugue_platform_artifacts (
	id, artifact_kind, scope_key, scope_json, schema_version, generation, generation_sequence, status, content_hash,
	content_json, validation_results_json, compatibility_floor, metadata_json,
	created_by_type, created_by_id, provenance_json, created_at, updated_at, content_ref_hash
) VALUES (
	$1, $2, $3, $4::jsonb, $5, $6, $7, $8, $9,
	$10::jsonb, $11::jsonb, $12, $13::jsonb,
	$14, $15, $16::jsonb, $17, $18, $19
) RETURNING id, artifact_kind, scope_key, scope_json, schema_version, generation, generation_sequence, status, content_hash,
	fugue_platform_artifact_body(content_hash, content_json), validation_results_json, compatibility_floor, metadata_json,
	created_by_type, created_by_id, provenance_json, created_at, updated_at`,
		artifact.ID, artifact.ArtifactKind, artifact.ScopeKey, scopeJSON, artifact.SchemaVersion, artifact.Generation, artifact.GenerationSequence, artifact.Status, artifact.ContentHash,
		contentJSON, validationJSON, artifact.CompatibilityFloor, metadataJSON,
		artifact.CreatedByType, artifact.CreatedByID, provenanceJSON, artifact.CreatedAt, artifact.UpdatedAt, contentRef))
	if err != nil {
		return model.PlatformArtifact{}, mapDBErr(err)
	}
	return out, nil
}

func (s *Store) pgGetPlatformArtifactContent(contentHash string) (model.PlatformArtifactContent, error) {
	return s.pgGetPlatformArtifactContentContext(context.Background(), contentHash)
}

func (s *Store) pgGetPlatformArtifactContentContext(parent context.Context, contentHash string) (model.PlatformArtifactContent, error) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	content, err := scanPlatformArtifactContent(s.db.QueryRowContext(ctx, `
SELECT content_hash, content_json, size_bytes, created_at, updated_at
FROM fugue_platform_artifact_contents
WHERE content_hash = $1`, contentHash))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) || errors.Is(err, ErrNotFound) {
			chunked, chunkErr := s.pgReadChunkedContent(ctx, contentHash)
			if chunkErr == nil {
				return chunked, nil
			}
			if !absentInputManifest(chunkErr) {
				return model.PlatformArtifactContent{}, chunkErr
			}
		}
		return model.PlatformArtifactContent{}, mapDBErr(err)
	}
	return content, nil
}

func (s *Store) pgListPlatformArtifactsView(filter model.PlatformArtifactFilter, includeContent bool) ([]model.PlatformArtifact, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	args := []any{}
	contentColumn := "fugue_platform_artifact_body(content_hash, content_json)"
	if !includeContent {
		contentColumn = "NULL::jsonb AS content_json"
	}
	query := `SELECT id, artifact_kind, scope_key, scope_json, schema_version, generation, generation_sequence, status, content_hash,
	` + contentColumn + `, validation_results_json, compatibility_floor, metadata_json,
	created_by_type, created_by_id, provenance_json, created_at, updated_at
FROM fugue_platform_artifacts WHERE true`
	if filter.ArtifactKind != "" {
		args = append(args, filter.ArtifactKind)
		query += " AND artifact_kind = $" + formatStoreArgIndex(len(args))
	}
	if filter.ScopeKey != "" {
		args = append(args, filter.ScopeKey)
		query += " AND scope_key = $" + formatStoreArgIndex(len(args))
	}
	if filter.Status != "" {
		args = append(args, filter.Status)
		query += " AND status = $" + formatStoreArgIndex(len(args))
	}
	if filter.Generation != "" {
		args = append(args, filter.Generation)
		query += " AND generation = $" + formatStoreArgIndex(len(args))
	}
	args = append(args, limit)
	query += " ORDER BY updated_at DESC, id ASC LIMIT $" + formatStoreArgIndex(len(args))
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	artifacts := []model.PlatformArtifact{}
	for rows.Next() {
		artifact, err := scanPlatformArtifact(rows)
		if err != nil {
			return nil, err
		}
		artifacts = append(artifacts, artifact)
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	return artifacts, nil
}

func (s *Store) pgGetPlatformArtifact(ctx context.Context, idOrGeneration string) (model.PlatformArtifact, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	artifact, err := s.pgReadPlatformArtifact(ctx, idOrGeneration)
	if err != nil {
		return model.PlatformArtifact{}, mapDBErr(err)
	}
	return artifact, nil
}

func pgGetPlatformArtifactForUpdate(ctx context.Context, db platformStateDB, idOrGeneration string, forUpdate bool) (model.PlatformArtifact, error) {
	return pgGetPlatformArtifactWithScanner(ctx, db, idOrGeneration, forUpdate, scanPlatformArtifact)
}

func pgGetPlatformArtifactWithScanner(ctx context.Context, db platformStateDB, idOrGeneration string, forUpdate bool, scan func(sqlScanner) (model.PlatformArtifact, error)) (model.PlatformArtifact, error) {
	query := `SELECT id, artifact_kind, scope_key, scope_json, schema_version, generation, generation_sequence, status, content_hash,
	fugue_platform_artifact_body(content_hash, content_json), validation_results_json, compatibility_floor, metadata_json,
	created_by_type, created_by_id, provenance_json, created_at, updated_at
FROM fugue_platform_artifacts
WHERE id = $1 OR generation = $1
ORDER BY updated_at DESC, id ASC
LIMIT 1`
	if forUpdate {
		query += " FOR UPDATE"
	}
	return scan(db.QueryRowContext(ctx, query, idOrGeneration))
}

func (s *Store) pgValidatePlatformArtifact(id string, results []model.PlatformArtifactValidationResult) (model.PlatformArtifact, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	validationJSON, err := marshalJSON(results)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	status := platformArtifactStatusFromValidation(results)
	out, err := scanPlatformArtifact(s.db.QueryRowContext(ctx, `
UPDATE fugue_platform_artifacts
SET status = $2, validation_results_json = $3::jsonb, updated_at = $4
WHERE (id = $1 OR generation = $1) AND artifact_kind <> $5
RETURNING id, artifact_kind, scope_key, scope_json, schema_version, generation, generation_sequence, status, content_hash,
	fugue_platform_artifact_body(content_hash, content_json), validation_results_json, compatibility_floor, metadata_json,
	created_by_type, created_by_id, provenance_json, created_at, updated_at`, id, status, validationJSON, time.Now().UTC(), model.PlatformArtifactKindHostedPathProposal))
	if err != nil {
		return model.PlatformArtifact{}, mapDBErr(err)
	}
	return out, nil
}

func (s *Store) pgReleasePlatformArtifact(id string, req model.PlatformArtifactReleaseRequest, principal model.Principal, guard *platformProducerReleaseGuard) (resultArtifact model.PlatformArtifact, resultRelease model.PlatformArtifactRelease, resultMessage model.PlatformReleaseMessage, resultLKG *model.PlatformLKGSnapshot, resultErr error) {
	ctx, cancel := context.WithTimeout(context.Background(), platformPublicationTransactionTimeout)
	defer cancel()
	ctx, trace := startPlatformMutationTrace(ctx, "platform-release")
	defer func() { resultErr = trace.finish(resultErr) }()
	trace.advance("prepare-input-admission")
	proof, pins, err := s.prepareCompilerInputPublication(ctx, id, "", guard, req)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	return s.pgReleasePreparedPlatformArtifact(ctx, id, req, principal, guard, proof, pins, trace)
}

func (s *Store) pgReleasePreparedPlatformArtifact(ctx context.Context, id string, req model.PlatformArtifactReleaseRequest, principal model.Principal, guard *platformProducerReleaseGuard, proof *compilerInputActivationProof, pins []compilerInputPinBinding, trace *platformMutationTrace) (artifact model.PlatformArtifact, release model.PlatformArtifactRelease, message model.PlatformReleaseMessage, lkg *model.PlatformLKGSnapshot, err error) {
	return s.pgReleasePreparedPlatformArtifactWithAdmission(ctx, id, req, principal, guard, proof, pins, trace, nil)
}

// Only internal native adapters inject an additional transactional admission
// check. It is not a request field and is never constructed from HTTP input.
func (s *Store) pgReleasePreparedPlatformArtifactWithAdmission(ctx context.Context, id string, req model.PlatformArtifactReleaseRequest, principal model.Principal, guard *platformProducerReleaseGuard, proof *compilerInputActivationProof, pins []compilerInputPinBinding, trace *platformMutationTrace, admission func(context.Context, *sql.Tx) error) (artifact model.PlatformArtifact, release model.PlatformArtifactRelease, message model.PlatformReleaseMessage, lkg *model.PlatformLKGSnapshot, err error) {
	requestBindings, bindingErr := compilerInputPublicationRequestBindings(req)
	if !compilerInputProofHasPublication(proof, id, "", guard) ||
		bindingErr != nil || proof.publication.requestBindings != requestBindings ||
		(req.DNSPublicationPrecondition != nil || req.ProducerReconfiguration != nil) && proof.publication.artifactID != id {
		return artifact, release, message, nil, ErrInvalidInput
	}
	canonicalID := proof.publication.artifactID
	err = s.consumePreparedPublicationInput(ctx, guard, proof, pins, func(ctx context.Context, tx *sql.Tx) error {
		advancePlatformMutationTrace(ctx, "admission-reconfiguration-lock")
		if err := pgLockProducerReconfiguration(ctx, tx, canonicalID, req); err != nil {
			return err
		}
		if guard != nil {
			if err := pgLockPublicationAdmissionPolicy(ctx, tx, guard); err != nil {
				return err
			}
		}
		return pgLockPublicationAdmissionArtifact(ctx, tx, canonicalID, guard != nil || req.DNSPublicationPrecondition != nil || NormalizePlatformReleaseChannel(req.ReleaseChannel) != model.PlatformArtifactReleaseChannelShadow, guard != nil)
	}, func(ctx context.Context, tx *sql.Tx) error {
		if admission != nil {
			trace.advance("native-admission")
			if err := admission(ctx, tx); err != nil {
				return err
			}
		}
		var inner error
		artifact, release, message, lkg, inner = s.pgReleasePlatformArtifactInTransaction(ctx, tx, canonicalID, req, principal, guard, trace)
		return inner
	})
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	return artifact, release, message, lkg, nil
}

func (s *Store) pgReleasePlatformArtifactInTransaction(ctx context.Context, tx *sql.Tx, id string, req model.PlatformArtifactReleaseRequest, principal model.Principal, guard *platformProducerReleaseGuard, trace *platformMutationTrace) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	trace.advance("reconfiguration-lock")
	if err := pgLockProducerReconfiguration(ctx, tx, id, req); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	trace.advance("producer-authority")
	if guard != nil {
		if err := pgLockProducerPolicy(ctx, tx, guard); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}
	trace.advance("publication-lock")
	if err := pgLockPlatformReleaseMutation(ctx, tx, id, guard != nil || req.DNSPublicationPrecondition != nil || NormalizePlatformReleaseChannel(req.ReleaseChannel) != model.PlatformArtifactReleaseChannelShadow); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}

	trace.advance("read-artifact")
	artifact, err := pgGetPlatformArtifactForUpdate(ctx, tx, id, true)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, mapDBErr(err)
	}
	if artifact.ID != id {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
	}
	now := time.Now().UTC()
	channel := NormalizePlatformReleaseChannel(req.ReleaseChannel)
	if err := validateProducerPolicyPublication(artifact, channel); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("producer_policy", err)
	}
	if err := s.pgValidateInputDeferralPublication(ctx, tx, artifact, req, principal); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("producer_input_deferral", err)
	}
	trace.advance("reconfiguration-guard")
	if err := s.pgProducerReconfiguration(ctx, tx, artifact, req); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("producer_reconfiguration", err)
	}
	trace.advance("dns-guard")
	if err := s.pgDNSPublicationGuard(ctx, tx, artifact, req); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("dns_precondition", err)
	}
	trace.advance("producer-guard")
	if err := s.pgProducerReleaseGuard(ctx, tx, artifact, req, principal, guard); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("producer_authority", err)
	}
	trace.advance("override-policy")
	overrideMode, err := platformArtifactOverrideMode(req.SoftOverride, req.ForcePublish, req.KernelBreakGlass)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if err := validatePlatformArtifactOverrideAuthorization(
		overrideMode,
		req.Reason,
		req.KernelBreakGlass,
		artifact,
		principal,
		now,
	); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	laneKey := platformsafety.ReleaseLaneKey(artifact.ArtifactKind, artifact.ScopeKey, channel)
	if strings.TrimSpace(req.IdempotencyKey) != "" {
		if existingRelease, found, err := pgGetPlatformArtifactReleaseByIdempotency(ctx, tx, laneKey, req.IdempotencyKey); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		} else if found {
			existingArtifact, err := pgGetPlatformArtifactForUpdate(ctx, tx, existingRelease.ArtifactID, false)
			if err != nil {
				return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, mapDBErr(err)
			}
			existingMessage, err := pgGetLatestPlatformReleaseMessage(ctx, tx, existingRelease.ID)
			if err != nil {
				return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
			}
			existingLKG, err := s.pgGetVerifiedPlatformLKGForUpdate(ctx, tx, artifact.ArtifactKind, artifact.ScopeKey, now)
			if err != nil {
				return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
			}
			return existingArtifact, existingRelease, existingMessage, existingLKG, nil
		}
	}
	if artifact.Status != model.PlatformArtifactStatusValidated &&
		overrideMode == model.PlatformArtifactOverrideModeNone {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
	}
	trace.advance("read-lkg")
	lkg, err := s.pgGetVerifiedPlatformLKGForUpdate(ctx, tx, artifact.ArtifactKind, artifact.ScopeKey, now)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	pinnedRollbackGeneration := ""
	if lkg != nil {
		pinnedRollbackGeneration = lkg.Generation
	}
	var promotionSnapshot *storeProjection
	if artifact.ArtifactKind == model.PlatformArtifactKindReleaseSet && channel != model.PlatformArtifactReleaseChannelShadow {
		trace.advance("promotion-snapshot")
		promotionSnapshot, err = s.pgFullReleaseSetSnapshot(ctx, tx, artifact)
		if err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("reference_snapshot", err)
		}
	}
	trace.advance("advance-lane")
	lane, err := pgNextPlatformReleaseLane(ctx, tx, artifact.ArtifactKind, artifact.ScopeKey, channel, now)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if strings.TrimSpace(req.IdempotencyKey) != "" {
		if existingRelease, found, err := pgGetPlatformArtifactReleaseByIdempotency(ctx, tx, laneKey, req.IdempotencyKey); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		} else if found {
			existingArtifact, err := pgGetPlatformArtifactForUpdate(ctx, tx, existingRelease.ArtifactID, false)
			if err != nil {
				return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, mapDBErr(err)
			}
			existingMessage, err := pgGetLatestPlatformReleaseMessage(ctx, tx, existingRelease.ID)
			if err != nil {
				return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
			}
			return existingArtifact, existingRelease, existingMessage, lkg, nil
		}
	}
	previousGenerationSequence, err := pgActivePlatformReleaseGenerationSequence(ctx, tx, lane)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if artifact.ArtifactKind == model.PlatformArtifactKindReleaseSet && channel == model.PlatformArtifactReleaseChannelGray {
		if err := s.pgValidateTrafficCanary(ctx, tx, artifact, req.CanaryRuleRef); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("canary", err)
		}
	}
	trace.advance("artifact-policy")
	decision := platformsafety.EvaluateArtifactReleaseWithOverride(
		artifact,
		channel,
		pinnedRollbackGeneration,
		req.CanaryRuleRef,
		previousGenerationSequence,
		overrideMode,
		s.platformArtifactSigningKeyring(),
	)
	if !decision.Pass {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("artifact_release_policy", ErrConflict)
	}
	if artifact.ArtifactKind == model.PlatformArtifactKindReleaseSet && channel == model.PlatformArtifactReleaseChannelFull {
		trace.advance("verify-convergence")
		if err := validateFullReleaseSetInState(promotionSnapshot, artifact, s.platformArtifactSigningKeyring(), time.Now().UTC()); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("serving_convergence", err)
		}
		now = time.Now().UTC()
	}
	trace.advance("verify-admission")
	if err := validateLeasedTrafficAdmissionObserved(ctx, promotionSnapshot, artifact, channel, req.CanaryRuleRef, s.platformArtifactSigningKeyring(), time.Now().UTC()); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("capability_admission", err)
	}
	trace.advance("release-ledger")
	entry := buildPlatformArtifactReleaseLedgerEntry(
		artifact,
		channel,
		pinnedRollbackGeneration,
		req.CanaryRuleRef,
		req.Reason,
		req.IdempotencyKey,
		model.PlatformReleaseMessageTypeRelease,
		overrideMode,
		platformKernelBreakGlassExpiry(req.KernelBreakGlass),
		platformsafety.BypassedInvariantIDs(decision),
		principal,
		lane,
		now,
	)
	release := entry.Release
	expectations, err := producedReleaseExpectations(promotionSnapshot, artifact, release, guard, now)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if err := pgSupersedePlatformReleases(ctx, tx, artifact.ArtifactKind, artifact.ScopeKey, channel, now); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if _, err := pgInsertPlatformArtifactRelease(ctx, tx, release); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	for _, set := range expectations {
		if _, err := pgInsertPlatformExpectedConsumerSet(ctx, tx, set); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}
	message := entry.Message
	if _, err := pgInsertPlatformReleaseMessage(ctx, tx, message); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if err := pgSetPlatformReleaseLaneActive(ctx, tx, lane.LaneKey, release.ID, lane.FencingToken, now); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if overrideMode != model.PlatformArtifactOverrideModeNone {
		if err := s.pgAppendPlatformSafetyOverrideAuditEventTx(
			ctx,
			tx,
			release,
			model.PlatformReleaseMessageTypeRelease,
		); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}
	if promotionSnapshot != nil && channel == model.PlatformArtifactReleaseChannelFull {
		trace.advance("verify-convergence")
		if err := validateFullReleaseSetInState(promotionSnapshot, artifact, s.platformArtifactSigningKeyring(), time.Now().UTC()); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("serving_convergence", err)
		}
	}
	trace.advance("verify-admission")
	if err := validateLeasedTrafficAdmissionObserved(ctx, promotionSnapshot, artifact, channel, req.CanaryRuleRef, s.platformArtifactSigningKeyring(), time.Now().UTC()); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("capability_admission", err)
	}
	trace.advance("reconfiguration-guard")
	if err := s.pgProducerReconfiguration(ctx, tx, artifact, req); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("producer_reconfiguration", err)
	}
	trace.advance("dns-guard")
	if err := s.pgDNSPublicationGuard(ctx, tx, artifact, req); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, platformReleaseRejected("dns_precondition", err)
	}
	trace.stagePublication(release)
	return artifact, release, message, lkg, nil
}

func (s *Store) pgRollbackPlatformArtifact(id string, req model.PlatformArtifactRollbackRequest, principal model.Principal, guard *platformProducerReleaseGuard) (resultArtifact model.PlatformArtifact, resultRelease model.PlatformArtifactRelease, resultMessage model.PlatformReleaseMessage, resultLKG *model.PlatformLKGSnapshot, resultErr error) {
	ctx, cancel := context.WithTimeout(context.Background(), platformPublicationTransactionTimeout)
	defer cancel()
	ctx, trace := startPlatformMutationTrace(ctx, "platform-rollback")
	defer func() { resultErr = trace.finish(resultErr) }()
	trace.advance("prepare-input-admission")
	proof, pins, err := s.prepareCompilerInputPublication(ctx, id, req.ToGeneration, guard)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	return s.pgRollbackPreparedPlatformArtifact(ctx, id, req, principal, guard, proof, pins, trace)
}

func (s *Store) pgRollbackPreparedPlatformArtifact(ctx context.Context, id string, req model.PlatformArtifactRollbackRequest, principal model.Principal, guard *platformProducerReleaseGuard, proof *compilerInputActivationProof, pins []compilerInputPinBinding, trace *platformMutationTrace) (artifact model.PlatformArtifact, release model.PlatformArtifactRelease, message model.PlatformReleaseMessage, lkg *model.PlatformLKGSnapshot, err error) {
	if req.ToGeneration == "" || !compilerInputProofHasPublication(proof, id, req.ToGeneration, guard) {
		return artifact, release, message, nil, ErrInvalidInput
	}
	canonicalID := proof.publication.artifactID
	err = s.consumePreparedPublicationInput(ctx, guard, proof, pins, func(ctx context.Context, tx *sql.Tx) error {
		if guard != nil {
			if err := pgLockPublicationAdmissionPolicy(ctx, tx, guard); err != nil {
				return err
			}
		}
		return pgLockPublicationAdmissionArtifact(ctx, tx, canonicalID, NormalizePlatformReleaseChannel(req.ReleaseChannel) != model.PlatformArtifactReleaseChannelShadow, guard != nil)
	}, func(ctx context.Context, tx *sql.Tx) error {
		var inner error
		artifact, release, message, lkg, inner = s.pgRollbackPlatformArtifactInTransaction(ctx, tx, canonicalID, req, principal, guard, trace)
		return inner
	})
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	return artifact, release, message, lkg, nil
}

func (s *Store) pgRollbackPlatformArtifactInTransaction(ctx context.Context, tx *sql.Tx, id string, req model.PlatformArtifactRollbackRequest, principal model.Principal, guard *platformProducerReleaseGuard, trace *platformMutationTrace) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	trace.advance("producer-authority")
	if guard != nil {
		if err := pgLockProducerPolicy(ctx, tx, guard); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}

	trace.advance("publication-lock")
	if err := pgLockPlatformReleaseMutation(ctx, tx, id, NormalizePlatformReleaseChannel(req.ReleaseChannel) != model.PlatformArtifactReleaseChannelShadow); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}

	trace.advance("read-current")
	current, err := pgGetPlatformArtifactForUpdate(ctx, tx, id, true)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, mapDBErr(err)
	}
	if current.ID != id {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
	}

	trace.advance("read-rollback-target")
	target, err := pgGetPlatformArtifactByGenerationForUpdate(ctx, tx, current.ArtifactKind, current.ScopeKey, req.ToGeneration)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, mapDBErr(err)
	}
	if guard == nil {
		if err := rejectUnboundHostedPublication(target, req.ReleaseChannel); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
		if err := rejectUnboundHostedPublication(current, req.ReleaseChannel); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}
	trace.advance("producer-authority")
	if guard != nil {
		if target.ID != guard.BaselineArtifactID {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
		}
		trace.advance("producer-guard")
		if err := s.pgProducerReleaseGuard(ctx, tx, current, model.PlatformArtifactReleaseRequest{ReleaseChannel: req.ReleaseChannel}, principal, guard); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}

	now := time.Now().UTC()
	channel := NormalizePlatformReleaseChannel(req.ReleaseChannel)
	if err := validateProducerPolicyPublication(target, channel); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if current.ScopeKey == platformproducer.InputDeferralScope || target.ScopeKey == platformproducer.InputDeferralScope {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
	}
	trace.advance("override-policy")
	overrideMode, err := platformArtifactOverrideMode(req.SoftOverride, req.ForcePublish, req.KernelBreakGlass)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if err := validatePlatformArtifactOverrideAuthorization(
		overrideMode,
		req.Reason,
		req.KernelBreakGlass,
		target,
		principal,
		now,
	); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if target.Status != model.PlatformArtifactStatusValidated &&
		overrideMode == model.PlatformArtifactOverrideModeNone {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
	}
	trace.advance("read-lkg")
	lkg, err := s.pgGetVerifiedPlatformLKGForUpdate(ctx, tx, target.ArtifactKind, target.ScopeKey, now)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	pinnedRollbackGeneration := ""
	if lkg != nil {
		pinnedRollbackGeneration = lkg.Generation
	}
	var admissionSnapshot *storeProjection
	if target.ArtifactKind == model.PlatformArtifactKindReleaseSet && channel != model.PlatformArtifactReleaseChannelShadow {
		trace.advance("recovery-snapshot")
		admissionSnapshot, err = s.pgRollbackReleaseSetSnapshot(ctx, tx, target, channel, now, lkg, guard)
		if err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}
	trace.advance("advance-lane")
	lane, err := pgNextPlatformReleaseLane(ctx, tx, target.ArtifactKind, target.ScopeKey, channel, now)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	canaryRuleRef := strings.TrimSpace(req.CanaryRuleRef)
	if channel == model.PlatformArtifactReleaseChannelGray && canaryRuleRef == "" && strings.TrimSpace(lane.ActiveReleaseID) != "" {
		activeRelease, releaseErr := pgGetPlatformArtifactRelease(ctx, tx, lane.ActiveReleaseID, true)
		if releaseErr != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, releaseErr
		}
		if activeRelease.Status != model.PlatformArtifactReleaseStatusActive ||
			activeRelease.LaneKey != lane.LaneKey ||
			activeRelease.ReleaseChannel != channel {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
		}
		canaryRuleRef = activeRelease.CanaryRuleRef
	}
	if target.ArtifactKind == model.PlatformArtifactKindReleaseSet && channel == model.PlatformArtifactReleaseChannelGray {
		if err := s.pgValidateTrafficCanary(ctx, tx, target, canaryRuleRef); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}
	decision := platformsafety.EvaluateArtifactRollbackWithOverride(
		target,
		channel,
		pinnedRollbackGeneration,
		canaryRuleRef,
		overrideMode,
		s.platformArtifactSigningKeyring(),
	)
	if !decision.Pass {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
	}
	trace.advance("verify-recovery")
	if err := validateVerifiedTrafficRecoveryAdmissionObserved(ctx, admissionSnapshot, target, channel, canaryRuleRef, s.platformArtifactSigningKeyring(), time.Now().UTC(), lkg, guard); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	trace.advance("release-ledger")
	entry := buildPlatformArtifactReleaseLedgerEntry(
		target,
		channel,
		pinnedRollbackGeneration,
		canaryRuleRef,
		req.Reason,
		"",
		model.PlatformReleaseMessageTypeRollback,
		overrideMode,
		platformKernelBreakGlassExpiry(req.KernelBreakGlass),
		platformsafety.BypassedInvariantIDs(decision),
		principal,
		lane,
		now,
	)
	release := entry.Release
	trace.advance("producer-authority")
	if guard != nil {
		failed, err := pgGetPlatformArtifactRelease(ctx, tx, guard.FailedReleaseID, true)
		if err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
		failed.VerificationState = model.PlatformArtifactVerificationStateFailed
		failed.VerificationEvidence = map[string]string{"producer_policy_release_id": guard.PolicyReleaseID, "failed_source_digest": current.Metadata[platformproducer.SourceDigestMetadata], "recovered_by_release_id": release.ID}
		failed.Version++
		failed.UpdatedAt = now
		if _, err = pgUpdatePlatformArtifactReleaseVerification(ctx, tx, failed); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
		grayLane, grayErr := pgGetPlatformReleaseLaneForUpdate(ctx, tx, platformsafety.ReleaseLaneKey(current.ArtifactKind, current.ScopeKey, model.PlatformArtifactReleaseChannelGray))
		if grayErr != nil && grayErr != ErrNotFound {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, grayErr
		}
		if grayErr == nil && grayLane.ActiveReleaseID != "" && grayLane.ActiveReleaseID != failed.ID {
			gray, err := pgGetPlatformArtifactRelease(ctx, tx, grayLane.ActiveReleaseID, true)
			if err != nil {
				return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
			}
			if gray.ArtifactID == current.ID && producerOwnsPublication(gray) {
				gray.VerificationState, gray.VerificationEvidence = failed.VerificationState, failed.VerificationEvidence
				gray.Version++
				gray.UpdatedAt = now
				if _, err = pgUpdatePlatformArtifactReleaseVerification(ctx, tx, gray); err != nil {
					return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
				}
			}
		}
	}

	if err := pgSupersedePlatformReleases(ctx, tx, target.ArtifactKind, target.ScopeKey, channel, now); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if _, err := pgInsertPlatformArtifactRelease(ctx, tx, release); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	message := entry.Message
	if _, err := pgInsertPlatformReleaseMessage(ctx, tx, message); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if err := pgSetPlatformReleaseLaneActive(ctx, tx, lane.LaneKey, release.ID, lane.FencingToken, now); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if overrideMode != model.PlatformArtifactOverrideModeNone {
		if err := s.pgAppendPlatformSafetyOverrideAuditEventTx(
			ctx,
			tx,
			release,
			model.PlatformReleaseMessageTypeRollback,
		); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}
	trace.advance("verify-recovery")
	if err := validateVerifiedTrafficRecoveryAdmissionObserved(ctx, admissionSnapshot, target, channel, canaryRuleRef, s.platformArtifactSigningKeyring(), time.Now().UTC(), lkg, guard); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	trace.stagePublication(release)
	return target, release, message, lkg, nil
}

func (s *Store) pgVerifyPlatformArtifactReleaseLKG(releaseID string, req model.PlatformArtifactVerifyLKGRequest, principal model.Principal, guard *platformProducerReleaseGuard) (resultArtifact model.PlatformArtifact, resultRelease model.PlatformArtifactRelease, resultMessage model.PlatformReleaseMessage, resultLKG *model.PlatformLKGSnapshot, resultErr error) {
	ctx, cancel := context.WithTimeout(context.Background(), platformPublicationTransactionTimeout)
	defer cancel()
	ctx, trace := startPlatformMutationTrace(ctx, "platform-lkg-verify")
	defer func() { resultErr = trace.finish(resultErr) }()
	trace.advance("prepare-input-admission")
	proof, err := s.prepareCompilerInputLKGPromotion(ctx, releaseID, guard)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, mapDBErr(err)
	}
	proof, pins, err := s.prepareCompilerInputActivationPins(ctx, proof)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	return s.pgVerifyPreparedPlatformArtifactReleaseLKG(ctx, releaseID, req, principal, guard, proof, pins, trace)
}

func (s *Store) pgVerifyPreparedPlatformArtifactReleaseLKG(ctx context.Context, releaseID string, req model.PlatformArtifactVerifyLKGRequest, principal model.Principal, guard *platformProducerReleaseGuard, proof *compilerInputActivationProof, pins []compilerInputPinBinding, trace *platformMutationTrace) (artifact model.PlatformArtifact, release model.PlatformArtifactRelease, message model.PlatformReleaseMessage, lkg *model.PlatformLKGSnapshot, err error) {
	// The proof must belong to this exact server-derived entry point, not an
	// unrelated artifact proof whose complete closure happens to be smaller.
	if !compilerInputProofHasLKGPromotionRoot(proof, releaseID, guard) {
		return artifact, release, message, nil, ErrInvalidInput
	}
	err = s.consumePreparedPublicationInput(ctx, guard, proof, pins, func(ctx context.Context, tx *sql.Tx) error {
		if guard != nil {
			if err := pgLockPublicationAdmissionPolicy(ctx, tx, guard); err != nil {
				return err
			}
		}
		advancePlatformMutationTrace(ctx, "admission-read-publication-scope")
		release, err := pgGetPlatformArtifactRelease(ctx, tx, releaseID, false)
		if err != nil {
			return mapDBErr(err)
		}
		return pgLockPublicationAdmissionScope(ctx, tx, release.ScopeKey, true, guard != nil, "admission-output-scope-lock")
	}, func(ctx context.Context, tx *sql.Tx) error {
		var innerErr error
		artifact, release, message, lkg, innerErr = s.pgVerifyPlatformArtifactReleaseLKGInTransaction(ctx, tx, releaseID, req, principal, guard, trace)
		return innerErr
	})
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	return artifact, release, message, lkg, nil
}

func (s *Store) pgVerifyPlatformArtifactReleaseLKGInTransaction(ctx context.Context, tx *sql.Tx, releaseID string, req model.PlatformArtifactVerifyLKGRequest, principal model.Principal, guard *platformProducerReleaseGuard, trace *platformMutationTrace) (resultArtifact model.PlatformArtifact, resultRelease model.PlatformArtifactRelease, resultMessage model.PlatformReleaseMessage, resultLKG *model.PlatformLKGSnapshot, resultErr error) {
	// Producer/scope locks precede the barrier, pins and graph tuples in the
	// owning transaction; reacquiring them here is harmless. Never fetch
	// archives, restore inputs or commit independently in this callback.
	trace.advance("producer-authority")
	if guard != nil {
		if err := pgLockProducerPolicy(ctx, tx, guard); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}

	trace.advance("read-release")
	releaseSnapshot, err := pgGetPlatformArtifactRelease(ctx, tx, releaseID, false)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, mapDBErr(err)
	}
	// Serialize all verified recovery pointers in this scope and exclude
	// heartbeat/topology/publication writers until the evidence is committed.
	trace.advance("scope-lock")
	if err = pgLockPromotionScope(ctx, tx, releaseSnapshot.ScopeKey, true); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	// Release/rollback transactions lock LKG -> lane -> active release. Keep the
	// same order here so verification cannot deadlock with a newer release.
	trace.advance("read-current-lkg")
	currentLKG, err := s.pgGetVerifiedPlatformLKGForUpdate(ctx, tx, releaseSnapshot.ArtifactKind, releaseSnapshot.ScopeKey, time.Now().UTC())
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	trace.advance("read-lane")
	lane, err := pgGetPlatformReleaseLaneForUpdate(ctx, tx, releaseSnapshot.LaneKey)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	trace.advance("read-release")
	release, err := pgGetPlatformArtifactRelease(ctx, tx, releaseID, true)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, mapDBErr(err)
	}
	if release.ArtifactKind == model.PlatformArtifactKindHostedPathProposal || release.Status != model.PlatformArtifactReleaseStatusActive ||
		release.LaneKey != releaseSnapshot.LaneKey ||
		release.ArtifactKind != releaseSnapshot.ArtifactKind ||
		release.ScopeKey != releaseSnapshot.ScopeKey {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
	}
	if lane.Frozen || lane.ActiveReleaseID != release.ID || lane.FencingToken != release.FencingToken {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
	}
	requestEvidenceHash := platformsafety.VerificationEvidenceHash(req)
	if release.VerificationState == model.PlatformArtifactVerificationStateVerified {
		if currentLKG != nil &&
			currentLKG.Generation == release.Generation &&
			currentLKG.VerifiedByReleaseID == release.ID &&
			currentLKG.VerificationEvidenceHash == requestEvidenceHash {
			trace.advance("read-artifact")
			artifact, err := pgGetPlatformArtifactForUpdate(ctx, tx, release.ArtifactID, false)
			if err != nil {
				return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, mapDBErr(err)
			}
			message, err := pgGetLatestPlatformReleaseMessage(ctx, tx, release.ID)
			if err != nil {
				return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
			}
			return artifact, release, message, currentLKG, nil
		}
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
	}
	trace.advance("read-artifact")
	artifact, err := pgGetPlatformArtifactForUpdate(ctx, tx, release.ArtifactID, false)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, mapDBErr(err)
	}
	trace.advance("producer-guard")
	if err := s.pgProducerReleaseGuard(ctx, tx, artifact, model.PlatformArtifactReleaseRequest{ReleaseChannel: release.ReleaseChannel}, principal, guard); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}

	trace.advance("artifact-integrity")
	if decision := platformsafety.EvaluateArtifactIntegrity(artifact, s.platformArtifactSigningKeyring()); !decision.Pass {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
	}
	trace.advance("lkg-policy")
	if decision := platformsafety.EvaluateLKGPromotion(release, req, currentLKG != nil); !decision.Pass {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
	}
	now := time.Now().UTC()
	var memberSnapshots []model.PlatformLKGSnapshot
	var recoveryState *storeProjection
	if artifact.ArtifactKind == model.PlatformArtifactKindReleaseSet {
		trace.advance("verification-snapshot")
		state, err := s.pgFullReleaseSetSnapshot(ctx, tx, artifact)
		if err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
		policy, err := pgGetPlatformArtifactByGenerationForUpdate(ctx, tx, model.PlatformArtifactKindPolicySnapshot, artifact.ScopeKey, artifact.Metadata["policy_generation"])
		if err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrConflict
		}
		state.PlatformArtifacts = append(state.PlatformArtifacts, policy)
		recoveryState = state
		trace.advance("verify-members")
		members, err := trafficLKGMembers(state, artifact, release, s.platformArtifactSigningKeyring(), now)
		if err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
		trace.advance("sign-members")
		memberSnapshots, err = buildTrafficMemberLKGs(members, release.ID, requestEvidenceHash, now, s.platformArtifactSigningKeyring())
		if err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}
	trace.advance("sign-lkg")
	snapshot, err := buildPlatformLKGSnapshot(
		artifact,
		release.ID,
		requestEvidenceHash,
		now,
		s.platformArtifactSigningKeyring(),
	)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	trace.advance("persist-lkg")
	if currentLKG != nil {
		trace.advance("persist-release")
		if err := pgInsertPlatformLKGHistorySnapshot(ctx, tx, *currentLKG); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}
	trace.advance("persist-release")
	if err := pgInsertPlatformLKGHistorySnapshot(ctx, tx, snapshot); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	lkg, err := pgUpsertPlatformLKGSnapshot(ctx, tx, snapshot)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	for _, member := range memberSnapshots {
		previous, readErr := pgGetPlatformLKGForUpdate(ctx, tx, member.ArtifactKind, member.ScopeKey)
		if readErr != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, readErr
		}
		if previous != nil {
			if err = pgInsertPlatformLKGHistorySnapshot(ctx, tx, *previous); err != nil {
				return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
			}
		}
		if err = pgInsertPlatformLKGHistorySnapshot(ctx, tx, member); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
		if _, err = pgUpsertPlatformLKGSnapshot(ctx, tx, member); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}
	release.VerificationState = model.PlatformArtifactVerificationStateVerified
	release.VerificationEvidence = platformsafety.VerificationEvidenceMap(req)
	release.VerifiedLKGGeneration = artifact.Generation
	release.ServingUnverifiedGeneration = ""
	release.VerifiedAt = &now
	release.Version++
	release.UpdatedAt = now
	release, err = pgUpdatePlatformArtifactReleaseVerification(ctx, tx, release)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	message := buildPlatformReleaseMessage(artifact, release, model.PlatformReleaseMessageTypeVerifiedLKG, now)
	if _, err := pgInsertPlatformReleaseMessage(ctx, tx, message); err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	if recoveryState != nil {
		if _, err := trafficLKGMembers(recoveryState, artifact, release, s.platformArtifactSigningKeyring(), time.Now().UTC()); err != nil {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
		}
	}
	trace.advance("admission-commit")
	return artifact, release, message, &lkg, nil
}

func pgGetPlatformArtifactByGenerationForUpdate(ctx context.Context, db platformStateDB, kind, scopeKey, generation string) (model.PlatformArtifact, error) {
	return scanPlatformArtifact(db.QueryRowContext(ctx, `
SELECT id, artifact_kind, scope_key, scope_json, schema_version, generation, generation_sequence, status, content_hash,
	fugue_platform_artifact_body(content_hash, content_json), validation_results_json, compatibility_floor, metadata_json,
	created_by_type, created_by_id, provenance_json, created_at, updated_at
FROM fugue_platform_artifacts
WHERE artifact_kind = $1 AND scope_key = $2 AND generation = $3
LIMIT 1
FOR UPDATE`, kind, scopeKey, generation))
}

func pgNextPlatformReleaseLane(ctx context.Context, db platformStateDB, kind, scopeKey, channel string, now time.Time) (model.PlatformReleaseLane, error) {
	laneKey := platformsafety.ReleaseLaneKey(kind, scopeKey, channel)
	lane, err := scanPlatformReleaseLane(db.QueryRowContext(ctx, `
INSERT INTO fugue_platform_release_lanes (
	lane_key, artifact_kind, scope_key, release_channel, fencing_token, version,
	active_release_id, frozen, freeze_reason, updated_at
) VALUES ($1, $2, $3, $4, 1, 1, '', FALSE, '', $5)
ON CONFLICT (lane_key) DO UPDATE SET
	fencing_token = fugue_platform_release_lanes.fencing_token + 1,
	version = fugue_platform_release_lanes.version + 1,
	updated_at = EXCLUDED.updated_at
WHERE fugue_platform_release_lanes.frozen = FALSE
RETURNING lane_key, artifact_kind, scope_key, release_channel, fencing_token, version,
	active_release_id, frozen, freeze_reason, updated_at`,
		laneKey, kind, scopeKey, channel, now))
	if err != nil {
		if mapDBErr(err) == ErrNotFound {
			return model.PlatformReleaseLane{}, ErrConflict
		}
		return model.PlatformReleaseLane{}, mapDBErr(err)
	}
	return lane, nil
}

func pgActivePlatformReleaseGenerationSequence(
	ctx context.Context,
	db platformStateDB,
	lane model.PlatformReleaseLane,
) (int64, error) {
	if strings.TrimSpace(lane.ActiveReleaseID) == "" {
		return 0, nil
	}
	release, err := pgGetPlatformArtifactRelease(ctx, db, lane.ActiveReleaseID, true)
	if err != nil {
		return 0, err
	}
	if release.Status != model.PlatformArtifactReleaseStatusActive ||
		release.LaneKey != lane.LaneKey {
		return 0, ErrConflict
	}
	artifact, err := pgGetPlatformArtifactForUpdate(ctx, db, release.ArtifactID, false)
	if err != nil {
		return 0, mapDBErr(err)
	}
	return artifact.GenerationSequence, nil
}

func pgSetPlatformReleaseLaneActive(ctx context.Context, db platformStateDB, laneKey, releaseID string, fencingToken int64, now time.Time) error {
	result, err := db.ExecContext(ctx, `
UPDATE fugue_platform_release_lanes
SET active_release_id = $2, updated_at = $4
WHERE lane_key = $1 AND fencing_token = $3 AND frozen = FALSE`,
		laneKey, releaseID, fencingToken, now)
	if err != nil {
		return mapDBErr(err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return ErrConflict
	}
	return nil
}

func pgGetPlatformReleaseLaneForUpdate(ctx context.Context, db platformStateDB, laneKey string) (model.PlatformReleaseLane, error) {
	lane, err := scanPlatformReleaseLane(db.QueryRowContext(ctx, `
SELECT lane_key, artifact_kind, scope_key, release_channel, fencing_token, version,
	active_release_id, frozen, freeze_reason, updated_at
FROM fugue_platform_release_lanes
WHERE lane_key = $1
FOR UPDATE`, laneKey))
	if err != nil {
		return model.PlatformReleaseLane{}, mapDBErr(err)
	}
	return lane, nil
}

func pgGetPlatformArtifactRelease(ctx context.Context, db platformStateDB, releaseID string, forUpdate bool) (model.PlatformArtifactRelease, error) {
	query := `
SELECT id, artifact_id, artifact_kind, scope_key, scope_json, generation,
	release_channel, status, lane_key, fencing_token, version, idempotency_key,
	candidate_generation, serving_unverified_generation, verified_lkg_generation,
	pinned_rollback_generation, verification_state, verification_evidence_json, verified_at,
		rollback_target_generation, canary_rule_ref, override_mode, override_expires_at,
		bypassed_invariants_json, reason,
	released_by_type, released_by_id, released_at, created_at, updated_at
FROM fugue_platform_artifact_releases
WHERE id = $1`
	if forUpdate {
		query += " FOR UPDATE"
	}
	release, err := scanPlatformArtifactRelease(db.QueryRowContext(ctx, query, releaseID))
	if err != nil {
		return model.PlatformArtifactRelease{}, mapDBErr(err)
	}
	return release, nil
}

func pgGetPlatformArtifactReleaseByIdempotency(ctx context.Context, db platformStateDB, laneKey, idempotencyKey string) (model.PlatformArtifactRelease, bool, error) {
	release, err := scanPlatformArtifactRelease(db.QueryRowContext(ctx, `
SELECT id, artifact_id, artifact_kind, scope_key, scope_json, generation,
	release_channel, status, lane_key, fencing_token, version, idempotency_key,
	candidate_generation, serving_unverified_generation, verified_lkg_generation,
	pinned_rollback_generation, verification_state, verification_evidence_json, verified_at,
		rollback_target_generation, canary_rule_ref, override_mode, override_expires_at,
		bypassed_invariants_json, reason,
	released_by_type, released_by_id, released_at, created_at, updated_at
FROM fugue_platform_artifact_releases
WHERE lane_key = $1 AND idempotency_key = $2
LIMIT 1`, laneKey, strings.TrimSpace(idempotencyKey)))
	if err != nil {
		if mapDBErr(err) == ErrNotFound {
			return model.PlatformArtifactRelease{}, false, nil
		}
		return model.PlatformArtifactRelease{}, false, mapDBErr(err)
	}
	return release, true, nil
}

const pgLatestPlatformReleaseMessageSQL = `
SELECT id, release_id, artifact_id, artifact_kind, scope_key, scope_json, generation,
	release_channel, message_type, created_at, expires_at, ack_count
FROM fugue_platform_release_messages
WHERE release_id = $1
ORDER BY created_at DESC, id ASC
LIMIT 1`

func pgGetLatestPlatformReleaseMessage(ctx context.Context, db platformStateDB, releaseID string) (model.PlatformReleaseMessage, error) {
	message, err := scanPlatformReleaseMessage(db.QueryRowContext(ctx, pgLatestPlatformReleaseMessageSQL, releaseID))
	if err != nil {
		return model.PlatformReleaseMessage{}, mapDBErr(err)
	}
	return message, nil
}

func pgGetPlatformLKGForUpdate(ctx context.Context, db platformStateDB, kind, scopeKey string) (*model.PlatformLKGSnapshot, error) {
	snapshot, err := scanPlatformLKGSnapshot(db.QueryRowContext(ctx, `
SELECT id, artifact_id, artifact_kind, scope_key, scope_json, schema_version,
	generation, generation_sequence, content_hash, artifact_provenance_json,
	verified_by_release_id, verification_evidence_hash, snapshot_provenance_json,
	expires_at, created_at, updated_at
FROM fugue_platform_lkg_snapshots
WHERE artifact_kind = $1 AND scope_key = $2
LIMIT 1
FOR UPDATE`, kind, scopeKey))
	if err != nil {
		if mapDBErr(err) == ErrNotFound {
			return nil, nil
		}
		return nil, mapDBErr(err)
	}
	return &snapshot, nil
}

func (s *Store) pgGetVerifiedPlatformLKGForUpdate(
	ctx context.Context,
	db platformStateDB,
	kind string,
	scopeKey string,
	now time.Time,
) (*model.PlatformLKGSnapshot, error) {
	snapshot, err := pgGetPlatformLKGForUpdate(ctx, db, kind, scopeKey)
	if err != nil || snapshot == nil {
		return snapshot, err
	}
	artifact, err := pgGetPlatformArtifactForUpdate(ctx, db, snapshot.ArtifactID, false)
	if err != nil {
		if mapDBErr(err) == ErrNotFound {
			return nil, nil
		}
		return nil, mapDBErr(err)
	}
	if !platformLKGSnapshotMatchesArtifact(*snapshot, artifact, now, s.platformArtifactSigningKeyring()) {
		return nil, nil
	}
	return snapshot, nil
}

func pgUpdatePlatformArtifactReleaseVerification(ctx context.Context, db platformStateDB, release model.PlatformArtifactRelease) (model.PlatformArtifactRelease, error) {
	evidenceJSON, err := marshalJSON(release.VerificationEvidence)
	if err != nil {
		return model.PlatformArtifactRelease{}, err
	}
	out, err := scanPlatformArtifactRelease(db.QueryRowContext(ctx, `
UPDATE fugue_platform_artifact_releases
SET serving_unverified_generation = $2,
	verified_lkg_generation = $3,
	verification_state = $4,
	verification_evidence_json = $5::jsonb,
	verified_at = $6,
	version = $7,
	updated_at = $8
WHERE id = $1 AND fencing_token = $9 AND status = $10
RETURNING id, artifact_id, artifact_kind, scope_key, scope_json, generation,
	release_channel, status, lane_key, fencing_token, version, idempotency_key,
	candidate_generation, serving_unverified_generation, verified_lkg_generation,
	pinned_rollback_generation, verification_state, verification_evidence_json, verified_at,
		rollback_target_generation, canary_rule_ref, override_mode, override_expires_at,
		bypassed_invariants_json, reason,
	released_by_type, released_by_id, released_at, created_at, updated_at`,
		release.ID,
		release.ServingUnverifiedGeneration,
		release.VerifiedLKGGeneration,
		release.VerificationState,
		evidenceJSON,
		release.VerifiedAt,
		release.Version,
		release.UpdatedAt,
		release.FencingToken,
		model.PlatformArtifactReleaseStatusActive))
	if err != nil {
		return model.PlatformArtifactRelease{}, mapDBErr(err)
	}
	return out, nil
}

func pgSupersedePlatformReleases(ctx context.Context, db platformStateDB, kind, scopeKey, channel string, now time.Time) error {
	_, err := db.ExecContext(ctx, `
UPDATE fugue_platform_artifact_releases
SET status = $5, updated_at = $6
WHERE artifact_kind = $1 AND scope_key = $2 AND release_channel = $3 AND status = $4`,
		kind, scopeKey, channel, model.PlatformArtifactReleaseStatusActive, model.PlatformArtifactReleaseStatusSuperseded, now)
	return mapDBErr(err)
}

func pgInsertPlatformArtifactRelease(ctx context.Context, db platformStateDB, release model.PlatformArtifactRelease) (model.PlatformArtifactRelease, error) {
	scopeJSON, err := marshalJSON(release.Scope)
	if err != nil {
		return model.PlatformArtifactRelease{}, err
	}
	verificationEvidenceJSON, err := marshalJSON(release.VerificationEvidence)
	if err != nil {
		return model.PlatformArtifactRelease{}, err
	}
	bypassedInvariantsJSON, err := marshalJSON(release.BypassedInvariants)
	if err != nil {
		return model.PlatformArtifactRelease{}, err
	}
	out, err := scanPlatformArtifactRelease(db.QueryRowContext(ctx, `
INSERT INTO fugue_platform_artifact_releases (
	id, artifact_id, artifact_kind, scope_key, scope_json, generation,
	release_channel, status, lane_key, fencing_token, version, idempotency_key,
	candidate_generation, serving_unverified_generation, verified_lkg_generation,
	pinned_rollback_generation, verification_state, verification_evidence_json, verified_at,
		rollback_target_generation, canary_rule_ref, override_mode, override_expires_at,
		bypassed_invariants_json, reason,
		released_by_type, released_by_id, released_at, created_at, updated_at
	) VALUES (
		$1, $2, $3, $4, $5::jsonb, $6,
		$7, $8, $9, $10, $11, $12,
		$13, $14, $15,
		$16, $17, $18::jsonb, $19,
		$20, $21, $22, $23, $24::jsonb, $25,
		$26, $27, $28, $29, $30
	) RETURNING id, artifact_id, artifact_kind, scope_key, scope_json, generation,
		release_channel, status, lane_key, fencing_token, version, idempotency_key,
		candidate_generation, serving_unverified_generation, verified_lkg_generation,
		pinned_rollback_generation, verification_state, verification_evidence_json, verified_at,
		rollback_target_generation, canary_rule_ref, override_mode, override_expires_at,
		bypassed_invariants_json, reason,
		released_by_type, released_by_id, released_at, created_at, updated_at`,
		release.ID, release.ArtifactID, release.ArtifactKind, release.ScopeKey, scopeJSON, release.Generation,
		release.ReleaseChannel, release.Status, release.LaneKey, release.FencingToken, release.Version, release.IdempotencyKey,
		release.CandidateGeneration, release.ServingUnverifiedGeneration, release.VerifiedLKGGeneration,
		release.PinnedRollbackGeneration, release.VerificationState, verificationEvidenceJSON, release.VerifiedAt,
		release.RollbackTargetGeneration, release.CanaryRuleRef, release.OverrideMode, release.OverrideExpiresAt,
		bypassedInvariantsJSON, release.Reason,
		release.ReleasedByType, release.ReleasedByID, release.ReleasedAt, release.CreatedAt, release.UpdatedAt))
	if err != nil {
		return model.PlatformArtifactRelease{}, mapDBErr(err)
	}
	return out, nil
}

func (s *Store) pgAppendPlatformSafetyOverrideAuditEventTx(
	ctx context.Context,
	tx *sql.Tx,
	release model.PlatformArtifactRelease,
	messageType string,
) error {
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_security_audit_chain_state (chain_id, last_sequence, last_hash, updated_at)
VALUES ($1, 0, '', $2)
ON CONFLICT (chain_id) DO NOTHING`,
		platformsafety.PlatformSafetyAuditChainID,
		release.CreatedAt,
	); err != nil {
		return fmt.Errorf("initialize platform safety audit chain: %w", err)
	}
	var sequence int64
	var previousHash string
	if err := tx.QueryRowContext(ctx, `
SELECT last_sequence, last_hash
FROM fugue_security_audit_chain_state
WHERE chain_id = $1
FOR UPDATE`,
		platformsafety.PlatformSafetyAuditChainID,
	).Scan(&sequence, &previousHash); err != nil {
		return fmt.Errorf("lock platform safety audit chain: %w", err)
	}
	sequence++
	event, err := buildPlatformSafetyOverrideAuditEvent(
		release,
		messageType,
		sequence,
		previousHash,
		s.platformArtifactSigningKeyring(),
	)
	if err != nil {
		return err
	}
	if err := s.pgAppendAuditEventTx(ctx, tx, event); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `
UPDATE fugue_security_audit_chain_state
SET last_sequence = $2, last_hash = $3, updated_at = $4
WHERE chain_id = $1 AND last_sequence = $5`,
		platformsafety.PlatformSafetyAuditChainID,
		event.ChainSequence,
		event.EventHash,
		event.CreatedAt,
		event.ChainSequence-1,
	)
	if err != nil {
		return fmt.Errorf("advance platform safety audit chain: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("inspect platform safety audit chain advance: %w", err)
	}
	if affected != 1 {
		return ErrConflict
	}
	return nil
}

func pgInsertPlatformReleaseMessage(ctx context.Context, db platformStateDB, message model.PlatformReleaseMessage) (model.PlatformReleaseMessage, error) {
	scopeJSON, err := marshalJSON(message.Scope)
	if err != nil {
		return model.PlatformReleaseMessage{}, err
	}
	out, err := scanPlatformReleaseMessage(db.QueryRowContext(ctx, `
INSERT INTO fugue_platform_release_messages (
	id, release_id, artifact_id, artifact_kind, scope_key, scope_json, generation,
	release_channel, message_type, created_at, expires_at, ack_count
) VALUES (
	$1, $2, $3, $4, $5, $6::jsonb, $7,
	$8, $9, $10, $11, $12
) RETURNING id, release_id, artifact_id, artifact_kind, scope_key, scope_json, generation,
	release_channel, message_type, created_at, expires_at, ack_count`,
		message.ID, message.ReleaseID, message.ArtifactID, message.ArtifactKind, message.ScopeKey, scopeJSON, message.Generation,
		message.ReleaseChannel, message.MessageType, message.CreatedAt, message.ExpiresAt, message.AckCount))
	if err != nil {
		return model.PlatformReleaseMessage{}, mapDBErr(err)
	}
	return out, nil
}

func pgUpsertPlatformLKGSnapshot(ctx context.Context, db platformStateDB, snapshot model.PlatformLKGSnapshot) (model.PlatformLKGSnapshot, error) {
	scopeJSON, err := marshalJSON(snapshot.Scope)
	if err != nil {
		return model.PlatformLKGSnapshot{}, err
	}
	artifactProvenanceJSON, err := marshalJSON(snapshot.ArtifactProvenance)
	if err != nil {
		return model.PlatformLKGSnapshot{}, err
	}
	snapshotProvenanceJSON, err := marshalJSON(snapshot.SnapshotProvenance)
	if err != nil {
		return model.PlatformLKGSnapshot{}, err
	}
	out, err := scanPlatformLKGSnapshot(db.QueryRowContext(ctx, `
INSERT INTO fugue_platform_lkg_snapshots (
	id, artifact_id, artifact_kind, scope_key, scope_json, schema_version,
	generation, generation_sequence, content_hash, artifact_provenance_json,
	verified_by_release_id, verification_evidence_hash, snapshot_provenance_json,
	expires_at, created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5::jsonb, $6,
	$7, $8, $9, $10::jsonb,
	$11, $12, $13::jsonb,
	$14, $15, $16
) ON CONFLICT (artifact_kind, scope_key) DO UPDATE SET
	id = EXCLUDED.id,
	artifact_id = EXCLUDED.artifact_id,
	scope_json = EXCLUDED.scope_json,
	schema_version = EXCLUDED.schema_version,
	generation = EXCLUDED.generation,
	generation_sequence = EXCLUDED.generation_sequence,
	content_hash = EXCLUDED.content_hash,
	artifact_provenance_json = EXCLUDED.artifact_provenance_json,
	verified_by_release_id = EXCLUDED.verified_by_release_id,
	verification_evidence_hash = EXCLUDED.verification_evidence_hash,
	snapshot_provenance_json = EXCLUDED.snapshot_provenance_json,
	expires_at = EXCLUDED.expires_at,
	created_at = EXCLUDED.created_at,
	updated_at = EXCLUDED.updated_at
RETURNING id, artifact_id, artifact_kind, scope_key, scope_json, schema_version,
	generation, generation_sequence, content_hash, artifact_provenance_json,
	verified_by_release_id, verification_evidence_hash, snapshot_provenance_json,
	expires_at, created_at, updated_at`,
		snapshot.ID, snapshot.ArtifactID, snapshot.ArtifactKind, snapshot.ScopeKey, scopeJSON, snapshot.SchemaVersion,
		snapshot.Generation, snapshot.GenerationSequence, snapshot.ContentHash, artifactProvenanceJSON,
		snapshot.VerifiedByReleaseID, snapshot.VerificationEvidenceHash, snapshotProvenanceJSON,
		snapshot.ExpiresAt, snapshot.CreatedAt, snapshot.UpdatedAt))
	if err != nil {
		return model.PlatformLKGSnapshot{}, mapDBErr(err)
	}
	return out, nil
}

func pgInsertPlatformLKGHistorySnapshot(ctx context.Context, db platformStateDB, snapshot model.PlatformLKGSnapshot) error {
	scopeJSON, err := marshalJSON(snapshot.Scope)
	if err != nil {
		return err
	}
	artifactProvenanceJSON, err := marshalJSON(snapshot.ArtifactProvenance)
	if err != nil {
		return err
	}
	snapshotProvenanceJSON, err := marshalJSON(snapshot.SnapshotProvenance)
	if err != nil {
		return err
	}
	result, err := db.ExecContext(ctx, `
INSERT INTO fugue_platform_lkg_snapshot_history (
	id, artifact_id, artifact_kind, scope_key, scope_json, schema_version,
	generation, generation_sequence, content_hash, artifact_provenance_json,
	verified_by_release_id, verification_evidence_hash, snapshot_provenance_json,
	expires_at, created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5::jsonb, $6,
	$7, $8, $9, $10::jsonb,
	$11, $12, $13::jsonb,
	$14, $15, $16
) ON CONFLICT (id) DO NOTHING`,
		snapshot.ID, snapshot.ArtifactID, snapshot.ArtifactKind, snapshot.ScopeKey, scopeJSON, snapshot.SchemaVersion,
		snapshot.Generation, snapshot.GenerationSequence, snapshot.ContentHash, artifactProvenanceJSON,
		snapshot.VerifiedByReleaseID, snapshot.VerificationEvidenceHash, snapshotProvenanceJSON,
		snapshot.ExpiresAt, snapshot.CreatedAt, snapshot.UpdatedAt)
	if err != nil {
		return mapDBErr(err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 1 {
		return nil
	}
	existing, err := scanPlatformLKGSnapshot(db.QueryRowContext(ctx, `
SELECT id, artifact_id, artifact_kind, scope_key, scope_json, schema_version,
	generation, generation_sequence, content_hash, artifact_provenance_json,
	verified_by_release_id, verification_evidence_hash, snapshot_provenance_json,
	expires_at, created_at, updated_at
FROM fugue_platform_lkg_snapshot_history
WHERE id = $1
LIMIT 1`, snapshot.ID))
	if err != nil {
		return mapDBErr(err)
	}
	if !platformLKGHistorySnapshotEquivalent(existing, snapshot) {
		return ErrConflict
	}
	return nil
}

func platformLKGHistorySnapshotEquivalent(existing, candidate model.PlatformLKGSnapshot) bool {
	return existing.ID == candidate.ID &&
		existing.ArtifactID == candidate.ArtifactID &&
		existing.ArtifactKind == candidate.ArtifactKind &&
		existing.Scope == candidate.Scope &&
		existing.ScopeKey == candidate.ScopeKey &&
		existing.SchemaVersion == candidate.SchemaVersion &&
		existing.Generation == candidate.Generation &&
		existing.GenerationSequence == candidate.GenerationSequence &&
		existing.ContentHash == candidate.ContentHash &&
		platformArtifactProvenanceEquivalent(existing.ArtifactProvenance, candidate.ArtifactProvenance) &&
		existing.VerifiedByReleaseID == candidate.VerifiedByReleaseID &&
		existing.VerificationEvidenceHash == candidate.VerificationEvidenceHash &&
		platformArtifactProvenanceEquivalent(existing.SnapshotProvenance, candidate.SnapshotProvenance) &&
		existing.ExpiresAt.Equal(candidate.ExpiresAt) &&
		existing.CreatedAt.Equal(candidate.CreatedAt) &&
		existing.UpdatedAt.Equal(candidate.UpdatedAt)
}

func platformArtifactProvenanceEquivalent(existing, candidate model.PlatformArtifactProvenance) bool {
	return existing.Issuer == candidate.Issuer &&
		existing.KeyID == candidate.KeyID &&
		existing.Algorithm == candidate.Algorithm &&
		existing.Signature == candidate.Signature &&
		existing.SignedAt.Equal(candidate.SignedAt)
}

func (s *Store) pgGetActivePlatformArtifactWithReader(ctx context.Context, kind, scopeKey, channel string, read func(string) (model.PlatformArtifact, error)) (model.PlatformArtifact, model.PlatformArtifactRelease, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	release, err := scanPlatformArtifactRelease(s.db.QueryRowContext(ctx, `
SELECT id, artifact_id, artifact_kind, scope_key, scope_json, generation,
	release_channel, status, lane_key, fencing_token, version, idempotency_key,
	candidate_generation, serving_unverified_generation, verified_lkg_generation,
	pinned_rollback_generation, verification_state, verification_evidence_json, verified_at,
		rollback_target_generation, canary_rule_ref, override_mode, override_expires_at,
		bypassed_invariants_json, reason,
	released_by_type, released_by_id, released_at, created_at, updated_at
FROM fugue_platform_artifact_releases
WHERE artifact_kind = $1 AND scope_key = $2 AND release_channel = $3 AND status = $4
ORDER BY released_at DESC, id ASC
LIMIT 1`, kind, scopeKey, channel, model.PlatformArtifactReleaseStatusActive))
	if err != nil {
		if mapDBErr(err) == ErrNotFound {
			return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, false, nil
		}
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, false, mapDBErr(err)
	}
	var artifact model.PlatformArtifact
	if read != nil {
		artifact, err = read(release.ArtifactID)
	} else {
		artifact, err = s.pgReadPlatformArtifact(ctx, release.ArtifactID)
	}
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, false, mapDBErr(err)
	}
	return artifact, release, true, nil
}

// Compare the complete stored JSON scope as well as the fields this binary
// understands. A newer scope field must not disappear during decoding.
type rollbackScopeRow struct {
	*sql.Rows
	exact bool
}

func (r *rollbackScopeRow) Scan(fields ...any) error {
	return r.Rows.Scan(append(fields, &r.exact)...)
}

func (s *Store) pgCurrentFullRollbackMessage(ctx context.Context, expected model.PlatformArtifactRelease) (*model.PlatformReleaseMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer tx.Rollback()
	var id, artifact, generation string
	var fence, version int64
	var releasedAt time.Time
	var scopeJSON []byte
	err = tx.QueryRowContext(ctx, `
SELECT id, artifact_id, generation, fencing_token, version, released_at, scope_json
FROM fugue_platform_artifact_releases
WHERE artifact_kind=$1 AND scope_key=$2 AND release_channel=$3 AND status=$4
ORDER BY released_at DESC, id ASC LIMIT 1`, expected.ArtifactKind, expected.ScopeKey, expected.ReleaseChannel, expected.Status).
		Scan(&id, &artifact, &generation, &fence, &version, &releasedAt, &scopeJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrConflict
	}
	if err != nil {
		return nil, mapDBErr(err)
	}
	var scope model.PlatformArtifactScope
	if err := json.Unmarshal(scopeJSON, &scope); err != nil {
		return nil, err
	}
	if id != expected.ID || artifact != expected.ArtifactID || generation != expected.Generation || fence != expected.FencingToken ||
		version != expected.Version || scope != expected.Scope || !releasedAt.Equal(expected.ReleasedAt) {
		return nil, ErrConflict
	}
	rows, err := tx.QueryContext(ctx, `
SELECT id, release_id, artifact_id, artifact_kind, scope_key, scope_json, generation,
	release_channel, message_type, created_at, expires_at, ack_count, scope_json=$9::jsonb
FROM fugue_platform_release_messages
WHERE release_id=$1 AND artifact_id=$2 AND artifact_kind=$3 AND scope_key=$4 AND generation=$5
  AND release_channel=$6 AND message_type=$7 AND created_at=$8
ORDER BY id LIMIT 2`, id, artifact, expected.ArtifactKind, expected.ScopeKey, generation, expected.ReleaseChannel, model.PlatformReleaseMessageTypeRollback, releasedAt, string(scopeJSON))
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	var result *model.PlatformReleaseMessage
	for rows.Next() {
		row := &rollbackScopeRow{Rows: rows}
		msg, err := scanPlatformReleaseMessage(row)
		if err != nil {
			return nil, err
		}
		if result != nil || !row.exact || msg.Scope != scope || msg.ID == "" {
			return nil, ErrConflict
		}
		result = &msg
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return nil, mapDBErr(err)
	}
	return result, nil
}

func (s *Store) pgListPlatformReleaseMessages(kind, scopeKey string, since time.Time, limit int) ([]model.PlatformReleaseMessage, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if limit <= 0 {
		limit = 50
	}
	args := []any{kind, scopeKey}
	query := `SELECT id, release_id, artifact_id, artifact_kind, scope_key, scope_json, generation,
	release_channel, message_type, created_at, expires_at, ack_count
FROM fugue_platform_release_messages
WHERE artifact_kind = $1 AND scope_key = $2`
	if !since.IsZero() {
		args = append(args, since)
		query += " AND created_at > $" + formatStoreArgIndex(len(args))
	}
	args = append(args, limit)
	query += " ORDER BY created_at DESC, id ASC LIMIT $" + formatStoreArgIndex(len(args))
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	messages := []model.PlatformReleaseMessage{}
	for rows.Next() {
		message, err := scanPlatformReleaseMessage(rows)
		if err != nil {
			return nil, err
		}
		messages = append(messages, message)
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	return messages, nil
}

func (s *Store) pgCreatePlatformExpectedConsumerSet(set model.PlatformExpectedConsumerSet) (model.PlatformExpectedConsumerSet, error) {
	raw, err := json.Marshal(set)
	if err != nil || len(raw) > compilerInputHotArtifactBytes {
		return model.PlatformExpectedConsumerSet{}, ErrInvalidInput
	}
	var intentSet model.PlatformExpectedConsumerSet
	if err := json.Unmarshal(raw, &intentSet); err != nil {
		return model.PlatformExpectedConsumerSet{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	proof, pins, err := s.prepareCompilerInputConsumer(ctx, compilerInputConsumerIntent{prospective: &intentSet, expectedID: intentSet.ID, bytes: len(raw)})
	if err != nil {
		return model.PlatformExpectedConsumerSet{}, err
	}
	var out model.PlatformExpectedConsumerSet
	err = s.consumePreparedCompilerInput(ctx, proof, pins, false, func(ctx context.Context, tx *sql.Tx) error {
		return pgLockPromotionScope(ctx, tx, intentSet.ScopeKey, false)
	}, func(ctx context.Context, tx *sql.Tx) error {
		if err := s.validateHostedRouteTLSExpectations(pgDNSRouteSourceReader(ctx, tx), intentSet); err != nil {
			return err
		}
		out, err = pgInsertPlatformExpectedConsumerSet(ctx, tx, intentSet)
		return err
	})
	return out, err
}

func pgInsertPlatformExpectedConsumerSet(ctx context.Context, db platformStateDB, set model.PlatformExpectedConsumerSet) (model.PlatformExpectedConsumerSet, error) {
	scopeJSON, err := marshalJSON(set.Scope)
	if err != nil {
		return model.PlatformExpectedConsumerSet{}, err
	}
	consumersJSON, err := marshalJSON(set.Consumers)
	if err != nil {
		return model.PlatformExpectedConsumerSet{}, err
	}
	out, err := scanPlatformExpectedConsumerSet(db.QueryRowContext(ctx, `
INSERT INTO fugue_platform_expected_consumer_sets (
	id, release_set_id, artifact_release_id, artifact_kind, scope_key, scope_json,
	expected_generation, topology_revision, revision, requires_consumers,
	required_cardinality, optional_cardinality, heartbeat_deadline,
	convergence_deadline, consumers_json, created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5, $6::jsonb,
	$7, $8, $9, $10,
	$11, $12, $13,
	$14, $15::jsonb, $16, $17
)
RETURNING id, release_set_id, artifact_release_id, artifact_kind, scope_key, scope_json,
	expected_generation, topology_revision, revision, requires_consumers,
	required_cardinality, optional_cardinality, heartbeat_deadline,
	convergence_deadline, consumers_json, created_at, updated_at`,
		set.ID, set.ReleaseSetID, set.ArtifactReleaseID, set.ArtifactKind, set.ScopeKey, scopeJSON,
		set.ExpectedGeneration, set.TopologyRevision, set.Revision, set.RequiresConsumers,
		set.RequiredCardinality, set.OptionalCardinality, set.HeartbeatDeadline,
		set.ConvergenceDeadline, consumersJSON, set.CreatedAt, set.UpdatedAt,
	))
	if err != nil {
		return model.PlatformExpectedConsumerSet{}, err
	}
	return out, nil
}

func (s *Store) pgGetPlatformExpectedConsumerSet(ctx context.Context, id string) (model.PlatformExpectedConsumerSet, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	set, err := scanPlatformExpectedConsumerSet(s.db.QueryRowContext(ctx, `
SELECT id, release_set_id, artifact_release_id, artifact_kind, scope_key, scope_json,
	expected_generation, topology_revision, revision, requires_consumers,
	required_cardinality, optional_cardinality, heartbeat_deadline,
	convergence_deadline, consumers_json, created_at, updated_at
FROM fugue_platform_expected_consumer_sets
WHERE id = $1`, id))
	if err != nil {
		return model.PlatformExpectedConsumerSet{}, mapDBErr(err)
	}
	return set, nil
}

func (s *Store) pgListPlatformExpectedConsumerSets(ctx context.Context, filter model.PlatformExpectedConsumerSetFilter) ([]model.PlatformExpectedConsumerSet, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	query := `SELECT id, release_set_id, artifact_release_id, artifact_kind, scope_key, scope_json,
	expected_generation, topology_revision, revision, requires_consumers,
	required_cardinality, optional_cardinality, heartbeat_deadline,
	convergence_deadline, consumers_json, created_at, updated_at
FROM fugue_platform_expected_consumer_sets
WHERE TRUE`
	args := []any{}
	appendFilter := func(column string, value any) {
		args = append(args, value)
		query += " AND " + column + " = $" + formatStoreArgIndex(len(args))
	}
	if filter.ReleaseSetID != "" {
		appendFilter("release_set_id", filter.ReleaseSetID)
	}
	if filter.ArtifactReleaseID != "" {
		appendFilter("artifact_release_id", filter.ArtifactReleaseID)
	}
	if filter.ArtifactKind != "" {
		appendFilter("artifact_kind", filter.ArtifactKind)
	}
	if filter.ScopeKey != "" {
		appendFilter("scope_key", filter.ScopeKey)
	}
	query += " ORDER BY created_at DESC, revision DESC, id ASC"
	if filter.Limit > 0 {
		args = append(args, filter.Limit)
		query += " LIMIT $" + formatStoreArgIndex(len(args))
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	sets := []model.PlatformExpectedConsumerSet{}
	for rows.Next() {
		set, err := scanPlatformExpectedConsumerSet(rows)
		if err != nil {
			return nil, err
		}
		sets = append(sets, set)
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	return sets, nil
}

func (s *Store) pgUpsertPlatformConsumerHeartbeat(consumer model.PlatformConsumerInstance) (model.PlatformConsumerInstance, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	supportedKindsJSON, err := marshalJSON(consumer.SupportedKinds)
	if err != nil {
		return model.PlatformConsumerInstance{}, err
	}
	compatibilityCapabilitiesJSON, err := marshalJSON(consumer.CompatibilityCapabilities)
	if err != nil {
		return model.PlatformConsumerInstance{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.PlatformConsumerInstance{}, err
	}
	defer tx.Rollback()
	if err := pgLockPromotionScope(ctx, tx, consumer.ScopeKey, false); err != nil {
		return model.PlatformConsumerInstance{}, err
	}
	out, err := scanPlatformConsumerInstance(tx.QueryRowContext(ctx, `
INSERT INTO fugue_platform_consumer_instances (
	id, consumer_id, credential_id, token_id, component, node_id, artifact_kind, scope_key,
	release_set_id, expected_consumer_set_id, fencing_token, supported_kinds_json,
	protocol_version, schema_version, compatibility_capabilities_json,
	sequence, issued_at, nonce, generation_sequence, evidence_hash, identity_verified,
	desired_generation, actual_generation, candidate_generation, lkg_generation, apply_status, probe_status,
	serving_lkg, lkg_expired, last_error, last_heartbeat_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7, $8,
	$9, $10, $11, $12::jsonb,
	$13, $14, $15::jsonb,
	$16, $17, $18, $19, $20, $21,
	$22, $23, $24, $25, $26, $27,
	$28, $29, $30, $31, $32
) ON CONFLICT (consumer_id, artifact_kind, scope_key) DO UPDATE SET
	credential_id = EXCLUDED.credential_id,
	token_id = EXCLUDED.token_id,
	component = EXCLUDED.component,
	node_id = EXCLUDED.node_id,
	release_set_id = EXCLUDED.release_set_id,
	expected_consumer_set_id = EXCLUDED.expected_consumer_set_id,
	fencing_token = EXCLUDED.fencing_token,
	supported_kinds_json = EXCLUDED.supported_kinds_json,
	protocol_version = EXCLUDED.protocol_version,
	schema_version = EXCLUDED.schema_version,
	compatibility_capabilities_json = EXCLUDED.compatibility_capabilities_json,
	sequence = EXCLUDED.sequence,
	issued_at = EXCLUDED.issued_at,
	nonce = EXCLUDED.nonce,
	generation_sequence = EXCLUDED.generation_sequence,
	evidence_hash = EXCLUDED.evidence_hash,
	identity_verified = EXCLUDED.identity_verified,
	desired_generation = EXCLUDED.desired_generation,
	actual_generation = EXCLUDED.actual_generation,
	candidate_generation = EXCLUDED.candidate_generation,
	lkg_generation = EXCLUDED.lkg_generation,
	apply_status = EXCLUDED.apply_status,
	probe_status = EXCLUDED.probe_status,
	serving_lkg = EXCLUDED.serving_lkg,
	lkg_expired = EXCLUDED.lkg_expired,
	last_error = EXCLUDED.last_error,
	last_heartbeat_at = EXCLUDED.last_heartbeat_at,
	updated_at = EXCLUDED.updated_at
WHERE NOT fugue_platform_consumer_instances.identity_verified
RETURNING id, consumer_id, credential_id, token_id, component, node_id, artifact_kind, scope_key,
	release_set_id, expected_consumer_set_id, fencing_token, supported_kinds_json,
	protocol_version, schema_version, compatibility_capabilities_json,
	sequence, issued_at, nonce, generation_sequence, evidence_hash, identity_verified,
	desired_generation, actual_generation, candidate_generation, lkg_generation, apply_status, probe_status,
	serving_lkg, lkg_expired, last_error, last_heartbeat_at, updated_at`,
		consumer.ID, consumer.ConsumerID, consumer.CredentialID, consumer.TokenID, consumer.Component, consumer.NodeID, consumer.ArtifactKind, consumer.ScopeKey,
		consumer.ReleaseSetID, consumer.ExpectedConsumerSetID, consumer.FencingToken, supportedKindsJSON,
		consumer.ProtocolVersion, consumer.SchemaVersion, compatibilityCapabilitiesJSON,
		consumer.Sequence, consumer.IssuedAt, consumer.Nonce, consumer.GenerationSequence, consumer.EvidenceHash, consumer.IdentityVerified,
		consumer.DesiredGeneration, consumer.ActualGeneration, consumer.CandidateGeneration, consumer.LKGGeneration, consumer.ApplyStatus, consumer.ProbeStatus,
		consumer.ServingLKG, consumer.LKGExpired, consumer.LastError, consumer.LastHeartbeatAt, consumer.UpdatedAt))
	if err != nil {
		if mapDBErr(err) == ErrNotFound {
			return model.PlatformConsumerInstance{}, ErrConflict
		}
		return model.PlatformConsumerInstance{}, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.PlatformConsumerInstance{}, err
	}
	return out, nil
}

func (s *Store) pgAcceptTrustedPlatformConsumerHeartbeat(
	claims platformcontrol.PlatformComponentIdentityClaims,
	expectedSetID string,
	heartbeat platformcontrol.PlatformConsumerHeartbeatEnvelope,
	receivedAt time.Time,
	policy platformcontrol.PlatformConsumerHeartbeatValidationPolicy,
	auditKeyring *bundleauth.Keyring,
	observation ...context.Context,
) (model.PlatformConsumerInstance, error) {
	heartbeat, size, err := cloneCompilerInputConsumerHeartbeat(heartbeat)
	if err != nil {
		return model.PlatformConsumerInstance{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if len(observation) == 1 {
		ctx = runtimeobservation.CopyDatabaseOperation(ctx, observation[0])
		ctx = copyPlatformInputFailureObservation(ctx, observation[0])
	}
	proof, pins, err := s.prepareCompilerInputConsumer(ctx, compilerInputConsumerIntent{expectedID: expectedSetID, heartbeat: &heartbeat, bytes: size})
	if err != nil {
		return model.PlatformConsumerInstance{}, err
	}
	var out model.PlatformConsumerInstance
	var rollbackScope bool
	err = retryConsumerAdmissionLock(ctx, func(ctx context.Context) error {
		return s.consumePreparedCompilerInput(ctx, proof, pins, false, func(ctx context.Context, tx *sql.Tx) error {
			lockHeartbeat := heartbeat
			lockHeartbeat.ArtifactKind = proof.consumerKind
			var err error
			rollbackScope, err = pgLockConsumerHeartbeatScope(ctx, tx, claims, lockHeartbeat)
			return err
		}, func(ctx context.Context, tx *sql.Tx) error {
			// Recheck freshness/identity expiry at acceptance, including
			// after lock contention. Do not reuse the first attempt's time.
			acceptAt := time.Now().UTC()
			if receivedAt.After(acceptAt) {
				acceptAt = receivedAt
			}
			var err error
			if err = s.acceptPhysicalWorker(ctx, tx, claims, observation...); err != nil {
				return err
			}
			out, err = s.pgAcceptTrustedPlatformConsumerHeartbeatInTransaction(ctx, tx, claims, expectedSetID, heartbeat, acceptAt, policy, auditKeyring, rollbackScope)
			return err
		})
	})
	return out, err
}

func pgLockConsumerHeartbeatScope(ctx context.Context, tx *sql.Tx, claims platformcontrol.PlatformComponentIdentityClaims, heartbeat platformcontrol.PlatformConsumerHeartbeatEnvelope) (bool, error) {
	// Detect a possible backwards artifact transition before taking row locks.
	// Never upgrade a shared advisory lock: competing rollback heartbeats could
	// deadlock. If another writer advances the cursor meanwhile, reject and let
	// the next heartbeat retry with the exclusive scope lock.
	var rollbackScope bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_platform_consumer_instances WHERE consumer_id=$1 AND artifact_kind=$2 AND scope_key=$3 AND identity_verified AND generation_sequence>$4)`, claims.ConsumerID(), NormalizePlatformArtifactKind(heartbeat.ArtifactKind), strings.ToLower(strings.TrimSpace(claims.ScopeKey)), heartbeat.GenerationSequence).Scan(&rollbackScope); err != nil {
		return false, err
	}
	if err := pgLockPromotionScope(ctx, tx, claims.ScopeKey, rollbackScope); err != nil {
		return false, markPreApplyAdmissionLockBusy(err)
	}
	return rollbackScope, nil
}

// Business validation remains inside the same short transaction as admission,
// cursor persistence and auditing. This helper never starts or commits a tx.
func (s *Store) pgAcceptTrustedPlatformConsumerHeartbeatInTransaction(ctx context.Context, tx *sql.Tx, claims platformcontrol.PlatformComponentIdentityClaims, expectedSetID string, heartbeat platformcontrol.PlatformConsumerHeartbeatEnvelope, receivedAt time.Time, policy platformcontrol.PlatformConsumerHeartbeatValidationPolicy, auditKeyring *bundleauth.Keyring, rollbackScope bool) (model.PlatformConsumerInstance, error) {
	expectedSet, err := scanPlatformExpectedConsumerSet(tx.QueryRowContext(ctx, `
SELECT id, release_set_id, artifact_release_id, artifact_kind, scope_key, scope_json,
	expected_generation, topology_revision, revision, requires_consumers,
	required_cardinality, optional_cardinality, heartbeat_deadline,
	convergence_deadline, consumers_json, created_at, updated_at
FROM fugue_platform_expected_consumer_sets
WHERE id = $1
FOR SHARE`, expectedSetID))
	if err != nil {
		return model.PlatformConsumerInstance{}, mapDBErr(err)
	}
	heartbeat.ExpectedConsumerSetID = firstNonEmptyStoreValue(heartbeat.ExpectedConsumerSetID, expectedSetID)
	bound, err := platformcontrol.BindPlatformConsumerHeartbeatToExpectedSet(claims, expectedSet, heartbeat)
	if err != nil {
		return model.PlatformConsumerInstance{}, err
	}

	var previous *platformcontrol.PlatformConsumerHeartbeatCursor
	var existing *model.PlatformConsumerInstance
	verifiedLaneTransition := false
	verifiedRollback := false
	candidate, err := scanPlatformConsumerInstance(tx.QueryRowContext(ctx, `
SELECT id, consumer_id, credential_id, token_id, component, node_id, artifact_kind, scope_key,
	release_set_id, expected_consumer_set_id, fencing_token, supported_kinds_json,
	protocol_version, schema_version, compatibility_capabilities_json,
	sequence, issued_at, nonce, generation_sequence, evidence_hash, identity_verified,
	desired_generation, actual_generation, candidate_generation, lkg_generation, apply_status, probe_status,
	serving_lkg, lkg_expired, last_error, last_heartbeat_at, updated_at
FROM fugue_platform_consumer_instances
WHERE consumer_id = $1 AND artifact_kind = $2 AND scope_key = $3
FOR UPDATE`, bound.ConsumerID, bound.ArtifactKind, bound.ScopeKey))
	if err != nil && mapDBErr(err) != ErrNotFound {
		return model.PlatformConsumerInstance{}, mapDBErr(err)
	}
	if err == nil {
		existing = &candidate
		previous, err = platformcontrol.PlatformConsumerHeartbeatCursorFromInstance(candidate)
		if err != nil {
			return model.PlatformConsumerInstance{}, err
		}
		if previous != nil && bound.GenerationSequence < previous.GenerationSequence {
			if !rollbackScope {
				return model.PlatformConsumerInstance{}, ErrConflict
			}
			previous, err = s.pgConsumerTrafficRollbackCursor(ctx, tx, candidate, previous, expectedSet, bound)
			if err != nil {
				return model.PlatformConsumerInstance{}, err
			}
			verifiedRollback = true
		} else if previous != nil && (bound.FencingToken < previous.FencingToken || bound.FencingToken == previous.FencingToken && candidate.ExpectedConsumerSetID != expectedSet.ID) {
			oldSet, readErr := scanPlatformExpectedConsumerSet(tx.QueryRowContext(ctx, `SELECT id, release_set_id, artifact_release_id, artifact_kind, scope_key, scope_json, expected_generation, topology_revision, revision, requires_consumers, required_cardinality, optional_cardinality, heartbeat_deadline, convergence_deadline, consumers_json, created_at, updated_at FROM fugue_platform_expected_consumer_sets WHERE id=$1`, candidate.ExpectedConsumerSetID))
			if readErr != nil {
				return model.PlatformConsumerInstance{}, mapDBErr(readErr)
			}
			if bound.FencingToken < previous.FencingToken || oldSet.ArtifactReleaseID != expectedSet.ArtifactReleaseID {
				nextRelease, readErr := pgGetPlatformArtifactRelease(ctx, tx, expectedSet.ArtifactReleaseID, false)
				if readErr != nil {
					return model.PlatformConsumerInstance{}, readErr
				}
				lane, readErr := pgGetPlatformReleaseLaneForUpdate(ctx, tx, nextRelease.LaneKey)
				if readErr != nil {
					return model.PlatformConsumerInstance{}, readErr
				}
				oldRelease, readErr := pgGetPlatformArtifactRelease(ctx, tx, oldSet.ArtifactReleaseID, false)
				if readErr != nil {
					return model.PlatformConsumerInstance{}, readErr
				}
				previous, err = consumerCursorForLaneTransition(candidate, previous, oldSet, expectedSet, oldRelease, nextRelease, lane, bound.FencingToken)
				if err != nil {
					return model.PlatformConsumerInstance{}, err
				}
				verifiedLaneTransition = true
			}
		}
	}

	consumer, _, err := platformcontrol.VerifyTrustedPlatformConsumerHeartbeat(
		claims, expectedSet, bound, previous, receivedAt, policy,
	)
	if err != nil {
		return model.PlatformConsumerInstance{}, err
	}
	consumer.ID = platformConsumerInstanceID(consumer.ConsumerID, consumer.ArtifactKind, consumer.ScopeKey)
	if existing != nil {
		consumer.ID = existing.ID
	}
	out, err := pgUpsertTrustedPlatformConsumerHeartbeat(ctx, tx, consumer, verifiedLaneTransition, verifiedRollback)
	if err != nil {
		return model.PlatformConsumerInstance{}, err
	}
	if auditKeyring != nil {
		if err := s.pgAppendPlatformConsumerHeartbeatAuditEventTx(ctx, tx, out, *auditKeyring); err != nil {
			return model.PlatformConsumerInstance{}, err
		}
	}
	return out, nil
}

func (s *Store) pgAppendPlatformConsumerHeartbeatAuditEventTx(
	ctx context.Context,
	tx *sql.Tx,
	consumer model.PlatformConsumerInstance,
	keyring bundleauth.Keyring,
) error {
	chainID := platformConsumerHeartbeatAuditChainID(consumer)
	if chainID == "" {
		return ErrInvalidInput
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_security_audit_chain_state (chain_id, last_sequence, last_hash, updated_at)
VALUES ($1, 0, '', $2)
ON CONFLICT (chain_id) DO NOTHING`, chainID, consumer.LastHeartbeatAt); err != nil {
		return fmt.Errorf("initialize platform consumer heartbeat audit chain: %w", err)
	}
	var sequence int64
	var previousHash string
	if err := tx.QueryRowContext(ctx, `
SELECT last_sequence, last_hash
FROM fugue_security_audit_chain_state
WHERE chain_id = $1
FOR UPDATE`, chainID).Scan(&sequence, &previousHash); err != nil {
		return fmt.Errorf("lock platform consumer heartbeat audit chain: %w", err)
	}
	event, err := buildPlatformConsumerHeartbeatAuditEvent(consumer, sequence+1, previousHash, keyring)
	if err != nil {
		return err
	}
	if err := s.pgAppendAuditEventTx(ctx, tx, event); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `
UPDATE fugue_security_audit_chain_state
SET last_sequence = $2, last_hash = $3, updated_at = $4
WHERE chain_id = $1 AND last_sequence = $5`,
		chainID,
		event.ChainSequence,
		event.EventHash,
		event.CreatedAt,
		event.ChainSequence-1,
	)
	if err != nil {
		return fmt.Errorf("advance platform consumer heartbeat audit chain: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("inspect platform consumer heartbeat audit chain advance: %w", err)
	}
	if affected != 1 {
		return ErrConflict
	}
	return nil
}

func pgUpsertTrustedPlatformConsumerHeartbeat(
	ctx context.Context,
	tx *sql.Tx,
	consumer model.PlatformConsumerInstance,
	verifiedLaneTransition, verifiedRollback bool,
) (model.PlatformConsumerInstance, error) {
	if !consumer.IdentityVerified {
		return model.PlatformConsumerInstance{}, ErrInvalidInput
	}
	supportedKindsJSON, err := marshalJSON(consumer.SupportedKinds)
	if err != nil {
		return model.PlatformConsumerInstance{}, err
	}
	compatibilityCapabilitiesJSON, err := marshalJSON(consumer.CompatibilityCapabilities)
	if err != nil {
		return model.PlatformConsumerInstance{}, err
	}
	out, err := scanPlatformConsumerInstance(tx.QueryRowContext(ctx, `
INSERT INTO fugue_platform_consumer_instances (
	id, consumer_id, credential_id, token_id, component, node_id, artifact_kind, scope_key,
	release_set_id, expected_consumer_set_id, fencing_token, supported_kinds_json,
	protocol_version, schema_version, compatibility_capabilities_json,
	sequence, issued_at, nonce, generation_sequence, evidence_hash, identity_verified,
	desired_generation, actual_generation, candidate_generation, lkg_generation, apply_status, probe_status,
	serving_lkg, lkg_expired, last_error, last_heartbeat_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7, $8,
	$9, $10, $11, $12::jsonb,
	$13, $14, $15::jsonb,
	$16, $17, $18, $19, $20, $21,
	$22, $23, $24, $25, $26, $27,
	$28, $29, $30, $31, $32
) ON CONFLICT (consumer_id, artifact_kind, scope_key) DO UPDATE SET
	credential_id = EXCLUDED.credential_id,
	token_id = EXCLUDED.token_id,
	component = EXCLUDED.component,
	node_id = EXCLUDED.node_id,
	release_set_id = EXCLUDED.release_set_id,
	expected_consumer_set_id = EXCLUDED.expected_consumer_set_id,
	fencing_token = EXCLUDED.fencing_token,
	supported_kinds_json = EXCLUDED.supported_kinds_json,
	protocol_version = EXCLUDED.protocol_version,
	schema_version = EXCLUDED.schema_version,
	compatibility_capabilities_json = EXCLUDED.compatibility_capabilities_json,
	sequence = EXCLUDED.sequence,
	issued_at = EXCLUDED.issued_at,
	nonce = EXCLUDED.nonce,
	generation_sequence = EXCLUDED.generation_sequence,
	evidence_hash = EXCLUDED.evidence_hash,
	identity_verified = EXCLUDED.identity_verified,
	desired_generation = EXCLUDED.desired_generation,
	actual_generation = EXCLUDED.actual_generation,
	candidate_generation = EXCLUDED.candidate_generation,
	lkg_generation = EXCLUDED.lkg_generation,
	apply_status = EXCLUDED.apply_status,
	probe_status = EXCLUDED.probe_status,
	serving_lkg = EXCLUDED.serving_lkg,
	lkg_expired = EXCLUDED.lkg_expired,
	last_error = EXCLUDED.last_error,
	last_heartbeat_at = EXCLUDED.last_heartbeat_at,
	updated_at = EXCLUDED.updated_at
WHERE NOT fugue_platform_consumer_instances.identity_verified
	OR (
		fugue_platform_consumer_instances.identity_verified
		AND EXCLUDED.identity_verified
		AND EXCLUDED.sequence > fugue_platform_consumer_instances.sequence
		AND fugue_platform_consumer_instances.issued_at IS NOT NULL
		AND EXCLUDED.issued_at >= fugue_platform_consumer_instances.issued_at
		AND EXCLUDED.nonce <> fugue_platform_consumer_instances.nonce
		AND (EXCLUDED.generation_sequence >= fugue_platform_consumer_instances.generation_sequence OR $34)
		AND (EXCLUDED.fencing_token >= fugue_platform_consumer_instances.fencing_token OR $33 OR $34)
		AND (
			EXCLUDED.expected_consumer_set_id = fugue_platform_consumer_instances.expected_consumer_set_id
			OR EXCLUDED.generation_sequence > fugue_platform_consumer_instances.generation_sequence
			OR EXCLUDED.fencing_token > fugue_platform_consumer_instances.fencing_token
			OR $33 OR $34
			OR EXISTS (
				SELECT 1 FROM fugue_platform_expected_consumer_sets prior_set
				JOIN fugue_platform_expected_consumer_sets next_set ON next_set.id = EXCLUDED.expected_consumer_set_id
				WHERE prior_set.id = fugue_platform_consumer_instances.expected_consumer_set_id
				AND next_set.release_set_id = prior_set.release_set_id
				AND next_set.artifact_release_id = prior_set.artifact_release_id
				AND next_set.artifact_release_id <> ''
				AND next_set.artifact_kind = prior_set.artifact_kind
				AND next_set.scope_key = prior_set.scope_key
				AND next_set.expected_generation = prior_set.expected_generation
				AND next_set.revision > prior_set.revision
			)
		)
	)
RETURNING id, consumer_id, credential_id, token_id, component, node_id, artifact_kind, scope_key,
	release_set_id, expected_consumer_set_id, fencing_token, supported_kinds_json,
	protocol_version, schema_version, compatibility_capabilities_json,
	sequence, issued_at, nonce, generation_sequence, evidence_hash, identity_verified,
	desired_generation, actual_generation, candidate_generation, lkg_generation, apply_status, probe_status,
	serving_lkg, lkg_expired, last_error, last_heartbeat_at, updated_at`,
		consumer.ID, consumer.ConsumerID, consumer.CredentialID, consumer.TokenID, consumer.Component, consumer.NodeID, consumer.ArtifactKind, consumer.ScopeKey,
		consumer.ReleaseSetID, consumer.ExpectedConsumerSetID, consumer.FencingToken, supportedKindsJSON,
		consumer.ProtocolVersion, consumer.SchemaVersion, compatibilityCapabilitiesJSON,
		consumer.Sequence, consumer.IssuedAt, consumer.Nonce, consumer.GenerationSequence, consumer.EvidenceHash, consumer.IdentityVerified,
		consumer.DesiredGeneration, consumer.ActualGeneration, consumer.CandidateGeneration, consumer.LKGGeneration, consumer.ApplyStatus, consumer.ProbeStatus,
		consumer.ServingLKG, consumer.LKGExpired, consumer.LastError, consumer.LastHeartbeatAt, consumer.UpdatedAt, verifiedLaneTransition, verifiedRollback))
	if err != nil {
		if mapDBErr(err) == ErrNotFound {
			return model.PlatformConsumerInstance{}, ErrConflict
		}
		return model.PlatformConsumerInstance{}, mapDBErr(err)
	}
	return out, nil
}

func (s *Store) pgListPlatformConsumers(kind, scopeKey string) ([]model.PlatformConsumerInstance, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, `
SELECT id, consumer_id, credential_id, token_id, component, node_id, artifact_kind, scope_key,
	release_set_id, expected_consumer_set_id, fencing_token, supported_kinds_json,
	protocol_version, schema_version, compatibility_capabilities_json,
	sequence, issued_at, nonce, generation_sequence, evidence_hash, identity_verified,
	desired_generation, actual_generation, candidate_generation, lkg_generation, apply_status, probe_status,
	serving_lkg, lkg_expired, last_error, last_heartbeat_at, updated_at
FROM fugue_platform_consumer_instances
WHERE artifact_kind = $1 AND scope_key = $2
ORDER BY updated_at DESC, consumer_id ASC`, kind, scopeKey)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	consumers := []model.PlatformConsumerInstance{}
	for rows.Next() {
		consumer, err := scanPlatformConsumerInstance(rows)
		if err != nil {
			return nil, err
		}
		consumers = append(consumers, consumer)
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	return consumers, nil
}

func (s *Store) pgListPlatformAuthorityConsumers(ctx context.Context, kind, nodeID string, limit int) ([]model.PlatformConsumerInstance, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, `
SELECT id, consumer_id, credential_id, token_id, component, node_id, artifact_kind, scope_key,
	release_set_id, expected_consumer_set_id, fencing_token, supported_kinds_json,
	protocol_version, schema_version, compatibility_capabilities_json,
	sequence, issued_at, nonce, generation_sequence, evidence_hash, identity_verified,
	desired_generation, actual_generation, candidate_generation, lkg_generation, apply_status, probe_status,
	serving_lkg, lkg_expired, last_error, last_heartbeat_at, updated_at
FROM fugue_platform_consumer_instances
WHERE artifact_kind = $1 AND ($2 = '' OR node_id = $2)
  AND (scope_key = 'global' OR scope_key LIKE 'authority-cell:cell-%')
ORDER BY updated_at DESC, consumer_id ASC
LIMIT $3`, kind, nodeID, limit+1)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	consumers := []model.PlatformConsumerInstance{}
	for rows.Next() {
		consumer, err := scanPlatformConsumerInstance(rows)
		if err != nil {
			return nil, err
		}
		if len(consumers) == limit {
			return nil, ErrConflict
		}
		consumers = append(consumers, consumer)
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	return consumers, nil
}

func (s *Store) pgGetPlatformLKG(kind, scopeKey string) (*model.PlatformLKGSnapshot, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	snapshot, err := scanPlatformLKGSnapshot(s.db.QueryRowContext(ctx, `
SELECT id, artifact_id, artifact_kind, scope_key, scope_json, schema_version,
	generation, generation_sequence, content_hash, artifact_provenance_json,
	verified_by_release_id, verification_evidence_hash, snapshot_provenance_json,
	expires_at, created_at, updated_at
FROM fugue_platform_lkg_snapshots
WHERE artifact_kind = $1 AND scope_key = $2
LIMIT 1`, kind, scopeKey))
	if err != nil {
		if mapDBErr(err) == ErrNotFound {
			return nil, nil
		}
		return nil, mapDBErr(err)
	}
	return &snapshot, nil
}

func (s *Store) pgListPlatformLKGHistory(kind, scopeKey string, limit int) ([]model.PlatformLKGSnapshot, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, `
SELECT id, artifact_id, artifact_kind, scope_key, scope_json, schema_version,
	generation, generation_sequence, content_hash, artifact_provenance_json,
	verified_by_release_id, verification_evidence_hash, snapshot_provenance_json,
	expires_at, created_at, updated_at
FROM fugue_platform_lkg_snapshot_history
WHERE artifact_kind = $1 AND scope_key = $2
ORDER BY updated_at DESC, created_at DESC, generation_sequence DESC, id DESC
LIMIT $3`, kind, scopeKey, limit)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	history := make([]model.PlatformLKGSnapshot, 0, limit)
	for rows.Next() {
		snapshot, err := scanPlatformLKGSnapshot(rows)
		if err != nil {
			return nil, err
		}
		history = append(history, snapshot)
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	return history, nil
}

func scanPlatformArtifact(scanner sqlScanner) (model.PlatformArtifact, error) {
	return scanPlatformArtifactWithDecoder(scanner, artifactcontent.Decode)
}

func scanPlatformArtifactWithDecoder(scanner sqlScanner, decodeContent func([]byte) (map[string]any, error)) (model.PlatformArtifact, error) {
	var artifact model.PlatformArtifact
	var scopeRaw, contentRaw, validationRaw, metadataRaw, provenanceRaw []byte
	if err := scanner.Scan(
		&artifact.ID,
		&artifact.ArtifactKind,
		&artifact.ScopeKey,
		&scopeRaw,
		&artifact.SchemaVersion,
		&artifact.Generation,
		&artifact.GenerationSequence,
		&artifact.Status,
		&artifact.ContentHash,
		&contentRaw,
		&validationRaw,
		&artifact.CompatibilityFloor,
		&metadataRaw,
		&artifact.CreatedByType,
		&artifact.CreatedByID,
		&provenanceRaw,
		&artifact.CreatedAt,
		&artifact.UpdatedAt,
	); err != nil {
		return model.PlatformArtifact{}, mapDBErr(err)
	}
	scope, err := decodeJSONValue[model.PlatformArtifactScope](scopeRaw)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	content, err := decodeContent(contentRaw)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	validation, err := decodeJSONValue[[]model.PlatformArtifactValidationResult](validationRaw)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	metadata, err := decodeJSONValue[map[string]string](metadataRaw)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	provenance, err := decodeJSONValue[model.PlatformArtifactProvenance](provenanceRaw)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	artifact.Scope = scope
	artifact.Content = content
	artifact.ValidationResults = validation
	artifact.Metadata = metadata
	artifact.Provenance = provenance
	return artifact, nil
}

func scanPlatformArtifactContent(scanner sqlScanner) (model.PlatformArtifactContent, error) {
	var content model.PlatformArtifactContent
	var contentRaw []byte
	if err := scanner.Scan(
		&content.ContentHash,
		&contentRaw,
		&content.SizeBytes,
		&content.CreatedAt,
		&content.UpdatedAt,
	); err != nil {
		return model.PlatformArtifactContent{}, mapDBErr(err)
	}
	decoded, err := artifactcontent.Decode(contentRaw)
	if err != nil {
		return model.PlatformArtifactContent{}, err
	}
	content.Content = decoded
	return content, nil
}

func scanPlatformArtifactRelease(scanner sqlScanner) (model.PlatformArtifactRelease, error) {
	var release model.PlatformArtifactRelease
	var scopeRaw, verificationEvidenceRaw, bypassedInvariantsRaw []byte
	if err := scanner.Scan(
		&release.ID,
		&release.ArtifactID,
		&release.ArtifactKind,
		&release.ScopeKey,
		&scopeRaw,
		&release.Generation,
		&release.ReleaseChannel,
		&release.Status,
		&release.LaneKey,
		&release.FencingToken,
		&release.Version,
		&release.IdempotencyKey,
		&release.CandidateGeneration,
		&release.ServingUnverifiedGeneration,
		&release.VerifiedLKGGeneration,
		&release.PinnedRollbackGeneration,
		&release.VerificationState,
		&verificationEvidenceRaw,
		&release.VerifiedAt,
		&release.RollbackTargetGeneration,
		&release.CanaryRuleRef,
		&release.OverrideMode,
		&release.OverrideExpiresAt,
		&bypassedInvariantsRaw,
		&release.Reason,
		&release.ReleasedByType,
		&release.ReleasedByID,
		&release.ReleasedAt,
		&release.CreatedAt,
		&release.UpdatedAt,
	); err != nil {
		return model.PlatformArtifactRelease{}, mapDBErr(err)
	}
	scope, err := decodeJSONValue[model.PlatformArtifactScope](scopeRaw)
	if err != nil {
		return model.PlatformArtifactRelease{}, err
	}
	verificationEvidence, err := decodeJSONValue[map[string]string](verificationEvidenceRaw)
	if err != nil {
		return model.PlatformArtifactRelease{}, err
	}
	release.Scope = scope
	release.VerificationEvidence = verificationEvidence
	bypassedInvariants, err := decodeJSONValue[[]string](bypassedInvariantsRaw)
	if err != nil {
		return model.PlatformArtifactRelease{}, err
	}
	release.BypassedInvariants = bypassedInvariants
	return release, nil
}

func scanPlatformReleaseLane(scanner sqlScanner) (model.PlatformReleaseLane, error) {
	var lane model.PlatformReleaseLane
	if err := scanner.Scan(
		&lane.LaneKey,
		&lane.ArtifactKind,
		&lane.ScopeKey,
		&lane.ReleaseChannel,
		&lane.FencingToken,
		&lane.Version,
		&lane.ActiveReleaseID,
		&lane.Frozen,
		&lane.FreezeReason,
		&lane.UpdatedAt,
	); err != nil {
		return model.PlatformReleaseLane{}, mapDBErr(err)
	}
	return lane, nil
}

func scanPlatformReleaseMessage(scanner sqlScanner) (model.PlatformReleaseMessage, error) {
	var message model.PlatformReleaseMessage
	var scopeRaw []byte
	if err := scanner.Scan(
		&message.ID,
		&message.ReleaseID,
		&message.ArtifactID,
		&message.ArtifactKind,
		&message.ScopeKey,
		&scopeRaw,
		&message.Generation,
		&message.ReleaseChannel,
		&message.MessageType,
		&message.CreatedAt,
		&message.ExpiresAt,
		&message.AckCount,
	); err != nil {
		return model.PlatformReleaseMessage{}, mapDBErr(err)
	}
	scope, err := decodeJSONValue[model.PlatformArtifactScope](scopeRaw)
	if err != nil {
		return model.PlatformReleaseMessage{}, err
	}
	message.Scope = scope
	return message, nil
}

func scanPlatformExpectedConsumerSet(scanner sqlScanner) (model.PlatformExpectedConsumerSet, error) {
	var set model.PlatformExpectedConsumerSet
	var scopeRaw, consumersRaw []byte
	if err := scanner.Scan(
		&set.ID,
		&set.ReleaseSetID,
		&set.ArtifactReleaseID,
		&set.ArtifactKind,
		&set.ScopeKey,
		&scopeRaw,
		&set.ExpectedGeneration,
		&set.TopologyRevision,
		&set.Revision,
		&set.RequiresConsumers,
		&set.RequiredCardinality,
		&set.OptionalCardinality,
		&set.HeartbeatDeadline,
		&set.ConvergenceDeadline,
		&consumersRaw,
		&set.CreatedAt,
		&set.UpdatedAt,
	); err != nil {
		return model.PlatformExpectedConsumerSet{}, mapExpectedConsumerInsertError(err)
	}
	scope, err := decodeJSONValue[model.PlatformArtifactScope](scopeRaw)
	if err != nil {
		return model.PlatformExpectedConsumerSet{}, err
	}
	consumers, err := decodeJSONValue[[]model.PlatformExpectedConsumer](consumersRaw)
	if err != nil {
		return model.PlatformExpectedConsumerSet{}, err
	}
	set.Scope = scope
	set.Consumers = consumers
	return set, nil
}

func scanPlatformConsumerInstance(scanner sqlScanner) (model.PlatformConsumerInstance, error) {
	var consumer model.PlatformConsumerInstance
	var supportedRaw, compatibilityCapabilitiesRaw []byte
	var issuedAt sql.NullTime
	if err := scanner.Scan(
		&consumer.ID,
		&consumer.ConsumerID,
		&consumer.CredentialID,
		&consumer.TokenID,
		&consumer.Component,
		&consumer.NodeID,
		&consumer.ArtifactKind,
		&consumer.ScopeKey,
		&consumer.ReleaseSetID,
		&consumer.ExpectedConsumerSetID,
		&consumer.FencingToken,
		&supportedRaw,
		&consumer.ProtocolVersion,
		&consumer.SchemaVersion,
		&compatibilityCapabilitiesRaw,
		&consumer.Sequence,
		&issuedAt,
		&consumer.Nonce,
		&consumer.GenerationSequence,
		&consumer.EvidenceHash,
		&consumer.IdentityVerified,
		&consumer.DesiredGeneration,
		&consumer.ActualGeneration,
		&consumer.CandidateGeneration,
		&consumer.LKGGeneration,
		&consumer.ApplyStatus,
		&consumer.ProbeStatus,
		&consumer.ServingLKG,
		&consumer.LKGExpired,
		&consumer.LastError,
		&consumer.LastHeartbeatAt,
		&consumer.UpdatedAt,
	); err != nil {
		return model.PlatformConsumerInstance{}, mapDBErr(err)
	}
	supported, err := decodeJSONValue[[]string](supportedRaw)
	if err != nil {
		return model.PlatformConsumerInstance{}, err
	}
	consumer.SupportedKinds = supported
	compatibilityCapabilities, err := decodeJSONValue[[]string](compatibilityCapabilitiesRaw)
	if err != nil {
		return model.PlatformConsumerInstance{}, err
	}
	consumer.CompatibilityCapabilities = compatibilityCapabilities
	if issuedAt.Valid {
		value := issuedAt.Time.UTC()
		consumer.IssuedAt = &value
	}
	return consumer, nil
}

func scanPlatformLKGSnapshot(scanner sqlScanner) (model.PlatformLKGSnapshot, error) {
	var snapshot model.PlatformLKGSnapshot
	var scopeRaw, artifactProvenanceRaw, snapshotProvenanceRaw []byte
	if err := scanner.Scan(
		&snapshot.ID,
		&snapshot.ArtifactID,
		&snapshot.ArtifactKind,
		&snapshot.ScopeKey,
		&scopeRaw,
		&snapshot.SchemaVersion,
		&snapshot.Generation,
		&snapshot.GenerationSequence,
		&snapshot.ContentHash,
		&artifactProvenanceRaw,
		&snapshot.VerifiedByReleaseID,
		&snapshot.VerificationEvidenceHash,
		&snapshotProvenanceRaw,
		&snapshot.ExpiresAt,
		&snapshot.CreatedAt,
		&snapshot.UpdatedAt,
	); err != nil {
		return model.PlatformLKGSnapshot{}, mapDBErr(err)
	}
	scope, err := decodeJSONValue[model.PlatformArtifactScope](scopeRaw)
	if err != nil {
		return model.PlatformLKGSnapshot{}, err
	}
	artifactProvenance, err := decodeJSONValue[model.PlatformArtifactProvenance](artifactProvenanceRaw)
	if err != nil {
		return model.PlatformLKGSnapshot{}, err
	}
	snapshotProvenance, err := decodeJSONValue[model.PlatformArtifactProvenance](snapshotProvenanceRaw)
	if err != nil {
		return model.PlatformLKGSnapshot{}, err
	}
	snapshot.Scope = scope
	snapshot.ArtifactProvenance = artifactProvenance
	snapshot.SnapshotProvenance = snapshotProvenance
	return snapshot, nil
}

func formatStoreArgIndex(index int) string {
	return fmt.Sprintf("%d", index)
}
