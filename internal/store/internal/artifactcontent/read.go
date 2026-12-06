package artifactcontent

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"fugue/internal/model"
)

// Every call reads current authority metadata. Only the immutable content body
// may be omitted, and only after PostgreSQL hashes the actual current bytes.
const conditionalReadSQL = `WITH source AS MATERIALIZED (
 SELECT *, fugue_platform_artifact_body(content_hash, content_json) AS resolved_content
 FROM fugue_platform_artifacts
 WHERE id = $1 OR generation = $1
 ORDER BY updated_at DESC, id ASC LIMIT 1
), artifact AS MATERIALIZED (
 SELECT *, sha256(convert_to(resolved_content::text, 'UTF8')) AS wire_content_digest FROM source
)
SELECT id, artifact_kind, scope_key, scope_json, schema_version, generation,
 generation_sequence, status, content_hash,
 CASE WHEN wire_content_digest = $2::bytea THEN NULL ELSE resolved_content END,
 validation_results_json, compatibility_floor, metadata_json,
 created_by_type, created_by_id, provenance_json, created_at, updated_at,
 wire_content_digest
FROM artifact`

type scanner interface{ Scan(...any) error }

type digestScanner struct {
	scanner
	digest []byte
}

func (s *digestScanner) Scan(dest ...any) error {
	return s.scanner.Scan(append(dest, &s.digest)...)
}

// Reader retains digest hints for one database handle. Its zero value is ready
// to use. It never caches an artifact envelope or an authorization decision.
type Reader struct {
	hints hints
}

type Transfer struct {
	BodyBytes  uint64
	BodyElided bool
}

func (r Repository) ReadArtifact(ctx context.Context, db *sql.DB, reader *Reader, idOrGeneration string, session *Session) (model.PlatformArtifact, Transfer, error) {
	return r.readArtifact(ctx, db, reader, idOrGeneration, session, false)
}

// ReadArtifactReadOnly reads fresh database authority and verifies the actual
// current body digest, returning a read-only view of the immutable cached decode
// without per-request deep cloning. Callers must not mutate artifact.Content.
func (r Repository) ReadArtifactReadOnly(ctx context.Context, db *sql.DB, reader *Reader, idOrGeneration string) (model.PlatformArtifact, Transfer, error) {
	return r.readArtifact(ctx, db, reader, idOrGeneration, nil, true)
}

func (r Repository) readArtifact(ctx context.Context, db *sql.DB, reader *Reader, idOrGeneration string, session *Session, readOnly bool) (model.PlatformArtifact, Transfer, error) {
	var validator []byte
	var pinned Body
	if key, hinted := reader.hints.lookup(idOrGeneration); hinted {
		if content, ok := Pin(key); ok {
			// Retain the immutable map even if the LRU evicts it in flight.
			pinned = content
			validator = key[:]
		}
	}
	var transfer Transfer
	row := &digestScanner{scanner: db.QueryRowContext(ctx, conditionalReadSQL, idOrGeneration, validator)}
	artifact, err := r.ScanArtifact(row, func(raw []byte) (map[string]any, error) {
		if raw == nil {
			if !pinned.Present() || !bytes.Equal(row.digest, validator) {
				return nil, fmt.Errorf("platform artifact conditional read omitted uncached content")
			}
			transfer.BodyElided = true
			if readOnly {
				return pinned.ReadOnlyView(), nil
			}
			if session != nil {
				return session.Owned(pinned), nil
			}
			return pinned.Clone(), nil
		}
		transfer.BodyBytes = uint64(len(raw))
		if len(row.digest) == 0 {
			return nil, fmt.Errorf("platform artifact content transport digest mismatch")
		}
		content, err := DecodeBody(raw, row.digest)
		if err == nil {
			reader.hints.remember(idOrGeneration, content)
			if readOnly {
				return content.ReadOnlyView(), nil
			}
			if session != nil {
				return session.Owned(content), nil
			}
		}
		return content.Clone(), err
	})
	return artifact, transfer, err
}

// ScanArtifact decodes the common artifact projection. Callers can supply a
// decoder for transaction-specific body limits or request-scoped body reuse.
func (r Repository) ScanArtifact(row scanner, decodeContent func([]byte) (map[string]any, error)) (model.PlatformArtifact, error) {
	var artifact model.PlatformArtifact
	var scopeRaw, contentRaw, validationRaw, metadataRaw, provenanceRaw []byte
	if err := row.Scan(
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
		return model.PlatformArtifact{}, r.mapDatabaseError(err)
	}
	if err := decodeEnvelopeValue(scopeRaw, &artifact.Scope); err != nil {
		return model.PlatformArtifact{}, err
	}
	content, err := decodeContent(contentRaw)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	artifact.Content = content
	if err := decodeEnvelopeValue(validationRaw, &artifact.ValidationResults); err != nil {
		return model.PlatformArtifact{}, err
	}
	if err := decodeEnvelopeValue(metadataRaw, &artifact.Metadata); err != nil {
		return model.PlatformArtifact{}, err
	}
	if err := decodeEnvelopeValue(provenanceRaw, &artifact.Provenance); err != nil {
		return model.PlatformArtifact{}, err
	}
	return artifact, nil
}

func decodeEnvelopeValue(raw []byte, out any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if err := json.Unmarshal(trimmed, out); err != nil {
		return fmt.Errorf("unmarshal json value: %w", err)
	}
	return nil
}
