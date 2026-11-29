package store

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/artifactcontent"
)

// Every call reads current authority metadata. Only the immutable content body
// may be omitted, and only after PostgreSQL hashes the actual current bytes.
// The declared content_hash is never a cache validator.
const platformArtifactConditionalReadSQL = `WITH source AS MATERIALIZED (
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

type platformContentDigestScanner struct {
	sqlScanner
	digest []byte
}

func (s *platformContentDigestScanner) Scan(dest ...any) error {
	return s.sqlScanner.Scan(append(dest, &s.digest)...)
}

func (s *Store) pgReadPlatformArtifact(ctx context.Context, idOrGeneration string) (artifact model.PlatformArtifact, err error) {
	return s.pgReadPlatformArtifactSession(ctx, idOrGeneration, nil)
}

func (s *Store) pgReadPlatformArtifactSession(ctx context.Context, idOrGeneration string, session *artifactcontent.Session) (artifact model.PlatformArtifact, err error) {
	started := time.Now()
	defer func() {
		rows := 0
		if err == nil {
			rows = 1
		}
		s.recordRead(artifactReadMetric, started, rows, err)
	}()
	key, hinted := s.platformContentHints.Lookup(idOrGeneration)
	var validator []byte
	var pinned artifactcontent.Body
	if hinted {
		if content, ok := artifactcontent.Pin(key); ok {
			// Retain the immutable map until the query completes, even if the
			// bounded LRU evicts its entry while this request is in flight.
			pinned = content
			validator = key[:]
		}
	}
	scanner := &platformContentDigestScanner{sqlScanner: s.db.QueryRowContext(ctx, platformArtifactConditionalReadSQL, idOrGeneration, validator)}
	artifact, err = scanPlatformArtifactWithDecoder(scanner, func(raw []byte) (map[string]any, error) {
		if raw == nil {
			if !pinned.Present() || !bytes.Equal(scanner.digest, validator) {
				return nil, fmt.Errorf("platform artifact conditional read omitted uncached content")
			}
			s.readMetrics[artifactReadMetric].bodyElisions.Add(1)
			if session != nil {
				return session.Owned(pinned), nil
			}
			return pinned.Clone(), nil
		}
		s.readMetrics[artifactReadMetric].bodyBytes.Add(uint64(len(raw)))
		if len(scanner.digest) == 0 {
			return nil, fmt.Errorf("platform artifact content transport digest mismatch")
		}
		content, err := artifactcontent.DecodeBody(raw, scanner.digest)
		if err == nil {
			s.platformContentHints.Remember(idOrGeneration, content)
			if session != nil {
				return session.Owned(content), nil
			}
		}
		return content.Clone(), err
	})
	return artifact, err
}
