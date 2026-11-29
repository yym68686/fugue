package artifactcontent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"fugue/internal/model"
)

type Repository struct {
	mapDatabaseError func(error) error
	conflict         error
}

func NewRepository(mapDatabaseError func(error) error, conflict error) Repository {
	return Repository{mapDatabaseError: mapDatabaseError, conflict: conflict}
}

const selectContentSQL = `
SELECT content_hash, content_json, size_bytes, created_at, updated_at
FROM fugue_platform_artifact_contents WHERE content_hash = $1`

// Put joins the transaction that owns the artifact or its verified inline
// migration. Reference admission can only follow comparison of the full body.
func (r Repository) Put(ctx context.Context, tx *sql.Tx, artifact model.PlatformArtifact, reference bool) (model.PlatformArtifactContent, error) {
	raw, err := json.Marshal(artifact.Content)
	if err != nil {
		return model.PlatformArtifactContent{}, fmt.Errorf("marshal json: %w", err)
	}
	size := int64(len(raw))
	current, err := scanContent(tx.QueryRowContext(ctx, `
INSERT INTO fugue_platform_artifact_contents (
	content_hash, content_json, size_bytes, created_at, updated_at, content_kind
) VALUES (
	$1, $2::jsonb, $3, $4, $5, 'platform-artifact-v1'
) ON CONFLICT (content_hash) DO NOTHING
RETURNING content_hash, content_json, size_bytes, created_at, updated_at`,
		artifact.ContentHash, raw, size, artifact.CreatedAt, artifact.UpdatedAt))
	if errors.Is(err, sql.ErrNoRows) {
		// Check in a new statement so a concurrent insert can become visible
		// without rewriting the winner's TOAST storage or timestamps.
		current, err = scanContent(tx.QueryRowContext(ctx, selectContentSQL, artifact.ContentHash))
	}
	if err != nil {
		return model.PlatformArtifactContent{}, r.mapDatabaseError(err)
	}
	currentRaw, err := marshalContent(current.Content)
	if err != nil {
		return model.PlatformArtifactContent{}, err
	}
	if current.ContentHash != artifact.ContentHash || current.SizeBytes != size || !bytes.Equal(currentRaw, raw) {
		return model.PlatformArtifactContent{}, fmt.Errorf("%w: existing platform artifact content differs", r.conflict)
	}
	if reference {
		if err := r.admitReference(ctx, tx, artifact.ContentHash); err != nil {
			return model.PlatformArtifactContent{}, err
		}
	}
	return current, nil
}

// ReadInline returns sql.ErrNoRows when the body is absent. The Store caller
// can then fall back to its separate compiler-input storage formats.
func (r Repository) ReadInline(ctx context.Context, db *sql.DB, digest string) (model.PlatformArtifactContent, error) {
	content, err := scanContent(db.QueryRowContext(ctx, selectContentSQL, digest))
	if errors.Is(err, sql.ErrNoRows) {
		return model.PlatformArtifactContent{}, err
	}
	return content, r.mapDatabaseError(err)
}

func Hash(content map[string]any) (string, error) {
	raw, err := marshalContent(content)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

func marshalContent(content map[string]any) ([]byte, error) {
	raw, err := json.Marshal(content)
	if err != nil {
		return nil, fmt.Errorf("marshal platform artifact content: %w", err)
	}
	return raw, nil
}

func scanContent(row *sql.Row) (model.PlatformArtifactContent, error) {
	var content model.PlatformArtifactContent
	var raw []byte
	if err := row.Scan(&content.ContentHash, &raw, &content.SizeBytes, &content.CreatedAt, &content.UpdatedAt); err != nil {
		return model.PlatformArtifactContent{}, err
	}
	decoded, err := Decode(raw)
	if err != nil {
		return model.PlatformArtifactContent{}, err
	}
	content.Content = decoded
	return content, nil
}

func (r Repository) admitReference(ctx context.Context, tx *sql.Tx, digest string) error {
	const kindSQL = `SELECT content_kind FROM fugue_platform_artifact_contents WHERE content_hash=$1`
	var kind string
	if err := tx.QueryRowContext(ctx, kindSQL, digest).Scan(&kind); err != nil {
		return err
	}
	if kind == "platform-artifact-v1" {
		return nil
	}
	if kind != "" {
		return r.conflict
	}
	if _, err := tx.ExecContext(ctx, `UPDATE fugue_platform_artifact_contents SET content_kind='platform-artifact-v1' WHERE content_hash=$1 AND content_kind=''`, digest); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, kindSQL, digest).Scan(&kind); err != nil {
		return err
	}
	if kind != "platform-artifact-v1" {
		return r.conflict
	}
	return nil
}
