package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"fugue/internal/model"
	"fugue/internal/platformsafety"

	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestEnsurePlatformArtifactJSONIsIdempotentAcrossLifecycle(t *testing.T) {
	t.Parallel()

	s := newPlatformArtifactEnsureTestStore(t)
	input := platformArtifactEnsureFixture("routegen_one", 100)
	first, created, err := s.EnsurePlatformArtifact(input)
	mustNoErr(t, err)
	testkit.Requiref(t, !(!created || first.GenerationSequence != 1 || first.ID == ""), "expected first ensure to create sequence 1: created=%t artifact=%+v", created, first)
	validated, err := s.ValidatePlatformArtifact(first.ID, []model.PlatformArtifactValidationResult{{
		Name:     "schema",
		Pass:     true,
		Severity: model.RobustnessSeverityInfo,
	}})
	mustNoErr(t, err)
	testkit.Requiref(t, validated.Status == model.PlatformArtifactStatusValidated, "expected validated artifact, got %+v", validated)

	repeatedInput := platformArtifactEnsureFixture("routegen_one", 100)
	repeatedInput.ID = "caller-generated-different-id"
	repeated, created, err := s.EnsurePlatformArtifact(repeatedInput)
	mustNoErr(t, err)
	testkit.Requiref(t, !(created || repeated.ID != first.ID || repeated.GenerationSequence != first.GenerationSequence || repeated.Status != model.PlatformArtifactStatusValidated), "equivalent ensure did not return existing lifecycle state: created=%t first=%+v repeated=%+v", created, first, repeated)

	second, created, err := s.EnsurePlatformArtifact(platformArtifactEnsureFixture("routegen_two", 80))
	mustNoErr(t, err)
	testkit.Requiref(t, !(!created || second.GenerationSequence != 2 || second.ID == first.ID), "expected second generation sequence 2: created=%t artifact=%+v", created, second)

	artifacts, err := s.ListPlatformArtifacts(model.PlatformArtifactFilter{
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		ScopeKey:     first.ScopeKey,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, len(artifacts) == 2, "expected exactly two generations, got %+v", artifacts)
}

func TestEnsurePlatformArtifactJSONRejectsImmutableConflicts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(*model.PlatformArtifact)
	}{
		{
			name: "content",
			mutate: func(artifact *model.PlatformArtifact) {
				artifact.Content = map[string]any{"routes": []any{map[string]any{"weight": 99}}}
			},
		},
		{
			name: "metadata",
			mutate: func(artifact *model.PlatformArtifact) {
				artifact.Metadata["source"] = "different-controller"
			},
		},
		{
			name: "creator",
			mutate: func(artifact *model.PlatformArtifact) {
				artifact.CreatedByID = "another-controller"
			},
		},
		{
			name: "compatibility floor",
			mutate: func(artifact *model.PlatformArtifact) {
				artifact.CompatibilityFloor = "2.0"
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s := newPlatformArtifactEnsureTestStore(t)
			input := platformArtifactEnsureFixture("routegen_conflict", 100)
			if _, created, err := s.EnsurePlatformArtifact(input); err != nil || !created {
				t.Fatalf("seed artifact: created=%t err=%v", created, err)
			}
			test.mutate(&input)
			if _, created, err := s.EnsurePlatformArtifact(input); !errors.Is(err, ErrConflict) || created {
				t.Fatalf("conflicting ensure = created %t err %v, want ErrConflict", created, err)
			}
		})
	}
}

func TestEnsurePlatformArtifactJSONSerializesConcurrentWriters(t *testing.T) {
	t.Parallel()

	s := newPlatformArtifactEnsureTestStore(t)
	const writers = 32
	start := make(chan struct{})
	type result struct {
		artifact model.PlatformArtifact
		created  bool
		err      error
	}
	results := make(chan result, writers)
	var wait sync.WaitGroup
	for index := 0; index < writers; index++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			artifact, created, err := s.EnsurePlatformArtifact(platformArtifactEnsureFixture("routegen_concurrent", 100))
			results <- result{artifact: artifact, created: created, err: err}
		}()
	}
	close(start)
	wait.Wait()
	close(results)

	createdCount := 0
	artifactID := ""
	for result := range results {
		if result.err != nil {
			t.Fatalf("concurrent ensure failed: %v", result.err)
		}
		if result.created {
			createdCount++
		}
		if artifactID == "" {
			artifactID = result.artifact.ID
		}
		testkit.Requiref(t, !(result.artifact.ID != artifactID || result.artifact.GenerationSequence != 1), "concurrent ensure returned divergent artifact: first_id=%s result=%+v", artifactID, result.artifact)
	}
	testkit.Requiref(t, createdCount == 1, "concurrent ensure created %d artifacts, want 1", createdCount)
	artifacts, err := s.ListPlatformArtifacts(model.PlatformArtifactFilter{
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		ScopeKey:     "edge:edge_group=edge-group-a,edge=edge-a",
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(artifacts) != 1 || artifacts[0].ID != artifactID), "concurrent ensure persisted unexpected artifacts: %+v", artifacts)
}

func TestEnsurePlatformArtifactPostgresUsesExactIdentity(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	mustNoErr(t, err)
	t.Cleanup(func() { _ = db.Close() })
	s := &Store{databaseURL: "postgres://example", db: db, dbReady: true}
	configureTestPlatformArtifactSigning(s)
	input := platformArtifactEnsureFixture("routegen_pg_existing", 100)
	normalized, err := normalizePlatformArtifactForStore(input)
	mustNoErr(t, err)
	normalized.GenerationSequence = 7
	normalized.Status = model.PlatformArtifactStatusValidated
	normalized, err = platformsafety.SignPlatformArtifact(normalized, s.platformArtifactSigningKeyring())
	mustNoErr(t, err)

	mock.ExpectQuery(`(?s)FROM fugue_platform_artifacts\s+WHERE artifact_kind = \$1 AND scope_key = \$2 AND generation = \$3`).
		WithArgs(normalized.ArtifactKind, normalized.ScopeKey, normalized.Generation).
		WillReturnRows(platformArtifactEnsureRows(t, normalized))
	ensured, created, err := s.EnsurePlatformArtifact(input)
	mustNoErr(t, err)
	testkit.Requiref(t, !(created || ensured.ID != normalized.ID || ensured.GenerationSequence != 7 || ensured.Status != model.PlatformArtifactStatusValidated), "unexpected Postgres ensure result: created=%t artifact=%+v", created, ensured)
	mustNoErr(t, mock.ExpectationsWereMet())
}

func TestEnsurePlatformArtifactPostgresRecoversEquivalentConcurrentInsert(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	mustNoErr(t, err)
	t.Cleanup(func() { _ = db.Close() })
	s := &Store{databaseURL: "postgres://example", db: db, dbReady: true}
	configureTestPlatformArtifactSigning(s)
	input := platformArtifactEnsureFixture("routegen_pg_race", 100)
	existing, err := normalizePlatformArtifactForStore(input)
	mustNoErr(t, err)
	existing.GenerationSequence = 1
	existing, err = platformsafety.SignPlatformArtifact(existing, s.platformArtifactSigningKeyring())
	mustNoErr(t, err)

	exactIdentityQuery := `(?s)FROM fugue_platform_artifacts\s+WHERE artifact_kind = \$1 AND scope_key = \$2 AND generation = \$3`
	mock.ExpectQuery(exactIdentityQuery).
		WithArgs(existing.ArtifactKind, existing.ScopeKey, existing.Generation).
		WillReturnError(sql.ErrNoRows)
	mock.ExpectBegin()
	mock.ExpectExec(`(?s)INSERT INTO fugue_platform_artifact_generation_sequences`).
		WithArgs(existing.ArtifactKind, existing.ScopeKey, sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(`(?s)UPDATE fugue_platform_artifact_generation_sequences.*RETURNING last_sequence`).
		WithArgs(existing.ArtifactKind, existing.ScopeKey, sqlmock.AnyArg()).
		WillReturnRows(sqlmock.NewRows([]string{"last_sequence"}).AddRow(int64(1)))
	mock.ExpectQuery(`(?s)INSERT INTO fugue_platform_artifact_contents.*RETURNING content_hash`).
		WithArgs(existing.ContentHash, sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnRows(platformArtifactEnsureContentRows(t, existing))
	mock.ExpectQuery(`(?s)INSERT INTO fugue_platform_artifacts.*RETURNING id`).
		WillReturnError(&pgconn.PgError{Code: "23505", Message: "concurrent generation"})
	mock.ExpectRollback()
	mock.ExpectQuery(exactIdentityQuery).
		WithArgs(existing.ArtifactKind, existing.ScopeKey, existing.Generation).
		WillReturnRows(platformArtifactEnsureRows(t, existing))

	ensured, created, err := s.EnsurePlatformArtifact(input)
	mustNoErr(t, err)
	testkit.Requiref(t, !(created || ensured.ID != existing.ID || ensured.GenerationSequence != existing.GenerationSequence), "concurrent Postgres ensure did not return winner: created=%t artifact=%+v", created, ensured)
	mustNoErr(t, mock.ExpectationsWereMet())
}

func newPlatformArtifactEnsureTestStore(t *testing.T) *Store {
	t.Helper()
	s := newStoreTestDatabase(t, "")
	configureTestPlatformArtifactSigning(s)
	mustNoErr(t, s.Init())
	return s
}

func platformArtifactEnsureFixture(generation string, weight int) model.PlatformArtifact {
	return model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		Scope: model.PlatformArtifactScope{
			ScopeType:   "edge",
			EdgeGroupID: "edge-group-a",
			EdgeID:      "edge-a",
		},
		SchemaVersion:      model.PlatformArtifactSchemaVersionV1,
		Generation:         generation,
		Content:            map[string]any{"routes": []any{map[string]any{"weight": weight}}},
		CompatibilityFloor: model.BundleSchemaVersionV1,
		Metadata:           map[string]string{"source": "rollback-artifact-controller"},
		CreatedByType:      "controller",
		CreatedByID:        "rollback-artifact-controller",
	}
}

func platformArtifactEnsureRows(t *testing.T, artifact model.PlatformArtifact) *sqlmock.Rows {
	t.Helper()
	marshal := func(value any) []byte {
		raw, err := json.Marshal(value)
		mustNoErr(t, err)
		return raw
	}
	return sqlmock.NewRows([]string{
		"id", "artifact_kind", "scope_key", "scope_json", "schema_version", "generation", "generation_sequence", "status", "content_hash",
		"content_json", "validation_results_json", "compatibility_floor", "metadata_json",
		"created_by_type", "created_by_id", "provenance_json", "created_at", "updated_at",
	}).AddRow(
		artifact.ID, artifact.ArtifactKind, artifact.ScopeKey, marshal(artifact.Scope), artifact.SchemaVersion, artifact.Generation, artifact.GenerationSequence, artifact.Status, artifact.ContentHash,
		marshal(artifact.Content), marshal(artifact.ValidationResults), artifact.CompatibilityFloor, marshal(artifact.Metadata),
		artifact.CreatedByType, artifact.CreatedByID, marshal(artifact.Provenance), artifact.CreatedAt, artifact.UpdatedAt,
	)
}

func platformArtifactEnsureContentRows(t *testing.T, artifact model.PlatformArtifact) *sqlmock.Rows {
	t.Helper()
	raw, err := json.Marshal(artifact.Content)
	mustNoErr(t, err)
	return sqlmock.NewRows([]string{"content_hash", "content_json", "size_bytes", "created_at", "updated_at"}).
		AddRow(artifact.ContentHash, raw, int64(len(raw)), artifact.CreatedAt, artifact.UpdatedAt)
}
