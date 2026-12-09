package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"fugue/internal/model"

	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
)

func TestPostgresExpectedConsumerSetDeadlinesSurviveRoundTrip(t *testing.T) {
	db, _, _ := hotInventoryTestDatabase(t)
	set := expectedConsumerSetFixture(t, 1)
	set.HeartbeatDeadline = set.HeartbeatDeadline.Truncate(time.Microsecond).Add(789 * time.Nanosecond)
	set.ConvergenceDeadline = set.ConvergenceDeadline.Truncate(time.Microsecond).Add(789 * time.Nanosecond)
	set.Consumers[0].HeartbeatDeadline = set.HeartbeatDeadline
	set.Consumers[0].ConvergenceDeadline = set.ConvergenceDeadline
	stored := testkit.Must(pgInsertPlatformExpectedConsumerSet(t.Context(), db, set))(t)
	testkit.Requiref(t, !(!stored.HeartbeatDeadline.Equal(set.HeartbeatDeadline.Truncate(time.Microsecond)) ||
		!stored.Consumers[0].HeartbeatDeadline.Equal(set.HeartbeatDeadline)), "fixture did not exercise different database precisions: %+v", stored)
	testkit.NoErr(t, testkit.Err(normalizePlatformExpectedConsumerSetForStore(stored)), "stored expected consumer set no longer validates")
	stored.Consumers[0].ConvergenceDeadline = stored.ConvergenceDeadline.Add(time.Microsecond)
	if _, err := normalizePlatformExpectedConsumerSetForStore(stored); !errors.Is(err, ErrInvalidInput) {
		t.Fatal("member deadline genuinely beyond its set bound was accepted", err)
	}
}

// This SQL mock checks row persistence/scanning. Public registration's complete
// signed-closure and verified-pin gate is covered by the real PostgreSQL tests
// in platform_input_consumer_admission_test.go.
func TestPostgresPlatformExpectedConsumerSetInsertGetAndList(t *testing.T) {
	t.Parallel()

	db, mock := testkit.Must2(sqlmock.New())(t)
	t.Cleanup(func() { _ = db.Close() })
	s := &Store{databaseURL: "postgres://example", db: db, dbReady: true}
	set := testkit.Must(normalizePlatformExpectedConsumerSetForStore(expectedConsumerSetFixture(t, 1)))(t)

	mock.ExpectBegin()
	mock.ExpectExec(`SELECT pg_advisory_xact_lock_shared`).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(`(?s)INSERT INTO fugue_platform_expected_consumer_sets .*RETURNING`).
		WillReturnRows(expectedConsumerSetRows(t, set))
	mock.ExpectCommit()
	ctx := context.Background()
	tx := testkit.Must(db.BeginTx(ctx, nil))(t)
	defer tx.Rollback()
	mustNoErr(t, pgLockPromotionScope(ctx, tx, set.ScopeKey, false))
	created := testkit.Must(pgInsertPlatformExpectedConsumerSet(ctx, tx, set))(t)
	mustNoErr(t, tx.Commit())
	testkit.Requiref(t, !(created.ID != set.ID || len(created.Consumers) != 1), "unexpected created expected consumer set: %+v", created)

	mock.ExpectQuery(`(?s)FROM fugue_platform_expected_consumer_sets\s+WHERE id = \$1`).
		WithArgs(set.ID).
		WillReturnRows(expectedConsumerSetRows(t, set))
	got := testkit.Must(s.GetPlatformExpectedConsumerSet(set.ID))(t)
	testkit.Requiref(t, !(got.TopologyRevision != set.TopologyRevision || got.Consumers[0].ConsumerID != set.Consumers[0].ConsumerID), "unexpected postgres expected consumer set: %+v", got)

	mock.ExpectQuery(`(?s)FROM fugue_platform_expected_consumer_sets\s+WHERE TRUE.*release_set_id = \$1.*artifact_kind = \$2.*scope_key = \$3.*LIMIT \$4`).
		WithArgs(set.ReleaseSetID, set.ArtifactKind, set.ScopeKey, 10).
		WillReturnRows(expectedConsumerSetRows(t, set))
	listed := testkit.Must(s.ListPlatformExpectedConsumerSets(model.PlatformExpectedConsumerSetFilter{ReleaseSetID: set.ReleaseSetID, ArtifactKind: set.ArtifactKind, ScopeKey: set.ScopeKey, Limit: 10}))(t)
	testkit.Requiref(t, !(len(listed) != 1 || listed[0].ID != set.ID), "unexpected postgres expected consumer sets: %+v", listed)
	mustNoErr(t, mock.ExpectationsWereMet())
}

func expectedConsumerSetRows(t *testing.T, set model.PlatformExpectedConsumerSet) *sqlmock.Rows {
	t.Helper()
	scopeJSON := testkit.Must(json.Marshal(set.Scope))(t)
	consumersJSON := testkit.Must(json.Marshal(set.Consumers))(t)
	return sqlmock.NewRows([]string{
		"id", "release_set_id", "artifact_release_id", "artifact_kind", "scope_key", "scope_json",
		"expected_generation", "topology_revision", "revision", "requires_consumers",
		"required_cardinality", "optional_cardinality", "heartbeat_deadline",
		"convergence_deadline", "consumers_json", "created_at", "updated_at",
	}).AddRow(
		set.ID, set.ReleaseSetID, set.ArtifactReleaseID, set.ArtifactKind, set.ScopeKey, scopeJSON,
		set.ExpectedGeneration, set.TopologyRevision, set.Revision, set.RequiresConsumers,
		set.RequiredCardinality, set.OptionalCardinality, set.HeartbeatDeadline,
		set.ConvergenceDeadline, consumersJSON, set.CreatedAt, set.UpdatedAt,
	)
}
