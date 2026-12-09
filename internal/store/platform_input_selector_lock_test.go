package store

import (
	"context"
	"fugue/internal/testkit"
	"testing"
	"time"

	"fugue/internal/model"
)

// Two old SHARE guards could coexist, then deadlock when both transactions
// inserted an LKG. The second guard must wait before either upsert starts.
func TestActivationPostgresSelectorGuardCannotDeadlockDuringUpsert(t *testing.T) {
	s, _, _ := inputActivationFixture(t, 0)
	db := s.db
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	first := testkit.Must(db.BeginTx(ctx, nil))(t)
	defer first.Rollback()
	selector := compilerInputActivationTuple{table: "fugue_platform_lkg_snapshots", key: compilerInputLKGSelectorKey(model.PlatformArtifactKindReleaseSet, "global")}
	mustNoErr(t, readCompilerInputActivationTuple(ctx, first, &selector, true))
	second := testkit.Must(db.BeginTx(ctx, nil))(t)
	defer second.Rollback()
	testkit.NoErr(t, testkit.Err(second.ExecContext(ctx, `SET LOCAL lock_timeout='50ms'`)))
	other := selector
	if err := readCompilerInputActivationTuple(ctx, second, &other, true); stringSQLState(err) != "55P03" {
		t.Fatalf("two selector guards could both reach a write upgrade: %v", err)
	}
	mustNoErr(t, second.Rollback())
	now := time.Now().UTC()
	snapshot := model.PlatformLKGSnapshot{ID: "neutral-lkg", ArtifactID: "activation-root", ArtifactKind: model.PlatformArtifactKindReleaseSet, ScopeKey: "global", SchemaVersion: "v1", Generation: "neutral-generation", ExpiresAt: now.Add(time.Hour), CreatedAt: now, UpdatedAt: now}
	testkit.NoErr(t, testkit.Err(pgUpsertPlatformLKGSnapshot(ctx, first, snapshot)), "guard could not upgrade to an upsert")
	mustNoErr(t, first.Commit())
	second = testkit.Must(db.BeginTx(ctx, nil))(t)
	defer second.Rollback()
	mustNoErr(t, readCompilerInputActivationTuple(ctx, second, &other, true))
	testkit.NoErr(t, testkit.Err(pgUpsertPlatformLKGSnapshot(ctx, second, snapshot)), "successor upsert blocked")
	mustNoErr(t, second.Commit())
}
