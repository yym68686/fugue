package store

import (
	"context"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/schemamigrate"
	"fugue/internal/testfixture/celldns"
	"fugue/internal/testkit"
	"net/url"
	"testing"
)

func prepareCompilerInputTestSchema(t *testing.T, s *Store) {
	t.Helper()
	if s.db == nil {
		return
	}
	// Only the standalone harness builds a private search_path. The
	// disposable database template already includes these migrations.
	address := testkit.Must(url.Parse(s.databaseURL))(t)
	if !address.Query().Has("search_path") {
		enforceCompilerInputHistoryTestPhase(t, s)
		return
	}
	for _, migrate := range []func(context.Context, string) error{schemamigrate.MigrateBoundedContent, schemamigrate.MigrateCompilerInputArchive, schemamigrate.MigrateCompilerInputCodec, schemamigrate.MigrateCompilerInputShared, schemamigrate.MigrateCompilerInputSeparated} {
		mustNoErr(t, migrate(t.Context(), s.databaseURL))
	}
	// The disposable test administrator installs the same fixed guard as CI.
	testkit.NoErr(t, testkit.Err(s.db.Exec(schemamigrate.CompilerInputZeroTempSQL)), "install compiler input zero-temp guard")
	enforceCompilerInputHistoryTestPhase(t, s)
}

func prepareAuthorizedCellDNSPublication(t *testing.T, s *Store, transition bool) (platformconfig.CompileRequest, []model.PlatformArtifact, []model.PlatformArtifactRelease) {
	t.Helper()
	if s.db == nil {
		return celldns.SourceAuthorizedRequest(t, transition)
	}
	req, policies, releases, inputs, sources := celldns.CompletePublication(t, transition, true)
	for _, input := range inputs {
		prepareCompiledInputPin(t, s, input)
		testkit.NoErr(t, testkit.Err2(s.EnsurePlatformArtifact(input.PolicyArtifact)))
	}
	for _, source := range sources {
		testkit.NoErr(t, testkit.Err2(s.EnsurePlatformArtifact(source)))
	}
	return req, policies, releases
}

// Persist exactly the normalized compiler input, using the real separated
// writer and full-readback pin protocol. Never synthesize verified pin rows or
// remove lineage to make a release admissible.
func prepareCompiledInputPin(t *testing.T, s *Store, compiled platformconfig.CompileResult) {
	t.Helper()
	prepareCompilerInputTestSchema(t, s)
	t.Setenv("FUGUE_COMPILER_INPUT_ARCHIVE_MIGRATION_ENABLED", "true")
	updateStoragePolicy(t, s, func(settings *storagePolicySnapshot) {
		settings.Policy.CompilerInputChunks = true
		settings.Separated.Policy = compilerInputCodecPolicy{Version: 1, Enabled: true}
	})
	digest := compiled.Lineage.InputSnapshotDigest
	mustNoErr(t, s.EnsurePlatformCompilerInput(compiled.InputSnapshot, digest))
	if pin, err := RunCompilerInputLocalPin(t.Context(), s.databaseURL, CompilerInputLocalPinOptions{Key: "fixture/compiled/" + digest[7:], Digest: digest, MaxRawBytes: 8 << 20, Apply: true}); err != nil || !pin.Verified {
		t.Fatal("complete independent compiler input readback", pin, err)
	}
}
