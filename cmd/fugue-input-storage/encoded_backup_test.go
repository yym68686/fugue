package main

import (
	"os"
	"path/filepath"
	"testing"

	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestEncodedBackupFlagsKeepExportAndOfflineDecodeSeparate(t *testing.T) {
	export := map[string]bool{"mode": true, "backup-contract": true}
	testkit.Require(t, !(!validEncodedBackupFlags("encoded-backup", export) || validEncodedBackupFlags("decode-backup", export)), "incorrect export selection")
	for _, flag := range []string{"apply", "rehearse", "source-verification-contract", "digest", "backup-input", "backup-output"} {
		extra := map[string]bool{"mode": true, "backup-contract": true, flag: true}
		testkit.Require(t, !validEncodedBackupFlags("encoded-backup", extra), "export accepted unrelated flag", flag)
	}
	testkit.Require(t, validEncodedBackupFlags("decode-backup", map[string]bool{"mode": true, "backup-contract": true, "backup-input": true, "backup-output": true}), "offline decode rejected exact paths")
}

func TestEncodedBackupFailureLeavesNoOutputAndPreservesExistingFile(t *testing.T) {
	dir := t.TempDir()
	testkit.NoErr(t, os.Chmod(dir, 0700))
	in, out := filepath.Join(dir, "encoded.jsonl"), filepath.Join(dir, "input.json")
	testkit.NoErr(t, os.WriteFile(in, []byte(`incomplete`), 0600))
	c := store.CompilerInputBackupContract{Schema: store.CompilerInputBackupSchema, Digest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", ExpectedLogicalBytes: 1, MaxEncodedBytes: 1024}
	if r, err := decodeEncodedBackupFile(t.Context(), c, in, out); err == nil || r.Complete {
		t.Fatal("failed decode accepted")
	}
	entries, err := os.ReadDir(dir)
	testkit.Require(t, !(err != nil || len(entries) != 1), "partial decode file retained", len(entries), err)
	testkit.NoErr(t, os.WriteFile(out, []byte("retained"), 0600))
	if _, err = decodeEncodedBackupFile(t.Context(), c, in, out); err == nil {
		t.Fatal("existing output accepted")
	}
	data, _ := os.ReadFile(out)
	testkit.Require(t, string(data) == "retained", "existing output changed")
	testkit.NoErr(t, os.Chmod(in, 0644))
	if _, err = decodeEncodedBackupFile(t.Context(), c, in, filepath.Join(dir, "other")); err == nil {
		t.Fatal("nonprivate input accepted")
	}
}
