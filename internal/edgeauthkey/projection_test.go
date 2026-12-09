package edgeauthkey

import (
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"testing"
)

func TestLoadAtomicProjectionRejectsMixedGeneration(t *testing.T) {
	dir := t.TempDir()
	writeProjection := func(generation, key string) string {
		t.Helper()
		data := filepath.Join(dir, ".."+generation)
		testkit.NoErr(t, os.Mkdir(data, 0o700))
		for name, value := range map[string]string{KeyFile: key, KeyIDFile: "public-data-plane-release", GenerationFile: generation} {
			testkit.NoErr(t, os.WriteFile(filepath.Join(data, name), []byte(value+"\n"), 0o600))
		}
		return filepath.Base(data)
	}
	first := writeProjection("generation-00000001", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	testkit.NoErr(t, os.Symlink(first, filepath.Join(dir, "..data")))
	for _, name := range []string{KeyFile, KeyIDFile, GenerationFile} {
		testkit.NoErr(t, os.Symlink(filepath.Join("..data", name), filepath.Join(dir, name)))
	}
	snapshot, err := Load(dir)
	testkit.Requiref(t, !(err != nil || snapshot.Generation != "generation-00000001"), "load projection: %+v err=%v", snapshot, err)
	second := writeProjection("generation-00000002", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	testkit.NoErr(t, os.Remove(filepath.Join(dir, "..data")))
	testkit.NoErr(t, os.Symlink(second, filepath.Join(dir, "..data")))
	rotated, err := Load(dir)
	testkit.Requiref(t, !(err != nil || rotated.Generation != "generation-00000002" || Equal(snapshot, rotated)), "rotation was not distinguished: old=%+v new=%+v err=%v", snapshot, rotated, err)
	// Mixing a new key with the old generation is a semantically different
	// snapshot and cannot validate an envelope signed by either stable tuple.
	testkit.NoErr(t, os.WriteFile(filepath.Join(dir, second, GenerationFile), []byte("generation-00000001\n"), 0o400))
	mixed, err := Load(dir)
	testkit.Requiref(t, !(err != nil || Equal(snapshot, mixed) || Equal(rotated, mixed)), "mixed key/generation was accepted as a stable known tuple: %+v err=%v", mixed, err)
}
