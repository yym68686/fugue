package sourceimport

import (
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"testing"
)

func TestDetectPrimaryTechStackPrefersNextjsOverReact(t *testing.T) {
	t.Parallel()

	repoDir := t.TempDir()
	testkit.NoErr(t, os.WriteFile(filepath.Join(repoDir, "package.json"), []byte(`{
  "dependencies": {
    "next": "15.0.0",
    "react": "19.0.0",
    "react-dom": "19.0.0"
  }
}`), 0o644), "write package.json")

	testkit.Equal(t, detectPrimaryTechStack(repoDir, "."), "nextjs", "expected nextjs stack, got")
}

func TestDetectPrimaryTechStackWalksUpFromStaticOutputDir(t *testing.T) {
	t.Parallel()

	repoDir := t.TempDir()
	mustNoErr(t, os.MkdirAll(filepath.Join(repoDir, "dist"), 0o755))
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "dist", "index.html"), []byte("<html></html>"), 0o644))
	testkit.NoErr(t, os.WriteFile(filepath.Join(repoDir, "package.json"), []byte(`{
  "dependencies": {
    "next": "15.0.0",
    "react": "19.0.0"
  }
}`), 0o644), "write package.json")

	testkit.Equal(t, detectPrimaryTechStack(repoDir, "dist"), "nextjs", "expected nextjs stack from dist source dir, got")
}

func TestDetectPrimaryTechStackRecognizesPythonSourceWithoutManifest(t *testing.T) {
	t.Parallel()

	repoDir := t.TempDir()
	mustNoErr(t, os.WriteFile(filepath.Join(repoDir, "main.py"), []byte("print('hello')\n"), 0o644))

	testkit.Equal(t, detectPrimaryTechStack(repoDir, "."), "python", "expected python stack, got")
}
