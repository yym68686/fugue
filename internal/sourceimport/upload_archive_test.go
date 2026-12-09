package sourceimport

import (
	"archive/zip"
	"bytes"
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"testing"
)

func TestExtractUploadArchiveSupportsZipAndNormalizesSingleRoot(t *testing.T) {
	t.Parallel()

	rootDir := t.TempDir()
	extractedRoot := testkit.Must(extractUploadArchive(rootDir, "demo-main.zip", mustUploadZipArchive(t, map[string]string{
		"demo-main/package.json":       "{\"name\":\"demo\"}\n",
		"demo-main/src/index.js":       "console.log('demo')\n",
		"demo-main/.DS_Store":          "ignored\n",
		"__MACOSX/._src/index.js":      "ignored\n",
		"demo-main/.well-known/ok.txt": "ok\n",
	})))(t)

	expectedRoot := filepath.Join(rootDir, "demo-main")
	testkit.Requiref(t, extractedRoot == expectedRoot, "expected extracted root %q, got %q", expectedRoot, extractedRoot)

	testkit.NoErr(t, testkit.Err(os.Stat(filepath.Join(extractedRoot, "package.json"))), "expected package.json in extracted root")
	testkit.NoErr(t, testkit.Err(os.Stat(filepath.Join(extractedRoot, "src", "index.js"))), "expected src/index.js in extracted root")
	if _, err := os.Stat(filepath.Join(rootDir, "__MACOSX")); !os.IsNotExist(err) {
		t.Fatalf("expected __MACOSX to be skipped, got err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(extractedRoot, ".DS_Store")); !os.IsNotExist(err) {
		t.Fatalf("expected .DS_Store to be skipped, got err=%v", err)
	}
}

func TestDetectUploadArchiveFormatRejectsMismatchedExtension(t *testing.T) {
	t.Parallel()

	testkit.WantErr(t, testkit.Err(DetectUploadArchiveFormat("demo.zip", []byte{0x1f, 0x8b, 0x08, 0x00})), "expected mismatched archive extension to fail")
}

func mustUploadZipArchive(t *testing.T, files map[string]string) []byte {
	t.Helper()

	var buffer bytes.Buffer
	writer := zip.NewWriter(&buffer)
	for name, content := range files {
		entry := testkit.Must(writer.Create(name))(t)
		testkit.NoErr(t, testkit.Err(entry.Write([]byte(content))), "write zip entry")
	}
	mustNoErr(t, writer.Close())
	return buffer.Bytes()
}
