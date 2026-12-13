package sourceimport

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
)

func TestUploadedArchiveChecksInputBeforeBuilder(t *testing.T) {
	data := mustUploadTestTarGz(t, map[string]string{"index.html": "hello"})
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	halt := errors.New("recorded build rejection")
	calls := 0
	ctx := WithBuildInputGuard(context.Background(), func(id string) error {
		calls++
		if id != digest {
			t.Fatalf("wrong build identity: %q", id)
		}
		return halt
	})
	importer := Importer{WorkDir: t.TempDir()}
	_, err := importer.ImportUploadedArchiveSource(ctx, UploadSourceImportRequest{UploadID: "upload", ArchiveFilename: "sample.tgz", ArchiveData: data, ArchiveSHA256: digest, ArchiveSizeBytes: int64(len(data)), RegistryPushBase: "registry.example.invalid"})
	if calls != 1 || !errors.Is(err, halt) {
		t.Fatalf("guard calls=%d err=%v", calls, err)
	}
}
