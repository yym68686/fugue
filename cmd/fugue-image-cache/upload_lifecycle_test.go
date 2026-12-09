package main

import (
	"bytes"
	"errors"
	"fugue/internal/testkit"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestUploadGCSessionActivityProtectsBothFilesAndBudget(t *testing.T) {
	c := &imageCache{storeDir: t.TempDir(), uploadTTL: time.Hour, uploadGCMaxBytes: 1, uploadOpenFiles: func() (map[string]bool, error) { return map[string]bool{}, nil }}
	state, err := c.createBlobUpload("demo", strings.NewReader("partial"))
	testkit.NoErr(t, err)
	old := time.Now().Add(-2 * time.Hour)
	testkit.NoErr(t, os.Chtimes(c.blobUploadStatePath(state.UUID), old, old))
	// Old JSON plus a recently written data file is one active resumable session.
	result, err := c.cleanupStaleBlobUploads(time.Now())
	testkit.NoErr(t, err)
	testkit.Requiref(t, !(len(result.Candidates) != 0 || len(result.Deleted) != 0), "fresh session split: %+v", result)
	state.UpdatedAt = old
	state.CreatedAt = old
	testkit.NoErr(t, c.writeBlobUploadState(state))
	for _, p := range []string{c.blobUploadStatePath(state.UUID), c.blobUploadDataPath(state.UUID)} {
		testkit.NoErr(t, os.Chtimes(p, old, old))
	}
	result, err = c.cleanupStaleBlobUploads(time.Now())
	testkit.NoErr(t, err)
	testkit.Requiref(t, !(len(result.Deleted) != 0 || len(result.Skipped) != 2 || result.Skipped[0].Reason != "upload_budget_exhausted"), "budget split session: %+v", result)
	c.uploadGCMaxBytes = 1 << 20
	result, err = c.cleanupStaleBlobUploads(time.Now())
	testkit.Requiref(t, !(err != nil || len(result.Deleted) != 2), "expired session not reclaimed: %+v %v", result, err)
}

type partialUploadError struct{ read bool }

func (r *partialUploadError) Read(p []byte) (int, error) {
	if r.read {
		return 0, io.ErrUnexpectedEOF
	}
	r.read = true
	return copy(p, []byte("partial")), io.ErrUnexpectedEOF
}
func TestUploadInterruptedAppendPersistsActualLength(t *testing.T) {
	c := &imageCache{storeDir: t.TempDir()}
	state, err := c.createBlobUpload("demo", nil)
	testkit.NoErr(t, err)
	if _, err = c.appendBlobUpload("demo", state.UUID, &partialUploadError{}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("lost transport error: %v", err)
	}
	state, err = c.readBlobUploadState(state.UUID)
	testkit.Requiref(t, !(err != nil || state.SizeBytes != 7), "partial length lost: %+v %v", state, err)
	state, err = c.appendBlobUpload("demo", state.UUID, strings.NewReader("more"))
	testkit.Requiref(t, !(err != nil || state.SizeBytes != 11), "resume length corrupt: %+v %v", state, err)
}
func TestUploadGCDoesNotRaceHTTPRequestOrTraverseSymlink(t *testing.T) {
	c := &imageCache{storeDir: t.TempDir(), uploadTTL: time.Hour, uploadOpenFiles: func() (map[string]bool, error) { return map[string]bool{}, nil }}
	state, err := c.createBlobUpload("demo", nil)
	testkit.NoErr(t, err)
	reader, writer := io.Pipe()
	done := make(chan struct{})
	started := make(chan struct{})
	go func() {
		defer close(done)
		r := httptest.NewRequest(http.MethodPatch, "/v2/demo/blobs/uploads/"+state.UUID, reader)
		close(started)
		c.ServeHTTP(httptest.NewRecorder(), r)
	}()
	<-started
	// Writing a byte guarantees the handler entered io.Copy under its read lock.
	if _, err := writer.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	result, err := c.cleanupStaleBlobUploads(time.Now().Add(48 * time.Hour))
	testkit.Requiref(t, !(err != nil || len(result.Deleted) != 0), "removed in-flight upload: %+v %v", result, err)
	writer.Close()
	<-done
	outside := filepath.Join(t.TempDir(), "outside")
	os.WriteFile(outside, []byte("keep"), 0600)
	os.Symlink(outside, filepath.Join(c.storeDir, "upload-symlink"))
	result, err = c.cleanupStaleBlobUploads(time.Now().Add(48 * time.Hour))
	testkit.NoErr(t, err)
	got, err := os.ReadFile(outside)
	testkit.Require(t, !(err != nil || !bytes.Equal(got, []byte("keep"))), "followed symlink")
	for _, e := range result.Deleted {
		testkit.Require(t, e.Path != "upload-symlink", "treated symlink as temporary regular file")
	}
}
func TestImageCachePruneBindsMutableTagToExpectedDigest(t *testing.T) {
	testkit.Require(t, !manifestMatchesPruneTarget(imageCacheManifestRecord{Repo: "demo", Target: "old", Digest: "sha256:" + strings.Repeat("b", 64)}, imageCachePruneRequest{repo: "demo", target: "old", digest: "sha256:" + strings.Repeat("a", 64)}), "retargeted tag accepted stale delete authority")
}
