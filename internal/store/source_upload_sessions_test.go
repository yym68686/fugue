package store

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"sync"
	"testing"
)

func TestSourceSessionChunksPersistAndSubmissionReservationIsAtomic(t *testing.T) {
	fixture := "source-session"
	s := newStoreTestDatabase(t, fixture)
	tenant, _ := s.CreateTenant("Upload tenant")
	archive := bytes.Repeat([]byte("x"), SourceUploadChunkSize+9)
	hash := fmt.Sprintf("%x", sha256.Sum256(archive))
	v, err := s.CreateSourceUploadSession(model.SourceUploadSession{TenantID: tenant.ID, RequestID: "source-request", Filename: "archive.tgz", SizeBytes: int64(len(archive)), SHA256: hash})
	mustNoErr(t, err)
	first := archive[:SourceUploadChunkSize]
	_, err = s.PutSourceUploadChunk(v.ID, 0, fmt.Sprintf("%x", sha256.Sum256(first)), first)
	mustNoErr(t, err)
	s = newStoreTestDatabase(t, fixture)
	testkit.NoErr(t, s.Init())
	v, err = s.GetSourceUploadSession(v.ID)
	testkit.Require(t, !(err != nil || len(v.Chunks) != 1), v, err)
	if _, err = s.PutSourceUploadChunk(v.ID, 1, hash, []byte("changed")); !errors.Is(err, ErrInvalidInput) {
		t.Fatal("wrong chunk accepted", err)
	}
	tail := archive[SourceUploadChunkSize:]
	if _, err = s.PutSourceUploadChunk(v.ID, 1, fmt.Sprintf("%x", sha256.Sum256(tail)), tail); err != nil {
		t.Fatal(err)
	}
	v, err = s.CompleteSourceUploadSession(v.ID)
	mustNoErr(t, err)
	var wg sync.WaitGroup
	started := make(chan bool, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, ok, err := s.BeginSourceUploadSubmission(v.ID, hash)
			testkit.Check(t, err == nil, err)
			started <- ok
		}()
	}
	wg.Wait()
	close(started)
	count := 0
	for ok := range started {
		if ok {
			count++
		}
	}
	testkit.Requiref(t, count == 1, "started %d submissions", count)
	// A lost handler after reservation remains explicitly uncertain and cannot be retried.
	recovered, ok, err := s.BeginSourceUploadSubmission(v.ID, hash)
	testkit.Require(t, !(err != nil || ok || recovered.State != "submitting"), recovered, ok, err)
}
