package store

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestDataGCReferencesFenceWritersAndPreserveExpiredAuthorization(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "tenant")
	w, err := s.CreateDataWorkspace(model.DataWorkspace{TenantID: tenant.ID, Name: "data"})
	mustNoErr(t, err)
	expired := time.Now().Add(-24 * time.Hour)
	manifest := model.DataManifest{Entries: []model.DataManifestEntry{{Kind: "file", SHA256: "abcd", RelativePath: "file", AssetName: "asset", Size: 1}}}
	_, err = s.CreateDataTransfer(model.DataTransfer{WorkspaceID: w.ID, Direction: "upload", Status: "running", Manifest: manifest, ExpiresAt: &expired})
	mustNoErr(t, err)
	refs, err := s.ListDataGCReferences(context.Background())
	testkit.Requiref(t, !(err != nil || len(refs) == 0), "expired authorization lost live references: %+v %v", refs, err)
	acquired, err := s.WithAdvisoryLock(context.Background(), DataReferenceLock, func() error {
		_, e := s.CreateDataSnapshot(model.DataSnapshot{WorkspaceID: w.ID, Version: "one", Manifest: manifest})
		testkit.Requiref(t, errors.Is(e, ErrConflict), "writer bypassed GC fence: %v", e)
		return nil
	})
	testkit.Require(t, !(!acquired || err != nil), acquired, err)
}
