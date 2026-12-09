package store

import (
	"encoding/json"
	"errors"
	"regexp"
	"testing"

	"fugue/internal/model"

	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
)

func TestDeleteObjectStoreRetainsOtherStoresAndRequiresRevokedGrants(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	seedStoreTestIdentity(t, s, "tenant", "project", "")
	for _, id := range []string{"one", "two"} {
		mustNoErr(t, s.SaveObjectStore(model.ObjectStore{ID: id, TenantID: "tenant", ProjectID: "project", Name: id, Status: "active"}))
		mustNoErr(t, s.SaveObjectStorageCredential(model.ObjectStorageCredentialRecord{Credential: model.ObjectStorageCredential{ID: "grant-" + id, StoreID: id, Name: "writer", Status: "active"}}))
	}
	v, _ := s.GetObjectStore("one")
	if err := s.DeleteObjectStore(v.ID); !errors.Is(err, ErrConflict) {
		t.Fatal("active store removed", err)
	}
	v.Status = "deleting"
	mustNoErr(t, s.SaveObjectStore(v))
	if err := s.DeleteObjectStore(v.ID); !errors.Is(err, ErrConflict) {
		t.Fatal("live grant removed", err)
	}
	recs, _ := s.ListObjectStorageCredentials(v.ID)
	recs[0].Credential.Status = "revoked"
	mustNoErr(t, s.SaveObjectStorageCredential(recs[0]))
	mustNoErr(t, s.DeleteObjectStore(v.ID))
	if _, err := s.GetObjectStore("two"); err != nil {
		t.Fatal("other store removed", err)
	}
	if recs, err := s.ListObjectStorageCredentials("two"); err != nil || len(recs) != 1 {
		t.Fatal("other grants removed", err)
	}
	if _, err := s.GetObjectStore(v.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("deleted store remains", err)
	}
	if err := s.DeleteObjectStore(v.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("missing store not detected", err)
	}
}

func TestDeleteObjectStorePostgresRollsBackCredentialRemovalOnFailure(t *testing.T) {
	db, mock, err := sqlmock.New()
	mustNoErr(t, err)
	defer db.Close()
	s := &Store{databaseURL: "postgres://test", db: db, dbReady: true}
	v, _ := json.Marshal(model.ObjectStore{ID: "one", Status: "deleting"})
	rec, _ := json.Marshal(model.ObjectStorageCredentialRecord{Credential: model.ObjectStorageCredential{ID: "grant", StoreID: "one", Status: "revoked"}})
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT body FROM fugue_object_stores WHERE id=$1 FOR UPDATE")).WithArgs("one").WillReturnRows(sqlmock.NewRows([]string{"body"}).AddRow(v))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT body FROM fugue_object_storage_credentials WHERE store_id=$1 FOR UPDATE")).WithArgs("one").WillReturnRows(sqlmock.NewRows([]string{"body"}).AddRow(rec))
	mock.ExpectExec(regexp.QuoteMeta("DELETE FROM fugue_object_storage_credentials WHERE store_id=$1")).WithArgs("one").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta("DELETE FROM fugue_object_stores WHERE id=$1")).WithArgs("one").WillReturnError(errors.New("synthetic failure"))
	mock.ExpectRollback()
	testkit.Require(t, s.DeleteObjectStore("one") != nil, "failed store removal committed")
	mustNoErr(t, mock.ExpectationsWereMet())
}
