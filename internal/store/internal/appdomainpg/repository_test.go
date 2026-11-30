package appdomainpg

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/store/contract"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestHostnameWriteChecksTenantWhileHoldingTheAppLock(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	locked := false
	repository := New(db, func(ctx context.Context, tx *sql.Tx, appID string) (string, error) {
		var tenant string
		err := tx.QueryRowContext(ctx, `SELECT tenant_id FROM fugue_apps WHERE id = $1 FOR UPDATE`, appID).Scan(&tenant)
		locked = err == nil
		return tenant, err
	}, func(err error) error { return err })
	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT tenant_id FROM fugue_apps WHERE id = \$1 FOR UPDATE`).WithArgs("app-a").
		WillReturnRows(sqlmock.NewRows([]string{"tenant_id"}).AddRow("tenant-a"))
	mock.ExpectRollback()
	_, err = repository.PutAppDomain(model.AppDomain{Hostname: "example.test", AppID: "app-a", TenantID: "tenant-b", DNSMode: model.AppDomainDNSModeExternal})
	if !locked || !errors.Is(err, contract.ErrInvalidInput) {
		t.Fatalf("foreign tenant write: app locked=%t, error=%v", locked, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestAppDeletionKeepsDomainAndCertificateCleanupInTheCallerTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	sentinel := errors.New("hostname cleanup interrupted")
	mock.ExpectExec(`DELETE FROM fugue_edge_tls_certificates`).WithArgs("app-a").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`DELETE FROM fugue_app_domains`).WithArgs("app-a").WillReturnError(sentinel)
	mock.ExpectRollback()
	if err := (Repository{}).DeleteByAppTx(t.Context(), tx, "app-a"); !errors.Is(err, sentinel) {
		t.Fatalf("cleanup returned %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
