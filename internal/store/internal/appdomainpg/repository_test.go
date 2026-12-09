package appdomainpg

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/store/contract"

	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
)

func TestHostnameWriteChecksTenantWhileHoldingTheAppLock(t *testing.T) {
	db, mock, err := sqlmock.New()
	testkit.NoErr(t, err)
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
	testkit.Requiref(t, !(!locked || !errors.Is(err, contract.ErrInvalidInput)), "foreign tenant write: app locked=%t, error=%v", locked, err)
	testkit.NoErr(t, mock.ExpectationsWereMet())
}

func TestAppDeletionKeepsDomainAndCertificateCleanupInTheCallerTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	testkit.NoErr(t, err)
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.BeginTx(t.Context(), nil)
	testkit.NoErr(t, err)
	defer tx.Rollback()
	sentinel := errors.New("hostname cleanup interrupted")
	mock.ExpectExec(`DELETE FROM fugue_edge_tls_certificates`).WithArgs("app-a").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`DELETE FROM fugue_app_domains`).WithArgs("app-a").WillReturnError(sentinel)
	mock.ExpectRollback()
	if err := (Repository{}).DeleteByAppTx(t.Context(), tx, "app-a"); !errors.Is(err, sentinel) {
		t.Fatalf("cleanup returned %v", err)
	}
	testkit.NoErr(t, tx.Rollback())
	testkit.NoErr(t, mock.ExpectationsWereMet())
}
