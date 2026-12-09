package billingpausepg

import (
	"regexp"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
)

func TestBillingPauseListProjectsOnlyTenantEpisodes(t *testing.T) {
	db, mock, err := sqlmock.New()
	testkit.NoErr(t, err)
	defer db.Close()
	now := time.Now().UTC()
	rows := sqlmock.NewRows([]string{"workload_id", "kind", "name", "paused_at", "stopped_at"}).
		AddRow("app", model.BillingWorkloadApp, "application", now, nil).
		AddRow("database", model.BillingWorkloadPostgres, "database", now, now.Add(time.Second))
	mock.ExpectQuery(regexp.QuoteMeta("WHERE p.tenant_id=$1 AND (COALESCE(a.status_json->>'phase', b.status, 'deleted') <> 'deleted') AND ($2='' OR COALESCE(a.project_id,b.project_id)=$2) AND ($3='' OR p.workload_id=$3 OR b.owner_app_id=$3)")).
		WithArgs("tenant", "project", "app").WillReturnRows(rows)
	pauses, err := List(t.Context(), db, "tenant", "project", "app")
	testkit.Requiref(t, !(err != nil || len(pauses) != 2 || pauses[0].Phase != model.BillingWorkloadPausing || pauses[1].Phase != model.BillingWorkloadPaused), "pause projections = %+v, %v", pauses, err)
	testkit.NoErr(t, mock.ExpectationsWereMet())
}

func TestBillingPauseHeldCanUseTheAdmissionTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	testkit.NoErr(t, err)
	defer db.Close()
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT EXISTS(SELECT 1 FROM fugue_billing_workload_pauses WHERE tenant_id=$1 AND workload_id=$2)")).
		WithArgs("tenant", "workload").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))
	mock.ExpectRollback()
	tx, err := db.BeginTx(t.Context(), nil)
	testkit.NoErr(t, err)
	defer tx.Rollback()
	if held, err := Held(t.Context(), tx, "tenant", "workload"); err != nil || !held {
		t.Fatalf("Hold = %t, %v", held, err)
	}
	testkit.NoErr(t, tx.Rollback())
	testkit.NoErr(t, mock.ExpectationsWereMet())
}
