package workspaceworker

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"fugue/internal/testpostgres"
)

func TestTransferExpiryPassRecoversAfterPostgreSQLSessionLoss(t *testing.T) {
	dsn := testpostgres.Database(t, "")
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	old, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	replacement, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	expectNoClaim := func(db *sql.DB) {
		t.Helper()
		ran, err := RunTransferExpiryPass(ctx, db, func(context.Context, TransferClaim) (TransferExpiryEvidence, error) {
			t.Error("unexpected transfer expiry dispatch")
			return TransferExpiryEvidence{}, nil
		})
		if ran || err != nil {
			t.Fatalf("expected an idle pass, ran=%v err=%v", ran, err)
		}
	}
	const (
		ownerKey = "storage-maintenance-writer/v1"
		jobID    = "storage_job_1_aaaaaaaaaaaa"
	)
	exec("INSERT INTO public.fugue_meta(key,value) VALUES($1,'api')", ownerKey)
	exec(`INSERT INTO public.fugue_storage_maintenance_jobs(id,kind,scope_id,status,updated_at,body)
		VALUES($1,'transfer-expiry','','queued',now(),jsonb_build_object('id',$1::text,
			'kind','transfer-expiry','status','queued','execute',false,'created_at',now(),'updated_at',now(),'attempts',0))`, jobID)
	expectNoClaim(old)
	exec("UPDATE public.fugue_meta SET value='worker' WHERE key=$1", ownerKey)
	ev := TransferExpiryEvidence{IdleDays: 30, Preview: true}
	ran, err := RunTransferExpiryPass(ctx, old, func(runCtx context.Context, claim TransferClaim) (TransferExpiryEvidence, error) {
		if claim.Job.ID != jobID || claim.Job.Attempts != 1 || claim.Job.Execute {
			t.Fatal("worker did not preserve the durable preview")
		}
		expectNoClaim(replacement)
		var pid int
		if err := claim.conn.QueryRowContext(runCtx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
			t.Fatal(err)
		}
		var ended bool
		if err := admin.QueryRowContext(runCtx, "SELECT pg_terminate_backend($1,5000)", pid).Scan(&ended); err != nil || !ended {
			t.Fatalf("terminate test session: ended=%v err=%v", ended, err)
		}
		select {
		case <-runCtx.Done():
			if !errors.Is(context.Cause(runCtx), ErrClaimLost) {
				t.Fatalf("callback missed session loss: %v", context.Cause(runCtx))
			}
		case <-time.After(4 * time.Second):
			t.Fatal("callback was not canceled after losing its session")
		}
		return ev, nil
	})
	if !ran || !errors.Is(err, ErrClaimLost) {
		t.Fatalf("former worker completed after disconnect: ran=%v err=%v", ran, err)
	}
	expectNoClaim(replacement)
	exec(`UPDATE public.fugue_storage_maintenance_jobs SET body=jsonb_set(body,'{retry_at}',to_jsonb(now()-interval '1 second')) WHERE id=$1`, jobID)
	observed := IdleTransfer{ID: "data_transfer_1_aaaaaaaaaaaa", UpdatedAt: time.Now()}
	preview := ExecuteTransferExpiry(transferExpiryFixture{idle: []IdleTransfer{observed}})
	ran, err = RunTransferExpiryPass(ctx, replacement, func(ctx context.Context, claim TransferClaim) (TransferExpiryEvidence, error) {
		if claim.Job.ID != jobID || claim.Job.Execute || claim.Job.Attempts != 2 {
			t.Fatal("replacement did not resume the same job after its lease")
		}
		return preview(ctx, claim)
	})
	if !ran || err != nil {
		t.Fatalf("replacement failed: ran=%v err=%v", ran, err)
	}
	var status, previewFlag, candidate string
	if err := admin.QueryRowContext(ctx, `SELECT status,body#>>'{result,preview}',body#>>'{result,transfer_ids,0}'
		FROM public.fugue_storage_maintenance_jobs WHERE id=$1`, jobID).Scan(&status, &previewFlag, &candidate); err != nil ||
		status != "succeeded" || previewFlag != "true" || candidate != observed.ID {
		t.Fatalf("replacement result missing: status=%q preview=%q candidate=%q err=%v", status, previewFlag, candidate, err)
	}
}
