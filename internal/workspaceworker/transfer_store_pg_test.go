package workspaceworker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/objectstorage"
	"fugue/internal/store/contract"
	"fugue/internal/testpostgres"
	"fugue/internal/workspacetransferschema"
)

func TestTransferExpiryPostgreSQLAdapterFencesAndRetries(t *testing.T) {
	dsn := testpostgres.Database(t, "")
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	worker, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	worker.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	exec := func(stmt string, args ...any) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, stmt, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Strip only the new scope from the isolated clone and rehearse upgrading
	// the old queue installation as well as reapplying the additive migration.
	exec("DROP SCHEMA fugue_workspace_transfer_expiry CASCADE")
	for range 2 {
		if err := workspacetransferschema.Install(ctx, dsn); err != nil {
			t.Fatal(err)
		}
	}
	const (
		item     = "data_transfer_1_aaaaaaaaaaaa"
		other    = "data_transfer_1_bbbbbbbbbbbb"
		preview  = "storage_job_1_cccccccccccc"
		execute  = "storage_job_1_dddddddddddd"
		original = "data_backend_original"
	)
	exec(`INSERT INTO public.fugue_meta(key,value) VALUES('storage-maintenance-writer/v1','worker')`)
	exec(`INSERT INTO public.fugue_data_workspaces(id,name,slug,storage_backend_id,assets_json,created_at,updated_at)
		  VALUES('fixture','fixture','fixture','data_backend_replacement','[]',now(),now())`)
	exec(`INSERT INTO public.fugue_data_transfers(id,workspace_id,direction,status,target,plan_blobs_json,created_at,updated_at,expires_at)
		  VALUES($1,'fixture','upload','running',$2,
			'[{"object_key":"blob","upload_id":"old-upload","upload_mode":"multipart","upload_url":"unused"}]',
			now()-interval '40 days',now()-interval '32 days',now()-interval '32 days'),
			($3,'fixture','download','running','cli','null',now()-interval '40 days',now()-interval '31 days',NULL)`, item, original, other)
	var calls atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.Path != "/fixture-bucket/original/blob" ||
			r.URL.Query().Get("uploadId") != "old-upload" {
			t.Errorf("unexpected cleanup request: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		calls.Add(1)
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, "<Error><Code>NoSuchUpload</Code></Error>")
	}))
	defer provider.Close()
	originalBackend := model.DataBackend{ID: original, Provider: model.DataBackendProviderS3, Region: "us-east-1",
		Bucket: "fixture-bucket", Endpoint: provider.URL, Prefix: "original",
		Capabilities: model.DataBackendCapabilities{S3Compatible: true},
		Credentials:  model.DataBackendCredentials{AccessKeyID: "fixture-key", SecretAccessKey: "fixture-secret"}}
	placement, err := objectstorage.MultipartPlacementCommitment(originalBackend, "blob")
	if err != nil {
		t.Fatal(err)
	}
	var recorded bool
	if err := admin.QueryRowContext(ctx, `SELECT fugue_workspace_upload_origin.record_v1(id,updated_at,jsonb_build_array(
		jsonb_build_object('object_key','blob','upload_id','old-upload','placement_sha256',$2::text)))
		FROM public.fugue_data_transfers WHERE id=$1`, item, placement).Scan(&recorded); err != nil || !recorded {
		t.Fatalf("recorded original upload=%v: %v", recorded, err)
	}
	seed := func(id string, write bool) {
		exec(`INSERT INTO public.fugue_storage_maintenance_jobs(id,kind,scope_id,status,updated_at,body)
			VALUES($1,'transfer-expiry','','queued',now(),jsonb_build_object('id',$1::text,
			  'kind','transfer-expiry','status','queued','execute',$2::boolean,'created_at',now(),'updated_at',now(),'attempts',0))`, id, write)
	}
	role := fmt.Sprintf("workspace_expiry_fixture_%d", time.Now().UnixNano())
	exec("CREATE ROLE " + role)
	t.Cleanup(func() {
		db, err := sql.Open("pgx", dsn)
		if err == nil {
			defer db.Close()
			_, err = db.Exec("DROP OWNED BY " + role)
			if err == nil {
				_, err = db.Exec("DROP ROLE " + role)
			}
		}
		if err != nil {
			t.Error(err)
		}
	})
	// Keep the role switched on the sole pooled session. The watchdog ping
	// and all worker operations below use that same connection.
	if _, err := worker.ExecContext(ctx, "SET ROLE "+role); err != nil {
		t.Fatal(err)
	}
	denied := func(stmt string) {
		t.Helper()
		if _, err := worker.ExecContext(ctx, stmt); err == nil {
			t.Fatal("restricted worker unexpectedly executed " + stmt)
		}
	}
	denied("SELECT fugue_workspace_transfer_expiry.list_v1(NULL,NULL,NULL)")
	exec("GRANT USAGE ON SCHEMA fugue_workspace_maintenance,fugue_workspace_transfer_expiry,fugue_workspace_upload_origin TO " + role)
	exec(`GRANT EXECUTE ON FUNCTION fugue_workspace_maintenance.owner_v1(),
		fugue_workspace_maintenance.next_transfer_expiry_v1(text),
		fugue_workspace_maintenance.finish_transfer_expiry_v1(text,timestamptz,uuid,text,text,jsonb),
		fugue_workspace_transfer_expiry.list_v1(text,timestamptz,uuid),
		fugue_workspace_transfer_expiry.prepare_v1(text,timestamptz,uuid,text,timestamptz),
		fugue_workspace_transfer_expiry.clear_v1(text,timestamptz,uuid,text,timestamptz),
		fugue_workspace_upload_origin.resolve_v1(text,timestamptz,uuid,text,timestamptz,text,text) TO ` + role)
	denied("SELECT plan_blobs_json FROM public.fugue_data_transfers")
	denied("SELECT ciphertext FROM public.fugue_data_backend_secrets")
	denied("SELECT fugue_workspace_transfer_expiry.claim_v1(NULL,NULL,NULL,true)")
	denied("SELECT placement_sha256 FROM fugue_workspace_upload_origin.uploads")
	denied("SELECT fugue_workspace_upload_origin.record_v1(NULL,NULL,'[]')")

	readTransfer := func() (state, code string, handles int) {
		t.Helper()
		err := admin.QueryRowContext(ctx, `SELECT status,error_code,jsonb_array_length(plan_blobs_json)
			FROM public.fugue_data_transfers WHERE id=$1`, item).Scan(&state, &code, &handles)
		if err != nil {
			t.Fatal(err)
		}
		return
	}
	run := func(want error, callback RunTransferExpiry) {
		t.Helper()
		ran, err := RunTransferExpiryPass(ctx, worker, callback)
		if !ran || !errors.Is(err, want) {
			t.Fatalf("transfer pass ran=%v err=%v, want %v", ran, err, want)
		}
	}
	store := PostgreSQLTransferExpiry{}
	seed(preview, false)
	run(nil, func(ctx context.Context, claim TransferClaim) (TransferExpiryEvidence, error) {
		list, err := store.ListIdleTransfers(ctx, claim)
		if err != nil || len(list) != 2 || list[0].ID != item || list[1].ID != other {
			t.Fatalf("preview candidates = %+v, %v", list, err)
		}
		bad := claim
		bad.Job.Execute = true // Database must reject a forged local execution flag.
		if _, err = store.PrepareIdleTransfer(ctx, bad, list[0]); !errors.Is(err, ErrClaimLost) {
			t.Fatalf("preview prepared a transfer: %v", err)
		}
		return ExecuteTransferExpiry(store)(ctx, claim)
	})
	if state, _, handles := readTransfer(); state != "running" || handles != 1 {
		t.Fatalf("preview changed the transfer: %s, %d", state, handles)
	}
	seed(execute, true)
	run(ErrIncomplete, func(ctx context.Context, claim TransferClaim) (TransferExpiryEvidence, error) {
		list, err := store.ListIdleTransfers(ctx, claim)
		if err != nil || len(list) != 2 {
			t.Fatalf("execution candidates = %+v, %v", list, err)
		}
		wrongSession := claim
		wrongSession.conn, err = admin.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer wrongSession.conn.Close()
		if _, err = store.ListIdleTransfers(ctx, wrongSession); !errors.Is(err, ErrClaimLost) {
			t.Fatalf("claim on another session returned %v", err)
		}
		stale := list[0]
		stale.UpdatedAt = stale.UpdatedAt.Add(-time.Microsecond)
		if _, err = store.PrepareIdleTransfer(ctx, claim, stale); !errors.Is(err, contract.ErrConflict) {
			t.Fatalf("stale transfer version returned %v", err)
		}
		// A different transaction is advancing foreground workspace state.
		tx, err := admin.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('fugue-data-references-v1',0))`); err != nil {
			t.Fatal(err)
		}
		if _, err = store.PrepareIdleTransfer(ctx, claim, list[0]); !errors.Is(err, ErrIncomplete) {
			t.Fatalf("busy reference fence returned %v", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		return ExecuteTransferExpiry(store)(ctx, claim)
	})
	// The absent resolver did not drop the handle. Retrying does not
	// synthesize a new upload or fall back to the current workspace backend.
	if state, code, handles := readTransfer(); state != "canceled" || code != "idle_retired" || handles != 1 {
		t.Fatalf("unresolved cleanup was lost: %s, %s, %d", state, code, handles)
	}
	assertResult := func(wantState, wantRetired string) {
		t.Helper()
		var retired, status string
		if err := admin.QueryRowContext(ctx, `SELECT body#>>'{result,retired}',status FROM public.fugue_storage_maintenance_jobs WHERE id=$1`, execute).Scan(&retired, &status); err != nil ||
			status != wantState || retired != wantRetired {
			t.Fatalf("unexpected public result: status=%s retired=%s err=%v", status, retired, err)
		}
	}
	// An unresolved transfer cannot prevent other eligible work in this pass.
	assertResult("retrying", "1")
	var otherStatus string
	if err := admin.QueryRowContext(ctx, "SELECT status FROM public.fugue_data_transfers WHERE id=$1", other).Scan(&otherStatus); err != nil || otherStatus != "canceled" {
		t.Fatalf("transfer with a nil plan was not canceled: %s, %v", otherStatus, err)
	}
	reconfigured := true
	store.Resolve = func(_ context.Context, upload OriginalUpload) (model.DataBackend, error) {
		if upload.TransferID != item || upload.BackendID != original || upload.TenantID != "" || upload.CreatedAt.IsZero() {
			t.Fatalf("unexpected original upload identity: %+v", upload)
		}
		backend := originalBackend
		if reconfigured {
			backend.Prefix = "different-prefix"
		}
		return backend, nil
	}
	makeRetryDue := func() {
		exec(`UPDATE public.fugue_storage_maintenance_jobs SET body=jsonb_set(body,'{retry_at}',to_jsonb(now()-interval '1 second')) WHERE id=$1`, execute)
	}
	makeRetryDue()
	run(ErrIncomplete, ExecuteTransferExpiry(store))
	if state, code, handles := readTransfer(); state != "canceled" || code != "idle_retired" || handles != 1 || calls.Load() != 0 {
		t.Fatalf("same backend ID with a different location reached the provider: %s, %s, %d, calls=%d", state, code, handles, calls.Load())
	}
	reconfigured = false
	makeRetryDue()
	run(nil, ExecuteTransferExpiry(store))
	if state, code, handles := readTransfer(); state != "canceled" || code != "idle_retired" || handles != 0 || calls.Load() != 1 {
		t.Fatalf("retry did not clear exactly the original handle: %s, %s, %d, calls=%d", state, code, handles, calls.Load())
	}
	assertResult("succeeded", "1")
}
