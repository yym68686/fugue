package workspacetransferschema_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"fugue/internal/testpostgres"
	"fugue/internal/workspacetransferschema"
)

func TestWorkspaceUploadOriginInstallAndFence(t *testing.T) {
	dsn := testpostgres.Database(t, "")
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Clone a previously installed schema: stand up just the new capability.
	exec("DROP SCHEMA fugue_workspace_upload_origin CASCADE")
	for range 2 {
		if err := workspacetransferschema.Install(ctx, dsn); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO public.fugue_data_workspaces(id,name,slug,assets_json,created_at,updated_at)
	    VALUES('fixture','fixture','fixture','[]',now(),now())`)
	exec(`INSERT INTO public.fugue_meta(key,value) VALUES('storage-maintenance-writer/v1','worker')`)
	const (
		id    = "data_transfer_1_aaaaaaaaaaaa"
		job   = "storage_job_1_bbbbbbbbbbbb"
		token = "b0aba7da-a7e1-4f27-b7a1-aac0be70ab33"
	)
	updated := time.Now().UTC().Add(-31 * 24 * time.Hour).Truncate(time.Microsecond)
	exec(`INSERT INTO public.fugue_data_transfers(id,workspace_id,created_at,updated_at,direction,status,target,plan_blobs_json)
	    VALUES($1,'fixture',$2,$2,'upload','running','backend',
	    '[{"object_key":"file","upload_id":"provider-id","upload_mode":"multipart"},
	      {"object_key":"old","upload_id":"old-id","upload_mode":"multipart"}]')`, id, updated)
	digest := strings.Repeat("a", 64)
	record := func(when time.Time, payload string, want bool) {
		t.Helper()
		var got bool
		err := conn.QueryRowContext(ctx, `SELECT fugue_workspace_upload_origin.record_v1($1,$2,$3::jsonb)`,
			id, when, payload).Scan(&got)
		if err != nil || got != want {
			t.Fatalf("record accepted=%v, want %v: %v", got, want, err)
		}
	}
	checkRecord := func(when time.Time, key, upload, candidate string, want bool) {
		t.Helper()
		record(when, fmt.Sprintf(`[{"object_key":%q,"upload_id":%q,"placement_sha256":%q}]`, key, upload, candidate), want)
	}
	record(updated, fmt.Sprintf(`[{"object_key":"old","upload_id":"old-id","placement_sha256":%q},
		{"object_key":"file","upload_id":"not-in-plan","placement_sha256":%q}]`, digest, digest), false)
	record(updated, fmt.Sprintf(`[{"object_key":"old","upload_id":"old-id","placement_sha256":%q},
		{"object_key":"old","upload_id":"old-id","placement_sha256":%q}]`, digest, strings.Repeat("b", 64)), false)
	checkRecord(updated.Add(time.Second), "file", "provider-id", digest, false)
	checkRecord(updated, "file", "not-in-plan", digest, false)
	checkRecord(updated, "file", "provider-id", "not-a-commitment", false)
	checkRecord(updated, "file", "provider-id", digest, true)
	checkRecord(updated, "file", "provider-id", digest, true)
	checkRecord(updated, "file", "provider-id", strings.Repeat("b", 64), false)
	jobUpdated := time.Now().UTC().Truncate(time.Microsecond)
	exec(`INSERT INTO public.fugue_storage_maintenance_jobs(id,kind,scope_id,status,updated_at,body)
		VALUES($1,'transfer-expiry','','running',$2,jsonb_build_object('execute',true,'retry_at',now()+interval '1 minute',
		'_workspace_claim',jsonb_build_object('pid',pg_backend_pid(),'token',$3::uuid,'start',extract(epoch FROM pg_postmaster_start_time()))))`,
		job, jobUpdated, token)
	resolve := func(db interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}, when time.Time, key, upload, want string) {
		t.Helper()
		var got sql.NullString
		err := db.QueryRowContext(ctx, `SELECT fugue_workspace_upload_origin.resolve_v1($1,$2,$3,$4,$5,$6,$7)`,
			job, jobUpdated, token, id, when, key, upload).Scan(&got)
		if err != nil || got.Valid != (want != "") || got.String != want {
			t.Fatalf("resolved %v, want %q: %v", got, want, err)
		}
	}
	resolve(conn, updated, "file", "provider-id", "")
	exec(`UPDATE public.fugue_data_transfers SET status='canceled',error_code='idle_retired' WHERE id=$1`, id)
	resolve(conn, updated, "file", "provider-id", "") // matching token without the writer lock
	exec(`SELECT pg_advisory_lock(hashtextextended('fugue-storage-maintenance-v1',0))`)
	defer exec(`SELECT pg_advisory_unlock(hashtextextended('fugue-storage-maintenance-v1',0))`)
	resolve(db, updated, "file", "provider-id", "") // another session cannot use the token
	resolve(conn, updated.Add(time.Second), "file", "provider-id", "")
	resolve(conn, updated, "old", "old-id", "") // unknown history is never inferred
	resolve(conn, updated, "file", "provider-id", digest)
	exec(`UPDATE public.fugue_storage_maintenance_jobs SET body=jsonb_set(body,'{execute}','false') WHERE id=$1`, job)
	resolve(conn, updated, "file", "provider-id", "")
	exec(`UPDATE public.fugue_storage_maintenance_jobs SET body=jsonb_set(body,'{execute}','true') WHERE id=$1`, job)
	exec(`UPDATE public.fugue_data_transfers SET plan_blobs_json='[]' WHERE id=$1`, id)
	resolve(conn, updated, "file", "provider-id", "")
	exec(`DELETE FROM public.fugue_data_transfers WHERE id=$1`, id)
	var remaining int
	if err := conn.QueryRowContext(ctx, `SELECT count(*) FROM fugue_workspace_upload_origin.uploads`).Scan(&remaining); err != nil || remaining != 0 {
		t.Fatalf("orphaned origin records: %d, %v", remaining, err)
	}
	exec(`GRANT USAGE ON SCHEMA fugue_workspace_upload_origin TO PUBLIC`)
	if err := workspacetransferschema.Install(ctx, dsn); err == nil {
		t.Fatal("installer accepted a widened origin schema ACL")
	}
}
