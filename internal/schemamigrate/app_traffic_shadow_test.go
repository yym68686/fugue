package schemamigrate

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

func TestAppTrafficShadowMigrationPostgres(t *testing.T) {
	address := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if address == "" {
		t.Skip("set FUGUE_TEST_DATABASE_URL for disposable PostgreSQL integration")
	}
	u, err := url.Parse(address)
	if err != nil || (u.Hostname() != "127.0.0.1" && u.Hostname() != "localhost") || !strings.HasPrefix(u.Path, "/fugue_test") {
		t.Fatal("requires a disposable loopback fugue_test database")
	}
	base, err := sql.Open("pgx", address)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	schema := fmt.Sprintf("app_traffic_shadow_%d", time.Now().UnixNano())
	if _, err = base.Exec(`CREATE SCHEMA ` + schema); err != nil {
		t.Fatal(err)
	}
	defer base.Exec(`DROP SCHEMA ` + schema + ` CASCADE`)
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	exec := func(query string) {
		t.Helper()
		if _, err := db.Exec(query); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TABLE fugue_app_traffic_policies (
 app_id text PRIMARY KEY, tenant_id text NOT NULL, mode text NOT NULL,
 stable_release_id text NOT NULL, candidate_release_id text NOT NULL,
 stable_weight integer NOT NULL, candidate_weight integer NOT NULL,
 sticky_header text NOT NULL DEFAULT '', sticky_cookie text NOT NULL DEFAULT '',
 updated_at timestamptz NOT NULL DEFAULT now());`)
	for i := 0; i < 2; i++ {
		if err := MigrateAppTrafficShadow(context.Background(), u.String()); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO fugue_app_traffic_policies(app_id,tenant_id,mode,stable_release_id,candidate_release_id,stable_weight,candidate_weight)
VALUES('app','tenant','single','old','',100,0)`)
	revision := func() int64 {
		t.Helper()
		var n int64
		if err := db.QueryRow(`SELECT revision FROM fugue_app_traffic_shadow WHERE app_id='app'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	first := revision()
	exec(`UPDATE fugue_app_traffic_shadow SET proposal='{}',outcome='computed',attempts=2 WHERE app_id='app'`)
	exec(`UPDATE fugue_app_traffic_policies SET updated_at=clock_timestamp() WHERE app_id='app'`)
	if revision() != first {
		t.Fatal("metadata-only update woke the queue")
	}
	exec(`BEGIN; UPDATE fugue_app_traffic_policies SET stable_release_id='aborted' WHERE app_id='app'; ROLLBACK;`)
	if revision() != first {
		t.Fatal("rolled-back update woke the queue")
	}
	exec(`UPDATE fugue_app_traffic_policies SET stable_release_id='new' WHERE app_id='app'`)
	if revision() <= first {
		t.Fatal("release change failed to advance the fence")
	}
	var pending, reset bool
	if err := db.QueryRow(`SELECT outcome='pending',proposal IS NULL AND attempts=0 FROM fugue_app_traffic_shadow WHERE app_id='app'`).Scan(&pending, &reset); err != nil || !pending || !reset {
		t.Fatalf("successor did not reset prior result: pending=%v reset=%v error=%v", pending, reset, err)
	}
	exec(`DELETE FROM fugue_app_traffic_policies WHERE app_id='app'`)
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM fugue_app_traffic_shadow`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("deleted policy retained shadow result: count=%d error=%v", count, err)
	}
}
