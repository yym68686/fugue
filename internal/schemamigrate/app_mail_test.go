package schemamigrate

import (
	"context"
	"database/sql"
	"fmt"
	"fugue/internal/testkit"
	"net/url"
	"os"
	"testing"
	"time"
)

func TestAppMailMigrationPostgres(t *testing.T) {
	address := os.Getenv("FUGUE_MAIL_TEST_DATABASE_URL")
	if address == "" {
		t.Skip("set FUGUE_MAIL_TEST_DATABASE_URL to a disposable loopback PostgreSQL")
	}
	u, err := url.Parse(address)
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1"), "disposable loopback PostgreSQL required")
	control, err := sql.Open("pgx", address)
	testkit.NoErr(t, err)
	defer control.Close()
	schema := fmt.Sprintf("mail_schema_%d", time.Now().UnixNano())
	testkit.NoErr(t, testkit.Err(control.Exec(`CREATE SCHEMA `+schema)))
	defer control.Exec(`DROP SCHEMA ` + schema + ` CASCADE`)
	query := u.Query()
	query.Set("search_path", schema)
	u.RawQuery = query.Encode()
	db, err := sql.Open("pgx", u.String())
	testkit.NoErr(t, err)
	defer db.Close()
	testkit.NoErr(t, testkit.Err(db.Exec(`CREATE TABLE serving(id int PRIMARY KEY, body text);INSERT INTO serving VALUES(1,'retained')`)))
	writer, err := db.Begin()
	testkit.NoErr(t, err)
	defer writer.Rollback()
	testkit.NoErr(t, testkit.Err(writer.Exec(`UPDATE serving SET body='still serving' WHERE id=1`)))
	for i := 0; i < 2; i++ {
		testkit.NoErr(t, MigrateAppMail(context.Background(), u.String()))
	}
	testkit.NoErr(t, writer.Commit())
	testkit.NoErr(t, testkit.Err(db.Exec(`INSERT INTO fugue_app_mail_bindings VALUES('app_test',1,'{"state":"revoked"}')`)))
	testkit.NoErr(t, MigrateAppMail(context.Background(), u.String()))
	var state, serving string
	if err = db.QueryRow(`SELECT body->>'state' FROM fugue_app_mail_bindings WHERE app_id='app_test'`).Scan(&state); err != nil || state != "revoked" {
		t.Fatal("mail tombstone changed", state, err)
	}
	if err = db.QueryRow(`SELECT body FROM serving WHERE id=1`).Scan(&serving); err != nil || serving != "still serving" {
		t.Fatal("unrelated serving write changed", serving, err)
	}
}
