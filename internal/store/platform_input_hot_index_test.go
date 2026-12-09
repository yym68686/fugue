package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/inputarchive"
	"fugue/internal/schemamigrate"
	"fugue/internal/testfixture/celldns"
	"fugue/internal/testkit"
)

func installHotIndexTest(t *testing.T, db *sql.DB, address string) {
	t.Helper()
	mustNoErr(t, schemamigrate.MigrateCompilerInputHotIndex(t.Context(), address))
	mustNoErr(t, schemamigrate.MigrateCompilerInputHotIndex(t.Context(), address))
	mustNoErr(t, schemamigrate.VerifyCompilerInputHotIndex(t.Context(), db))
}

func seedHotIndexDNS(t *testing.T, db *sql.DB, id string, bytes int) inputarchive.HotReference {
	t.Helper()
	req, _, _ := celldns.SourceAuthorizedRequest(t, false)
	a := celldns.Compile(t, req).DNSArtifact
	a.Content["query_views"] = strings.Repeat("x", bytes)
	content := testkit.Must(json.Marshal(a.Content))(t)
	metadata := testkit.Must(json.Marshal(a.Metadata))(t)
	testkit.NoErr(t, testkit.Err(db.Exec(`INSERT INTO fugue_platform_artifacts(id,artifact_kind,scope_key,generation,status,content_hash,content_json,metadata_json,created_at,updated_at)
 VALUES($1,'dns_answer_bundle','neutral-scope',$1,'validated',$2,$3,$4,now(),now())`, id, a.ContentHash, content, metadata)))
	return inputarchive.HotReference{Kind: "artifact", ID: id}
}

func readHotIndexTest(t *testing.T, tx inputQueryer, refs []inputarchive.HotReference, indexed bool) map[inputarchive.HotReference]inputarchive.HotNode {
	t.Helper()
	nodes := testkit.Must(resolveCompilerInputHotBatchWithIndex(t.Context(), tx, refs, nil, indexed))(t)
	return nodes
}

func TestHotIndexPostgresDerivesGuardsAndInvalidatesEverySourceUpdate(t *testing.T) {
	db, address, _ := hotInventoryTestDatabase(t)
	installHotIndexTest(t, db, address)
	ref := seedHotIndexDNS(t, db, "neutral-index-dns", 2<<20)
	var originalMetadata []byte
	mustNoErr(t, db.QueryRow(`SELECT metadata_json FROM fugue_platform_artifacts WHERE id=$1`, ref.ID).Scan(&originalMetadata))
	want := readHotIndexTest(t, db, []inputarchive.HotReference{ref}, false)
	// Missing entries preserve the same bounded source path.
	if got := readHotIndexTest(t, db, []inputarchive.HotReference{ref}, true); !reflect.DeepEqual(got, want) {
		t.Fatal("missing cache changed dependencies")
	}
	preview, err := RunCompilerInputHotIndex(t.Context(), address, CompilerInputHotIndexOptions{Limit: 1})
	testkit.Require(t, !(err != nil || preview.Applied || preview.Selected != 1 || preview.SourceBytes < 2<<20), preview, err)
	var count int
	if err = db.QueryRow(`SELECT count(*) FROM fugue_platform_input_hot_dependency_index_v1`).Scan(&count); err != nil || count != 0 {
		t.Fatal("preview persisted an entry", count, err)
	}
	applied, err := RunCompilerInputHotIndex(t.Context(), address, CompilerInputHotIndexOptions{Limit: 1, Apply: true})
	testkit.Require(t, !(err != nil || !applied.Applied || applied.RetirementAuthorized || applied.NextAfterID != ref.ID), applied, err)
	if got := readHotIndexTest(t, db, []inputarchive.HotReference{ref}, true); !reflect.DeepEqual(got, want) {
		t.Fatal("derived projection changed dependencies")
	}
	// A caller cannot inject a false projection, size, or version binding.
	testkit.NoErr(t, testkit.Err(db.Exec(`UPDATE fugue_platform_input_hot_dependency_index_v1 SET content_text='{}',metadata_text='{}',source_bytes=1,built_xid=1`)))
	if got := readHotIndexTest(t, db, []inputarchive.HotReference{ref}, true); !reflect.DeepEqual(got, want) {
		t.Fatal("caller supplied projection was trusted")
	}
	snapshot := testkit.Must(db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}))(t)
	defer snapshot.Rollback()
	if got := readHotIndexTest(t, snapshot, []inputarchive.HotReference{ref}, true); !reflect.DeepEqual(got, want) {
		t.Fatal("snapshot baseline differs")
	}
	testkit.NoErr(t, testkit.Err(db.Exec(`UPDATE fugue_platform_artifacts SET metadata_json=jsonb_build_object('input_snapshot_digest','sha256:'||repeat('b',64)) WHERE id=$1`, ref.ID)))
	if got := readHotIndexTest(t, snapshot, []inputarchive.HotReference{ref}, true); !reflect.DeepEqual(got, want) {
		t.Fatal("concurrent update crossed RR snapshot")
	}
	if got, source := readHotIndexTest(t, db, []inputarchive.HotReference{ref}, true), readHotIndexTest(t, db, []inputarchive.HotReference{ref}, false); !reflect.DeepEqual(got, source) || reflect.DeepEqual(got, want) {
		t.Fatal("stale projection hid source metadata update")
	}
	// Even two writes by the same transaction share xmin but not ctid.
	testkit.NoErr(t, testkit.Err(db.Exec(`UPDATE fugue_platform_artifacts SET metadata_json=$2::jsonb WHERE id=$1`, ref.ID, originalMetadata)))
	tx := testkit.Must(db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelRepeatableRead}))(t)
	defer tx.Rollback()
	testkit.NoErr(t, testkit.Err(tx.Exec(`UPDATE fugue_platform_artifacts SET content_json=content_json WHERE id=$1`, ref.ID)))
	testkit.NoErr(t, testkit.Err(tx.Exec(`UPDATE fugue_platform_input_hot_dependency_index_v1 SET artifact_id=artifact_id`)))
	testkit.NoErr(t, testkit.Err(tx.Exec(`UPDATE fugue_platform_artifacts SET content_json=content_json-'lineage' WHERE id=$1`, ref.ID)))
	if got, source := readHotIndexTest(t, tx, []inputarchive.HotReference{ref}, true), readHotIndexTest(t, tx, []inputarchive.HotReference{ref}, false); !reflect.DeepEqual(got, source) {
		t.Fatal("same-transaction source update reused cache")
	}
	_ = tx.Rollback()
	// A changed/disabled derivation is refused rather than blessed by rerun.
	testkit.NoErr(t, testkit.Err(db.Exec(`ALTER TABLE fugue_platform_input_hot_dependency_index_v1 DISABLE TRIGGER fugue_input_hot_dependency_index_v1_fill`)))
	testkit.Require(t, schemamigrate.VerifyCompilerInputHotIndex(t.Context(), db) != nil, "disabled derivation accepted")
	testkit.Require(t, schemamigrate.MigrateCompilerInputHotIndex(t.Context(), address) != nil, "migration silently repaired an untrusted existing index")
}

func TestHotIndexPostgresOrdinaryRoleUsesFixedZeroTempGuard(t *testing.T) {
	db, address, schema := hotInventoryTestDatabase(t)
	installHotIndexTest(t, db, address)
	ref := seedHotIndexDNS(t, db, "neutral-ordinary-index", 2<<20)
	role := "hot_index_role_" + strings.ReplaceAll(schema, "-", "_")
	quotedRole := quotePostgresIntegrationIdentifier(t, role)
	quotedSchema := quotePostgresIntegrationIdentifier(t, schema)
	password := postgresFixturePassword()
	testkit.NoErr(t, testkit.Err(db.Exec("CREATE ROLE "+quotedRole+" LOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB PASSWORD '"+password+"'")))
	t.Cleanup(func() {
		for _, q := range []string{"DROP OWNED BY " + quotedRole, "DROP ROLE " + quotedRole} {
			if _, err := db.Exec(q); err != nil {
				t.Error(err)
			}
		}
	})
	testkit.NoErr(t, testkit.Err(db.Exec("GRANT USAGE ON SCHEMA "+quotedSchema+" TO "+quotedRole+
		"; GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA "+quotedSchema+" TO "+quotedRole)))
	u, err := url.Parse(address)
	mustNoErr(t, err)
	u.User = url.UserPassword(role, password)
	report, err := RunCompilerInputHotIndex(t.Context(), u.String(), CompilerInputHotIndexOptions{Limit: 1, Apply: true})
	testkit.Require(t, !(err != nil || !report.Applied || report.Selected != 1 || report.NextAfterID != ref.ID || report.RetirementAuthorized), "ordinary-role bounded index", report, err)
}

func TestHotIndexPostgresPreservesNullMissingAndSourceByteBounds(t *testing.T) {
	db, address, _ := hotInventoryTestDatabase(t)
	installHotIndexTest(t, db, address)
	ref := seedHotIndexDNS(t, db, "neutral-index-variants", 1024)
	for _, field := range []string{"lineage", "policy", "cell_route_publications", "previous_traffic_publication", "cell_dns_source"} {
		for _, null := range []bool{false, true} {
			tx := testkit.Must(db.BeginTx(t.Context(), nil))(t)
			statement := `UPDATE fugue_platform_artifacts SET content_json=content_json-$1 WHERE id=$2`
			if null {
				statement = `UPDATE fugue_platform_artifacts SET content_json=jsonb_set(content_json,ARRAY[$1::text],'null') WHERE id=$2`
			}
			testkit.NoErr(t, testkit.Err(tx.Exec(statement, field, ref.ID)))
			testkit.NoErr(t, testkit.Err(tx.Exec(`INSERT INTO fugue_platform_input_hot_dependency_index_v1(artifact_id) VALUES($1)`, ref.ID)))
			got, source := readHotIndexTest(t, tx, []inputarchive.HotReference{ref}, true), readHotIndexTest(t, tx, []inputarchive.HotReference{ref}, false)
			testkit.Require(t, reflect.DeepEqual(got, source), "missing/null behavior changed", field, null)
			_ = tx.Rollback()
		}
	}
	// The original source limit still owns admission even if DNS projection is tiny.
	seedHotIndexDNS(t, db, "neutral-oversized", compilerInputHotArtifactBytes+1)
	testkit.WantErr(t, testkit.Err(RunCompilerInputHotIndex(t.Context(), address, CompilerInputHotIndexOptions{AfterID: ref.ID, Limit: 1, Apply: true})), "oversized source became a small valid cached artifact")
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM fugue_platform_input_hot_dependency_index_v1`).Scan(&count); err != nil || count != 0 {
		t.Fatal("refused page left partial entries", count, err)
	}
}

func TestHotIndexPostgresMeasuresProjectionReadsAndBatchRefusal(t *testing.T) {
	db, address, _ := hotInventoryTestDatabase(t)
	installHotIndexTest(t, db, address)
	refs := []inputarchive.HotReference{}
	for i := 0; i < 8; i++ {
		refs = append(refs, seedHotIndexDNS(t, db, fmt.Sprintf("neutral-index-measure-%02d", i), 2<<20))
	}
	testkit.NoErr(t, testkit.Err(RunCompilerInputHotIndex(t.Context(), address, CompilerInputHotIndexOptions{Limit: 8, Apply: true})))
	tx, err := db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	mustNoErr(t, err)
	defer tx.Rollback()
	testkit.NoErr(t, testkit.Err(tx.Exec(`SET LOCAL work_mem='1MB'; SET LOCAL temp_file_limit=0; SET LOCAL jit=off`)))
	start := time.Now()
	want := readHotIndexTest(t, tx, refs, false)
	originalDuration := time.Since(start)
	start = time.Now()
	got := readHotIndexTest(t, tx, refs, true)
	indexedDuration := time.Since(start)
	testkit.Require(t, !(!reflect.DeepEqual(got, want) || len(got) != 8), "indexed read changed measured graph")
	t.Logf("8x2MiB DNS sources: original=%s indexed=%s; same dependencies, original size cap, temp0", originalDuration, indexedDuration)
	_ = tx.Rollback()
	// Above 32MiB, a whole page refuses; it cannot commit its earlier entries.
	for i := 8; i < 17; i++ {
		seedHotIndexDNS(t, db, fmt.Sprintf("neutral-index-measure-%02d", i), 2<<20)
	}
	testkit.WantErr(t, testkit.Err(RunCompilerInputHotIndex(context.Background(), address, CompilerInputHotIndexOptions{Limit: 17, Apply: true})), "oversized batch accepted")
	var count int
	if err = db.QueryRow(`SELECT count(*) FROM fugue_platform_input_hot_dependency_index_v1`).Scan(&count); err != nil || count != 8 {
		t.Fatal("refused page partially committed", count, err)
	}
}
