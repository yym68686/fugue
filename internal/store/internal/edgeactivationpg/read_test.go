package edgeactivationpg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"github.com/DATA-DOG/go-sqlmock"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestEdgeReadinessBodiesRejectMissingOrDifferentContent(t *testing.T) {
	for _, scenario := range []string{"missing", "changed", "foreign", "duplicate", "invalid_json", "reference_failure"} {
		t.Run(scenario, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			body := []byte(`{"id":"edge-a","edge_group_id":"edge-group-a","status":"healthy"}`)
			if scenario == "invalid_json" {
				body = []byte(`{"healthy":"not-a-boolean"}`)
			}
			h := sha256.Sum256(body)
			now := time.Now().UTC()
			refs := sqlmock.NewRows([]string{"edge", "group", "slot", "uid", "epoch", "bytes", "hash", "failure", "healthy", "good", "bad", "since", "heartbeat", "created", "updated"}).AddRow("edge-a", "edge-group-a", "a", "pod-a", "release-a", len(body), hex.EncodeToString(h[:]), "", true, 2, 0, now, now, now, now)
			if scenario == "reference_failure" {
				refs.RowError(0, context.Canceled)
			}
			mock.ExpectQuery(regexp.QuoteMeta(edgeReadinessReferencesSQL)).WillReturnRows(refs).RowsWillBeClosed()
			if scenario != "reference_failure" {
				rows := sqlmock.NewRows([]string{"edge", "group", "slot", "uid", "epoch", "body"})
				if scenario != "missing" {
					id := "edge-a"
					if scenario == "foreign" {
						id = "edge-b"
					}
					raw := body
					if scenario == "changed" {
						raw = []byte(`{"healthy":false}`)
					}
					rows.AddRow(id, "edge-group-a", "a", "pod-a", "release-a", raw)
					if scenario == "duplicate" {
						rows.AddRow(id, "edge-group-a", "a", "pod-a", "release-a", raw)
					}
				}
				mock.ExpectQuery("SELECT edge_id, edge_group_id, slot, instance_uid, release_epoch, node_json::text").WithArgs("edge-a", "edge-group-a", "a", "pod-a", "release-a").WillReturnRows(rows).RowsWillBeClosed()
			}
			if _, err := NewReader(1<<20, 10).ReadInstances(t.Context(), db); err == nil {
				t.Fatal("unsafe readiness body accepted")
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestEdgeReadinessBodiesBoundColdBatchAndSurviveEviction(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	refs := sqlmock.NewRows([]string{"edge", "group", "slot", "uid", "epoch", "bytes", "hash", "failure", "healthy", "good", "bad", "since", "heartbeat", "created", "updated"})
	now := time.Now().UTC()
	bodies := make([][]byte, 129)
	for i := range bodies {
		bodies[i] = []byte(fmt.Sprintf(`{"id":"edge-a","edge_group_id":"edge-group-a","status":"healthy","tls_last_message":"%d"}`, i))
		h := sha256.Sum256(bodies[i])
		refs.AddRow("edge-a", "edge-group-a", "a", fmt.Sprintf("pod-%03d", i), "release-a", len(bodies[i]), hex.EncodeToString(h[:]), "", true, 2, 0, now, now, now, now)
	}
	mock.ExpectQuery(regexp.QuoteMeta(edgeReadinessReferencesSQL)).WillReturnRows(refs).RowsWillBeClosed()
	for first := 0; first < len(bodies); first += 128 {
		rows := sqlmock.NewRows([]string{"edge", "group", "slot", "uid", "epoch", "body"})
		for i := first; i < min(first+128, len(bodies)); i++ {
			rows.AddRow("edge-a", "edge-group-a", "a", fmt.Sprintf("pod-%03d", i), "release-a", bodies[i])
		}
		lastParameter := 5 * min(128, len(bodies)-first)
		mock.ExpectQuery(`SELECT edge_id, edge_group_id, slot, instance_uid, release_epoch, node_json::text.*\$` + fmt.Sprint(lastParameter) + `\)\)$`).WillReturnRows(rows).RowsWillBeClosed()
	}
	reader := NewReader(1024, 1)
	got, err := reader.ReadInstances(t.Context(), db)
	if err != nil || len(got) != 129 {
		t.Fatal("cold batching lost members", len(got), err)
	}
	for i, v := range got {
		if v.InstanceUID != fmt.Sprintf("pod-%03d", i) || v.Node.TLSLastMessage != fmt.Sprint(i) {
			t.Fatal("body eviction changed caller result")
		}
	}
	if entries, bytes := reader.bodies.Size(); entries != 1 || bytes > 1024 {
		t.Fatal("cache exceeded budget")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(edgeReadinessReferencesSQL, "sha256(convert_to(node_json::text,'UTF8'))") || strings.Contains(edgeReadinessReferencesSQL, "node_json,") {
		t.Fatal("readiness cache key is not bound to actual current body bytes")
	}
}
