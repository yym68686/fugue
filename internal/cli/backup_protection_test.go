package cli

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"fugue/internal/model"
)

func TestBackupCLISeparateRetentionUnits(t *testing.T) {
	opts := backupPolicyOptions{Schedule: model.BackupDefaultSchedule, TargetType: model.BackupTargetPersistentStorage, Requirement: model.BackupOnlineSnapshot, RetainDays: 7, RetainCount: 3}
	data, err := backupPolicyRequestMap(opts, true)
	if err != nil || data["retain_count"] != nil || data["protection_requirement"] != model.BackupOnlineSnapshot ||
		data["retention"] != (model.BackupRetentionPolicy{Mode: "days", RetainDays: 7, ProtectLatest: 1}) {
		t.Fatalf("days inherited a count: %+v %v", data, err)
	}
	opts.RetentionDigest = strings.Repeat("e", 64)
	data, err = backupPolicyRequestMap(opts, true)
	if err != nil || data["retention_digest"] != opts.RetentionDigest {
		t.Fatal("review not forwarded")
	}
	opts.RetentionDigest = ""
	opts.ExplicitCount = true
	if _, err = backupPolicyRequestMap(opts, true); err == nil {
		t.Fatal("conflicting units accepted")
	}
	opts.RetainDays = 0
	data, err = backupPolicyRequestMap(opts, true)
	if err != nil || data["retention"] != (model.BackupRetentionPolicy{Mode: "count", RetainCount: 3, ProtectLatest: 1}) {
		t.Fatal(data, err)
	}
}

func TestBackupCLIDrillPinsProtocolAndConfirmation(t *testing.T) {
	var calls atomic.Int32
	digest := strings.Repeat("e", 64)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var input map[string]any
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/backups/restore-plans":
			if input["execution_version"] != 2.0 || input["mode"] != "clone" {
				t.Error(input)
			}
			if input["artifact_id"] == "legacy" {
				fmt.Fprint(w, `{"plan":{"id":"ignored-by-old-server"}}`)
				return
			}
			fmt.Fprintf(w, `{"plan":{"id":"p","artifact_id":"a","mode":"clone","plan_digest":"%s","expires_at":"2090-01-02T00:00:00Z","execution_version":2,"executable":true}}`, digest)
		case "/v1/backups/restore-runs":
			if input["plan_id"] == "historical" {
				if input["confirm_replace"] != true || input["execution_version"] != nil {
					t.Error(input)
				}
				fmt.Fprint(w, `{"run":{"id":"historical","status":"planned"}}`)
				return
			}
			if input["execution_version"] != 2.0 || input["mode"] != "clone" || input["plan_digest"] != digest ||
				input["confirm_replace"] != nil || r.Header.Get("Idempotency-Key") != "one" {
				t.Error(input)
			}
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprint(w, `{"run":{"id":"r","plan_id":"p","execution_version":2,"mode":"clone","status":"ready"}}`)
		default:
			t.Errorf("unexpected endpoint %s", r.URL.Path)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "test")
	if err != nil {
		t.Fatal(err)
	}
	opts := drillOptions{Version: 2, Digest: digest, Key: "one"}
	if _, err := opts.preview(client, "legacy", "clone"); err == nil {
		t.Fatal("accepted unversioned preview")
	}
	plan, err := opts.preview(client, "a", "clone")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := opts.submit(client, plan.ID, "replace", true); err == nil {
		t.Fatal("unsafe execution")
	}
	if _, err := (drillOptions{Version: 2, Digest: digest}).submit(client, plan.ID, "clone", false); err == nil {
		t.Fatal("missing stable key accepted")
	}
	if r, err := opts.submit(client, plan.ID, "", false); err != nil || r.Status != "ready" {
		t.Fatal(r, err)
	}
	if _, err := (drillOptions{}).submit(client, "historical", "replace", true); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 4 {
		t.Fatalf("unexpected call count %d", calls.Load())
	}
}
