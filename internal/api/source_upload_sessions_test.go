package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"net/http/httptest"
	"testing"
)

func TestSourceUploadSessionResumeAndExactOnceSubmission(t *testing.T) {
	st := newStoreTestDatabase(t, "")
	tenant, _ := st.CreateTenant("Upload session tenant")
	_, key, _ := st.CreateAPIKey(tenant.ID, "uploader", []string{"app.write", "app.deploy"})
	_, otherKey, _ := st.CreateAPIKey(tenant.ID, "other key", []string{"app.write", "app.deploy"})
	server := NewServer(st, auth.New(st, ""), nil, ServerConfig{AppBaseDomain: "apps.example.test"})
	call := func(method, path, token string, body any) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(body)
		r := httptest.NewRequest(method, path, bytes.NewReader(raw))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		server.Handler().ServeHTTP(w, r)
		return w
	}
	decode := func(w *httptest.ResponseRecorder) model.SourceUploadSession {
		t.Helper()
		testkit.Requiref(t, w.Code == 200, "status=%d body=%s", w.Code, w.Body.String())
		var out struct {
			Session model.SourceUploadSession `json:"session"`
		}
		mustNoErr(t, json.Unmarshal(w.Body.Bytes(), &out))
		return out.Session
	}
	archive := mustTarGz(t, map[string]string{"index.html": "<h1>example</h1>"})
	digest := fmt.Sprintf("%x", sha256.Sum256(archive))
	create := map[string]any{"request_id": "request-one", "filename": "source.tgz", "sha256": digest, "size_bytes": len(archive)}
	v := decode(call("POST", "/v1/source-upload-sessions", key, create))
	base := "/v1/source-upload-sessions/" + v.ID
	if same := decode(call("POST", "/v1/source-upload-sessions", key, create)); same.ID != v.ID {
		t.Fatal("duplicate session")
	}
	if w := call("GET", base, otherKey, nil); w.Code != 404 {
		t.Fatalf("another actor could read receipt: %d", w.Code)
	}
	if w := call("POST", base+"/complete", key, nil); w.Code != 409 {
		t.Fatal("completed missing chunks")
	}
	chunk := map[string]any{"sha256": digest, "data": archive}
	v = decode(call("PUT", base+"/chunks/0", key, chunk))
	v = decode(call("PUT", base+"/chunks/0", key, chunk))
	testkit.Require(t, len(v.Chunks) == 1, v)
	v = decode(call("POST", base+"/complete", key, nil))
	testkit.Require(t, !(v.State != "ready" || v.UploadID == ""), v)
	oldUpload := v.UploadID
	v = decode(call("POST", base+"/complete", key, nil))
	testkit.Require(t, v.UploadID == oldUpload, "complete duplicated archive")
	req := map[string]any{"name": "session-demo", "build_strategy": model.AppBuildStrategyStaticSite}
	first := call("POST", base+"/submit", key, req)
	v = decode(first)
	testkit.Requiref(t, !(v.State != "submitted" || len(v.OperationIDs) != 1 || len(v.AppIDs) != 1), "first result: %s", first.Body.String())
	opID := v.OperationIDs[0]
	second := call("POST", base+"/submit", key, req)
	v = decode(second)
	testkit.Require(t, !(len(v.OperationIDs) != 1 || v.OperationIDs[0] != opID), "duplicate operation")
	req["name"] = "changed-intent"
	if w := call("POST", base+"/submit", key, req); w.Code != 409 {
		t.Fatal("changed intent accepted")
	}
	recovered := decode(call("GET", "/v1/source-upload-requests/request-one", key, nil))
	testkit.Require(t, recovered.OperationIDs[0] == opID, "missing durable association")
	ops, err := st.ListOperations(tenant.ID, false)
	testkit.Requiref(t, !(err != nil || len(ops) != 1), "operations=%d err=%v", len(ops), err)
	testkit.Require(t, !bytes.Contains(first.Body.Bytes(), []byte("download_token")), "session exposed download capability")
}
