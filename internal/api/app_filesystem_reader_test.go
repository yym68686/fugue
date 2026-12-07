package api

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/nodefile"
	"fugue/internal/runtime"
	"fugue/internal/workloadidentity"
)

type appFilesystemReadFunc func(context.Context, nodefile.FileEnvelope) ([]byte, error)

func (f appFilesystemReadFunc) Execute(ctx context.Context, request nodefile.FileEnvelope) ([]byte, error) {
	return f(ctx, request)
}

func TestLoadAppFilesystemReaderFromSecretProjection(t *testing.T) {
	t.Parallel()

	peer := httptest.NewTLSServer(http.NotFoundHandler())
	defer peer.Close()
	certificate := peer.TLS.Certificates[0]
	private, err := x509.MarshalPKCS8PrivateKey(certificate.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	projection := t.TempDir()
	generation := filepath.Join(projection, "..generation")
	if err := os.Mkdir(generation, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(projection, "..data")
	if err := os.Symlink(filepath.Base(generation), link); err != nil {
		t.Fatal(err)
	}
	tenant := "tenant_fixture"
	enrollment := appFilesystemReadEnrollment{
		Project: "fixture-project", PodName: "fixture-pod", Root: "/workspace",
		MountID: "fixture-mount", Address: peer.Listener.Addr().String(), Audience: "node.fixture.invalid",
		Target: nodefile.Target{
			AppID: "fixture-app", TenantID: tenant, Namespace: runtime.NamespaceForTenant(tenant),
			Node: "fixture-node", PodUID: "fixture-pod-uid", ContainerID: "fixture-id", ContainerName: "fixture-app",
		},
	}
	config, err := json.Marshal(map[string]any{
		"schema": appFilesystemReadProjectionVersion, "key_id": "fixture-key",
		"enrollments": []appFilesystemReadEnrollment{enrollment},
	})
	if err != nil {
		t.Fatal(err)
	}
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Certificate[0]})
	_, signingKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	for filename, content := range map[string][]byte{
		"enrollments.json": config, "signing.seed": signingKey.Seed(), "ca.crt": cert, "tls.crt": cert,
		"tls.key": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}),
	} {
		if err := os.WriteFile(filepath.Join(generation, filename), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	got, err := LoadAppFilesystemReader(projection)
	if err != nil || got.keyID != "fixture-key" ||
		got.enrollments[enrollment.Target.AppID].appFilesystemReadEnrollment != enrollment {
		t.Fatalf("unexpected projected enrollment: %v", err)
	}
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), link); err != nil {
		t.Fatal(err)
	}
	if got, err := LoadAppFilesystemReader(projection); got != nil || err == nil {
		t.Fatalf("unexpected result for projection outside the mount: %v", err)
	}
}

func TestAppFilesystemEnrolledReadsRequireExactWorkloadAndMount(t *testing.T) {
	t.Parallel()

	db, server, _, app := setupAppFilesystemTestServer(t, true)
	sibling, err := db.CreateApp(app.TenantID, app.ProjectID, "sibling", "", model.AppSpec{
		Image: app.Spec.Image, RuntimeID: app.Spec.RuntimeID, Ports: []int{8080}, Replicas: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	pub, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	enrollment := appFilesystemReadEnrollment{
		Project: app.ProjectID, PodName: "fixture-pod", Root: "/workspace", MountID: "fixture-mount",
		Audience: "node.fixture.invalid",
		Target: nodefile.Target{
			AppID: app.ID, TenantID: app.TenantID, Node: "fixture-node", Namespace: runtime.NamespaceForTenant(app.TenantID),
			PodUID: "pod-uid", ContainerID: "containerd://fixture", ContainerName: runtime.RuntimeResourceName(app.Name),
		},
	}
	var dispatched []nodefile.Request
	client := appFilesystemReadFunc(func(ctx context.Context, e nodefile.FileEnvelope) ([]byte, error) {
		t.Helper()
		verifier := nodefile.GrantVerifier{
			Audience: enrollment.Audience,
			Key: func(_ context.Context, id string) (ed25519.PublicKey, error) {
				if id != "fixture" {
					t.Fatalf("incorrect signing key ID: %s", id)
				}
				return pub, nil
			},
			Current: func(_ context.Context, b nodefile.Binding) (bool, error) {
				return b.Target == enrollment.Target && b.PodName == enrollment.PodName &&
					b.MountID == enrollment.MountID && b.MountPath == enrollment.Root && b.Request == e.Request, nil
			},
		}
		if _, err := verifier.Verify(ctx, e.Grant); err != nil || e.Data != nil {
			t.Fatalf("invalid dispatched read: %v", err)
		}
		dispatched = append(dispatched, e.Request)
		if e.Request.Path == "absent.txt" {
			return nil, nodefile.ErrReadPathNotFound
		}
		if e.Request.Path == "directory" && e.Request.Operation == nodefile.Read {
			return nil, nodefile.ErrReadPathWrongKind
		}
		if e.Request.Operation == nodefile.List {
			return json.Marshal([]nodefile.DirectoryEntry{
				{Name: "plain.txt", Path: "plain.txt", Kind: "file", Size: 4, Mode: 0o600, ModifiedAt: now},
				{Name: "shortcut", Path: "shortcut", Kind: "symlink", Mode: 0o777, ModifiedAt: now},
			})
		}
		return json.Marshal(nodefile.ReadReceipt{Content: []byte("data"), Size: 4, Mode: 0o600, ModifiedAt: now})
	})
	server.appFilesystemReader = &appFilesystemReader{
		keyID: "fixture", key: private, enrollments: map[string]appFilesystemReadEndpoint{
			app.ID: {appFilesystemReadEnrollment: enrollment, client: client},
		},
	}
	server.auth.WorkloadFilesystemReadsEnabled = true
	server.auth.BootstrapAdminKey = "signing-secret"
	server.auth.WorkloadIdentitySigningKey = "fixture-signing-key"
	token := setAndIssueWorkloadToken(t, server, app, workloadidentity.ModeSelf)
	manager := setAndIssueWorkloadToken(t, server, sibling, workloadidentity.ModeChildManager)
	tests := []struct {
		key, method, id, suffix string
		want                    int
	}{
		{token, http.MethodGet, app.ID, "/filesystem/tree", http.StatusOK},
		{token, http.MethodGet, app.ID, "/filesystem/file?path=/workspace/plain.txt", http.StatusOK},
		{token, http.MethodGet, app.ID, "/filesystem/file?path=/workspace/absent.txt", http.StatusNotFound},
		{token, http.MethodGet, app.ID, "/filesystem/file?path=/workspace/directory", http.StatusBadRequest},
		{token, http.MethodGet, app.ID, "/filesystem/file?path=/workspace/plain.txt&max_bytes=1048577", http.StatusBadRequest},
		{token, http.MethodGet, app.ID, "/filesystem/file?path=/elsewhere/plain.txt", http.StatusForbidden},
		{token, http.MethodGet, app.ID, "/filesystem/file?path=/workspace/plain.txt&pod=other", http.StatusNotFound},
		{token, http.MethodGet, app.ID, "/filesystem/file?path=/workspace/" + model.AppWorkspaceInternalDirName + "/state", http.StatusForbidden},
		{token, http.MethodGet, sibling.ID, "/filesystem/tree", http.StatusForbidden},
		{manager, http.MethodGet, app.ID, "/filesystem/file?path=/workspace/plain.txt", http.StatusForbidden},
		{token, http.MethodPut, app.ID, "/filesystem/file", http.StatusForbidden},
		{server.auth.BootstrapAdminKey, http.MethodGet, sibling.ID, "/filesystem/tree", http.StatusServiceUnavailable},
	}
	for i, tc := range tests {
		response := performJSONRequest(t, server, tc.method, "/v1/apps/"+tc.id+tc.suffix, tc.key, nil)
		if response.Code != tc.want {
			t.Fatalf("%s %s: got %d, want %d: %s", tc.method, tc.suffix, response.Code, tc.want, response.Body)
		}
		if i == 0 {
			var tree struct {
				Entries []appFilesystemEntry `json:"entries"`
			}
			mustDecodeJSON(t, response, &tree)
			if len(tree.Entries) != 1 || tree.Entries[0].Path != "/workspace/plain.txt" || response.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("unexpected listing: %s", response.Body)
			}
		}
		if i == 1 {
			var file struct {
				Content string `json:"content"`
				Pod     string `json:"pod"`
			}
			mustDecodeJSON(t, response, &file)
			if file.Content != "data" || file.Pod != enrollment.PodName {
				t.Fatalf("unexpected read: %s", response.Body)
			}
			id := url.QueryEscape(response.Header().Get("X-Request-ID"))
			audit := performJSONRequest(t, server, http.MethodGet, "/v1/audit-events?request_id="+id, server.auth.BootstrapAdminKey, nil)
			var events struct {
				Results []model.AuditEvent `json:"audit_events"`
			}
			mustDecodeJSON(t, audit, &events)
			if len(events.Results) != 1 || events.Results[0].Metadata["authorization"] != "workload_self" ||
				events.Results[0].Metadata["outcome"] != "succeeded" {
				t.Fatalf("unexpected audit evidence: %s", audit.Body)
			}
		}
	}
	want := []nodefile.Request{
		{Operation: nodefile.List, Path: ".", Options: nodefile.Options{Depth: 1}},
		{Operation: nodefile.Read, Path: "plain.txt", Options: nodefile.Options{ReadMaxBytes: defaultFilesystemReadMaxBytes}},
		{Operation: nodefile.Read, Path: "absent.txt", Options: nodefile.Options{ReadMaxBytes: defaultFilesystemReadMaxBytes}},
		{Operation: nodefile.Read, Path: "directory", Options: nodefile.Options{ReadMaxBytes: defaultFilesystemReadMaxBytes}},
	}
	if !reflect.DeepEqual(dispatched, want) {
		t.Fatalf("unexpected dispatched operations: %+v", dispatched)
	}
}
