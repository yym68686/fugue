package cli

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAppSSHConfigPrintsOpenSSHBlock(t *testing.T) {
	t.Parallel()

	server := newCLISSHTestServer(t, model.AppSSHStatus{
		Supported:  true,
		Ready:      true,
		Hostname:   "ssh.fugue.pro",
		PublicPort: 23417,
		TargetPort: 22,
	})
	defer server.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := runWithStreams([]string{
		"--base-url", server.URL,
		"--token", "test-token",
		"app", "ssh", "config", "agent", "--identity", "~/.ssh/id_ed25519",
	}, &stdout, &stderr)
	mustNoErr(t, err)
	out := stdout.String()
	for _, want := range []string{
		"Host fugue-agent",
		"HostName ssh.fugue.pro",
		"Port 23417",
		"User root",
		"IdentityFile ~/.ssh/id_ed25519",
	} {
		testkit.Requiref(t, strings.Contains(out, want), "expected config output to contain %q, got %q", want, out)
	}
}

func TestAppSSHConnectReportsMissingLocalSSHBinary(t *testing.T) {
	server := newCLISSHTestServer(t, model.AppSSHStatus{
		Supported:  true,
		Ready:      true,
		Hostname:   "ssh.fugue.pro",
		PublicPort: 23417,
		TargetPort: 22,
		User:       "fugue",
	})
	defer server.Close()
	t.Setenv("PATH", t.TempDir())

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := runWithStreams([]string{
		"--base-url", server.URL,
		"--token", "test-token",
		"app", "ssh", "agent",
	}, &stdout, &stderr)
	testkit.Require(t, err != nil, "expected missing ssh binary error")
	testkit.Requiref(t, strings.Contains(err.Error(), "local ssh binary not found"), "expected missing ssh binary error, got %v", err)
}

func TestAppSSHConfigRejectsUnsupportedStatus(t *testing.T) {
	t.Parallel()

	server := newCLISSHTestServer(t, model.AppSSHStatus{
		Supported: false,
		Ready:     false,
		Message:   "external-owned runtimes do not support native ssh routes yet",
	})
	defer server.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := runWithStreams([]string{
		"--base-url", server.URL,
		"--token", "test-token",
		"app", "ssh", "config", "agent",
	}, &stdout, &stderr)
	testkit.Require(t, err != nil, "expected unsupported app SSH error")
	testkit.Requiref(t, strings.Contains(err.Error(), "app SSH is unsupported"), "expected unsupported error, got %v", err)
}

func TestAppSSHShowJSONRedactsAppSecretsByDefault(t *testing.T) {
	t.Parallel()

	server := newCLISSHTestServer(t, model.AppSSHStatus{
		Supported:  true,
		Ready:      true,
		Hostname:   "ssh.fugue.pro",
		PublicPort: 23417,
		TargetPort: 22,
		User:       "fugue",
	})
	defer server.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := runWithStreams([]string{
		"--base-url", server.URL,
		"--token", "test-token",
		"--json",
		"app", "ssh", "show", "agent",
	}, &stdout, &stderr)
	mustNoErr(t, err)
	out := stdout.String()
	testkit.Requiref(t, !strings.Contains(out, "super-secret-value"), "expected app ssh JSON output to redact app env secret, got %q", out)
	testkit.Requiref(t, strings.Contains(out, `"SECRET_TOKEN": "[redacted]"`), "expected app ssh JSON output to contain redacted env, got %q", out)
}

func TestSSHKeyListRendersTable(t *testing.T) {
	t.Parallel()

	createdAt := time.Date(2026, 6, 24, 1, 2, 3, 0, time.UTC)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/ssh/keys" {
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ssh_keys": []model.SSHKey{
				{
					ID:          "sshkey_123",
					Label:       "laptop",
					Fingerprint: "SHA256:test",
					Status:      model.SSHKeyStatusActive,
					CreatedAt:   createdAt,
				},
			},
		})
	}))
	defer server.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := runWithStreams([]string{
		"--base-url", server.URL,
		"--token", "test-token",
		"ssh-key", "ls",
	}, &stdout, &stderr)
	mustNoErr(t, err)
	out := stdout.String()
	testkit.Requiref(t, !(!strings.Contains(out, "KEY") || !strings.Contains(out, "laptop") || !strings.Contains(out, "SHA256:test")), "unexpected ssh-key table output: %q", out)
}

func TestSSHKeyAddSendsResolvedTenantID(t *testing.T) {
	t.Parallel()

	publicKeyPath := filepath.Join(t.TempDir(), "id_ed25519.pub")
	mustNoErr(t, os.WriteFile(publicKeyPath, []byte("ssh-ed25519 AQIDBAUGBwg= laptop\n"), 0o644))

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/tenants":
			_ = json.NewEncoder(w).Encode(map[string]any{"tenants": []model.Tenant{
				{ID: "tenant_123", Name: "Acme", Slug: "acme"},
				{ID: "tenant_999", Name: "Other", Slug: "other"},
			}})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/ssh/keys":
			var request createSSHKeyRequest
			mustNoErr(t, json.NewDecoder(r.Body).Decode(&request))
			if request.TenantID != "tenant_123" {
				t.Fatalf("expected tenant_123 in create ssh key request, got %q", request.TenantID)
			}
			if request.PublicKey != "ssh-ed25519 AQIDBAUGBwg= laptop" {
				t.Fatalf("unexpected public key %q", request.PublicKey)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ssh_key": model.SSHKey{
				ID:          "sshkey_123",
				TenantID:    request.TenantID,
				Label:       request.Label,
				Fingerprint: "SHA256:test",
				Status:      model.SSHKeyStatusActive,
				CreatedAt:   time.Date(2026, 4, 2, 0, 0, 0, 0, time.UTC),
			}})
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := runWithStreams([]string{
		"--base-url", server.URL,
		"--token", "test-token",
		"--tenant", "acme",
		"ssh-key", "add", publicKeyPath,
	}, &stdout, &stderr)
	mustNoErr(t, err)
	if out := stdout.String(); !strings.Contains(out, "fingerprint=SHA256:test") {
		t.Fatalf("unexpected ssh-key add output: %q", out)
	}
}

func newCLISSHTestServer(t *testing.T, status model.AppSSHStatus) *httptest.Server {
	t.Helper()
	app := model.App{
		ID:        "app_123",
		TenantID:  "tenant_123",
		ProjectID: "project_123",
		Name:      "agent",
		Spec: model.AppSpec{
			Image: "ghcr.io/example/agent:ssh",
			Env: map[string]string{
				"SECRET_TOKEN": "super-secret-value",
			},
			Replicas: 1,
		},
	}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps":
			_ = json.NewEncoder(w).Encode(map[string]any{"apps": []model.App{app}})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/apps/app_123/ssh":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"app": app,
				"ssh": status,
			})
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
	}))
}
