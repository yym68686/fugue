package api

import (
	"net/http/httptest"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestResolveIdempotencyKeyPrefersHeader(t *testing.T) {
	req := httptest.NewRequest("POST", "/v1/apps/import-github", nil)
	req.Header.Set("Idempotency-Key", "header-key")

	key := testkit.Must(resolveIdempotencyKey(req, ""))(t)
	testkit.Requiref(t, key == "header-key", "expected header-key, got %s", key)
}

func TestResolveIdempotencyKeyRejectsMismatch(t *testing.T) {
	req := httptest.NewRequest("POST", "/v1/apps/import-github", nil)
	req.Header.Set("Idempotency-Key", "header-key")

	testkit.WantErr(t, testkit.Err(resolveIdempotencyKey(req, "body-key")), "expected mismatch error")
}

func TestHashImportGitHubRequestChangesWhenRequestChanges(t *testing.T) {
	req := importGitHubRequest{ProjectID: "project_1", RepoURL: "https://github.com/example/demo", Branch: "main", Name: "demo"}
	hashA := testkit.Must(hashImportGitHubRequest("tenant_1", req, "runtime_managed_shared", 1))(t)

	req.Name = "demo-2"
	hashB := testkit.Must(hashImportGitHubRequest("tenant_1", req, "runtime_managed_shared", 1))(t)

	testkit.Require(t, hashA != hashB, "expected different hashes for different requests")
}

func TestHashImportGitHubRequestChangesWhenEnvChanges(t *testing.T) {
	req := importGitHubRequest{
		ProjectID: "project_1",
		RepoURL:   "https://github.com/example/demo",
		Branch:    "main",
		Name:      "demo",
		Env:       map[string]string{"OPENAI_API_KEY": "sk-demo"},
	}
	hashA := testkit.Must(hashImportGitHubRequest("tenant_1", req, "runtime_managed_shared", 1))(t)

	req.Env["OPENAI_API_KEY"] = "sk-updated"
	hashB := testkit.Must(hashImportGitHubRequest("tenant_1", req, "runtime_managed_shared", 1))(t)

	testkit.Require(t, hashA != hashB, "expected different hashes when env changes")
}

func TestHashImportGitHubRequestChangesWhenPersistentStorageSeedFilesChange(t *testing.T) {
	req := importGitHubRequest{
		ProjectID:                  "project_1",
		RepoURL:                    "https://github.com/example/demo",
		Branch:                     "main",
		Name:                       "demo",
		PersistentStorageSeedFiles: []importGitHubPersistentStorageSeedFile{{Service: "app", Path: "/home/api.yaml", SeedContent: "providers: []\n"}},
	}
	hashA := testkit.Must(hashImportGitHubRequest("tenant_1", req, "runtime_managed_shared", 1))(t)

	req.PersistentStorageSeedFiles[0].SeedContent = "providers:\n  - openai\n"
	hashB := testkit.Must(hashImportGitHubRequest("tenant_1", req, "runtime_managed_shared", 1))(t)

	testkit.Require(t, hashA != hashB, "expected different hashes when persistent storage seed files change")
}

func TestHashImportGitHubRequestChangesWhenPersistentStorageChanges(t *testing.T) {
	req := importGitHubRequest{
		ProjectID: "project_1",
		RepoURL:   "https://github.com/example/demo",
		Branch:    "main",
		Name:      "demo",
		PersistentStorage: &model.AppPersistentStorageSpec{
			Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/var/lib/data"}, {Kind: "file", Path: "/srv/config.json", SeedContent: "{\"demo\":true}"}},
		},
	}
	hashA := testkit.Must(hashImportGitHubRequest("tenant_1", req, "runtime_managed_shared", 1))(t)

	req.PersistentStorage.Mounts[1].SeedContent = "{\"demo\":false}"
	hashB := testkit.Must(hashImportGitHubRequest("tenant_1", req, "runtime_managed_shared", 1))(t)

	testkit.Require(t, hashA != hashB, "expected different hashes when persistent storage changes")
}

func TestHashImportGitHubRequestChangesWhenStartupCommandChanges(t *testing.T) {
	command := "npm run start"
	req := importGitHubRequest{
		ProjectID:      "project_1",
		RepoURL:        "https://github.com/example/demo",
		Branch:         "main",
		Name:           "demo",
		StartupCommand: &command,
	}
	hashA := testkit.Must(hashImportGitHubRequest("tenant_1", req, "runtime_managed_shared", 1))(t)

	command = "npm run worker"
	hashB := testkit.Must(hashImportGitHubRequest("tenant_1", req, "runtime_managed_shared", 1))(t)

	testkit.Require(t, hashA != hashB, "expected different hashes when startup command changes")
}

func TestHashImportGitHubRequestChangesWhenNetworkModeChanges(t *testing.T) {
	req := importGitHubRequest{ProjectID: "project_1", RepoURL: "https://github.com/example/demo", Branch: "main", Name: "demo"}
	hashA := testkit.Must(hashImportGitHubRequest("tenant_1", req, "runtime_managed_shared", 1))(t)

	req.NetworkMode = model.AppNetworkModeBackground
	hashB := testkit.Must(hashImportGitHubRequest("tenant_1", req, "runtime_managed_shared", 1))(t)

	testkit.Require(t, hashA != hashB, "expected different hashes when network mode changes")
}
