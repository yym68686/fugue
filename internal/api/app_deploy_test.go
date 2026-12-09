package api

import (
	"net/http"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestDeployAppWorkspacePatchPreservesCurrentSpec(t *testing.T) {
	t.Parallel()

	s, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Env: map[string]string{
			"OPENAI_API_KEY": "sk-demo",
			"LOG_LEVEL":      "debug",
		},
		Files: []model.AppFile{
			{
				Path:    "/home/api.yaml",
				Content: "providers: []",
				Secret:  true,
				Mode:    0o600,
			},
		},
	})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/deploy", apiKey, map[string]any{
		"workspace": map[string]any{
			"mount_path": "/workspace",
		},
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Require(t, response.Operation.ID != "", "expected deploy response to include operation id")

	ops, err := s.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 1, "expected 1 queued operation, got %d", len(ops))
	testkit.Require(t, ops[0].DesiredSpec != nil, "expected desired spec on deploy operation")
	if ops[0].DesiredSpec.Workspace == nil || ops[0].DesiredSpec.Workspace.MountPath != "/workspace" {
		t.Fatalf("expected workspace mount path /workspace, got %+v", ops[0].DesiredSpec.Workspace)
	}
	if got := ops[0].DesiredSpec.Env["OPENAI_API_KEY"]; got != "sk-demo" {
		t.Fatalf("expected env to be preserved, got %q", got)
	}
	if got := ops[0].DesiredSpec.Image; got != "ghcr.io/example/demo:latest" {
		t.Fatalf("expected image to be preserved, got %q", got)
	}
	if len(ops[0].DesiredSpec.Files) != 1 {
		t.Fatalf("expected 1 desired file, got %d", len(ops[0].DesiredSpec.Files))
	}
	if got := ops[0].DesiredSpec.Files[0].Content; got != "providers: []" {
		t.Fatalf("expected secret file content to be preserved in desired spec, got %q", got)
	}
}

func TestDeployAppWorkspacePatchRecoversFailedImportedAppDesiredState(t *testing.T) {
	t.Parallel()

	s, server, apiKey, app, recoveredImage, recoveredSource := setupFailedImportedAppRecoveryServer(t)

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/deploy", apiKey, map[string]any{
		"workspace": map[string]any{
			"mount_path": "/workspace",
		},
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Require(t, response.Operation.DesiredSpec != nil, "expected desired spec on deploy response")
	if got := response.Operation.DesiredSpec.Image; got != recoveredImage {
		t.Fatalf("expected recovered image %q, got %q", recoveredImage, got)
	}
	if response.Operation.DesiredSpec.Workspace == nil || response.Operation.DesiredSpec.Workspace.MountPath != "/workspace" {
		t.Fatalf("expected workspace mount path /workspace, got %+v", response.Operation.DesiredSpec.Workspace)
	}
	testkit.Require(t, response.Operation.DesiredSource != nil, "expected desired source on deploy response")
	if got := response.Operation.DesiredSource.ResolvedImageRef; got != recoveredSource.ResolvedImageRef {
		t.Fatalf("expected resolved image ref %q, got %q", recoveredSource.ResolvedImageRef, got)
	}

	ops, err := s.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 3, "expected import, failed deploy, and recovered deploy operations, got %d", len(ops))
}

func TestDeployAppSpecPatchRecoversFailedImportedAppImage(t *testing.T) {
	t.Parallel()

	s, server, apiKey, app, recoveredImage, recoveredSource := setupFailedImportedAppRecoveryServer(t)

	nextSpec := cloneAppSpec(app.Spec)
	nextSpec.Args = []string{"serve"}
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/deploy", apiKey, map[string]any{
		"spec": nextSpec,
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Require(t, response.Operation.DesiredSpec != nil, "expected desired spec on deploy response")
	if got := response.Operation.DesiredSpec.Image; got != recoveredImage {
		t.Fatalf("expected recovered image %q, got %q", recoveredImage, got)
	}
	if got := response.Operation.DesiredSpec.Args; len(got) != 1 || got[0] != "serve" {
		t.Fatalf("expected desired args [serve], got %#v", got)
	}
	testkit.Require(t, response.Operation.DesiredSource != nil, "expected desired source on deploy response")
	if got := response.Operation.DesiredSource.ResolvedImageRef; got != recoveredSource.ResolvedImageRef {
		t.Fatalf("expected resolved image ref %q, got %q", recoveredSource.ResolvedImageRef, got)
	}

	ops, err := s.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 3, "expected import, failed deploy, and recovered spec deploy operations, got %d", len(ops))
}
