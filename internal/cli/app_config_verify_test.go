package cli

import (
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

func TestAppConfigVerifyManagedDeployment(t *testing.T) {
	t.Parallel()
	app := model.App{ID: "app_123", Name: "demo", TenantID: "tenant_new", ProjectID: "project_123",
		Spec: model.AppSpec{Image: "demo:v1", Replicas: 1, Files: []model.AppFile{
			{Path: "/etc/a", Content: "alpha"}, {Path: "/etc/b", Content: "beta"},
		}},
	}
	for _, tc := range []struct {
		name   string
		change func(env, mount, volume map[string]any)
		code   string
	}{
		{"in sync", nil, "in_sync"},
		{"prior tenant", func(e, m, v map[string]any) { e["value"] = "tenant_old" }, "state_drift"},
		{"wrong file", func(e, m, v map[string]any) { m["subPath"] = "file-0" }, "state_drift"},
		{"wrong path", func(e, m, v map[string]any) { m["mountPath"] = "/etc/c" }, "state_drift"},
		{"writable", func(e, m, v map[string]any) { delete(m, "readOnly") }, "state_drift"},
		{"other secret", func(e, m, v map[string]any) { v["secret"] = map[string]any{"secretName": "other"} }, "state_drift"},
		{"other volume type", func(e, m, v map[string]any) { delete(v, "secret"); v["emptyDir"] = map[string]any{} }, "state_drift"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := map[string]any{"name": "FUGUE_TENANT_ID", "value": "tenant_new"}
			volume := map[string]any{"name": "app-files", "secret": map[string]any{"secretName": "app-123-files"}}
			mount := map[string]any{"name": "app-files", "mountPath": "/etc/b", "subPath": "file-1", "readOnly": true}
			if tc.change != nil {
				tc.change(id, mount, volume)
			}
			container := map[string]any{
				"name": "demo", "image": "demo:v1",
				"env":          []any{id, map[string]string{"name": "EMPTY"}, map[string]string{"name": "FUGUE_API_URL", "value": "https://api.example.org"}, map[string]string{"name": "FUGUE_TOKEN", "value": "ignored"}},
				"volumeMounts": []any{map[string]any{"name": "app-files", "mountPath": "/etc/a", "subPath": "file-0", "readOnly": true}, mount},
			}
			spec := map[string]any{"containers": []any{container}, "volumes": []any{volume}}
			manifest := map[string]any{"spec": map[string]any{"template": map[string]any{"spec": spec}}}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet {
					t.Errorf("unexpected method %s", r.Method)
					http.Error(w, "read only", 405)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.URL.Path == "/v1/operations":
					_, _ = w.Write([]byte(`{"operations":[]}`))
				case r.URL.Path == "/v1/apps/app_123/runtime-pods":
					_, _ = w.Write([]byte(`{"namespace":"ns","container":"demo","groups":[{"owner_kind":"Deployment","owner_name":"app-123","pods":[{"name":"pod-a","ready":true}]}]}`))
				case strings.HasPrefix(r.URL.Path, "/v1/cluster/services/ns/"):
					_, _ = w.Write([]byte(`{"service":{"endpoints":[{"pod":"pod-a","ready":true}]}}`))
				case r.URL.Path == "/v1/apps/app_123/env":
					_, _ = w.Write([]byte(`{"env":{"EMPTY":""}}`))
				case r.URL.Path == "/v1/cluster/workloads/ns/deployment/app-123":
					_ = json.NewEncoder(w).Encode(map[string]any{"workload": map[string]any{"manifest": manifest}})
				case r.URL.Path == "/v1/apps/app_123/filesystem/file":
					_, _ = w.Write([]byte(`{"path":"/etc/b","pod":"pod-a","content":"beta","encoding":"utf-8"}`))
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			client := testkit.Must(NewClient(server.URL, "test"))(t)
			result, err := (&CLI{}).runAppConfigVerify(client, app, "/etc/b", appConfigVerifyOptions{Target: "serving", Source: "live", Assert: true})
			wantSync := tc.code == "in_sync"
			if !result.FileInSync || result.ConclusionCode != tc.code || result.InSync != wantSync || (err == nil) != wantSync {
				t.Fatalf("want %s, got %s, error %v, warnings %v, state %+v", tc.code, result.ConclusionCode, err, result.Warnings, result.State)
			}
			state := result.State
			if _, ok := state.LiveEnv["FUGUE_TOKEN"]; ok {
				t.Error("platform token retained in output")
			}
			if tc.name == "prior tenant" {
				if !slices.Equal(state.ChangedEnvKeys, []string{"FUGUE_TENANT_ID"}) || state.LiveEnvSHA == state.DesiredEnvSHA {
					t.Error("stale tenant identity not reported")
				}
			} else if !state.EnvInSync || state.LiveEnvSHA != state.DesiredEnvSHA || state.MountsInSync != wantSync {
				t.Fatalf("unexpected normalized comparison %+v", state)
			}
		})
	}
}

func TestAppConfigVerifyEnvSources(t *testing.T) {
	t.Parallel()
	container := map[string]any{
		"name": "demo", "env": []any{
			map[string]any{"name": "EMPTY"},
			map[string]any{"name": "FROM_SECRET", "valueFrom": map[string]any{"secretKeyRef": map[string]string{"name": "credentials", "key": "value"}}},
			map[string]any{"name": "CHANGED", "value": "new"},
			map[string]any{"name": "FUGUE_CUSTOM", "value": "user"},
			map[string]any{"name": "OTEL_EXPORTER_OTLP_ENDPOINT", "value": "collector"},
		},
	}
	pod := map[string]any{"containers": []any{container}}
	manifest := map[string]any{"spec": map[string]any{"template": map[string]any{"spec": pod}}}
	template := testkit.Must(workloadContainerTemplate(manifest, "demo"))(t)
	state := appConfigStateDiff{DesiredEnv: map[string]string{"EMPTY": "", "FROM_SECRET": "", "CHANGED": "old"}}
	state.setLiveEnv(nil, template.Env)
	missing, extra, changed := diffStringMaps(state.DesiredEnv, state.LiveEnv)
	if !slices.Equal(missing, []string{"FROM_SECRET"}) || !slices.Equal(extra, []string{"FUGUE_CUSTOM"}) || !slices.Equal(changed, []string{"CHANGED"}) {
		t.Fatalf("literal empty values must match, references and user changes must differ: missing=%v extra=%v changed=%v", missing, extra, changed)
	}
}

func TestAppConfigVerifySplitFilesAndStorage(t *testing.T) {
	t.Parallel()
	app := model.App{ID: "app_123", TenantID: "tenant_123", Name: "demo", Spec: model.AppSpec{
		Image: "demo:v1", Files: []model.AppFile{{Path: "/etc/a", Content: strings.Repeat("x", 1<<20)}, {Path: "/etc/b", Content: "beta"}},
		PersistentStorage: &model.AppPersistentStorageSpec{Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/var/data"}}},
	}}
	mounts := testkit.Must(desiredAppMounts(app))(t)
	if len(mounts) != 3 || mounts[0].Name != "app-files" || mounts[1].Name != "app-files-1" || !strings.HasSuffix(mounts[1].Detail, " subPath=file-1") || !strings.HasPrefix(mounts[2].Source, "persistentVolumeClaim:") {
		t.Fatalf("expected two distinct file Secrets and one persistent mount, got %+v", mounts)
	}
}
