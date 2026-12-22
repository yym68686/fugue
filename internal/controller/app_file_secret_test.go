package controller

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"fugue/internal/kubestatus"
	"fugue/internal/model"
	"fugue/internal/runtime"
)

// Exercise the renderer's actual volume projection. The last file starts in
// chunk two and must not survive in chunk one after a change of boundaries.
func renderedFileUpdate(t *testing.T) (map[string]any, map[string]any, fileProjections) {
	t.Helper()
	app := managedAppLiveGuardTestApp(nil)
	app.Spec.Files = []model.AppFile{
		{Path: "/config/a", Content: strings.Repeat("a", 600<<10)},
		{Path: "/config/b", Content: strings.Repeat("b", 450<<10)},
	}
	owner := runtime.OwnerReference{APIVersion: runtime.ManagedAppAPIVersion, Kind: runtime.ManagedAppKind, Name: "sample", UID: "owner-uid", BlockOwnerDeletion: true}
	objects := runtime.BuildManagedAppChildObjects(app, runtime.SchedulingConstraints{}, &owner)
	projections, err := appFileProjections(objects)
	if err != nil || len(projections) != 2 {
		t.Fatalf("expected two file volumes, got %d: %v", len(projections), err)
	}
	var secrets []map[string]any
	for _, o := range objects {
		if o["kind"] == "Secret" {
			secrets = append(secrets, o)
		}
	}
	if len(secrets) != 2 {
		t.Fatalf("rendered %d Secrets, expected two", len(secrets))
	}
	return secrets[0], secrets[1], projections
}

func previousFileSecret(desired map[string]any) map[string]any {
	m := normalizeKubeMap(desired["metadata"])
	m["resourceVersion"] = "17"
	m["uid"] = "secret-uid"
	m["annotations"] = map[string]any{"example.test/external": "keep"}
	m["finalizers"] = []any{"example.test/guard"}
	return map[string]any{"kind": "Secret", "apiVersion": "v1", "metadata": m, "type": "Opaque", "data": map[string]any{
		"file-0": "YQ==", "file-1": "Yg==", "external": "Yw==",
	}}
}

type fileSecretAPI struct {
	live    map[string]any
	writes  []string
	body    map[string]any
	failure int
}

func (a *fileSecretAPI) client(t *testing.T) *kubeClient {
	t.Helper()
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		status, body := http.StatusOK, "{}"
		switch r.Method {
		case http.MethodGet:
			if a.live == nil {
				status = http.StatusNotFound
			} else {
				raw, err := json.Marshal(a.live)
				if err != nil {
					return nil, err
				}
				body = string(raw)
			}
		case http.MethodPut, http.MethodPost, http.MethodPatch:
			a.writes = append(a.writes, r.Method)
			var object map[string]any
			if err := json.NewDecoder(r.Body).Decode(&object); err != nil {
				return nil, err
			}
			a.body = object
			if a.failure != 0 {
				status = a.failure
				body = "sensitive value must not be logged"
			}
		default:
			return nil, errors.New("unexpected file object mutation")
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
	})
	return &kubeClient{baseURL: "https://cluster.example.invalid", client: &http.Client{Transport: transport}}
}

func TestAppFileSecretMovesKeysWithoutRecreatingObjects(t *testing.T) {
	first, second, files := renderedFileUpdate(t)
	for _, want := range []map[string]any{first, second} {
		api := &fileSecretAPI{live: previousFileSecret(want)}
		client := api.client(t)
		if err := client.applyChildObject(t.Context(), want, files); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(api.writes, []string{"PUT"}) {
			t.Fatalf("expected one conditional update, got %v", api.writes)
		}
		expected := credentialSecretData(want)
		expected["external"] = "Yw=="
		if !reflect.DeepEqual(api.body["data"], expected) || api.body["stringData"] != nil {
			t.Fatal("update retained the old file index or changed unrelated data")
		}
		if !reflect.DeepEqual(api.live["metadata"], api.body["metadata"]) {
			t.Fatal("update must preserve UID, version, owner and unrelated metadata")
		}
		api.live = api.body
		if err := client.applyChildObject(t.Context(), want, files); err != nil {
			t.Fatal(err)
		}
		if len(api.writes) != 1 {
			t.Fatalf("equal files were rewritten: %v", api.writes)
		}
	}
}

func TestAppFileSecretRefusesUnverifiedReplacement(t *testing.T) {
	desired, _, files := renderedFileUpdate(t)
	for _, tc := range []string{"uid", "resourceVersion", "deletionTimestamp", "tenant", "app", "release", "owner", "backing", "type", "volume"} {
		t.Run(tc, func(t *testing.T) {
			desired := cloneKubeMap(desired)
			live := previousFileSecret(desired)
			meta := objectMapField(live, "metadata")
			labels := objectMapField(meta, "labels")
			switch tc {
			case "uid", "resourceVersion":
				delete(meta, tc)
			case "deletionTimestamp":
				meta[tc] = "2025-01-01T00:00:00Z"
			case "tenant":
				labels[runtime.FugueLabelTenantID] = "another"
			case "app":
				labels[runtime.FugueLabelAppID] = "another"
			case "release":
				labels[runtime.FugueLabelAppReleaseID] = "retained"
			case "owner":
				mapSlice(meta["ownerReferences"])[0]["uid"] = "other"
			case "backing":
				labels[runtime.FugueLabelBackingServiceID] = "another"
			case "type":
				live["type"] = "kubernetes.io/tls"
			case "volume":
				desired["stringData"] = map[string]string{"file-99": "unexpected"}
			}
			api := &fileSecretAPI{live: live}
			if err := api.client(t).applyChildObject(t.Context(), desired, files); err == nil || len(api.writes) != 0 {
				t.Fatalf("unsafe write to %s, writes=%v err=%v", tc, api.writes, err)
			}
		})
	}
}

func TestAppFileSecretConcurrentChangeRequiresNewReconciliation(t *testing.T) {
	desired, _, files := renderedFileUpdate(t)
	for _, tc := range []struct {
		name, verb string
		exists     bool
		code       int
	}{
		{"create collision", "POST", false, 409}, {"version conflict", "PUT", true, 409}, {"object deleted", "PUT", true, 404}, {"invalid data", "PUT", true, 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &fileSecretAPI{failure: tc.code}
			if tc.exists {
				api.live = previousFileSecret(desired)
			}
			err := api.client(t).applyChildObject(t.Context(), desired, files)
			if kubestatus.Code(err) != tc.code || strings.Contains(err.Error(), "sensitive") || kubestatus.ResponseBody(err) != "" {
				t.Fatalf("expected only typed status %d", tc.code)
			}
			if !slices.Equal(api.writes, []string{tc.verb}) {
				t.Fatalf("unexpected retry %v", api.writes)
			}
		})
	}
}

func TestAppFileSecretScopeComesFromDeployment(t *testing.T) {
	first, _, files := renderedFileUpdate(t)
	for _, tc := range []string{"no projection", "other namespace"} {
		desired := cloneKubeMap(first)
		scope := files
		if tc == "no projection" {
			scope = nil
		} else {
			objectMapField(desired, "metadata")["namespace"] = "another"
		}
		api := &fileSecretAPI{}
		if err := api.client(t).applyChildObject(t.Context(), desired, scope); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(api.writes, []string{"PATCH"}) {
			t.Fatalf("%s unexpectedly used the file replacement path", tc)
		}
	}
}
