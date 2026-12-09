package cli

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestRecoveryCLIInspectAndReleaseUseCapturedIdentity(t *testing.T) {
	post := 0
	app := model.App{ID: "app_fixture", Name: "gateway", Spec: model.AppSpec{Replicas: 1}}
	record := model.AppRecovery{ID: "recovery_fixture", AppID: app.ID, Phase: "retained", Namespace: "tenant-fixture", EvidenceStatus: "intact", SourcePods: []model.AppRecoveryPod{{Name: "original-pod", UID: "original-uid", Node: "worker", Containers: []model.AppRecoveryContainer{{Name: "business-worker", ID: "containerd://original", RestartCount: 0}}}}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Check(t, r.Header.Get("Authorization") == "Bearer fixture-token", "missing API authorization")
		switch r.URL.Path {
		case "/v1/apps":
			json.NewEncoder(w).Encode(map[string]any{"apps": []model.App{app}})
		case "/v1/apps/app_fixture/recoveries/recovery_fixture":
			testkit.Check(t, r.Method == http.MethodGet, "inspect mutated resources")
			json.NewEncoder(w).Encode(record)
		case "/v1/apps/app_fixture/recoveries/recovery_fixture/release":
			testkit.Check(t, r.Method == http.MethodPost, "release used wrong method")
			post++
			json.NewEncoder(w).Encode(record)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			http.Error(w, "unexpected", 500)
		}
	}))
	defer server.Close()
	for _, action := range []string{"inspect", "release"} {
		var out, stderr bytes.Buffer
		testkit.NoErr(t, runWithStreams([]string{"--base-url", server.URL, "--token", "fixture-token", "app", "recovery", action, app.ID, record.ID}, &out, &stderr))
		testkit.Require(t, !(action == "inspect" && (!strings.Contains(out.String(), "UID=original-uid") || !strings.Contains(out.String(), "--container business-worker"))), "investigation command lost container identity", out.String())
	}
	testkit.Require(t, post == 1, "release intent not submitted exactly once", post)
}
