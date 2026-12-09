package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
	"fugue/internal/tui"
)

func TestTUINodePreviewAndPeakAttribution(t *testing.T) {
	now := time.Now()
	older := now.Add(-time.Minute)
	low, high := 12.0, 91.0
	capacity, used := int64(500<<30), int64(60<<30)
	a := model.ClusterNode{Name: "worker-a", ObservedAt: &now, CPU: &model.ClusterNodeCPUStats{UsagePercent: &high}, EphemeralStorage: &model.ClusterNodeStorageStats{UsagePercent: &low, CapacityBytes: &capacity, UsedBytes: &used}}
	b := model.ClusterNode{Name: "worker-b", ObservedAt: &older, CPU: &model.ClusterNodeCPUStats{UsagePercent: &low}, EphemeralStorage: &model.ClusterNodeStorageStats{UsagePercent: &high}}
	detail := tuiNodePreview(a)
	testkit.Requiref(t, !(*detail.Series[2].Points[0].Value != 12 || detail.Capacity[1].Value != "60.0 GiB / 500.0 GiB"), "wrong node preview: %+v", detail)
	testkit.Require(t, detail.Capacity[0].Value == "-- / --", "missing capacity became zero")
	s := tui.Snapshot{}
	appendTUIClusterSeries(&s, []model.ClusterNode{a, b})
	testkit.Require(t, !(s.Series[0].Subject != "worker-a" || !s.Series[0].Points[0].At.Equal(now)), "CPU peak lost its owning node/time")
	testkit.Require(t, !(s.Series[2].Subject != "worker-b" || !s.Series[2].Points[0].At.Equal(older)), "disk peak lost its owning node/time")
}

func TestTUIEntrypointsExposeSharedFlags(t *testing.T) {
	for _, path := range [][]string{{"app", "top"}, {"project", "top"}, {"admin", "cluster", "top"}, {"console"}} {
		root := newCLI(&bytes.Buffer{}, &bytes.Buffer{}).newRootCommand()
		cmd, _, err := root.Find(path)
		mustNoErr(t, err)
		for _, name := range []string{"mouse", "theme", "graph", "window", "screen-mode", "interval", "once", "plain"} {
			testkit.Requiref(t, cmd.Flags().Lookup(name) != nil, "%v lacks --%s", path, name)
		}
	}
}
func TestAdminTUIAppearanceParsingAndSnapshotCompatibility(t *testing.T) {
	server := newAdminClusterTopServer(t)
	defer server.Close()
	out, _, err := runMonitorCommand(server.URL, "admin", "cluster", "top", "--mouse=false", "--theme", "carbon", "--window", "5m", "--once")
	mustNoErr(t, err)
	testkit.Require(t, !(strings.Contains(out, "\x1b") || !strings.Contains(out, "Admin cluster top")), "snapshot contract changed")
	_, _, err = runMonitorCommand(server.URL, "admin", "cluster", "top", "--theme", "invalid", "--once")
	testkit.Require(t, err != nil, "invalid theme accepted")
}
func TestClusterComponentScopeAndPodDrilldown(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/auth/context":
			json.NewEncoder(w).Encode(map[string]any{"principal": map[string]any{"platform_admin": true}})
		case "/v1/cluster/control-plane":
			w.Write([]byte(`{"control_plane":{"status":"ready","components":[{"component":"api","deployment_name":"control-api","ready_replicas":1,"desired_replicas":1,"observed_pods":[{"name":"api-pod-a","phase":"Running","ready":true,"node_name":"node-a","image_tag":"build-a"}]}],"deploy_workflow":{"workflow":"ci.yml","head_sha":"abcdef0123456789","status":"completed","conclusion":"success"}}}`))
		default:
			t.Errorf("scope fetched unrelated endpoint %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	p := &tuiProvider{client: &Client{baseURL: server.URL, token: "test", httpClient: server.Client()}}
	s, err := p.Load(context.Background(), tui.Request{Target: tui.Target{Kind: "component", ID: "control-api"}, Section: "overview"})
	mustNoErr(t, err)
	var pod *tui.Target
	for _, table := range s.Tables {
		if table.ID == "component-pods" {
			pod = table.Rows[0].Target
		}
	}
	testkit.Require(t, !(pod == nil || pod.Kind != "component-pod"), "missing pod route")
	detail, err := p.Load(context.Background(), tui.Request{Target: *pod, Section: "overview"})
	testkit.Requiref(t, !(err != nil || detail.Title != "api-pod-a"), "pod detail: %+v %v", detail, err)
}
