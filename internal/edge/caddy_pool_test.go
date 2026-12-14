package edge

import (
	"context"
	"encoding/json"
	"fmt"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func poolTestBundle(hosts []string) model.EdgeRouteBundle {
	bundle := model.EdgeRouteBundle{EdgeGroupID: "edge-group-test"}
	for _, host := range hosts {
		bundle.Routes = append(bundle.Routes, model.EdgeRouteBinding{Hostname: host, EdgeGroupID: bundle.EdgeGroupID, RoutePolicy: model.EdgeRoutePolicyEnabled, Status: model.EdgeRouteStatusActive})
	}
	return bundle
}

func TestCaddyConnectionPoolCountDoesNotGrowWithHostCount(t *testing.T) {
	for _, count := range []int{0, 1, 100, 101, 320, 1000} {
		hosts := make([]string, count)
		for i := range hosts {
			hosts[i] = fmt.Sprintf("app-%d.example.test", i)
		}
		s := NewService(config.EdgeConfig{EdgeGroupID: "edge-group-test", CaddyListenAddr: "127.0.0.1:18080", CaddyProxyListenAddr: "127.0.0.1:7833"}, nil)
		raw, actual, err := s.buildCaddyConfig(poolTestBundle(hosts))
		if got := strings.Count(string(raw), `"group":"fugue_route_host"`); got != (count+99)/100 {
			t.Fatalf("%d exact names produced %d Caddy host matchers", count, got)
		}
		t.Logf("hosts=%d config_bytes=%d", count, len(raw))
		want := 0
		if count > 0 {
			want = 1
		}
		testkit.Requiref(t, !(err != nil || actual != count || strings.Count(string(raw), `"handler":"reverse_proxy"`) != want), "%d hosts: routes=%d err=%v", count, actual, err)
	}
}

func TestRealCaddySharedPoolPreservesHostBoundary(t *testing.T) {
	binary := os.Getenv("FUGUE_TEST_CADDY_BINARY")
	if binary == "" {
		t.Skip("set FUGUE_TEST_CADDY_BINARY for real Caddy integration")
	}
	type observation struct{ Host, RouteHost, ForwardedFor, ForwardedHost, Path, Connection, Proto string }
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(observation{r.Host, r.Header.Get("X-Fugue-Edge-Route-Host"), r.Header.Get("X-Forwarded-For"), r.Header.Get("X-Forwarded-Host"), r.URL.RequestURI(), r.RemoteAddr, r.Header.Get("X-Forwarded-Proto")})
	}))
	defer upstream.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	mustNoErr(t, err)
	address := listener.Addr().String()
	listener.Close()
	s := NewService(config.EdgeConfig{EdgeGroupID: "edge-group-test", CaddyListenAddr: address, CaddyProxyListenAddr: upstream.Listener.Addr().String()}, nil)
	hosts := []string{"alpha.example.test", "beta.example.test", "*.wild.example.test", "exact.wild.example.test"}
	for i := range 301 {
		hosts = append(hosts, fmt.Sprintf("extra-%d.example.test", i))
	}
	raw, _, err := s.buildCaddyConfig(poolTestBundle(hosts))
	mustNoErr(t, err)
	var document map[string]any
	mustNoErr(t, json.Unmarshal(raw, &document))
	document["admin"] = map[string]any{"disabled": true, "config": map[string]any{"persist": false}}
	document["logging"] = map[string]any{"logs": map[string]any{"default": map[string]any{"writer": map[string]string{"output": "discard"}}, "fugue_edge_access": map[string]any{"writer": map[string]string{"output": "discard"}, "include": []string{"http.log.access.fugue_edge_access"}}}}
	raw, _ = json.Marshal(document)
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	mustNoErr(t, os.WriteFile(path, raw, 0600))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "run", "--config", path)
	log, err := os.Create(filepath.Join(dir, "caddy.log"))
	mustNoErr(t, err)
	defer log.Close()
	cmd.Stdout, cmd.Stderr = log, log
	mustNoErr(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	defer func() { cancel(); <-done }()
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: time.Second}
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := client.Get("http://" + address + "/")
		if err == nil {
			resp.Body.Close()
			break
		}
		testkit.Require(t, !time.Now().After(deadline), "Caddy listener unavailable", err)
		time.Sleep(20 * time.Millisecond)
	}
	connections := map[string]bool{}
	for _, tc := range []struct{ host, selected string }{
		{"alpha.example.test", "alpha.example.test"},
		{"beta.example.test", "beta.example.test"},
		{"ALPHA.EXAMPLE.TEST:8080", "alpha.example.test"},
		{"EXTRA-241.EXAMPLE.TEST", "extra-241.example.test"},
		{"leaf.wild.example.test", "*.wild.example.test"},
		// Existing sorted routes select the wildcard before the exact match.
		{"exact.wild.example.test", "*.wild.example.test"},
		{"unknown.example.test", ""},
	} {
		req, _ := http.NewRequest(http.MethodGet, "http://"+address+"/path/child?q=one", nil)
		req.Host = tc.host
		req.Header.Set("X-Fugue-Edge-Route-Host", "spoofed.example.test")
		req.Header.Set("X-Forwarded-For", "192.0.2.1")
		req.Header.Set("X-Forwarded-Host", "spoofed.example.test")
		req.Header.Set("X-Forwarded-Proto", "https")
		resp := testkit.Must(client.Do(req))(t)
		var got observation
		decodeErr := json.NewDecoder(resp.Body).Decode(&got)
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if tc.selected == "" {
			testkit.Require(t, resp.StatusCode == http.StatusNotFound, "unknown hostname reached proxy")
			continue
		}
		testkit.Requiref(t, !(decodeErr != nil || resp.StatusCode != http.StatusOK || normalizeRouteHost(got.RouteHost) != tc.selected || got.Host != tc.host || got.ForwardedHost != tc.host || got.Proto != "http" || got.ForwardedFor != "127.0.0.1" || got.Path != "/path/child?q=one"), "host boundary changed for %s: %+v (%v)", tc.host, got, decodeErr)
		connections[got.Connection] = true
	}
	testkit.Requiref(t, len(connections) == 1, "hostnames did not share the local Worker connection pool: %v", connections)
	errors := make(chan error, 32)
	for i := 0; i < cap(errors); i++ {
		host := []string{"alpha.example.test", "beta.example.test"}[i%2]
		go func() {
			req, _ := http.NewRequest(http.MethodGet, "http://"+address+"/", nil)
			req.Host = host
			req.Header.Set("X-Fugue-Edge-Route-Host", "spoofed.example.test")
			resp, err := client.Do(req)
			if err != nil {
				errors <- err
				return
			}
			defer resp.Body.Close()
			var got observation
			if err = json.NewDecoder(resp.Body).Decode(&got); err == nil && (got.RouteHost != host || got.Host != host) {
				err = fmt.Errorf("concurrent hostname crossed request boundary: want=%s got=%+v", host, got)
			}
			errors <- err
		}()
	}
	for i := 0; i < cap(errors); i++ {
		testkit.CheckNoErr(t, <-errors)
	}
}
