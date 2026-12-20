package edge

import (
	"bytes"
	"io"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
)

func TestHostPlatformCertificateScope(t *testing.T) {
	root := t.TempDir()
	store := func(file, name string) []byte {
		cert, key := testCaddyTLSKeyPair(t, name)
		data := []byte(cert + "\n" + key + "\n")
		mustNoErr(t, os.WriteFile(filepath.Join(root, file), data, 0600))
		return data
	}
	shared := store("platform.pem", "*.example.test")
	mustNoErr(t, os.Mkdir(filepath.Join(root, "certs"), 0700))
	separate := store("certs/other.external.test.pem", "other.external.test")
	custom := store("certs/custom.example.test.pem", "custom.example.test")
	now := time.Now()
	s := NewService(config.EdgeConfig{EdgeID: "node-a", EdgeGroupID: "group-a", CachePath: filepath.Join(root, "cache")}, log.New(io.Discard, "", 0))
	route := func(host, status string) model.EdgeRouteBinding {
		return model.EdgeRouteBinding{Hostname: host, PathPrefix: "/", Status: status, RouteKind: model.EdgeRouteKindPlatform,
			TLSPolicy: model.EdgeRouteTLSPolicyPlatform, RoutePolicy: model.EdgeRoutePolicyEnabled, EdgeGroupID: "group-a"}
	}
	stopped := route("stopped.example.test", model.EdgeRouteStatusDisabled)
	excluded := route("excluded.example.test", model.EdgeRouteStatusActive)
	excluded.ExcludedEdgeIDs = []string{"node-a"}
	own := route("custom.example.test", model.EdgeRouteStatusActive)
	own.RouteKind = model.EdgeRouteKindCustomDomain
	own.TLSPolicy = model.EdgeRouteTLSPolicyCustomDomain
	missing := own
	missing.Hostname = "unverified.example.test"
	missing.Status = model.EdgeRouteStatusDisabled
	bundle := model.EdgeRouteBundle{Version: "v1", ValidUntil: now.Add(time.Hour), EdgeGroupID: "group-a", Routes: []model.EdgeRouteBinding{
		route("app.example.test", model.EdgeRouteStatusActive), stopped, excluded, own, missing,
		route("other.external.test", model.EdgeRouteStatusActive), route("busy.example.test", model.EdgeRouteStatusUnavailable)}}
	s.recordSyncSuccess(bundle, "", now, false)
	got, err := s.hostCertificates(t.Context(), root, now)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]byte{"app.example.test": shared, "busy.example.test": shared, stopped.Hostname: shared, own.Hostname: custom, "other.external.test": separate}
	if len(got) != len(want) {
		t.Fatalf("selected %d identities, want %d", len(got), len(want))
	}
	for name, value := range want {
		if !bytes.Equal(got[name], value) {
			t.Errorf("different identity for %s", name)
		}
	}
	if got[excluded.Hostname] != nil || got[missing.Hostname] != nil {
		t.Fatal("unauthorized name inherited wildcard")
	}
	// Losing one custom certificate must not terminate another tenant's
	// running listener or grant a wildcard outside its platform policy.
	customPath := filepath.Join(root, "certs", own.Hostname+".pem")
	mustNoErr(t, os.WriteFile(customPath, []byte("invalid"), 0600))
	if _, err := s.hostCertificates(t.Context(), root, now); err == nil {
		t.Fatal("cold check ignored incomplete TLS coverage")
	}
	pending := make(map[string]time.Time)
	live, err := s.selectHostCertificates(t.Context(), root, now, pending)
	if err != nil || len(live) != len(want)-1 || live[own.Hostname] != nil || !bytes.Equal(live["busy.example.test"], shared) {
		t.Fatalf("failed certificate affected unrelated names: %d live, %v", len(live), err)
	}
	mustNoErr(t, os.WriteFile(customPath, custom, 0600))
	live, err = s.selectHostCertificates(t.Context(), root, now.Add(time.Second), pending)
	if err != nil || live[own.Hostname] != nil {
		t.Fatal("pending certificate bypassed retry interval")
	}
	live, err = s.selectHostCertificates(t.Context(), root, now.Add(time.Minute), pending)
	if err != nil || len(live) != len(want) || !bytes.Equal(live[own.Hostname], custom) || len(pending) != 0 {
		t.Fatal("certificate coverage did not recover")
	}
	if _, err := s.hostCertificates(t.Context(), root, now.Add(2*time.Hour)); err == nil {
		t.Fatal("expired route was usable")
	}
	mustNoErr(t, os.Chmod(filepath.Join(root, "platform.pem"), 0644))
	if _, err := s.hostCertificates(t.Context(), root, now); err == nil {
		t.Fatal("publicly readable platform identity accepted")
	}
}
