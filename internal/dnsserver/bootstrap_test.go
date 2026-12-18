package dnsserver

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"fugue/internal/config"
)

func TestStandaloneZonesDoNotDependOnLocalDNS(t *testing.T) {
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS.ServerName != "example.com" {
			t.Error("lost verified TLS authority")
		}
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "https://other.invalid", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	api := strings.Replace(upstream.URL, "127.0.0.1", "example.com", 1)
	ca := filepath.Join(t.TempDir(), "trust.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: upstream.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := config.DNSConfig{Zone: "first.test", ExtraZones: []string{"second.test"}, APIURL: api}
	s := NewService(cfg, nil)
	if err := s.ConfigureBootstrap("127.0.0.1", ""); err == nil {
		t.Fatal("partial bootstrap accepted")
	}
	if err := s.ConfigureBootstrap("127.0.0.1", ca); err != nil {
		t.Fatal(err)
	}
	zones := s.childZoneServices()
	if len(zones) != 1 {
		t.Fatal("missing initial zone")
	}
	for _, zone := range append(zones, s, s.newZoneService("third.test")) {
		resp, err := zone.HTTPClient.Get(api)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatal("wrong authority")
		}
	}
	if _, err := s.HTTPClient.Get(api + "/redirect"); err == nil {
		t.Fatal("control redirect accepted")
	}
	if _, err := s.HTTPClient.Get("https://other.invalid"); err == nil {
		t.Fatal("control identity reused")
	}
}
