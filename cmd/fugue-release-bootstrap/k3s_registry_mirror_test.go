package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRenderK3sRegistryMirror(t *testing.T) {
	const host, ca = "registry.fixture.test:5443", "/etc/rancher/k3s/registry-ca.crt"
	dir := t.TempDir()
	path := filepath.Join(dir, "registries.yaml")
	if err := os.WriteFile(path, []byte("configs:\n  unrelated.registry.test:\n    tls:\n      ca_file: /other/ca.crt\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run(t.Context(), []string{"render-k3s-registry-mirror", host, ca, "registries", path}, &out); err != nil {
		t.Fatal(err)
	}
	want := out.String()
	for _, fragment := range []string{"https://" + host, "runtime-recovery/$1", "ghcr.io:", "ca_file: " + ca, "ca_file: /other/ca.crt"} {
		if !strings.Contains(want, fragment) {
			t.Errorf("generated registry config missing %q", fragment)
		}
	}
	if err := os.WriteFile(path, out.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := run(t.Context(), []string{"render-k3s-registry-mirror", host, ca, "registries", path}, &out); err != nil || out.String() != want {
		t.Fatalf("registry config is not idempotent: %v\n%s", err, &out)
	}
	out.Reset()
	if err := run(t.Context(), []string{"render-k3s-registry-mirror", host, ca, "config", path}, &out); err != nil ||
		out.String() != "disable-default-registry-endpoint: true\n" {
		t.Fatalf("fallback is not disabled: %v %s", err, &out)
	}
}

func TestRenderK3sRegistryMirrorPreservesReviewedMirrors(t *testing.T) {
	raw := []byte("mirrors:\n  other.fixture.test:\n    endpoint: [https://second.fixture.test]\n")
	path := filepath.Join(t.TempDir(), "registries.yaml")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	base := []string{"render-k3s-registry-mirror", "registry.fixture.test", "/ca.crt", "registries", path}
	var out bytes.Buffer
	if err := run(t.Context(), append(base, fmt.Sprintf("sha256:%x", sha256.Sum256(raw))), &out); err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{"other.fixture.test:", "https://second.fixture.test", "ghcr.io:"} {
		if !strings.Contains(out.String(), fragment) {
			t.Errorf("reviewed output missing %q", fragment)
		}
	}
	out.Reset()
	if err := run(t.Context(), append(base, "sha256:"+strings.Repeat("0", 64)), &out); err == nil || out.Len() != 0 {
		t.Fatalf("stale review pin produced output: %v %s", err, &out)
	}
	out.Reset()
	if err := run(t.Context(), []string{"render-k3s-registry-mirror", "registry.fixture.test", "/ca.crt", "trust", path}, &out); err != nil ||
		!strings.Contains(out.String(), "https://second.fixture.test") ||
		!strings.Contains(out.String(), "ca_file: /ca.crt") || strings.Contains(out.String(), "ghcr.io:") {
		t.Fatalf("trust-only render changed mirror policy: %v %s", err, &out)
	}
}

func TestRenderK3sRegistryMirrorRejectsMixedTrust(t *testing.T) {
	for _, test := range []struct {
		name, registry, ca, yaml string
	}{
		{"github origin", "ghcr.io", "/ca.crt", ""},
		{"registry URL", "https://registry.fixture.test", "/ca.crt", ""},
		{"relative CA path", "registry.fixture.test", "ca.crt", ""},
		{"existing mirror", "registry.fixture.test", "/ca.crt", "mirrors:\n  docker.io: {}\n"},
		{"wildcard mirror", "registry.fixture.test", "/ca.crt", "mirrors:\n  '*': {}\n"},
		{"existing production endpoint", "registry.fixture.test", "/ca.crt", "mirrors:\n  ghcr.io:\n    endpoint: [https://other.fixture.test]\n"},
		{"unsafe TLS", "registry.fixture.test", "/ca.crt", "configs:\n  registry.fixture.test:\n    tls:\n      ca_file: /ca.crt\n      insecure_skip_verify: true\n"},
		{"legacy auth", "registry.fixture.test", "/ca.crt", "configs:\n  ghcr.io:\n    auth: {}\n"},
		{"duplicate mirrors", "registry.fixture.test", "/ca.crt", "mirrors: {}\nmirrors: {}\n"},
		{"multiple YAML documents", "registry.fixture.test", "/ca.crt", "mirrors: {}\n---\nconfigs: {}\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			args := []string{"render-k3s-registry-mirror", test.registry, test.ca, "config"}
			if test.yaml != "" {
				path := filepath.Join(t.TempDir(), "registries.yaml")
				if err := os.WriteFile(path, []byte(test.yaml), 0600); err != nil {
					t.Fatal(err)
				}
				args = append(args, path)
			}
			var out bytes.Buffer
			if err := run(t.Context(), args, &out); err == nil || out.Len() != 0 {
				t.Fatalf("expected invalid config to be rejected before rendering: %v %s", err, &out)
			}
		})
	}
}
