package main

import (
	"crypto/x509"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStandbyTLSLeafCannotAuthorizeEnrollment(t *testing.T) {
	first, err := standbyTLSPair()
	if err != nil {
		t.Fatal(err)
	}
	second, err := standbyTLSPair()
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(first.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if leaf.IsCA || leaf.KeyUsage != x509.KeyUsageDigitalSignature ||
		len(leaf.ExtKeyUsage) != 1 || leaf.ExtKeyUsage[0] != x509.ExtKeyUsageServerAuth ||
		first.PrivateKey == second.PrivateKey || leaf.Equal(mustParseLeaf(t, second.Certificate[0])) {
		t.Fatal("standby must use an ephemeral server-only certificate")
	}
	err = run(t.Context(), []string{"issuer", "--listen=127.0.0.1:0", "--deny-all", "--signing-key=/signing.key"}, log.New(io.Discard, "", 0))
	if err == nil || !strings.Contains(err.Error(), "cannot load credentials or bindings") {
		t.Fatalf("standby accepted a signing-key path: %v", err)
	}
}

func mustParseLeaf(t *testing.T, der []byte) *x509.Certificate {
	t.Helper()
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return leaf
}

func TestBindingsRequireOneStrictDeclaration(t *testing.T) {
	const entry = `{"namespace":"system","serviceAccount":"observer","serviceAccountUID":"identity",
 "kind":"Deployment","name":"observer","uid":"workload","container":"observer",
 "image":"registry.example/observer@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","role":"worker"}`
	const prefix = `{"schema":"fugue.passive-asn-diagnostic-binding/v1","bindings":`
	valid := prefix + "[" + entry + "]}"
	got, err := parseBindings([]byte(valid))
	if err != nil || len(got) != 1 || got[0].ServiceAccountUID != "identity" || got[0].Role != "worker" {
		t.Fatal("strict declaration failed")
	}
	for _, invalid := range []string{
		prefix + "[]}", valid + "{}",
		strings.Replace(valid, `"bindings":`, `"bindings":[],"bindings":`, 1),
		strings.Replace(valid, `"namespace":`, `"unknown":`, 1),
	} {
		if _, err := parseBindings([]byte(invalid)); err == nil {
			t.Fatal("malformed declaration admitted")
		}
	}
}

func TestIdentityFilesAreLocalAndBounded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fixture")
	if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	if data, err := readFile(path, 7); err != nil || string(data) != "fixture" {
		t.Fatal("expected to read bounded fixture")
	}
	for _, bad := range []string{path, filepath.Dir(path), "fixture"} {
		if data, err := readFile(bad, 6); err == nil || len(data) != 0 {
			t.Fatal("invalid diagnostic file admitted")
		}
	}
}

func TestInvalidCommandsDoNotExposeArguments(t *testing.T) {
	const private = "must-not-appear"
	for _, args := range [][]string{{}, {private}, {"issuer", "--unexpected", private}, {"renew", private}} {
		if err := run(t.Context(), args, log.New(io.Discard, "", 0)); err == nil || strings.Contains(err.Error(), private) {
			t.Fatal("invalid arguments were accepted or reported verbatim")
		}
	}
}

func TestWorkerCannotPublishGroupReadableCredentials(t *testing.T) {
	err := run(t.Context(), []string{"renew", "--role=worker", "--share-server-bundle-with-pod-group"}, log.New(io.Discard, "", 0))
	if err == nil || !strings.Contains(err.Error(), "only a diagnostic server bundle") {
		t.Fatalf("worker group sharing must fail before reading any credential material: %v", err)
	}
}
