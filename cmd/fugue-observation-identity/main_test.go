package main

import (
	"crypto/x509"
	"fugue/internal/testkit"
	"io"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestStandbyTLSLeafCannotAuthorizeEnrollment(t *testing.T) {
	first, err := standbyTLSPair()
	testkit.NoErr(t, err)
	second, err := standbyTLSPair()
	testkit.NoErr(t, err)
	leaf, err := x509.ParseCertificate(first.Certificate[0])
	testkit.NoErr(t, err)
	testkit.Require(t, !(leaf.IsCA || leaf.KeyUsage != x509.KeyUsageDigitalSignature || len(leaf.ExtKeyUsage) != 1 || leaf.ExtKeyUsage[0] != x509.ExtKeyUsageServerAuth || first.PrivateKey == second.PrivateKey || leaf.Equal(mustParseLeaf(t, second.Certificate[0]))), "standby must use an ephemeral server-only certificate")
	err = run(t.Context(), []string{"issuer", "--listen=127.0.0.1:0", "--deny-all", "--signing-key=/signing.key"}, log.New(io.Discard, "", 0))
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "cannot load credentials or bindings")), "standby accepted a signing-key path: %v", err)
}

func mustParseLeaf(t *testing.T, der []byte) *x509.Certificate {
	t.Helper()
	leaf := testkit.Must(x509.ParseCertificate(der))(t)
	return leaf
}

func TestBindingsRequireOneStrictDeclaration(t *testing.T) {
	const entry = `{"namespace":"system","serviceAccount":"observer","serviceAccountUID":"identity",
 "kind":"Deployment","name":"observer","uid":"workload","container":"observer",
 "image":"registry.example/observer@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","role":"worker"}`
	const prefix = `{"schema":"fugue.passive-asn-diagnostic-binding/v1","bindings":`
	valid := prefix + "[" + entry + "]}"
	path := filepath.Join(t.TempDir(), "bindings.json")
	testkit.NoErr(t, os.WriteFile(path, []byte(valid), 0600))
	file, err := loadBindings(path, "")
	testkit.NoErr(t, err)
	inline, err := loadBindings("", valid)
	testkit.NoErr(t, err)
	if !reflect.DeepEqual(file, inline) {
		t.Fatal("file and Pod bindings differ")
	}
	for _, pair := range [][2]string{{path, valid}, {"", ""}, {"", valid + strings.Repeat(" ", 65536)}, {"", valid + "{}"}} {
		if _, err := loadBindings(pair[0], pair[1]); err == nil {
			t.Fatal("issuer accepted an ambiguous, oversized or malformed binding source")
		}
	}
	got, err := parseBindings([]byte(valid))
	testkit.Require(t, !(err != nil || len(got) != 1 || got[0].ServiceAccountUID != "identity" || got[0].Role != "worker"), "strict declaration failed")
	for _, invalid := range []string{prefix + "[]}", valid + "{}", strings.Replace(valid, `"bindings":`, `"bindings":[],"bindings":`, 1), strings.Replace(valid, `"namespace":`, `"unknown":`, 1)} {
		testkit.WantErr(t, testkit.Err(parseBindings([]byte(invalid))), "malformed declaration admitted")
	}
}

func TestIdentityFilesAreLocalAndBounded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fixture")
	testkit.NoErr(t, os.WriteFile(path, []byte("fixture"), 0600))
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
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "only a diagnostic server bundle")), "worker group sharing must fail before reading any credential material: %v", err)
}
