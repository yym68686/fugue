package main

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCheckPackagesRejectsMismatches(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	out := filepath.Join(t.TempDir(), "trust")
	testkit.NoErr(t, createTrust(pilot(), out, now, 3*time.Hour))
	get := func(path ...string) string {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(append([]string{out}, path...)...))
		testkit.NoErr(t, err)
		return string(raw)
	}
	var receipt trustReceipt
	testkit.NoErr(t, json.Unmarshal([]byte(get("trust-receipt.json")), &receipt))
	in := checkInput{CA: get("issuer", "ca.pem"), Root: receipt.Root, PolicyVerify: receipt.PolicyVerify}
	for _, l := range receipt.Leaves {
		in.Packages = append(in.Packages, leafPackage{peerIdentity: l.peerIdentity, Leaf: l.Leaf,
			Cert: get(l.Directory, "leaf.pem"), Key: get(l.Directory, "key.pem")})
	}
	check := func(i checkInput, clock time.Time) error {
		t.Helper()
		raw, err := json.Marshal(i)
		testkit.NoErr(t, err)
		return checkPackages(bytes.NewReader(raw), clock)
	}
	testkit.NoErr(t, check(in, now))
	for name, mutate := range map[string]func(*checkInput){
		"another slot's private key": func(i *checkInput) { i.Packages[0].Key = i.Packages[1].Key },
		"another slot's SAN":         func(i *checkInput) { i.Packages[0].TLSName = "foreign.example.test" },
		"issuer key":                 func(i *checkInput) { i.Packages[0].Key = get("issuer", "ca-key.pem") },
		"extra issuer material":      func(i *checkInput) { i.Packages[0].Key += get("issuer", "policy-signer.pem") },
		"extra CA":                   func(i *checkInput) { i.CA += i.CA },
		"wrong fingerprint":          func(i *checkInput) { i.Packages[0].Leaf = i.Packages[1].Leaf },
	} {
		t.Run(name, func(t *testing.T) {
			x := in
			x.Packages = append([]leafPackage(nil), in.Packages...)
			mutate(&x)
			if err := check(x, now); err == nil {
				t.Fatal("foreign or ambiguous private material passed")
			}
		})
	}
	if err := check(in, now.Add(time.Hour)); err == nil {
		t.Fatal("allowed package without sufficient release validity")
	}
}
