package main

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"fugue/internal/config"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestRouteRecoveryInstallerRequiresSignaturesAndSeparateSettings(t *testing.T) {
	signed := store.SignedRouteRecoveryProjection{Body: []byte("fixture"), Signature: make([]byte, ed25519.SignatureSize)}
	envelope, err := json.Marshal(signed)
	testkit.NoErr(t, err)
	if got, err := readRouteRecoveryEnvelope(bytes.NewReader(envelope)); err != nil || !bytes.Equal(got.Body, signed.Body) {
		t.Fatalf("well-formed stdin was rejected: %v", err)
	}
	for _, raw := range []string{"{}", string(envelope) + "{}", strings.Repeat(" ", 353<<10) + string(envelope),
		`{"body":"Zml4dHVyZQ==","signature":"","extra":true}`} {
		if _, err := readRouteRecoveryEnvelope(strings.NewReader(raw)); err == nil {
			t.Fatal("invalid stdin was accepted")
		}
	}
	var output bytes.Buffer
	err = runAuthorizedRouteRecoveryProjectionInstaller("", nil, bytes.NewReader(envelope), &output)
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "installer database is not configured") || output.Len() != 0), "installer did not require an explicit database: %v", err)
}

func TestRouteRecoverySignerReadsOnlyCanonicalPrivateSeed(t *testing.T) {
	seed := bytes.Repeat([]byte{0x7a}, ed25519.SeedSize)
	encoded := base64.RawURLEncoding.EncodeToString(seed)
	for _, raw := range []string{encoded, encoded + "\n"} {
		got, err := readRouteRecoverySigningKey(strings.NewReader(raw))
		testkit.Requiref(t, !(err != nil || !bytes.Equal(got, ed25519.NewKeyFromSeed(seed))), "valid seed did not load: %v", err)
	}
	for _, raw := range []string{"", encoded + "=", encoded + "\n\n", " " + encoded,
		encoded[:len(encoded)-1] + "p", strings.Repeat("a", 1024)} {
		got, err := readRouteRecoverySigningKey(strings.NewReader(raw))
		testkit.Require(t, !(err == nil || got != nil || strings.Contains(err.Error(), encoded)), "invalid seed was accepted or leaked")
	}
}

func TestRouteRecoveryBaselineRequiresMatchingRuntimeSettings(t *testing.T) {
	for _, tc := range []struct {
		name, mode, checkpoint, dsn, want string
	}{
		{"shared capacity", "", "", "", "requires external capacity scheduling"},
		{"unknown checkpoint mode", "external", "typo", "", "known checkpoint mode"},
		{"malformed database settings", "external", "", "private database settings", "database is not configured"},
		{"no artifact verifier", "external", "", "postgres://api@127.0.0.1:1/fixture?sslmode=disable", "artifact verification is not configured"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			err := runRouteRecoveryBaseline(config.APIConfig{DatabaseURL: tc.dsn}, tc.mode, tc.checkpoint, &output)
			if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "private") || output.Len() != 0 {
				t.Fatalf("bad settings must not emit evidence or leak credentials: err=%v bytes=%d", err, output.Len())
			}
		})
	}
}
