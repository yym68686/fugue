package main

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"strings"
	"testing"

	"fugue/internal/config"
)

func TestRouteRecoverySignerReadsOnlyCanonicalPrivateSeed(t *testing.T) {
	seed := bytes.Repeat([]byte{0x7a}, ed25519.SeedSize)
	encoded := base64.RawURLEncoding.EncodeToString(seed)
	for _, raw := range []string{encoded, encoded + "\n"} {
		got, err := readRouteRecoverySigningKey(strings.NewReader(raw))
		if err != nil || !bytes.Equal(got, ed25519.NewKeyFromSeed(seed)) {
			t.Fatalf("valid seed did not load: %v", err)
		}
	}
	for _, raw := range []string{"", encoded + "=", encoded + "\n\n", " " + encoded,
		encoded[:len(encoded)-1] + "p", strings.Repeat("a", 1024)} {
		got, err := readRouteRecoverySigningKey(strings.NewReader(raw))
		if err == nil || got != nil || strings.Contains(err.Error(), encoded) {
			t.Fatal("invalid seed was accepted or leaked")
		}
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
