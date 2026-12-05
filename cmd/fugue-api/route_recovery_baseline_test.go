package main

import (
	"bytes"
	"strings"
	"testing"

	"fugue/internal/config"
)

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
