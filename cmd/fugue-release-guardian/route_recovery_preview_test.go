package main

import (
	"bytes"
	"fugue/internal/testkit"
	"strings"
	"testing"
	"time"
)

func TestRouteRecoveryEvaluationTime(t *testing.T) {
	now := time.Date(2030, 1, 2, 3, 4, 5, 123, time.UTC)
	for _, tc := range []struct {
		name                  string
		issued, compare, want time.Time
	}{
		{"default", now, time.Time{}, now},
		{"same instant", now, now, now},
		{"bound inclusive", now.Add(-time.Minute), now.Add(-30 * time.Second), now.Add(-30 * time.Second)},
		{"stale reference", now.Add(-time.Minute), now.Add(-30*time.Second - 1), time.Time{}},
		{"before projection", now, now.Add(-1), time.Time{}},
		{"future reference", now, now.Add(1), time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := routeRecoveryEvaluationTime(now, tc.issued, tc.compare)
			testkit.Requiref(t, !(!got.Equal(tc.want) || (err != nil) != tc.want.IsZero()), "time=%v, err=%v; want %v", got, err, tc.want)
		})
	}
}

func TestRecoveryPreviewRequiresDedicatedInputs(t *testing.T) {
	for _, tc := range []struct {
		name string
		dsn  string
		key  string
		want string
	}{
		{"no dedicated DSN", "", "", "preview database is not configured"},
		{"malformed dedicated DSN", "not-a-dsn private-value", "", "preview database is not configured"},
		{"no verifier key", "postgres://preview@127.0.0.1:1/fixture?sslmode=disable", "", "projection public key is invalid"},
		{"noncanonical verifier", "postgres://preview@127.0.0.1:1/fixture?sslmode=disable",
			"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "projection public key is invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := map[string]string{
				"FUGUE_DATABASE_URL":                         "postgres://api@127.0.0.1:1/fixture?sslmode=disable",
				"FUGUE_ROUTE_RECOVERY_PREVIEW_DATABASE_URL":  tc.dsn,
				"FUGUE_ROUTE_RECOVERY_PROJECTION_PUBLIC_KEY": tc.key,
			}
			var output bytes.Buffer
			err := runRecoveryPreview(func(name string) string { return env[name] }, &output)
			if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "private-value") || output.Len() != 0 {
				t.Fatalf("failed preview must not emit evidence or expose credentials: error=%v bytes=%d", err, output.Len())
			}
		})
	}
}
