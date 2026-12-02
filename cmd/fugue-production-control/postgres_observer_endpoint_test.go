package main

import "testing"

func TestBackupObserverLoopbackRequiresPinnedTLSName(t *testing.T) {
	const local = "postgres://observer@db.fixture.invalid:15432/fixture?sslmode=verify-full"
	for _, tc := range []struct {
		url, loopback string
		wantError     bool
	}{
		{local, "127.0.0.1", false},
		{local, "::1", false},
		{local, "192.0.2.1", true},
		{local, "localhost", true},
		{local, "127.0.0.1:5432", true},
		{"postgres://observer@127.0.0.1:15432/fixture?sslmode=verify-full", "127.0.0.1", true},
		{"postgres://observer@db.fixture.invalid:15432/fixture?sslmode=require", "127.0.0.1", true},
	} {
		db, err := openReadOnlyPostgresObserverAt(tc.url, "fixture", "observer", tc.loopback)
		if db != nil {
			_ = db.Close()
		}
		if (err != nil) != tc.wantError {
			t.Errorf("loopback %q, endpoint %q: got %v", tc.loopback, tc.url, err)
		}
	}
}
