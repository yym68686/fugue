package apikeypg

import (
	"database/sql"
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

func TestDisableEnableAndDeleteAPIKey(t *testing.T) {
	t.Parallel()

	db, err := sql.Open("pgx", testpostgres.Database(t, ""))
	testkit.NoErr(t, err)
	t.Cleanup(func() { _ = db.Close() })
	s := New(db, nil, func(err error) error {
		if errors.Is(err, sql.ErrNoRows) {
			return contract.ErrNotFound
		}
		return err
	})
	key, secret, err := s.CreateAPIKey("", "preview", []string{"app.write"})
	testkit.NoErrf(t, err, "create api key: %v", err)
	testkit.Requiref(t, key.Status == model.APIKeyStatusActive, "expected active status on create, got %q", key.Status)
	metadata, err := s.GetAPIKey(key.ID)
	testkit.Requiref(t, !(err != nil || metadata.ID != key.ID || metadata.Hash != ""), "key metadata leaked secret material or could not be read: %v", err)

	if _, err := s.AuthenticateAPIKey(secret); err != nil {
		t.Fatalf("authenticate api key before disable: %v", err)
	}

	disabled, err := s.DisableAPIKey(key.ID)
	testkit.NoErrf(t, err, "disable api key: %v", err)
	testkit.Requiref(t, disabled.Status == model.APIKeyStatusDisabled, "expected disabled status, got %q", disabled.Status)
	testkit.Require(t, disabled.DisabledAt != nil, "expected disabled_at to be set")
	if _, err := s.AuthenticateAPIKey(secret); !errors.Is(err, contract.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for disabled key auth, got %v", err)
	}

	enabled, err := s.EnableAPIKey(key.ID)
	testkit.NoErrf(t, err, "enable api key: %v", err)
	testkit.Requiref(t, enabled.Status == model.APIKeyStatusActive, "expected active status after enable, got %q", enabled.Status)
	if enabled.DisabledAt != nil {
		t.Fatalf("expected disabled_at to be cleared, got %v", enabled.DisabledAt)
	}
	if _, err := s.AuthenticateAPIKey(secret); err != nil {
		t.Fatalf("authenticate api key after enable: %v", err)
	}

	deleted, err := s.DeleteAPIKey(key.ID)
	testkit.NoErrf(t, err, "delete api key: %v", err)
	testkit.Requiref(t, deleted.ID == key.ID, "expected deleted key id %q, got %q", key.ID, deleted.ID)
	if _, err := s.AuthenticateAPIKey(secret); !errors.Is(err, contract.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for deleted key auth, got %v", err)
	}
	if _, err := s.GetAPIKey(key.ID); !errors.Is(err, contract.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for deleted key lookup, got %v", err)
	}
}
