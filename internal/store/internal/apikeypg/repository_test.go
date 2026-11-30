package apikeypg

import (
	"database/sql"
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/testpostgres"
)

func TestDisableEnableAndDeleteAPIKey(t *testing.T) {
	t.Parallel()

	db, err := sql.Open("pgx", testpostgres.Database(t, ""))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	s := New(db, nil, func(err error) error {
		if errors.Is(err, sql.ErrNoRows) {
			return contract.ErrNotFound
		}
		return err
	})
	key, secret, err := s.CreateAPIKey("", "preview", []string{"app.write"})
	if err != nil {
		t.Fatalf("create api key: %v", err)
	}
	if key.Status != model.APIKeyStatusActive {
		t.Fatalf("expected active status on create, got %q", key.Status)
	}
	metadata, err := s.GetAPIKey(key.ID)
	if err != nil || metadata.ID != key.ID || metadata.Hash != "" {
		t.Fatalf("key metadata leaked secret material or could not be read: %v", err)
	}

	if _, err := s.AuthenticateAPIKey(secret); err != nil {
		t.Fatalf("authenticate api key before disable: %v", err)
	}

	disabled, err := s.DisableAPIKey(key.ID)
	if err != nil {
		t.Fatalf("disable api key: %v", err)
	}
	if disabled.Status != model.APIKeyStatusDisabled {
		t.Fatalf("expected disabled status, got %q", disabled.Status)
	}
	if disabled.DisabledAt == nil {
		t.Fatal("expected disabled_at to be set")
	}
	if _, err := s.AuthenticateAPIKey(secret); !errors.Is(err, contract.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for disabled key auth, got %v", err)
	}

	enabled, err := s.EnableAPIKey(key.ID)
	if err != nil {
		t.Fatalf("enable api key: %v", err)
	}
	if enabled.Status != model.APIKeyStatusActive {
		t.Fatalf("expected active status after enable, got %q", enabled.Status)
	}
	if enabled.DisabledAt != nil {
		t.Fatalf("expected disabled_at to be cleared, got %v", enabled.DisabledAt)
	}
	if _, err := s.AuthenticateAPIKey(secret); err != nil {
		t.Fatalf("authenticate api key after enable: %v", err)
	}

	deleted, err := s.DeleteAPIKey(key.ID)
	if err != nil {
		t.Fatalf("delete api key: %v", err)
	}
	if deleted.ID != key.ID {
		t.Fatalf("expected deleted key id %q, got %q", key.ID, deleted.ID)
	}
	if _, err := s.AuthenticateAPIKey(secret); !errors.Is(err, contract.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for deleted key auth, got %v", err)
	}
	if _, err := s.GetAPIKey(key.ID); !errors.Is(err, contract.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for deleted key lookup, got %v", err)
	}
}
