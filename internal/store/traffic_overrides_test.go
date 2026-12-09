package store

import (
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
	"fugue/internal/trafficoverride"
)

func TestTrafficOverrideStoreCASAndSigningKeyRotation(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	var initialized bool
	mustNoErr(t, s.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM fugue_traffic_override_signing_keys)`).Scan(&initialized))
	testkit.Require(t, !initialized, "store init must not create override signing state before the independent management path is used")
	keyring, err := s.GetTrafficOverrideSigningKeyring()
	if err != nil || keyring.Generation != 1 || keyring.CurrentKeyID == "" || keyring.CurrentPrivateKey == "" || keyring.CurrentPublicKey == "" {
		t.Fatalf("unexpected initial keyring: %+v err=%v", keyring.Status(), err)
	}
	now := time.Now().UTC()
	candidate := model.TrafficOverride{
		Hostname:           "app.example.com",
		Generation:         1,
		State:              model.TrafficOverrideStateStaged,
		Answers:            []string{"192.0.2.10"},
		RequiredHostRoutes: []string{"app.example.com"},
		RouteGeneration:    "route-generation-1",
		RouteDigest:        "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		ActivateAt:         now.Add(time.Minute),
		ExpiresAt:          now.Add(time.Hour),
		Reason:             "emergency route test",
		Operator:           "api-key/admin",
		SignedAt:           now,
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	candidate, err = trafficoverride.Sign(candidate, keyring.CurrentPrivateKey, keyring.CurrentKeyID)
	mustNoErr(t, err)
	stored, err := s.PutTrafficOverrideCAS(candidate, 0)
	testkit.Requiref(t, !(err != nil || stored.Generation != 1), "put override: %+v err=%v", stored, err)
	if _, err := s.PutTrafficOverrideCAS(candidate, 0); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale create CAS must conflict: %v", err)
	}
	rotated, err := s.RotateTrafficOverrideSigningKeyring(keyring.Generation)
	if err != nil || rotated.Generation != 2 || rotated.PreviousKeyID != keyring.CurrentKeyID || rotated.CurrentKeyID == keyring.CurrentKeyID {
		t.Fatalf("rotate keyring: %+v err=%v", rotated.Status(), err)
	}
	mustNoErr(t, trafficoverride.VerifyWithKeyring(stored, rotated))
}
