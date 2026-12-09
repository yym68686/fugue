package artifacttrust

import (
	"errors"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/store/contract"
	"fugue/internal/testkit"
)

func TestPreparationSigningPreservesExistingSignatures(t *testing.T) {
	var state State
	state.Configure(bundleauth.NewKeyring("fixture-primary", "Fixture", "", "", nil))
	for _, fixture := range []struct {
		purpose   preparationPurpose
		key       string
		signature string
	}{
		{TaskPreparation, "zvBgsLxC7vM5eymejm+vpuAWZ4s5z3CnguiutcxhoRw=", "ZbnkFGt1yyY3Tsng3jJ+e1y/dAALo+e74Wu0fFDlq9AO1N4O+zn783AvNcHDjog7hY0Tei48oh9rWSFmx5RECA=="},
		{ConsumerPreparation, "TrPfD9HR3gGdvPVrtgbkjfNWGUrWdwDADXZ7rkl6qfc=", "wqn0sv42OAAaO4dvjMYEdHaBb8SRKDcRxnLQ+txghRwwp4hxUrDJ/7twB2spsALLRWC/WrM91VjONqr9gK4MCw=="},
		{PublicationPreparation, "hlfEEZ132eCjV9bNgAc2QJgMe0sgq/i8Cw85vXs0msk=", "OVGYLVEqxPqbSK4bbkS9sCBrOLT0BshF1ZZ4VTHw6Ze/sGyRGjTtsGXZeNUDxOteym+7tnwP1XqeDT/WlPjIBg=="},
	} {
		t.Run(string(fixture.purpose), func(t *testing.T) {
			signing := state.Snapshot()
			key, signature, err := signing.SignPreparation(fixture.purpose, []byte("fixture payload"))
			testkit.Requiref(t, !(key != fixture.key || signature != fixture.signature || err != nil), "signature or public verification key changed: %v", err)
			verifiedKey, err := signing.PreparationVerificationKey(fixture.purpose)
			testkit.Requiref(t, !(verifiedKey != fixture.key || err != nil), "public verification key changed: %v", err)
		})
	}
}

func TestRotationOwnsKeyringAndRejectsStaleOrExpiredProofs(t *testing.T) {
	var state State
	keys := bundleauth.NewKeyring("fixture-primary", "Fixture", "", "", []string{"fixture"})
	state.Configure(keys)
	delete(keys.RevokedKeyIDs, "fixture")
	snapshot := state.Snapshot()
	delete(snapshot.Keyring().RevokedKeyIDs, "fixture")
	if _, _, err := state.Snapshot().SignPreparation(TaskPreparation, nil); !errors.Is(err, contract.ErrConflict) {
		t.Fatal("revoked primary could sign preparation after modifying copied keyrings")
	}
	state.Configure(keys)
	current := state.Snapshot()
	now := time.Now()
	unexpected := func(Snapshot) error {
		t.Fatal("invalid proof reached its guarded operation")
		return nil
	}
	if err := state.WithCurrent(snapshot.Revision, now.Add(time.Hour), unexpected); !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("stale proof returned %v", err)
	}
	if err := state.WithCurrent(current.Revision, now, unexpected); !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("expired proof returned %v", err)
	}
	if err := state.WithCurrent(current.Revision, now.Add(time.Hour), func(signing Snapshot) error {
		_, _, err := signing.SignPreparation(TaskPreparation, nil)
		return err
	}); err != nil {
		t.Fatalf("current proof could not sign: %v", err)
	}
}
