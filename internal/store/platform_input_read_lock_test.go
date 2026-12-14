package store

import (
	"context"
	"database/sql"
	"errors"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestPlatformInputReadPostgresConcurrentLKGSelectors(t *testing.T) {
	for _, mode := range []string{"absent", "present", "mixed"} {
		t.Run(mode, func(t *testing.T) {
			s, _, _ := inputActivationFixture(t, 1)
			testkit.NoErr(t, testkit.Err(s.ValidatePlatformArtifact("activation-root", []model.PlatformArtifactValidationResult{{Name: "schema", Pass: true}})))
			reads := []PlatformInputReadSelection{{LKGKind: model.PlatformArtifactKindReleaseSet, LKGScope: "global"}}
			if mode != "absent" {
				insertTaskConfigurationLKG(t, s, "activation-root")
				var err error
				reads[0].LKG, err = s.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
				testkit.Require(t, !(err != nil || reads[0].LKG == nil), reads, err)
			}
			if mode == "mixed" {
				reads = append(reads, PlatformInputReadSelection{LKGKind: model.PlatformArtifactKindReleaseSet, LKGScope: "neutral-scope"})
			}
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			prepare := func() (*compilerInputActivationProof, []compilerInputPinBinding) {
				t.Helper()
				proof := testkit.Must(s.prepareOrdinaryCompilerInputProof(ctx, nil, nil, nil, nil, reads))(t)
				proof, pins := testkit.Must2(s.prepareCompilerInputActivationPins(ctx, proof))(t)
				return proof, pins
			}
			first, pins := prepare()
			second, otherPins := prepare()
			entered, release := make(chan struct{}), make(chan struct{})
			finished := make(chan error, 1)
			go func() {
				finished <- s.withPreparedCompilerInputActivation(ctx, first, pins, func(context.Context, *sql.Tx) error {
					close(entered)
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
			}()
			defer func() {
				close(release)
				if err := <-finished; err != nil {
					t.Error("first reader", err)
				}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("first reader did not enter apply", ctx.Err())
			}
			mustNoErr(t, s.withPreparedCompilerInputActivation(ctx, second, otherPins, func(context.Context, *sql.Tx) error { return nil }))
			// Both positive selection and absence still fence changes to this
			// witness, including SQL outside Fugue's advisory-lock protocol.
			blocked := []string{`UPDATE fugue_platform_lkg_snapshots SET updated_at=updated_at`, `DELETE FROM fugue_platform_lkg_snapshots`, `TRUNCATE fugue_platform_lkg_snapshots`, `DROP INDEX idx_fugue_platform_lkg_kind_scope`}
			unrelated := []string{
				`LOCK TABLE fugue_platform_lkg_snapshots IN SHARE ROW EXCLUSIVE MODE`,
				`INSERT INTO fugue_platform_lkg_snapshots(id,artifact_id,artifact_kind,scope_key,generation,content_hash,expires_at,created_at,updated_at)
 VALUES('neutral-phantom','activation-root','release_set','neutral-scope','neutral','neutral',NOW()+INTERVAL '1 hour',NOW(),NOW())`,
			}
			if mode != "present" {
				blocked = append(blocked, unrelated...)
				unrelated = nil
			}
			for _, query := range append(blocked, unrelated...) {
				tx, err := s.db.BeginTx(ctx, nil)
				mustNoErr(t, err)
				if _, err := tx.ExecContext(ctx, `SET LOCAL lock_timeout='50ms'`); err != nil {
					_ = tx.Rollback()
					t.Fatal(err)
				}
				_, err = tx.ExecContext(ctx, query)
				_ = tx.Rollback()
				mustBlock := false
				for _, q := range blocked {
					mustBlock = mustBlock || q == query
				}
				testkit.Requiref(t, !(mustBlock && stringSQLState(err) != "55P03"), "reader did not fence LKG write %q: %v", query, err)
				testkit.Requiref(t, !(!mustBlock && err != nil), "present selector blocked an unrelated scope %q: %v", query, err)
			}
		})
	}
}

func TestPlatformInputReadPostgresLKGRowContention(t *testing.T) {
	for _, outcome := range []string{"released", "changed", "still locked"} {
		t.Run(outcome, func(t *testing.T) {
			s, _, _ := inputActivationFixture(t, 1)
			_, err := s.ValidatePlatformArtifact("activation-root", []model.PlatformArtifactValidationResult{{Name: "schema", Pass: true}})
			mustNoErr(t, err)
			insertTaskConfigurationLKG(t, s, "activation-root")
			const kind = model.PlatformArtifactKindReleaseSet
			lkg, err := s.GetPlatformLKG(kind, "global")
			mustNoErr(t, err)
			reads := []PlatformInputReadSelection{{LKGKind: kind, LKGScope: "global", LKG: lkg}}
			ctx, observe := WithPlatformInputFailureObservation(t.Context())
			proof, err := s.prepareOrdinaryCompilerInputProof(ctx, nil, nil, nil, nil, reads)
			mustNoErr(t, err)
			proof, pins, err := s.prepareCompilerInputActivationPins(ctx, proof)
			mustNoErr(t, err)

			writer, err := s.db.BeginTx(ctx, nil)
			mustNoErr(t, err)
			defer writer.Rollback()
			var id string
			mustNoErr(t, writer.QueryRowContext(ctx, "SELECT id FROM fugue_platform_lkg_snapshots WHERE artifact_kind=$1 AND scope_key=$2 FOR UPDATE", kind, "global").Scan(&id))

			attempts, applied := 0, 0
			err = retryConsumerAdmissionLock(ctx, func(ctx context.Context) error {
				attempts++
				err := s.withPreparedCompilerInputActivation(ctx, proof, pins, func(context.Context, *sql.Tx) error {
					applied++
					return nil
				})
				if attempts == 1 {
					failure := observe()
					if failure.SQLState != "55P03" || failure.Relation != "fugue_platform_lkg_snapshots" || applied != 0 {
						t.Fatalf("first admission must stop at the locked LKG row before apply: %+v, applied=%d, err=%v", failure, applied, err)
					}
					switch outcome {
					case "released":
						mustNoErr(t, writer.Rollback())
					case "changed":
						_, updateErr := writer.ExecContext(ctx, "UPDATE fugue_platform_lkg_snapshots SET updated_at=updated_at WHERE id=$1", id)
						mustNoErr(t, updateErr)
						mustNoErr(t, writer.Commit())
					}
				}
				return err
			})
			if attempts != 2 {
				t.Fatalf("want one fresh transaction after the LKG read lock timeout, got %d attempts: %v", attempts, err)
			}
			failure := observe()
			switch outcome {
			case "released":
				if err != nil || applied != 1 || failure.Phase != "" {
					t.Fatalf("unchanged selector must be admitted exactly once: applied=%d, failure=%+v, err=%v", applied, failure, err)
				}
			case "changed":
				if !errors.Is(err, ErrConflict) || applied != 0 || failure.Check != "dependency_changed" {
					t.Fatalf("changed selector must invalidate the prepared proof: applied=%d, failure=%+v, err=%v", applied, failure, err)
				}
			case "still locked":
				if !errors.Is(err, ErrConflict) || applied != 0 || failure.SQLState != "55P03" {
					t.Fatalf("persistent contention must fail closed after one retry: applied=%d, failure=%+v, err=%v", applied, failure, err)
				}
			}
		})
	}
}
