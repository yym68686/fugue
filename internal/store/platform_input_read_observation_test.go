package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fugue/internal/testkit"
	"reflect"
	"strings"
	"testing"
)

func TestPlatformInputReadObservationPreservesValidationError(t *testing.T) {
	var s *Store
	detail, err := s.CheckPlatformInputReadObserved(t.Context(), nil)
	testkit.Require(t, !(err != ErrInvalidInput || detail.Phase != "selection_validation" || detail.ErrorClass != "invalid_input"), "observation changed validation error", detail, err)
}

func TestPlatformInputReadObservationPostgresOriginalWitnessFailure(t *testing.T) {
	for _, mode := range []string{"success", "changed", "locked"} {
		t.Run(mode, func(t *testing.T) {
			s, roots, _ := inputActivationFixture(t, 0)
			detail := PlatformInputReadFailure{}
			ctx := context.WithValue(t.Context(), platformInputReadObservationKey{}, &detail)
			proof, err := s.prepareCompilerInputActivation(ctx, roots)
			mustNoErr(t, err)
			if mode == "changed" {
				if _, err := s.db.ExecContext(ctx, `UPDATE fugue_platform_artifacts SET updated_at=updated_at WHERE id='activation-root'`); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "locked" {
				tx, err := s.db.BeginTx(ctx, nil)
				mustNoErr(t, err)
				defer tx.Rollback()
				if _, err := tx.ExecContext(ctx, `SELECT id FROM fugue_platform_artifacts WHERE id='activation-root' FOR UPDATE`); err != nil {
					t.Fatal(err)
				}
			}
			applied := false
			err = s.withPreparedCompilerInputActivation(ctx, proof, nil, func(context.Context, *sql.Tx) error { applied = true; return nil })
			if mode == "success" {
				testkit.Require(t, !(err != nil || !applied || detail.Phase != ""), "observation changed successful admission", err, detail)
				return
			}
			testkit.Require(t, !(!errors.Is(err, ErrConflict) || applied || detail.Phase != "admission" || detail.Relation != "fugue_platform_artifacts"), "original rejection changed or was not observed", err, detail)
			sum := sha256.Sum256([]byte("activation-root"))
			testkit.Require(t, detail.KeyHash == "sha256:"+hex.EncodeToString(sum[:]), "witness identity not independently correlatable", detail)
			testkit.Require(t, !(mode == "changed" && (detail.Check != "dependency_changed" || !reflect.DeepEqual(detail.ChangedFields, []string{"xmin", "ctid"}))), "physical witness change not retained", detail)
			testkit.Require(t, !(mode == "locked" && (detail.Check != "dependency_read" || detail.ErrorClass != "database" || detail.SQLState != "55P03")), "original typed SQL cause lost behind existing conflict response", detail)
			original := detail
			observePlatformInputReadFailure(ctx, "prepare", "outer", nil, nil, ErrConflict)
			testkit.Require(t, reflect.DeepEqual(original, detail), "outer error replaced original failure")
			raw, _ := json.Marshal(detail)
			testkit.Require(t, !(strings.Contains(string(raw), "activation-root") || strings.Contains(string(raw), "SELECT")), "raw identity or SQL retained")
		})
	}
}
