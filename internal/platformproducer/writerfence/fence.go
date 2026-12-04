// Package writerfence admits one producer owner for a PostgreSQL transaction.
package writerfence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

type Lane string

const (
	Publication     Lane = "publication"
	OfflineRecovery Lane = "offline-recovery"
)

var ErrNotAdmitted = errors.New("platform producer writer is not admitted")

// Admit obtains a shared database transaction barrier. Pass zero only when
// opening a new elected runtime session; every write from that session must
// carry the initially observed epoch. A formerly admitted context cannot
// become valid again after a transfer and its reversal.
func Admit(ctx context.Context, tx *sql.Tx, lane Lane, expectedEpoch int64) (int64, error) {
	if tx == nil || (lane != Publication && lane != OfflineRecovery) || expectedEpoch < 0 {
		return 0, ErrNotAdmitted
	}
	var expected any
	if expectedEpoch > 0 {
		expected = expectedEpoch
	}
	var epoch sql.NullInt64
	if err := tx.QueryRowContext(ctx, `SELECT fugue_platform_ownership.admit_v1($1, $2)`, lane, expected).Scan(&epoch); err != nil {
		return 0, fmt.Errorf("platform writer admission %s: %w", lane, err)
	}
	if !epoch.Valid || epoch.Int64 <= 0 || (expectedEpoch > 0 && epoch.Int64 != expectedEpoch) {
		return 0, ErrNotAdmitted
	}
	return epoch.Int64, nil
}
