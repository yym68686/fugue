package nodefile

import (
	"crypto/sha256"
	"errors"
	"regexp"
	"testing"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
)

func TestPostgresMutationClaimRejectsUncertainAndRepeatedClaims(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a, _, _ := dispatchFixture(Write)
	b := a.binding
	b.Request.Options.Write, err = DescribeWrite([]byte("fixture writes"), 0600, false)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte(b.GrantID))
	store := PostgresMutationClaims{DB: db}
	query := regexp.QuoteMeta(reserveMutationClaim)
	disconnected := errors.New("database reply lost")
	args := mock.ExpectQuery(query).WithArgs(hash[:], b.ExpiresAt.UTC())
	args.WillReturnError(disconnected)
	mock.ExpectQuery(query).WithArgs(hash[:], b.ExpiresAt.UTC()).WillReturnRows(sqlmock.NewRows([]string{"reserved"}))
	mock.ExpectQuery(query).WithArgs(hash[:], b.ExpiresAt.UTC()).WillReturnRows(sqlmock.NewRows([]string{"reserved"}).AddRow(true))
	if first, err := store.ClaimMutation(t.Context(), b); first || !errors.Is(err, disconnected) {
		t.Fatalf("lost response accepted: %v, %v", first, err)
	}
	if first, err := store.ClaimMutation(t.Context(), b); first || err != nil {
		t.Fatalf("duplicate claim accepted: %v, %v", first, err)
	}
	if first, err := store.ClaimMutation(t.Context(), b); !first || err != nil {
		t.Fatalf("first claim not recorded: %v, %v", first, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
