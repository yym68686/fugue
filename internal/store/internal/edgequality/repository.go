package edgequality

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

var errInvalidPerformanceSample = errors.New("invalid performance sample")

type sqlScanner interface{ Scan(...any) error }

type Repository struct {
	db            *sql.DB
	requestPrune  func(context.Context, *sql.Tx, time.Time) (bool, error)
	invalidInput  error
	checkpointKey string
}

func NewRepository(db *sql.DB, requestPrune func(context.Context, *sql.Tx, time.Time) (bool, error), invalidInput error, checkpointKey string) Repository {
	return Repository{db: db, requestPrune: requestPrune, invalidInput: invalidInput, checkpointKey: checkpointKey}
}
