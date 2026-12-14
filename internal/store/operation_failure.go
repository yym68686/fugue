package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"

	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"fugue/internal/pgimage"
	"github.com/jackc/pgx/v5/pgconn"
)

// IsTransientOperationError recognizes transport and database failures. It
// never authorizes replay of external work or overrides an ownership fence.
func IsTransientOperationError(err error) bool {
	if err == nil || errors.Is(err, ErrConflict) || errors.Is(err, ErrNotFound) || errors.Is(err, ErrInvalidInput) {
		return false
	}
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, context.DeadlineExceeded):
		return true
	case errors.Is(err, driver.ErrBadConn), errors.Is(err, sql.ErrConnDone):
		return true
	case errors.Is(err, syscall.ECONNREFUSED), errors.Is(err, syscall.ECONNRESET):
		return true
	}
	var network net.Error
	if errors.As(err, &network) {
		return true
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code {
		case "57P01", "57P02", "57P03", "40001", "40P01", "53300", "53200":
			return true
		default:
			return strings.HasPrefix(pg.Code, "08")
		}
	}
	return false
}

func operationFailureCode(err error) string {
	switch {
	case errors.Is(err, ErrBillingBalanceDepleted):
		return model.OperationFailureCodeBillingBalanceDepleted
	case IsTransientOperationError(err):
		return model.OperationFailureCodeTransient
	default:
		return ""
	}
}

// Managed workers own an attempt across progress updates. Administrative
// aborts and queue decisions own only the active snapshot they observed.
type failureWriter int

const (
	managedExecutor failureWriter = iota + 1
	snapshotWriter
)

func (s *Store) FailManagedOperationGuarded(expected model.Operation, cause error) (model.Operation, error) {
	if cause == nil {
		return model.Operation{}, ErrInvalidInput
	}
	return s.pgFailOperationGuarded(expected, cause, managedExecutor)
}

func (s *Store) FailActiveOperation(expected model.Operation, message string) (model.Operation, error) {
	return s.pgFailOperationGuarded(expected, errors.New(message), snapshotWriter)
}

func (writer failureWriter) allowed(expected, current model.Operation) bool {
	switch writer {
	case managedExecutor:
		return operationexecution.OwnsAttempt(expected, current)
	case snapshotWriter:
		if !operationexecution.SameActiveSnapshot(expected, current) {
			return false
		}
		if current.Status == model.OperationStatusRunning {
			switch current.Type {
			case model.OperationTypeDatabaseSourceRetire, model.OperationTypeDatabaseReplicaRetire, pgimage.OperationType:
				return false
			}
		}
		return true
	default:
		return false
	}
}
