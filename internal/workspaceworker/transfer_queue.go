// Package workspaceworker holds the independent workspace maintenance runtime.
package workspaceworker

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"regexp"
	"time"

	"fugue/internal/model"
)

const (
	maintenanceLock = "fugue-storage-maintenance-v1"
	operationBudget = 4 * time.Minute
	queryTimeout    = 5 * time.Second
	ownerQuery      = "SELECT fugue_workspace_maintenance.owner_v1()"
	lockQuery       = "SELECT pg_try_advisory_lock(hashtextextended($1,0))"
	unlockQuery     = "SELECT pg_advisory_unlock(hashtextextended($1,0))"
	claimQuery      = "SELECT fugue_workspace_maintenance.next_transfer_expiry_v1($1)"
	finishQuery     = "SELECT fugue_workspace_maintenance.finish_transfer_expiry_v1($1,$2,$3,$4,$5,$6::jsonb)"
)

var (
	ErrClaimLost  = errors.New("workspace transfer-expiry claim is no longer current")
	ErrIncomplete = errors.New("workspace transfer expiry is incomplete")
	transferID    = regexp.MustCompile(`^data_transfer_[0-9]{1,12}_[0-9a-f]{12}$`)
)

// TransferExpiryEvidence matches the status payload served by the legacy API.
// It deliberately cannot report storage credentials, URLs or provider errors.
type TransferExpiryEvidence struct {
	TransferIDs []string `json:"transfer_ids"`
	IdleDays    int      `json:"idle_days"`
	Preview     bool     `json:"preview"`
	Retired     int      `json:"retired"`
}

// TransferClaim is valid only inside the executor callback. Its private session
// is the only connection that may advance fenced worker state.
type TransferClaim struct {
	Job   model.StorageMaintenanceJob
	token string
	conn  *sql.Conn
}

type RunTransferExpiry func(context.Context, TransferClaim) (TransferExpiryEvidence, error)

// RunTransferExpiryPass runs at most one claimed transfer-expiry job. The
// caller supplies a restricted DB handle and no API client. It returns without
// taking the election while the API owns the job. None of this is wired into
// a production command or Deployment yet.
func RunTransferExpiryPass(parent context.Context, db *sql.DB, run RunTransferExpiry) (bool, error) {
	if db == nil || run == nil {
		return false, errors.New("workspace transfer executor is not configured")
	}
	ctx, cancel := context.WithTimeout(parent, operationBudget)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	var owner string
	if err := query(ctx, conn, ownerQuery).Scan(&owner); err != nil {
		return false, err
	}
	switch owner {
	case "api":
		return false, nil
	case "worker":
	default:
		return false, errors.New("invalid workspace maintenance owner")
	}
	var held bool
	if err := query(ctx, conn, lockQuery, maintenanceLock).Scan(&held); err != nil {
		discard(conn)
		return false, err
	}
	if !held {
		return false, nil
	}
	defer unlock(conn)
	var body []byte
	if err := query(ctx, conn, claimQuery, model.NewID("storage_job")).Scan(&body); err != nil || len(body) == 0 {
		return false, err
	}
	var envelope struct {
		Job   model.StorageMaintenanceJob `json:"job"`
		Token string                      `json:"claim_token"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil || envelope.Job.ID == "" ||
		envelope.Job.Kind != "transfer-expiry" || envelope.Job.ScopeID != "" || envelope.Job.Status != "running" ||
		envelope.Job.UpdatedAt.IsZero() || envelope.Job.RetryAt == nil || envelope.Token == "" {
		return false, errors.New("invalid workspace transfer-expiry claim")
	}
	execution, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	watch, stopWatch := context.WithCancel(execution)
	defer stopWatch()
	done := watchConnection(watch, stop, conn)
	ev, runErr := run(execution, TransferClaim{Job: envelope.Job, token: envelope.Token, conn: conn})
	stopWatch()
	<-done
	if cause := context.Cause(execution); cause != nil {
		return true, cause
	}
	status, message := "succeeded", ""
	if runErr != nil {
		status, message = "retrying", ErrIncomplete.Error()
	}
	if len(ev.TransferIDs) > 20 || ev.Retired < 0 || ev.Retired > len(ev.TransferIDs) ||
		(ev.Preview && ev.Retired != 0) || ev.Preview == envelope.Job.Execute || ev.IdleDays != 30 {
		return true, errors.New("invalid workspace transfer-expiry evidence")
	}
	for _, id := range ev.TransferIDs {
		if !transferID.MatchString(id) {
			return true, errors.New("invalid workspace transfer-expiry evidence")
		}
	}
	if ev.TransferIDs == nil {
		ev.TransferIDs = []string{}
	}
	evidence, err := json.Marshal(ev)
	if err != nil {
		return true, err
	}
	var accepted bool
	err = query(ctx, conn, finishQuery, envelope.Job.ID, envelope.Job.UpdatedAt, envelope.Token, status, message, string(evidence)).Scan(&accepted)
	if err != nil {
		return true, err
	}
	if !accepted {
		return true, ErrClaimLost
	}
	// Provider failures have been recorded through the status contract. The
	// caller gets a bounded, credential-free signal for metrics or logs.
	if runErr != nil {
		return true, ErrIncomplete
	}
	return true, nil
}

func query(ctx context.Context, conn *sql.Conn, statement string, args ...any) rowReader {
	return rowReader{ctx: ctx, conn: conn, statement: statement, args: args}
}

type rowReader struct {
	ctx       context.Context
	conn      *sql.Conn
	statement string
	args      []any
}

func (r rowReader) Scan(dest ...any) error {
	ctx, cancel := context.WithTimeout(r.ctx, queryTimeout)
	defer cancel()
	return r.conn.QueryRowContext(ctx, r.statement, r.args...).Scan(dest...)
}

func discard(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}

func unlock(conn *sql.Conn) {
	var released bool
	if err := query(context.Background(), conn, unlockQuery, maintenanceLock).Scan(&released); err != nil || !released {
		discard(conn)
	}
}

func watchConnection(ctx context.Context, stop context.CancelCauseFunc, conn *sql.Conn) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				probe, cancel := context.WithTimeout(ctx, time.Second)
				err := conn.PingContext(probe)
				cancel()
				if err != nil && ctx.Err() == nil {
					stop(ErrClaimLost)
					return
				}
			}
		}
	}()
	return done
}
