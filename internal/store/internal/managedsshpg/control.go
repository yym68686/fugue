package managedsshpg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"time"

	"fugue/internal/managedssh"
	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
)

// ControlRepository owns the durable control state and immutable artifacts.
// PublishRoute joins the same transaction when the active route changes.
type ControlRepository struct {
	Database     *sql.DB
	Identity     func(tenantID, appID string) (model.AppSSHIdentity, error)
	LockApp      func(ctx context.Context, tx *sql.Tx, tenantID, appID string) (model.App, error)
	PublishRoute func(context.Context, *sql.Tx, model.App, managedssh.ControlState) error
	MapError     func(error) error
}

// Read loads control state after the caller has checked the app and intent.
func (repository ControlRepository) Read(tenantID, appID string) (managedssh.ControlState, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var raw []byte
	if err := repository.Database.QueryRowContext(ctx, `SELECT body FROM fugue_managed_ssh_control WHERE tenant_id=$1 AND app_id=$2`, tenantID, appID).Scan(&raw); err != nil {
		return managedssh.ControlState{}, repository.MapError(err)
	}
	return decodeManagedSSHControl(raw, tenantID, appID)
}

func (repository ControlRepository) Save(expected uint64, state managedssh.ControlState) error {
	if expected >= math.MaxInt64 || state.Revision != expected+1 || state.Generation > math.MaxInt64 || state.Validate() != nil {
		return storecontract.ErrInvalidInput
	}
	identity, err := repository.Identity(state.TenantID, state.AppID)
	if err != nil {
		return err
	}
	if identity.ID != state.IdentityID {
		return storecontract.ErrConflict
	}
	for _, slot := range state.Slots() {
		if !reflect.DeepEqual(slot.Artifact.Configuration.Identity, identity) {
			return storecontract.ErrConflict
		}
	}
	return repository.save(expected, state)
}

func (repository ControlRepository) save(expected uint64, state managedssh.ControlState) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	transaction, err := repository.Database.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer transaction.Rollback()
	app, err := repository.LockApp(ctx, transaction, state.TenantID, state.AppID)
	if err != nil {
		return err
	}
	var intentGeneration uint64
	if err := transaction.QueryRowContext(ctx, `SELECT generation FROM fugue_managed_ssh_intents WHERE app_id=$1 AND tenant_id=$2 FOR SHARE`, state.AppID, state.TenantID).Scan(&intentGeneration); err != nil {
		return repository.MapError(err)
	}
	if intentGeneration != state.IntentGeneration {
		return storecontract.ErrConflict
	}
	if _, err := transaction.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "fugue.ssh-control/"+state.AppID); err != nil {
		return err
	}
	var previousRaw []byte
	err = transaction.QueryRowContext(ctx, `SELECT body FROM fugue_managed_ssh_control WHERE app_id=$1 FOR UPDATE`, state.AppID).Scan(&previousRaw)
	exists := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var previous managedssh.ControlState
	if exists {
		previous, err = decodeManagedSSHControl(previousRaw, state.TenantID, state.AppID)
		if err != nil {
			return err
		}
	}
	if !managedssh.AllowsControlTransition(expected, previous, exists, state, time.Now().UTC()) {
		return storecontract.ErrConflict
	}
	for _, slot := range state.Slots() {
		raw, err := json.Marshal(slot.Artifact)
		if err != nil {
			return err
		}
		generation := slot.Artifact.Configuration.Generation
		result, err := transaction.ExecContext(ctx, `INSERT INTO fugue_managed_ssh_artifacts(app_id,generation,body) VALUES($1,$2,$3::jsonb) ON CONFLICT DO NOTHING`, state.AppID, generation, string(raw))
		if err != nil {
			return err
		}
		inserted, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if inserted == 0 {
			var equal bool
			if err := transaction.QueryRowContext(ctx, `SELECT body=$3::jsonb FROM fugue_managed_ssh_artifacts WHERE app_id=$1 AND generation=$2`, state.AppID, generation, string(raw)).Scan(&equal); err != nil {
				return err
			}
			if !equal {
				return storecontract.ErrConflict
			}
		}
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	_, err = transaction.ExecContext(ctx, `INSERT INTO fugue_managed_ssh_control(app_id,tenant_id,revision,body) VALUES($1,$2,$3,$4::jsonb) ON CONFLICT(app_id) DO UPDATE SET revision=EXCLUDED.revision,body=EXCLUDED.body`, state.AppID, state.TenantID, state.Revision, string(raw))
	if err != nil {
		return err
	}
	if state.Active != nil && state.RouteGeneration != previous.RouteGeneration {
		if err := repository.PublishRoute(ctx, transaction, app, state); err != nil {
			return err
		}
	}
	return transaction.Commit()
}

func decodeManagedSSHControl(raw []byte, tenantID, appID string) (managedssh.ControlState, error) {
	var state managedssh.ControlState
	if err := json.Unmarshal(raw, &state); err != nil {
		return state, err
	}
	if state.TenantID != tenantID || state.AppID != appID || state.Validate() != nil {
		return managedssh.ControlState{}, storecontract.ErrConflict
	}
	return state, nil
}
