package store

import (
	"context"
	"database/sql"

	"fugue/internal/managedssh"
	"fugue/internal/model"
	"fugue/internal/store/internal/managedsshpg"
)

func (stateStore *Store) managedSSHControlRepository() managedsshpg.ControlRepository {
	return managedsshpg.ControlRepository{
		Database: stateStore.db,
		Identity: stateStore.GetAppSSHIdentity,
		LockApp: func(ctx context.Context, tx *sql.Tx, tenantID, appID string) (model.App, error) {
			app, err := stateStore.pgGetAppTx(ctx, tx, appID, true)
			if err != nil {
				return model.App{}, mapDBErr(err)
			}
			if app.TenantID != tenantID || isDeletedApp(app) {
				return model.App{}, ErrNotFound
			}
			return app, nil
		},
		PublishRoute: stateStore.pgPublishManagedSSHRoute,
		MapError:     mapDBErr,
	}
}

func (stateStore *Store) GetManagedSSHControl(tenantID, appID string) (managedssh.ControlState, error) {
	if _, err := stateStore.GetManagedSSHIntent(tenantID, appID); err != nil {
		return managedssh.ControlState{}, err
	}
	return stateStore.managedSSHControlRepository().Read(tenantID, appID)
}

func (stateStore *Store) SaveManagedSSHControl(expected uint64, state managedssh.ControlState) error {
	return stateStore.managedSSHControlRepository().Save(expected, state)
}
