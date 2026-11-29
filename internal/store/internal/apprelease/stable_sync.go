package apprelease

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"fugue/internal/model"
)

func (s Repository) SyncCompletedDeploy(ctx context.Context, tx *sql.Tx, app model.App, op model.Operation, now time.Time, cloneSpec func(*model.AppSpec) *model.AppSpec) error {
	if !shouldSyncStableReleaseForCompletedDeploy(app, op) {
		return nil
	}
	policy, err := TrafficPolicyForUpdate(ctx, tx, app.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return s.mapDBErr(err)
	}
	if !trafficPolicyAllowsStableReleaseAutoSync(app, policy) {
		return nil
	}

	desired, ok := StableReleaseForApp(app, now, cloneSpec)
	if !ok {
		return nil
	}
	reusable, found, err := s.findReusableStable(ctx, tx, desired)
	if err != nil {
		return err
	}
	if found {
		reusable.Role = model.AppReleaseRoleStable
		reusable.Status = model.AppReleaseStatusServing
		reusable.StatusReason = ""
		if reusable.ReadyAt == nil {
			reusable.ReadyAt = &now
		}
		reusable.PromotedAt = &now
		reusable.UpdatedAt = now
		if _, err := s.UpdateTx(ctx, tx, reusable); err != nil {
			return err
		}
		desired = reusable
	} else {
		desired, err = s.NormalizeRelease(desired)
		if err != nil {
			return err
		}
		if _, err := s.CreateTx(ctx, tx, desired); err != nil {
			return err
		}
	}

	if policy.StableReleaseID != "" && policy.StableReleaseID != desired.ID {
		if oldStable, err := ReleaseForUpdate(ctx, tx, policy.StableReleaseID); err == nil && oldStable.AppID == app.ID {
			oldStable.Role = model.AppReleaseRolePrevious
			oldStable.UpdatedAt = now
			if _, err := s.UpdateTx(ctx, tx, oldStable); err != nil {
				return err
			}
		} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}

	_, err = s.SyncTrafficPolicyTx(ctx, tx, StableTraffic(policy, desired.ID, now), now)
	return err
}
