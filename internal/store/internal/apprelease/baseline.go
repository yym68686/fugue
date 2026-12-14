package apprelease

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"fugue/internal/model"
	releasevalues "fugue/internal/releaseflow/contract"
	storecontract "fugue/internal/store/contract"
)

// EstablishStableBaseline commits the selected release, rollback targets and
// route together under the caller's attempt and recovery locks.
func (s Repository) EstablishStableBaseline(ctx context.Context, tx *sql.Tx, actor model.Principal, desired model.AppRelease) (model.AppRelease, error) {
	if desired.RevisionWorkload != nil || desired.Role != model.AppReleaseRoleStable {
		return model.AppRelease{}, s.invalidInput
	}
	releases, err := s.list(ctx, tx, model.AppReleaseFilter{TenantID: desired.TenantID, AppID: desired.AppID, ActiveOnly: true}, FullSpec, nil)
	if err != nil {
		return model.AppRelease{}, err
	}
	policy, err := s.trafficForApp(ctx, tx, desired.AppID, desired.TenantID)
	if errors.Is(err, storecontract.ErrNotFound) {
		policy = model.AppTrafficPolicy{TenantID: desired.TenantID, AppID: desired.AppID}
	} else if err != nil {
		return model.AppRelease{}, err
	}
	stable, err := s.ensureBaselineRelease(ctx, tx, releases, policy, desired)
	if err != nil {
		return model.AppRelease{}, err
	}
	for _, release := range releases {
		if release.ID == stable.ID || release.Role != model.AppReleaseRoleStable {
			continue
		}
		release.Role = model.AppReleaseRolePrevious
		release.Status = model.AppReleaseStatusDraining
		release.StatusReason = "superseded by canonical safe rollout stable baseline " + stable.ID
		release.ReleaseMessage = "previous stable kept draining as rollback target"
		if err := s.updateReleaseTransition(ctx, tx, release); err != nil {
			return model.AppRelease{}, err
		}
	}
	policy.Mode = model.AppTrafficModeSingle
	policy.StableReleaseID = stable.ID
	policy.CandidateReleaseID = ""
	policy.StableWeight, policy.CandidateWeight = 100, 0
	policy.UpdatedByType, policy.UpdatedByID = actor.ActorType, actor.ActorID
	if strings.TrimSpace(policy.StickyCookie) == "" {
		policy.StickyCookie = "Fugue-Release-Stickiness"
	}
	if _, err := s.CommitTrafficChange(ctx, tx, policy); err != nil {
		return model.AppRelease{}, err
	}
	return stable, nil
}

func selectBaseline(releases []model.AppRelease, policy model.AppTrafficPolicy) (model.AppRelease, bool) {
	if strings.TrimSpace(policy.StableReleaseID) != "" {
		for _, release := range releases {
			if release.ID == strings.TrimSpace(policy.StableReleaseID) && release.AppID == policy.AppID {
				return release, true
			}
		}
	}
	for _, release := range releases {
		if release.Role == model.AppReleaseRoleStable {
			return release, true
		}
	}
	for _, release := range releases {
		if release.Role == model.AppReleaseRolePrevious {
			return release, true
		}
	}
	return model.AppRelease{}, false
}

func (s Repository) ensureBaselineRelease(ctx context.Context, tx *sql.Tx, releases []model.AppRelease, policy model.AppTrafficPolicy, desired model.AppRelease) (model.AppRelease, error) {
	stable, found := selectBaseline(releases, policy)
	if !found {
		normalized, err := s.NormalizeRelease(desired)
		if err != nil {
			return model.AppRelease{}, err
		}
		return s.CreateTx(ctx, tx, normalized)
	}
	if stable.RetiredAt != nil {
		return model.AppRelease{}, storecontract.ErrConflict
	}
	if stable.RevisionWorkload != nil {
		if stable.Role != model.AppReleaseRoleStable || (stable.Status != model.AppReleaseStatusReady && stable.Status != model.AppReleaseStatusServing) {
			return model.AppRelease{}, storecontract.ErrConflict
		}
		return stable, nil
	}
	aligned, err := s.NormalizeRelease(releasevalues.AlignCanonicalStable(stable, desired))
	if err != nil {
		return model.AppRelease{}, err
	}
	return s.UpdateTx(ctx, tx, aligned)
}
