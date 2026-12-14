package apprelease

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"fugue/internal/model"
	releasevalues "fugue/internal/releaseflow/contract"
	storecontract "fugue/internal/store/contract"
)

// InitializeTraffic never replaces a policy created while the initial stable
// release was being resolved. A read through the API may race a real writer.
func (s Repository) InitializeTraffic(ctx context.Context, initial model.AppTrafficPolicy) (model.AppTrafficPolicy, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := s.beginWrite(ctx, initial.AppID)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	defer tx.Rollback()
	current, err := s.trafficForApp(ctx, tx, initial.AppID, initial.TenantID)
	if !errors.Is(err, storecontract.ErrNotFound) {
		return current, err
	}
	if err := s.validateTrafficReferences(ctx, tx, initial); err != nil {
		return model.AppTrafficPolicy{}, err
	}
	return s.CommitTrafficChange(ctx, tx, initial)
}

// PatchTraffic shares the promotion lock. A header-only change cannot restore
// the release or weights from a stale read of the previous traffic policy.
func (s Repository) PatchTraffic(ctx context.Context, principal model.Principal, app model.App, patch releasevalues.TrafficPatch) (model.AppTrafficPolicy, error) {
	if !principal.IsPlatformAdmin() && (principal.TenantID != app.TenantID || !principal.AllowsProject(app.ProjectID)) {
		return model.AppTrafficPolicy{}, storecontract.ErrNotFound
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := s.beginWrite(ctx, app.ID)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	defer tx.Rollback()
	current, err := s.trafficForApp(ctx, tx, app.ID, app.TenantID)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	if patch.Mode != "" {
		current.Mode = patch.Mode
	}
	if patch.StableReleaseID != "" {
		current.StableReleaseID = strings.TrimSpace(patch.StableReleaseID)
	}
	if patch.CandidateReleaseID != "" {
		current.CandidateReleaseID = strings.TrimSpace(patch.CandidateReleaseID)
	}
	if patch.StableWeight != nil {
		current.StableWeight = *patch.StableWeight
	}
	if patch.CandidateWeight != nil {
		current.CandidateWeight = *patch.CandidateWeight
	}
	if patch.StickyHeader != "" {
		current.StickyHeader = strings.TrimSpace(patch.StickyHeader)
	}
	if patch.StickyCookie != "" {
		current.StickyCookie = strings.TrimSpace(patch.StickyCookie)
	}
	current.UpdatedByType = principal.ActorType
	current.UpdatedByID = principal.ActorID
	if err := s.validateTrafficReferences(ctx, tx, current); err != nil {
		return model.AppTrafficPolicy{}, err
	}
	return s.CommitTrafficChange(ctx, tx, current)
}

func (s Repository) validateTrafficReferences(ctx context.Context, tx *sql.Tx, policy model.AppTrafficPolicy) error {
	_, err := s.releaseForApp(ctx, tx, policy.AppID, policy.TenantID, policy.StableReleaseID)
	if errors.Is(err, storecontract.ErrNotFound) {
		return releasevalues.InvalidTrafficInput("stable_release_id is invalid")
	}
	if err != nil || policy.CandidateReleaseID == "" {
		return err
	}
	candidate, err := s.releaseForApp(ctx, tx, policy.AppID, policy.TenantID, policy.CandidateReleaseID)
	if errors.Is(err, storecontract.ErrNotFound) {
		return releasevalues.InvalidTrafficInput("candidate_release_id is invalid")
	}
	if err != nil {
		return err
	}
	if policy.CandidateWeight > 0 && strings.TrimSpace(candidate.UpstreamURL) == "" {
		return releasevalues.InvalidTrafficInput("candidate release has no upstream_url")
	}
	return nil
}

// Promote reads current evidence and updates the previous release, candidate,
// and routing weights under the same app lock used by other release writers.
func (s Repository) Promote(ctx context.Context, req releasevalues.Promotion) (model.AppTrafficPolicy, error) {
	if req.AppID == "" || req.TenantID == "" || req.ReleaseID == "" || req.At.IsZero() || req.Weight < 0 || req.Weight > 100 {
		return model.AppTrafficPolicy{}, s.invalidInput
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := s.beginWrite(ctx, req.AppID)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	defer tx.Rollback()
	release, err := s.releaseForApp(ctx, tx, req.AppID, req.TenantID, req.ReleaseID)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	if releasevalues.IsRetired(release) || release.RetiredAt != nil {
		return model.AppTrafficPolicy{}, storecontract.ErrConflict
	}
	policy, err := s.trafficForApp(ctx, tx, req.AppID, req.TenantID)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	// A stale Controller canary step must preserve the previously promoted
	// release and its original rollback ancestry.
	if (releasevalues.Promoted{Policy: policy, Release: release}).Serving() {
		return policy, nil
	}
	if req.Weight < 100 {
		policy.Mode = model.AppTrafficModeCanary
		policy.CandidateReleaseID = release.ID
		policy.StableWeight, policy.CandidateWeight = 100-req.Weight, req.Weight
	} else {
		if err := s.promoteStableTx(ctx, tx, req, policy.StableReleaseID, release); err != nil {
			return model.AppTrafficPolicy{}, err
		}
		policy.Mode = model.AppTrafficModeSingle
		policy.StableReleaseID = release.ID
		policy.CandidateReleaseID = ""
		policy.StableWeight, policy.CandidateWeight = 100, 0
	}
	policy.UpdatedByType, policy.UpdatedByID = req.ActorType, req.ActorID
	return s.CommitTrafficChange(ctx, tx, policy)
}

func (s Repository) promoteStableTx(ctx context.Context, tx *sql.Tx, req releasevalues.Promotion, previousID string, release model.AppRelease) error {
	release.Role = model.AppReleaseRoleStable
	release.Status = model.AppReleaseStatusServing
	release.StatusReason = ""
	release.RollbackTargetID = previousID
	// This lifecycle value is retained for Controller rollback compatibility;
	// selecting a stable target does not write a delivery observation.
	release.ReleaseMessage = "stable traffic target selected"
	release.PromotedAt = &req.At
	if release.ReadyAt == nil {
		release.ReadyAt = &req.At
	}
	if err := s.updateReleaseTransition(ctx, tx, release); err != nil {
		return err
	}
	if previousID == "" || previousID == release.ID {
		return nil
	}
	previous, err := s.releaseForApp(ctx, tx, req.AppID, req.TenantID, previousID)
	if errors.Is(err, storecontract.ErrNotFound) {
		// A disappeared historical target must not prevent a valid new stable.
		return nil
	}
	if err != nil {
		return err
	}
	if releasevalues.IsRetired(previous) || previous.RetiredAt != nil {
		return nil
	}
	previous.Role = model.AppReleaseRolePrevious
	previous.Status = model.AppReleaseStatusDraining
	previous.StatusReason = "superseded by release " + release.ID
	previous.ReleaseMessage = "previous stable kept draining as rollback target"
	previous.RetentionUntil = req.RetentionUntil
	return s.updateReleaseTransition(ctx, tx, previous)
}

func (s Repository) RestoreTraffic(ctx context.Context, req releasevalues.TrafficRestoration) (model.AppTrafficPolicy, error) {
	if req.AppID == "" || req.TenantID == "" || (req.MarkFailed && req.AbortedReleaseID == "") {
		return model.AppTrafficPolicy{}, s.invalidInput
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := s.beginWrite(ctx, req.AppID)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	defer tx.Rollback()
	policy, err := s.trafficForApp(ctx, tx, req.AppID, req.TenantID)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	if req.AbortedReleaseID != "" {
		if policy.CandidateReleaseID != "" && policy.CandidateReleaseID != req.AbortedReleaseID {
			return model.AppTrafficPolicy{}, storecontract.ErrConflict
		}
		release, err := s.releaseForApp(ctx, tx, req.AppID, req.TenantID, req.AbortedReleaseID)
		if err != nil {
			return model.AppTrafficPolicy{}, err
		}
		if req.MarkFailed {
			if release.ID == policy.StableReleaseID || releasevalues.IsRetired(release) || release.RetiredAt != nil {
				return model.AppTrafficPolicy{}, storecontract.ErrConflict
			}
			release.Status = model.AppReleaseStatusFailed
			release.StatusReason = strings.TrimSpace(req.Reason)
			release.ReleaseMessage = "aborted: " + release.StatusReason
			if err := s.updateReleaseTransition(ctx, tx, release); err != nil {
				return model.AppTrafficPolicy{}, err
			}
		}
	}
	policy.Mode = model.AppTrafficModeSingle
	policy.CandidateReleaseID = ""
	policy.StableWeight, policy.CandidateWeight = 100, 0
	policy.UpdatedByType, policy.UpdatedByID = req.ActorType, req.ActorID
	return s.CommitTrafficChange(ctx, tx, policy)
}

func (s Repository) releaseForApp(ctx context.Context, tx *sql.Tx, appID, tenantID, id string) (model.AppRelease, error) {
	release, err := scanAppRelease(tx.QueryRowContext(ctx, `SELECT `+appReleaseSelectColumns+`
FROM fugue_app_releases WHERE id=$1 AND tenant_id=$2 AND app_id=$3`, id, tenantID, appID))
	return release, s.mapDBErr(err)
}

func (s Repository) trafficForApp(ctx context.Context, tx *sql.Tx, appID, tenantID string) (model.AppTrafficPolicy, error) {
	policy, err := scanAppTrafficPolicy(tx.QueryRowContext(ctx, `SELECT `+appTrafficPolicySelectColumns+`
FROM fugue_app_traffic_policies WHERE app_id=$1 AND tenant_id=$2`, appID, tenantID))
	return policy, s.mapDBErr(err)
}

func (s Repository) updateReleaseTransition(ctx context.Context, tx *sql.Tx, release model.AppRelease) error {
	release, err := s.NormalizeRelease(release)
	if err != nil {
		return err
	}
	_, err = s.UpdateTx(ctx, tx, release)
	return err
}

func (s Repository) CommitTrafficChange(ctx context.Context, tx *sql.Tx, policy model.AppTrafficPolicy) (model.AppTrafficPolicy, error) {
	normalized, err := s.NormalizeTraffic(policy)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	updated, err := s.upsertTrafficPolicyTx(ctx, tx, normalized, true)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.AppTrafficPolicy{}, err
	}
	return updated, nil
}

// ReadPromoted cannot mix a policy from before a traffic change with release
// metadata from after it. No locks are held across external observations.
func (s Repository) ReadPromoted(ctx context.Context, tenantID, appID string) (releasevalues.Promoted, error) {
	var out releasevalues.Promoted
	if tenantID == "" || appID == "" {
		return out, s.invalidInput
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	out.Policy, err = s.trafficForApp(ctx, tx, appID, tenantID)
	if err != nil {
		return out, err
	}
	if out.Single() {
		out.Release, err = s.releaseForApp(ctx, tx, appID, tenantID, out.Policy.StableReleaseID)
		if err != nil {
			return out, err
		}
	}
	return out, tx.Commit()
}
