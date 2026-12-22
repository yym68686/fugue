package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/store/internal/apprelease"
)

// The business projection binds Enabled to desired replicas *before* route
// policy and readiness checks. A disabled compiled route alone proves neither
// that the owner stopped the app nor that it is safe to restore a previous one.
type appReplicaIntent struct {
	App     string `json:"app"`
	Tenant  string `json:"tenant"`
	Enabled bool   `json:"enabled"`
}

// A signed route without a managed origin (for example, an imported
// declaration) cannot prove a business replica transition. Its withdrawal
// is still reviewed by the existing live readiness and deployment checks.
func hasReplicaIntent(r platformconfig.RouteIntent) bool {
	return r.AppID != "" && r.TenantID != "" && r.OriginRef != ""
}

func businessRouteProjection(policy platformproducer.Policy) bool {
	return policy.Mode == "serving" && policy.Serving != nil && !policy.Serving.SinglePublication &&
		policy.InputSource == "business-static-intent" && (policy.PublicationRole == "" || policy.PublicationRole == platformconfig.PublicationRoleCellRoutes)
}

func (s *Store) publicationReplicaIntent(ctx context.Context, db platformStateDB, parent model.PlatformArtifact) (map[string]appReplicaIntent, error) {
	if parent.ArtifactKind != model.PlatformArtifactKindReleaseSet || parent.Status != model.PlatformArtifactStatusValidated || s.VerifyPlatformArtifactIntegrity(parent) != nil {
		return nil, ErrConflict
	}
	lineage := platformconfig.LineageFromArtifact(parent)
	source, err := readCompilerSourceArtifact(ctx, db, "artifact_kind=$1 AND scope_key=$2 AND generation=$3", model.PlatformArtifactKindPlatformIntent, parent.ScopeKey, lineage.IntentGeneration)
	if err != nil {
		return nil, err
	}
	if source.Status != model.PlatformArtifactStatusValidated || s.VerifyPlatformArtifactIntegrity(source) != nil {
		return nil, ErrConflict
	}
	in, err := verifiedCompilerIntent(source, lineage.IntentDigest)
	if err != nil {
		return nil, err
	}
	apps := make(map[string]appReplicaIntent)
	for _, r := range in.Routes {
		if !hasReplicaIntent(r) {
			continue
		}
		ref, err := platformconfig.OriginObservationRef(r.Hostname, r.PathPrefix, r.AppID, r.RuntimeID)
		if err != nil || ref != r.OriginRef {
			return nil, ErrConflict
		}
		fact := appReplicaIntent{App: r.AppID, Tenant: r.TenantID, Enabled: r.Enabled}
		if prev, ok := apps[r.AppID]; ok && prev != fact {
			return nil, ErrConflict
		}
		apps[r.AppID] = fact
	}
	return apps, nil
}

// Only a typed unavailable decision on an enabled route can make an unchanged
// replica count relevant to this review. A replacement also has to prove the
// selection for every such app carried forward from the gray it supersedes.
func (s *Store) blockedStableApps(ctx context.Context, db platformStateDB, parent model.PlatformArtifact, state *storeProjection) (map[string]string, error) {
	if !ordinaryRouteSource(parent) {
		return nil, nil
	}
	if parent.Status != model.PlatformArtifactStatusValidated || s.VerifyPlatformArtifactIntegrity(parent) != nil {
		return nil, ErrConflict
	}
	child, err := s.pendingRouteMember(ctx, db, parent, false, state)
	if err != nil || !platformconfig.HasTypedRouteBlocks(child) {
		return nil, err
	}
	routes, err := platformconfig.TrafficDecisionRoutes(child)
	if err != nil {
		return nil, err
	}
	blocked := map[string]string{}
	for _, r := range routes {
		if r.BlockCode != platformconfig.StableReleaseNotReady || !r.Enabled || !hasReplicaIntent(r.RouteIntent) {
			continue
		}
		if old, ok := blocked[r.AppID]; ok && old != r.TenantID {
			return nil, ErrConflict
		}
		blocked[r.AppID] = r.TenantID
	}
	return blocked, nil
}

func (s *Store) selectedAppRules(ctx context.Context, db platformStateDB, parent model.PlatformArtifact, targets map[string]string) (map[string]platformconfig.TrafficPolicyConstraint, error) {
	if len(targets) == 0 {
		return nil, nil
	}
	lin := platformconfig.LineageFromArtifact(parent)
	a, err := readCompilerSourceArtifact(ctx, db, "artifact_kind=$1 AND scope_key=$2 AND generation=$3", model.PlatformArtifactKindPolicySnapshot, parent.ScopeKey, lin.PolicyGeneration)
	if err != nil {
		return nil, err
	}
	if a.Status != model.PlatformArtifactStatusValidated || s.VerifyPlatformArtifactIntegrity(a) != nil {
		return nil, ErrConflict
	}
	policy, err := verifiedCompilerPolicy(a, lin.PolicyDigest)
	if err != nil {
		return nil, err
	}
	rules := make(map[string]platformconfig.TrafficPolicyConstraint, len(targets))
	for _, r := range policy.TrafficConstraints {
		if tenant, ok := targets[r.AppID]; ok && r.TenantID == tenant {
			rules[r.AppID] = r
		}
	}
	if len(rules) != len(targets) {
		return nil, ErrConflict
	}
	return rules, nil
}

// A replacement must agree with live intent for everything changed by
// either publication. Comparing only against full would silently undo a
// second, still-current stop carried by the gray being replaced.
type replicaTransition struct {
	appReplicaIntent
	Gray *bool `json:"gray,omitempty"`
}

type routeIntentReview struct {
	candidateStale, grayStale bool
}

type publicationIntentDB interface {
	platformStateDB
	sqlReadQueryer
}

// Advisory checks read the current snapshot. Admission passes its locked
// projection and repeats the same comparison while holding the affected rows.
func (s *Store) reviewRouteIntent(ctx context.Context, db publicationIntentDB, full, candidate model.PlatformArtifact, replacing *model.PlatformArtifact, state *storeProjection) (routeIntentReview, error) {
	lock := state != nil
	var result routeIntentReview
	if full.ScopeKey != candidate.ScopeKey {
		return result, ErrConflict
	}
	blocked, err := s.blockedStableApps(ctx, db, candidate, state)
	if err != nil {
		return result, err
	}
	var oldBlocked map[string]string
	if replacing != nil {
		oldBlocked, err = s.blockedStableApps(ctx, db, *replacing, state)
		if err != nil {
			return result, err
		}
	}
	digest := full.Metadata["intent_digest"]
	if replacing == nil && len(blocked) == 0 && platformproducer.ValidDigest(digest) && digest == candidate.Metadata["intent_digest"] {
		return result, nil
	}
	next, err := s.publicationReplicaIntent(ctx, db, candidate)
	if err != nil {
		return result, err
	}
	if len(next) == 0 && len(blocked) == 0 {
		return result, nil
	}
	before, err := s.publicationReplicaIntent(ctx, db, full)
	if err != nil {
		return result, err
	}
	var gray map[string]appReplicaIntent
	if replacing != nil {
		gray, err = s.publicationReplicaIntent(ctx, db, *replacing)
		if err != nil {
			return result, err
		}
	}
	changes, selections, err := routeTransitions(before, next, gray, blocked, oldBlocked)
	if err != nil || len(changes) == 0 {
		return result, err
	}
	rules, err := s.selectedAppRules(ctx, db, candidate, selections)
	if err != nil {
		return result, err
	}
	var oldRules map[string]platformconfig.TrafficPolicyConstraint
	if len(oldBlocked) > 0 && len(selections) > 0 {
		oldRules, err = s.selectedAppRules(ctx, db, *replacing, oldBlocked)
		if err != nil {
			return result, err
		}
	}
	data, err := json.Marshal(changes)
	if err != nil {
		return result, err
	}
	// Only lock affected applications, in canonical order. Taking the same
	// operation ID through completion still changes the desired replica count.
	q := `WITH current AS MATERIALIZED (
 SELECT a.id, (a.spec_json->>'replicas')::integer > 0 AS running, d.enabled, d.gray
 FROM jsonb_to_recordset($1::jsonb) AS d(app text,tenant text,enabled boolean,gray boolean)
 JOIN fugue_apps a ON a.id=d.app AND a.tenant_id=d.tenant
 WHERE ` + appVisiblePhasePredicate + ` ORDER BY a.id`
	if lock {
		q += " FOR SHARE OF a NOWAIT"
	}
	q += `) SELECT count(*),coalesce(bool_or(running IS DISTINCT FROM enabled),false),
 coalesce(bool_or(gray IS NOT NULL AND running IS DISTINCT FROM gray),false) FROM current`
	var found int
	if err := db.QueryRowContext(ctx, q, string(data)).Scan(&found, &result.candidateStale, &result.grayStale); err != nil {
		return result, publicationIntentError(err)
	}
	if found != len(changes) {
		return result, fmt.Errorf("%w: application identity changed during route publication", ErrConflict)
	}
	if len(selections) == 0 || result.candidateStale {
		return result, nil
	}
	ids := make([]string, 0, len(selections))
	for id := range selections {
		ids = append(ids, id)
	}
	policies, err := apprelease.SelectedRoutePolicies(ctx, db, ids, lock)
	if err != nil {
		return result, publicationIntentError(err)
	}
	if len(policies) != len(ids) {
		return result, ErrConflict
	}
	for _, p := range policies {
		if !rules[p.AppID].MatchesSelection(p) {
			result.candidateStale = true
		}
		if old, ok := oldRules[p.AppID]; ok && !old.MatchesSelection(p) {
			result.grayStale = true
		}
	}
	return result, nil
}

func routeTransitions(before, next, gray map[string]appReplicaIntent, blocked, oldBlocked map[string]string) ([]replicaTransition, map[string]string, error) {
	var changes []replicaTransition
	selections := map[string]string{}
	for id, want := range next {
		tenant, affected := blocked[id]
		if affected && (!want.Enabled || tenant != want.Tenant) {
			return nil, nil, ErrConflict
		}
		if prev, ok := oldBlocked[id]; ok {
			if prev != want.Tenant {
				return nil, nil, ErrConflict
			}
			affected = true
		}
		if affected && want.Enabled {
			selections[id] = want.Tenant
		}
		base, exists := before[id]
		if !exists && !affected {
			continue
		}
		if exists && base.Tenant != want.Tenant {
			return nil, nil, ErrConflict
		}
		change := replicaTransition{appReplicaIntent: want}
		if old, ok := gray[id]; ok && (affected || old != base) {
			if old.Tenant != want.Tenant {
				return nil, nil, ErrConflict
			}
			change.Gray = &old.Enabled
		}
		if affected || change.Gray != nil || want.Enabled != base.Enabled {
			changes = append(changes, change)
		}
	}
	for id := range blocked {
		if _, ok := selections[id]; !ok {
			return nil, nil, ErrConflict
		}
	}
	return changes, selections, nil
}

func publicationIntentError(err error) error {
	var e interface{ SQLState() string }
	if errors.As(err, &e) && e.SQLState() == "55P03" {
		return fmt.Errorf("%w: concurrent application update", ErrConflict)
	}
	return mapDBErr(err)
}

// Dedicated custody changes and app version handoffs have their own
// recovery protocols. A scale operation cannot supersede either one.
func ordinaryRouteSource(a model.PlatformArtifact) bool {
	for _, key := range []string{
		HostedSuccessorMetadata, platformconfig.HostedFleetHandoffMetadata,
		platformconfig.HostedDeclarationRestoreMetadata, platformconfig.AppVersionPublicationMetadata,
		platformproducer.OfflinePredecessorMetadata,
	} {
		if _, ok := a.Metadata[key]; ok {
			return false
		}
	}
	return true
}

// Recapture is advisory. It neither mutates serving lanes nor authorizes an
// early rollback. The transaction repeats this decision under the lane locks.
func (s *Store) PendingRouteIntentChanged(ctx context.Context, policy platformproducer.Policy, authority string, full, gray model.PlatformArtifactRelease, base, trial model.PlatformArtifact, lkg *model.PlatformLKGSnapshot) (bool, error) {
	if !businessRouteProjection(policy) || !ordinaryRouteSource(trial) || base.ID != full.ArtifactID {
		return false, nil
	}
	if !replaceableProducerGray(policy, authority, full, gray, trial, lkg, time.Now().UTC()) {
		return false, nil
	}
	observed, err := s.reviewRouteIntent(ctx, s.db, base, trial, nil, nil)
	return observed.candidateStale, err
}

func (s *Store) checkRouteIntentPublication(ctx context.Context, tx *sql.Tx, state *storeProjection, parent model.PlatformArtifact, policy platformproducer.Policy, guard *platformProducerReleaseGuard) (string, error) {
	full, ok := producerActivePublication(state, parent.ScopeKey, model.PlatformArtifactReleaseChannelFull)
	i := platformArtifactIndex(state.PlatformArtifacts, full.ArtifactID)
	if !ok || i < 0 || full.ID != guard.PreviousFullReleaseID {
		return "", ErrConflict
	}
	base := state.PlatformArtifacts[i]
	var replaced *model.PlatformArtifact
	gray, ok := producerActivePublication(state, parent.ScopeKey, model.PlatformArtifactReleaseChannelGray)
	if guard.Phase == model.PlatformArtifactReleaseChannelGray && ok && gray.ArtifactID != parent.ID &&
		gray.ID == guard.PreviousReleaseID && ordinaryRouteSource(parent) {
		i = platformArtifactIndex(state.PlatformArtifacts, gray.ArtifactID)
		if i >= 0 {
			trial := state.PlatformArtifacts[i]
			lkg := platformLKGSnapshotForScope(state.PlatformLKGSnapshots, parent.ArtifactKind, parent.ScopeKey)
			if ordinaryRouteSource(trial) && replaceableProducerGray(policy, guard.PolicyReleaseID, full, gray, trial, lkg, time.Now().UTC()) {
				replaced = &trial
			}
		}
	}
	observed, err := s.reviewRouteIntent(ctx, tx, base, parent, replaced, state)
	if err != nil {
		return "", err
	}
	if observed.candidateStale {
		return "", fmt.Errorf("%w: application availability or traffic selection changed during publication", ErrConflict)
	}
	if observed.grayStale {
		return gray.ID, nil
	}
	return "", nil
}
