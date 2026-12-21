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
)

// The business projection binds Enabled to desired replicas *before* route
// policy and readiness checks. A disabled compiled route alone proves neither
// that the owner stopped the app nor that it is safe to restore a previous one.
type appReplicaIntent struct {
	App     string `json:"app"`
	Tenant  string `json:"tenant"`
	Enabled bool   `json:"enabled"`
}

func replicaProjection(policy platformproducer.Policy) bool {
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
		if r.AppID == "" || r.TenantID == "" || r.OriginRef == "" {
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

// A replacement must agree with live intent for everything changed by
// either publication. Comparing only against full would silently undo a
// second, still-current stop carried by the gray being replaced.
type replicaTransition struct {
	appReplicaIntent
	Gray *bool `json:"gray,omitempty"`
}

type replicaReview struct {
	candidateStale, grayStale bool
}

func (s *Store) reviewReplicaIntent(ctx context.Context, db platformStateDB, full, candidate model.PlatformArtifact, replacing *model.PlatformArtifact, lock bool) (replicaReview, error) {
	var result replicaReview
	if full.ScopeKey != candidate.ScopeKey {
		return result, ErrConflict
	}
	digest := full.Metadata["intent_digest"]
	if replacing == nil && platformproducer.ValidDigest(digest) && digest == candidate.Metadata["intent_digest"] {
		return result, nil
	}
	next, err := s.publicationReplicaIntent(ctx, db, candidate)
	if err != nil || len(next) == 0 {
		return result, err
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
	var changes []replicaTransition
	for id, want := range next {
		base, exists := before[id]
		if !exists {
			continue
		}
		if base.Tenant != want.Tenant {
			return result, ErrConflict
		}
		change := replicaTransition{appReplicaIntent: want}
		if old, ok := gray[id]; ok && old != base {
			if old.Tenant != base.Tenant {
				return result, ErrConflict
			}
			change.Gray = &old.Enabled
		}
		if change.Gray != nil || want.Enabled != base.Enabled {
			changes = append(changes, change)
		}
	}
	if len(changes) == 0 {
		return result, nil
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
		var e interface{ SQLState() string }
		if errors.As(err, &e) && e.SQLState() == "55P03" {
			return result, fmt.Errorf("%w: concurrent application update", ErrConflict)
		}
		return result, mapDBErr(err)
	}
	if found != len(changes) {
		return result, fmt.Errorf("%w: application identity changed during route publication", ErrConflict)
	}
	return result, nil
}

// Dedicated custody changes and app version handoffs have their own
// recovery protocols. A scale operation cannot supersede either one.
func ordinaryReplicaSource(a model.PlatformArtifact) bool {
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
func (s *Store) PendingReplicaTransitionChanged(ctx context.Context, policy platformproducer.Policy, authority string, full, gray model.PlatformArtifactRelease, base, trial model.PlatformArtifact, lkg *model.PlatformLKGSnapshot) (bool, error) {
	if !replicaProjection(policy) || !ordinaryReplicaSource(trial) || base.ID != full.ArtifactID {
		return false, nil
	}
	if !replaceableProducerGray(policy, authority, full, gray, trial, lkg, time.Now().UTC()) {
		return false, nil
	}
	observed, err := s.reviewReplicaIntent(ctx, s.db, base, trial, nil, false)
	return observed.candidateStale, err
}

func (s *Store) checkReplicaPublication(ctx context.Context, tx *sql.Tx, state *storeProjection, parent model.PlatformArtifact, policy platformproducer.Policy, guard *platformProducerReleaseGuard) (string, error) {
	full, ok := producerActivePublication(state, parent.ScopeKey, model.PlatformArtifactReleaseChannelFull)
	i := platformArtifactIndex(state.PlatformArtifacts, full.ArtifactID)
	if !ok || i < 0 || full.ID != guard.PreviousFullReleaseID {
		return "", ErrConflict
	}
	base := state.PlatformArtifacts[i]
	var replaced *model.PlatformArtifact
	gray, ok := producerActivePublication(state, parent.ScopeKey, model.PlatformArtifactReleaseChannelGray)
	if guard.Phase == model.PlatformArtifactReleaseChannelGray && ok && gray.ArtifactID != parent.ID &&
		gray.ID == guard.PreviousReleaseID && ordinaryReplicaSource(parent) {
		i = platformArtifactIndex(state.PlatformArtifacts, gray.ArtifactID)
		if i >= 0 {
			trial := state.PlatformArtifacts[i]
			lkg := platformLKGSnapshotForScope(state.PlatformLKGSnapshots, parent.ArtifactKind, parent.ScopeKey)
			if ordinaryReplicaSource(trial) && replaceableProducerGray(policy, guard.PolicyReleaseID, full, gray, trial, lkg, time.Now().UTC()) {
				replaced = &trial
			}
		}
	}
	observed, err := s.reviewReplicaIntent(ctx, tx, base, parent, replaced, true)
	if err != nil {
		return "", err
	}
	if observed.candidateStale {
		return "", fmt.Errorf("%w: requested application availability changed during publication", ErrConflict)
	}
	if observed.grayStale {
		return gray.ID, nil
	}
	return "", nil
}
