package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/store/internal/apprelease"
)

// ErrReboundReleaseOrigin identifies a signed publication that names a
// release's original Service after that release has moved to its canonical
// Service. Such a publication cannot converge by retrying the same inputs.
var ErrReboundReleaseOrigin = errors.New("original revision origin has been rebound")

// CheckAlignedRevisionUnreferenced is the rollback side of the controller's
// drain proof. A fresh Edge ACK is not proof that another serving scope or
// that scope's verified rollback would not select the original Service.
func (s *Store) CheckAlignedRevisionUnreferenced(ctx context.Context, release model.AppRelease) error {
	b := release.RevisionWorkload
	if release.ID == "" || release.TenantID == "" || release.AppID == "" || b == nil || b.ServiceName == "" || b.Namespace == "" {
		return ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	hostname := b.ServiceName + "." + b.Namespace + ".svc.cluster.local"
	var scope, source string
	err := s.db.QueryRowContext(ctx, `
WITH serving AS (
	SELECT r.scope_key,r.artifact_id,r.release_channel,r.released_at,r.artifact_kind FROM fugue_platform_release_lanes l
	JOIN fugue_platform_artifact_releases r ON r.id=l.active_release_id
	WHERE l.artifact_kind IN ('release_set','edge_route_bundle') AND l.release_channel IN ('gray','full')
	  AND r.status='active'
), roots AS (
	SELECT scope_key, artifact_id, release_channel AS source FROM serving r
	WHERE r.release_channel='full' OR NOT EXISTS (
		SELECT 1 FROM serving full_lane WHERE full_lane.scope_key=r.scope_key
		  AND full_lane.artifact_kind=r.artifact_kind
		  AND full_lane.release_channel='full' AND full_lane.released_at >= r.released_at
	)
	UNION ALL
	-- Do not retire on expiry alone: a subsequent recovery or incident review
	-- must still be able to distinguish this root from its replacement.
	SELECT scope_key, artifact_id, 'rollback' FROM fugue_platform_lkg_snapshots
	WHERE artifact_kind IN ('release_set','edge_route_bundle')
), route_members AS (
	SELECT roots.scope_key, roots.source, a.content_hash, a.content_json
	FROM roots JOIN fugue_platform_artifacts p ON p.id=roots.artifact_id
	CROSS JOIN LATERAL jsonb_array_elements_text(
		fugue_platform_artifact_body(p.content_hash,p.content_json)->'artifact_ids'
	) AS member(id)
	JOIN fugue_platform_artifacts a ON a.id=member.id AND a.artifact_kind='edge_route_bundle'
	UNION ALL
	SELECT roots.scope_key, roots.source, p.content_hash, p.content_json
	FROM roots JOIN fugue_platform_artifacts p ON p.id=roots.artifact_id AND p.artifact_kind='edge_route_bundle'
)
SELECT rm.scope_key, rm.source FROM route_members rm
CROSS JOIN LATERAL jsonb_array_elements(fugue_platform_artifact_body(rm.content_hash,rm.content_json)->'routes') AS route(value)
WHERE route.value->>'tenant_id'=$1 AND route.value->>'app_id'=$2
  AND COALESCE(route.value->>'enabled','true')='true'
  AND COALESCE(NULLIF(route.value->>'status',''),'active')='active'
  AND EXISTS (
	SELECT 1 FROM jsonb_array_elements(
	  CASE WHEN jsonb_array_length(COALESCE(NULLIF(route.value->'upstreams','null'::jsonb),'[]'))>0
	  THEN route.value->'upstreams'
	  ELSE jsonb_build_array(jsonb_build_object('upstream_url',route.value->>'upstream_url','weight',100))
	  END
	) AS upstream(value)
	WHERE (upstream.value->>'weight')::int>0
	  AND lower(rtrim(split_part(split_part(split_part(upstream.value->>'upstream_url','://',2),'/',1),':',1),'.'))=$3
  ) LIMIT 1`, release.TenantID, release.AppID, hostname).Scan(&scope, &source)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read serving and rollback origins: %w", err)
	}
	return fmt.Errorf("%w: original revision Service is still selected by %s %s", ErrConflict, scope, source)
}

func platformReleaseRouteTargets(parent model.PlatformArtifact, state *storeProjection) ([]apprelease.RouteServiceTarget, error) {
	route := parent
	if parent.ArtifactKind == model.PlatformArtifactKindReleaseSet {
		if state == nil {
			return nil, ErrConflict
		}
		route = model.PlatformArtifact{}
		members := make(map[string]model.PlatformArtifact, len(state.PlatformArtifacts))
		for _, child := range state.PlatformArtifacts {
			members[child.ID] = child
		}
		ids, _ := parent.Content["artifact_ids"].([]any)
		for _, id := range ids {
			value, ok := id.(string)
			if !ok {
				return nil, ErrConflict
			}
			child, exists := members[value]
			if !exists {
				return nil, ErrConflict
			}
			if child.ArtifactKind == model.PlatformArtifactKindEdgeRouteBundle {
				if route.ID != "" || child.ScopeKey != parent.ScopeKey {
					return nil, ErrConflict
				}
				route = child
			}
		}
	}
	if route.ArtifactKind != model.PlatformArtifactKindEdgeRouteBundle || route.Content["routes"] == nil {
		return nil, nil
	}
	raw, err := json.Marshal(route.Content["routes"])
	if err != nil {
		return nil, err
	}
	var routes []platformconfig.CompiledRoute
	if err := json.Unmarshal(raw, &routes); err != nil {
		return nil, err
	}
	seen := make(map[apprelease.RouteServiceTarget]bool)
	var targets []apprelease.RouteServiceTarget
	for _, r := range routes {
		if r.AppID == "" || r.TenantID == "" || !r.Enabled || (r.Status != "" && r.Status != model.EdgeRouteStatusActive) ||
			(r.RoutePolicy != "" && !model.EdgeRoutePolicyAllowsTraffic(r.RoutePolicy)) {
			continue
		}
		upstreams := r.Upstreams
		if len(upstreams) == 0 && r.UpstreamURL != "" {
			upstreams = []platformconfig.UpstreamIntent{{UpstreamURL: r.UpstreamURL, Weight: 100}}
		}
		for _, u := range upstreams {
			if u.Weight <= 0 {
				continue
			}
			parsed, err := url.Parse(u.UpstreamURL)
			if err != nil {
				return nil, err
			}
			target := apprelease.RouteServiceTarget{TenantID: r.TenantID, AppID: r.AppID, Hostname: strings.TrimSuffix(strings.ToLower(parsed.Hostname()), ".")}
			if !seen[target] {
				targets = append(targets, target)
				seen[target] = true
			}
		}
	}
	return targets, nil
}

// A missing ACK is not a reason to roll back. Read only this pending
// publication's route member and recheck it under lock before recovery.
func (s *Store) CheckPendingRouteOrigins(ctx context.Context, parent model.PlatformArtifact) error {
	if parent.Content["publication_role"] == platformconfig.PublicationRoleCellDNS {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	targets, err := s.pendingRouteTargets(ctx, s.db, parent, false)
	if err != nil {
		return err
	}
	return reboundOriginError(apprelease.ReadReboundRouteService(ctx, s.db, targets))
}

func (s *Store) pendingRouteTargets(ctx context.Context, db platformStateDB, parent model.PlatformArtifact, lock bool) ([]apprelease.RouteServiceTarget, error) {
	child, err := s.pendingRouteMember(ctx, db, parent, lock, nil)
	if err != nil {
		return nil, err
	}
	return platformReleaseRouteTargets(child, nil)
}

func (s *Store) pendingRouteMember(ctx context.Context, db platformStateDB, parent model.PlatformArtifact, lock bool, state *storeProjection) (model.PlatformArtifact, error) {
	id, err := releaseSetMemberID(parent, model.PlatformArtifactKindEdgeRouteBundle)
	if err != nil {
		return model.PlatformArtifact{}, err
	}
	// Producer admission has already locked and loaded the candidate's members.
	var child model.PlatformArtifact
	if state != nil {
		if i := platformArtifactIndex(state.PlatformArtifacts, id); i >= 0 {
			child = state.PlatformArtifacts[i]
		}
	}
	if child.ID == "" {
		child, err = pgGetPlatformArtifactForUpdate(ctx, db, id, lock)
		if err != nil {
			return model.PlatformArtifact{}, err
		}
	}
	if child.ID != id || child.ArtifactKind != model.PlatformArtifactKindEdgeRouteBundle ||
		child.ScopeKey != parent.ScopeKey || child.Metadata["release_set_generation"] != parent.Generation ||
		child.Status != model.PlatformArtifactStatusValidated || s.VerifyPlatformArtifactIntegrity(child) != nil {
		return model.PlatformArtifact{}, ErrConflict
	}
	return child, nil
}

func reboundOriginError(id string, err error) error {
	if err != nil {
		return err
	}
	if id != "" {
		return fmt.Errorf("%w: %w (release=%s)", ErrConflict, ErrReboundReleaseOrigin, id)
	}
	return nil
}

// Ordinary admission cannot reintroduce an original revision after the
// release was rebound. Lock just the matching release rows through the
// publication commit, including a row still in the process of being rebound.
// The one exception is an automated rollback to the exact current LKG:
// its target was already visible to the controller's retirement fence.
func pgRejectReboundReleaseOrigins(ctx context.Context, tx *sql.Tx, parent model.PlatformArtifact, state *storeProjection) error {
	targets, err := platformReleaseRouteTargets(parent, state)
	if err != nil || len(targets) == 0 {
		return err
	}
	return reboundOriginError(apprelease.LockReboundRouteServiceTargets(ctx, tx, targets))
}

func (s *Store) pgConfirmReboundReleaseOrigin(ctx context.Context, tx *sql.Tx, parent model.PlatformArtifact) error {
	targets, err := s.pendingRouteTargets(ctx, tx, parent, true)
	if err != nil {
		return err
	}
	id, err := apprelease.LockReboundRouteServiceTargets(ctx, tx, targets)
	if err != nil {
		return err
	}
	if id == "" {
		return fmt.Errorf("%w: candidate no longer references a rebound origin", ErrConflict)
	}
	return nil
}
