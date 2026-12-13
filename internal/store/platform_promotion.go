package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
	"strings"
	"time"
)

// Evaluate only immutable declared expectations and facts loaded in the same
// store transaction as publication. Live inventory projection is a preflight;
// it cannot silently rewrite the topology being authorized by this transaction.
func validateFullReleaseSetInState(state *storeProjection, parent model.PlatformArtifact, keyring bundleauth.Keyring, now time.Time) error {
	fail := func(reason string) error {
		return fmt.Errorf("%w: release set atomic convergence: %s", ErrConflict, reason)
	}
	if parent.ArtifactKind != model.PlatformArtifactKindReleaseSet {
		return nil
	}
	if parent.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(parent, keyring).Pass {
		return fail("untrusted parent")
	}
	if _, err := platformconfig.ValidateReleaseComposition(parent); err != nil {
		return fail("publication role membership invalid")
	}
	var latest *model.PlatformArtifactRelease
	for _, r := range state.PlatformArtifactReleases {
		if r.ArtifactID != parent.ID || r.ArtifactKind != parent.ArtifactKind || r.ScopeKey != parent.ScopeKey || r.Status != model.PlatformArtifactReleaseStatusActive {
			continue
		}
		lane, ok := platformReleaseLaneByKey(state.PlatformReleaseLanes, r.LaneKey)
		if !ok || lane.Frozen || lane.ActiveReleaseID != r.ID || lane.FencingToken != r.FencingToken || r.FencingToken <= 0 || r.ReleasedAt.IsZero() || r.Generation != parent.Generation {
			return fail("active publication authority unavailable")
		}
		if latest != nil && r.ReleasedAt.Equal(latest.ReleasedAt) && r.ID != latest.ID {
			return fail("publication ordering is ambiguous")
		}
		if latest == nil || r.ReleasedAt.After(latest.ReleasedAt) {
			copy := r
			latest = &copy
		}
	}
	if latest == nil {
		return fail("no active consumer publication")
	}
	var canary []string
	if latest.ReleaseChannel == model.PlatformArtifactReleaseChannelGray {
		var err error
		canary, err = platformconfig.ResolveTrafficCanary(parent, latest.CanaryRuleRef)
		if err != nil {
			return fail("canary policy unavailable")
		}
	}
	ids, okIDs := parent.Content["artifact_ids"].([]any)
	kinds, okKinds := parent.Content["artifact_kinds"].([]any)
	if !okIDs || !okKinds || len(ids) == 0 || len(ids) > 64 || len(ids) != len(kinds) {
		return fail("members missing or malformed")
	}
	seenKinds, seenIDs := map[string]bool{}, map[string]bool{}
	for i, raw := range ids {
		id, ok := raw.(string)
		kind, kindOK := kinds[i].(string)
		if !ok || !kindOK || strings.TrimSpace(id) == "" || kind == "" || seenIDs[id] || seenKinds[kind] {
			return fail("ambiguous child membership")
		}
		seenIDs[id], seenKinds[kind] = true, true
		index := platformArtifactIndex(state.PlatformArtifacts, id)
		if index < 0 {
			return fail("child missing")
		}
		child := state.PlatformArtifacts[index]
		if child.ID != id || child.ArtifactKind != kind || child.ScopeKey != parent.ScopeKey || child.Status != model.PlatformArtifactStatusValidated || child.GenerationSequence <= 0 || !platformsafety.EvaluateArtifactIntegrity(child, keyring).Pass || child.Metadata["release_set_generation"] != parent.Generation {
			return fail("child integrity or ownership invalid")
		}
		if child.ArtifactKind == model.PlatformArtifactKindDNSAnswerBundle {
			if err := validateCellDNSReferencesInState(state, child, keyring); err != nil {
				return err
			}
		}
		for _, key := range []string{"intent_digest", "policy_digest", "compiler_version", "input_snapshot_digest", "intent_generation", "policy_generation"} {
			if parent.Metadata[key] == "" || child.Metadata[key] != parent.Metadata[key] {
				return fail("child lineage differs")
			}
		}
		if err := platformconfig.ValidateTrafficCohortProjection(parent, child); err != nil {
			return fail("child cohort policy differs")
		}
		var latestSet *model.PlatformExpectedConsumerSet
		for _, set := range state.ExpectedConsumerSets {
			if set.ReleaseSetID != parent.ID || set.ArtifactReleaseID != latest.ID || set.ArtifactKind != kind || set.ScopeKey != parent.ScopeKey {
				continue
			}
			if latestSet != nil && set.Revision == latestSet.Revision && set.ID != latestSet.ID {
				return fail("expectation revision is ambiguous")
			}
			if latestSet == nil || set.Revision > latestSet.Revision {
				copy := set
				latestSet = &copy
			}
		}
		if latestSet == nil || !latestSet.RequiresConsumers || latestSet.ExpectedGeneration != child.Generation {
			return fail("latest member expectation missing")
		}
		if err := platformcontrol.ValidateDeclaredTrafficConsumerSet(parent, *latestSet); err != nil {
			return fail("expectation differs from signed consumer topology")
		}
		consumers := []model.PlatformConsumerInstance{}
		for _, consumer := range state.PlatformConsumerInstances {
			if consumer.ArtifactKind == kind && consumer.ScopeKey == parent.ScopeKey {
				consumers = append(consumers, consumer)
			}
		}
		binding := &platformcontrol.ConsumerReleaseBinding{ReleaseChannel: latest.ReleaseChannel, CanaryEdgeGroups: canary, ReleaseSetID: parent.ID, ArtifactReleaseID: latest.ID, ArtifactKind: kind, ScopeKey: parent.ScopeKey, Generation: child.Generation, FencingToken: latest.FencingToken, GenerationSequence: child.GenerationSequence}
		status := platformcontrol.EvaluateConsumerConvergence(*latestSet, consumers, now, binding)
		if !status.Pass {
			return fail("required consumers are not currently applied and probed for " + kind)
		}
	}
	return nil
}

func (s *Store) pgRollbackReleaseSetSnapshot(ctx context.Context, tx *sql.Tx, parent model.PlatformArtifact, channel string, now time.Time, lkg *model.PlatformLKGSnapshot, guard *platformProducerReleaseGuard) (*storeProjection, error) {
	if verifiedTrafficRecovery(parent, channel, s.platformArtifactSigningKeyring(), now, lkg, guard) {
		return s.pgReleaseSetSnapshot(ctx, tx, parent)
	}
	return s.pgFullReleaseSetSnapshot(ctx, tx, parent)
}

// This advisory lock is scoped to one configuration scope, not the database.
// Ordinary evidence/expectation writers share it; full publication excludes
// those writers until commit. Locks are acquired before their mutable reads.
func pgLockPromotionScope(ctx context.Context, tx *sql.Tx, scope string, exclusive bool) error {
	scope = strings.ToLower(strings.TrimSpace(scope))
	if scope == "" {
		return ErrInvalidInput
	}
	sum := sha256.Sum256([]byte("fugue.platform.release-set-promotion/v1\x00" + scope))
	key := int64(binary.BigEndian.Uint64(sum[:8]))
	query := "SELECT pg_advisory_xact_lock_shared($1)"
	if exclusive {
		query = "SELECT pg_advisory_xact_lock($1)"
	}
	_, err := tx.ExecContext(ctx, query, key)
	return err
}

func (s *Store) pgFullReleaseSetSnapshot(ctx context.Context, tx *sql.Tx, parent model.PlatformArtifact) (*storeProjection, error) {
	state, err := s.pgReleaseSetSnapshot(ctx, tx, parent)
	if err != nil {
		return nil, err
	}
	if err := s.pgLoadCellDNSReferences(ctx, tx, parent, state); err != nil {
		return nil, err
	}
	return state, nil
}

// Recovery of an exact positive LKG needs its signed members and declared
// consumers, independently of whether its former routing source is available.
// Ordinary publication still loads and validates current sources above.
func (s *Store) pgReleaseSetSnapshot(ctx context.Context, tx *sql.Tx, parent model.PlatformArtifact) (*storeProjection, error) {
	state, err := s.pgRoutingReleaseSetSnapshot(ctx, tx, parent)
	if err != nil {
		return nil, err
	}
	return pgLoadReleaseSetConsumers(ctx, tx, parent, state)
}

// A routing dependency needs exact immutable members and selected lanes, but
// never the source's consumer expectations or heartbeat rows. Loading those
// rows under DNS publication locks couples unrelated heartbeat writers to the
// DNS transaction and can exhaust its deadline before admission even starts.
func (s *Store) pgRoutingReleaseSetSnapshot(ctx context.Context, tx *sql.Tx, parent model.PlatformArtifact) (*storeProjection, error) {
	state := &storeProjection{PlatformArtifacts: []model.PlatformArtifact{parent}}
	if err := pgLoadReleaseSetMembers(ctx, tx, parent, state); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT lane_key, artifact_kind, scope_key, release_channel, fencing_token, version,
 active_release_id, frozen, freeze_reason, updated_at
 FROM fugue_platform_release_lanes WHERE artifact_kind=$1 AND scope_key=$2 ORDER BY lane_key FOR SHARE`, parent.ArtifactKind, parent.ScopeKey)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		lane, err := scanPlatformReleaseLane(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		state.PlatformReleaseLanes = append(state.PlatformReleaseLanes, lane)
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	for _, lane := range state.PlatformReleaseLanes {
		if lane.ActiveReleaseID == "" {
			continue
		}
		release, err := pgGetPlatformArtifactRelease(ctx, tx, lane.ActiveReleaseID, false)
		if err != nil {
			return nil, err
		}
		state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, release)
	}
	return state, nil
}

func pgLoadReleaseSetMembers(ctx context.Context, tx *sql.Tx, parent model.PlatformArtifact, state *storeProjection) error {
	ids, ok := parent.Content["artifact_ids"].([]any)
	if !ok || len(ids) == 0 || len(ids) > 64 {
		return fmt.Errorf("%w: release set members invalid", ErrConflict)
	}
	for _, raw := range ids {
		id, ok := raw.(string)
		if !ok || id == parent.ID {
			return ErrConflict
		}
		child, err := pgGetPlatformArtifactForUpdate(ctx, tx, id, true)
		if err != nil {
			return err
		}
		state.PlatformArtifacts = append(state.PlatformArtifacts, child)
	}
	return nil
}

func pgLoadReleaseSetConsumers(ctx context.Context, tx *sql.Tx, parent model.PlatformArtifact, state *storeProjection) (*storeProjection, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id, release_set_id, artifact_release_id, artifact_kind, scope_key, scope_json,
 expected_generation, topology_revision, revision, requires_consumers,
 required_cardinality, optional_cardinality, heartbeat_deadline,
 convergence_deadline, consumers_json, created_at, updated_at
 FROM fugue_platform_expected_consumer_sets WHERE release_set_id=$1 AND scope_key=$2 ORDER BY artifact_kind, revision DESC`, parent.ID, parent.ScopeKey)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		set, err := scanPlatformExpectedConsumerSet(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		state.ExpectedConsumerSets = append(state.ExpectedConsumerSets, set)
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	rows, err = tx.QueryContext(ctx, `SELECT id, consumer_id, credential_id, token_id, component, node_id, artifact_kind, scope_key,
 release_set_id, expected_consumer_set_id, fencing_token, supported_kinds_json,
 protocol_version, schema_version, compatibility_capabilities_json,
 sequence, issued_at, nonce, generation_sequence, evidence_hash, identity_verified,
 desired_generation, actual_generation, candidate_generation, lkg_generation, apply_status, probe_status,
 serving_lkg, lkg_expired, last_error, last_heartbeat_at, updated_at
 FROM fugue_platform_consumer_instances WHERE scope_key=$1 ORDER BY artifact_kind, consumer_id FOR SHARE`, parent.ScopeKey)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		consumer, err := scanPlatformConsumerInstance(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		state.PlatformConsumerInstances = append(state.PlatformConsumerInstances, consumer)
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	if _, compositionErr := platformconfig.ValidateReleaseComposition(parent); compositionErr == nil {
		rows, err = tx.QueryContext(ctx, `SELECT body FROM fugue_platform_shadow_consumers WHERE scope_key=$1 AND artifact_kind IN ($2,$3,$4) ORDER BY artifact_kind,consumer_id FOR SHARE`, parent.ScopeKey, model.PlatformArtifactKindDNSAnswerBundle, model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindCaddyRouteConfig)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var raw []byte
			var v model.PlatformConsumerInstance
			if err = rows.Scan(&raw); err != nil {
				rows.Close()
				return nil, err
			}
			if len(raw) > 65536 || json.Unmarshal(raw, &v) != nil {
				rows.Close()
				return nil, ErrConflict
			}
			state.PlatformShadowConsumers = append(state.PlatformShadowConsumers, v)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return state, nil
}

// Resolve immutable identity without a row lock, acquire the scope lock first,
// then let the caller lock/reload the artifact. All publication paths use this
// ordering, including standalone members and rollback between two different ReleaseSets.
func pgLockPlatformReleaseMutation(ctx context.Context, tx *sql.Tx, id string, exclusive bool) error {
	scope, exclusive, err := pgPlatformReleaseMutationScope(ctx, tx, id, exclusive)
	if err != nil {
		return err
	}
	return pgLockPromotionScope(ctx, tx, scope, exclusive)
}

func pgPlatformReleaseMutationScope(ctx context.Context, tx *sql.Tx, id string, exclusive bool) (string, bool, error) {
	var kind, scope string
	if err := tx.QueryRowContext(ctx, `SELECT artifact_kind, scope_key FROM fugue_platform_artifacts WHERE id=$1 OR generation=$1 ORDER BY updated_at DESC, id ASC LIMIT 1`, id).Scan(&kind, &scope); err != nil {
		return "", false, mapDBErr(err)
	}
	if scope == platformproducer.InputDeferralScope {
		// Serialize finite-control selection with every new-input decision. This
		// lock ends at admission commit; it never claims existing work drained.
		exclusive = true
	} else if kind != model.PlatformArtifactKindReleaseSet {
		exclusive = false
	}
	return scope, exclusive, nil
}
