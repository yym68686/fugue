package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"reflect"
	"strings"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

func membershipReconfiguration(operation string) bool {
	return operation == "expand_membership" || operation == "shrink_membership"
}

func globalDNSReconfiguration(operation string) bool {
	return operation == "physical_dns" || operation == "retire_dns_selector" || operation == "dynamic_quality" || operation == "edge_offline" || operation == maintenanceRecovery || operation == "business_exploration" || operation == "dns_availability" || operation == "dns_availability_recovery"
}

func sourcePolicyReconfiguration(operation string) bool {
	return globalDNSReconfiguration(operation) || operation == "runtime_input"
}

func producerReconfigurationKey(a model.PlatformArtifact, precondition model.PlatformProducerReconfiguration) (string, error) {
	raw, err := json.Marshal(precondition)
	if err != nil {
		return "", err
	}
	var object map[string]any
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.UseNumber()
	if err := d.Decode(&object); err != nil {
		return "", err
	}
	digest, err := platformconfig.Digest(map[string]any{"artifact_id": a.ID, "content_hash": a.ContentHash, "precondition": object})
	return "producer-reconfiguration/" + digest, err
}

func validateProducerReconfigurationRequest(a model.PlatformArtifact, req model.PlatformArtifactReleaseRequest) (platformproducer.Policy, error) {
	p, err := platformproducer.Decode(a)
	if err != nil || req.ProducerReconfiguration == nil || req.ReleaseChannel != "shadow" || req.CanaryRuleRef != "" || req.SoftOverride || req.ForcePublish || req.KernelBreakGlass != nil {
		return p, ErrInvalidInput
	}
	r := req.ProducerReconfiguration
	if cellLifecycle(r.Operation) {
		if p.AuthorityCellID == "" || (p.PublicationRole != platformconfig.PublicationRoleCellRoutes && p.PublicationRole != platformconfig.PublicationRoleCellDNS) || p.Serving == nil || p.Serving.SinglePublication {
			return p, ErrInvalidInput
		}
	} else if dependencyReconfiguration(r.Operation) {
		if p.Mode != "serving" || p.Serving == nil || p.Serving.SinglePublication ||
			r.Operation == "placement_constraints" && (p.PublicationRole != platformconfig.PublicationRoleCellRoutes || p.RoutePlacementTransition == nil) ||
			r.Operation == "dns_source" && (p.PublicationRole != platformconfig.PublicationRoleCellDNS || p.DNSSource == nil) {
			return p, ErrInvalidInput
		}
	} else if r.Operation == "runtime_input" {
		if p.InputSource != "business-static-intent" || p.StaticIntentArtifactID == "" || p.DNSPolicyArtifactID == "" {
			return p, ErrInvalidInput
		}
	} else if globalDNSReconfiguration(r.Operation) {
		if p.PublicationRole != "" || p.TargetScope != "global" || p.RoutePlacementTransition != nil || !p.RequireDNSQueryPolicy {
			return p, ErrInvalidInput
		}
	} else if p.PublicationRole != platformconfig.PublicationRoleCellRoutes || p.RoutePlacementTransition == nil {
		return p, ErrInvalidInput
	}
	switch r.Operation {
	case "pause_cell":
		if p.Mode != "paused" {
			return p, ErrInvalidInput
		}
	case "", "placement":
		if p.Mode != "shadow" {
			return p, ErrInvalidInput
		}
	case "activate_serving", "refresh_serving":
		if p.Mode != "serving" || p.Serving == nil || !p.Serving.SinglePublication {
			return p, ErrInvalidInput
		}
	case "resume_cell", "placement_constraints", "dns_source", "continuous_serving", "physical_dns", "retire_dns_selector", "dynamic_quality", "edge_offline", maintenanceRecovery, "business_exploration", "dns_availability", "dns_availability_recovery", "runtime_input":
		if p.Mode != "serving" || p.Serving == nil || p.Serving.SinglePublication {
			return p, ErrInvalidInput
		}
	case "expand_membership", "shrink_membership":
		if p.Mode != "shadow" || p.Serving == nil {
			return p, ErrInvalidInput
		}
	default:
		return p, ErrInvalidInput
	}
	for _, ref := range []model.PlatformPublicationPrecondition{r.PreviousPolicy, r.ServingFull} {
		if ref.ArtifactID == "" || len(ref.ArtifactID) > 256 || ref.ArtifactID != strings.TrimSpace(ref.ArtifactID) || ref.ReleaseID == "" || len(ref.ReleaseID) > 256 || ref.ReleaseID != strings.TrimSpace(ref.ReleaseID) || ref.FencingToken <= 0 || !platformproducer.ValidDigest(ref.ContentHash) {
			return p, ErrInvalidInput
		}
	}
	key, err := producerReconfigurationKey(a, *r)
	if err != nil || req.IdempotencyKey != key || !platformproducer.ValidDigest(r.VerificationEvidenceHash) || a.ID == r.PreviousPolicy.ArtifactID {
		return p, ErrInvalidInput
	}
	return p, nil
}

func exactPublication(state *storeProjection, ref model.PlatformPublicationPrecondition, kind, scope, channel string, keys bundleauth.Keyring, current bool) (model.PlatformArtifact, model.PlatformArtifactRelease, error) {
	ai, ri := platformArtifactIndex(state.PlatformArtifacts, ref.ArtifactID), platformArtifactReleaseIndex(state.PlatformArtifactReleases, ref.ReleaseID)
	if ai < 0 || ri < 0 {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, ErrConflict
	}
	a, r := state.PlatformArtifacts[ai], state.PlatformArtifactReleases[ri]
	laneKey := platformsafety.ReleaseLaneKey(kind, scope, channel)
	if a.ID != ref.ArtifactID || a.ContentHash != ref.ContentHash || a.ArtifactKind != kind || a.ScopeKey != scope || a.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(a, keys).Pass || r.ID != ref.ReleaseID || r.ArtifactID != a.ID || r.ArtifactKind != kind || r.ScopeKey != scope || r.ReleaseChannel != channel || r.LaneKey != laneKey || r.FencingToken != ref.FencingToken || r.Generation != a.Generation {
		return a, r, ErrConflict
	}
	if current {
		lane, exists := platformReleaseLaneByKey(state.PlatformReleaseLanes, laneKey)
		if !exists || lane.Frozen || lane.ActiveReleaseID != r.ID || lane.FencingToken != r.FencingToken || r.Status != model.PlatformArtifactReleaseStatusActive {
			return a, r, ErrConflict
		}
	}
	return a, r, nil
}

func validateProducerReconfiguration(state *storeProjection, a model.PlatformArtifact, req model.PlatformArtifactReleaseRequest, keys bundleauth.Keyring, now time.Time) error {
	if req.ProducerReconfiguration == nil {
		return nil
	}
	p, err := validateProducerReconfigurationRequest(a, req)
	if err != nil {
		return err
	}
	if a.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(a, keys).Pass {
		return ErrConflict
	}
	if dependencyReconfiguration(req.ProducerReconfiguration.Operation) {
		return validateDependencyReconfiguration(state, a, p, req, keys, now)
	}
	r := req.ProducerReconfiguration
	laneKey := platformsafety.ReleaseLaneKey(a.ArtifactKind, a.ScopeKey, "shadow")
	lane, exists := platformReleaseLaneByKey(state.PlatformReleaseLanes, laneKey)
	if !exists || lane.Frozen {
		return ErrConflict
	}
	old, currentPolicy, err := exactPublication(state, r.PreviousPolicy, a.ArtifactKind, a.ScopeKey, "shadow", keys, false)
	if err != nil {
		return err
	}
	previous, err := platformproducer.Decode(old)
	if err != nil || p.Generation == previous.Generation || a.GenerationSequence <= old.GenerationSequence {
		return ErrConflict
	}
	if cellLifecycle(r.Operation) {
		if previous.Mode == p.Mode || (previous.Mode != "paused" && previous.Mode != "serving") {
			return ErrConflict
		}
	} else if sourcePolicyReconfiguration(r.Operation) {
		if previous.Mode != "serving" || previous.Serving == nil || previous.Serving.SinglePublication {
			return ErrConflict
		}
	} else if membershipReconfiguration(r.Operation) {
		if previous.Mode != "serving" || previous.Serving == nil {
			return ErrConflict
		}
	} else if r.Operation == "refresh_serving" || r.Operation == "continuous_serving" {
		if previous.Mode != "serving" || previous.Serving == nil || !previous.Serving.SinglePublication {
			return ErrConflict
		}
	} else if previous.Mode != "shadow" && previous.Mode != "paused" {
		return ErrConflict
	}
	oldSources := previous
	if r.Operation == "runtime_input" {
		if err := validateProducerDNSInputChange(state, previous, p, keys, platformproducer.ValidateRuntimeInputUpdate); err != nil {
			return err
		}
	}
	if r.Operation == "dns_availability_recovery" {
		if err := validateProducerDNSInputChange(state, previous, p, keys, platformproducer.ValidateDNSAvailabilityRecoveryUpdate); err != nil {
			return err
		}
	}
	if r.Operation == "dns_availability" {
		if err := validateProducerDNSInputChange(state, previous, p, keys, platformproducer.ValidateDNSAvailabilityUpdate); err != nil {
			return err
		}
	}
	if r.Operation == "business_exploration" {
		if err := validateProducerDNSInputChange(state, previous, p, keys, platformproducer.ValidateBusinessExplorationUpdate); err != nil {
			return err
		}
	}
	if r.Operation == "physical_dns" {
		if err := validateProducerPhysicalDNSInputs(state, previous, p, keys); err != nil {
			return err
		}
	}
	if r.Operation == "dynamic_quality" {
		if err := validateProducerQualityInputs(state, previous, p, keys, true); err != nil {
			return err
		}
	}
	if membershipReconfiguration(r.Operation) {
		if err := validateProducerMembershipInputs(state, previous, p, keys, r.Operation); err != nil {
			return err
		}
	}
	// Each explicit operation has a disjoint change boundary. In particular,
	// activation cannot also alter the already reviewed placement transition.
	previous.Generation, p.Generation = "", ""
	if r.Operation == "activate_serving" {
		previous.Serving, p.Serving = nil, nil
	} else if r.Operation == "continuous_serving" {
		// The predecessor was verified above as a completed single cycle.
		// Only its repetition flag changes; bounds and source policy stay exact.
		copy := *previous.Serving
		copy.SinglePublication = false
		previous.Serving = &copy
	} else if membershipReconfiguration(r.Operation) {
		previous.StaticIntentArtifactID, p.StaticIntentArtifactID = "", ""
		previous.StaticIntentDigest, p.StaticIntentDigest = "", ""
		previous.DNSPolicyArtifactID, p.DNSPolicyArtifactID = "", ""
		previous.DNSPolicyDigest, p.DNSPolicyDigest = "", ""
	} else if sourcePolicyReconfiguration(r.Operation) {
		previous.DNSPolicyArtifactID, p.DNSPolicyArtifactID = "", ""
		previous.DNSPolicyDigest, p.DNSPolicyDigest = "", ""
	} else if r.Operation != "refresh_serving" && !cellLifecycle(r.Operation) {
		previous.RoutePlacementTransition, p.RoutePlacementTransition = nil, nil
	}
	previous.Mode = p.Mode
	if !reflect.DeepEqual(previous, p) {
		return ErrConflict
	}
	for _, channel := range []string{"gray", "full"} {
		other, found := platformReleaseLaneByKey(state.PlatformReleaseLanes, platformsafety.ReleaseLaneKey(a.ArtifactKind, a.ScopeKey, channel))
		if found && (other.ActiveReleaseID != "" || other.Frozen) {
			return ErrConflict
		}
	}
	if existing, found := platformReleaseByIdempotencyKey(state.PlatformArtifactReleases, laneKey, req.IdempotencyKey); found {
		if existing.ArtifactID != a.ID || existing.ReleaseChannel != "shadow" || existing.Status != model.PlatformArtifactReleaseStatusActive || existing.FencingToken != lane.FencingToken || existing.ID != lane.ActiveReleaseID {
			return ErrConflict
		}
	} else if _, _, err := exactPublication(state, r.PreviousPolicy, a.ArtifactKind, a.ScopeKey, "shadow", keys, true); err != nil {
		return err
	}
	full, release, err := exactPublication(state, r.ServingFull, model.PlatformArtifactKindReleaseSet, p.TargetScope, "full", keys, true)
	if err != nil {
		return ErrConflict
	}
	if cellLifecycle(r.Operation) {
		return validateCellLifecycle(state, p, r, full, release, keys, now)
	}
	if r.Operation == "runtime_input" {
		role, _ := full.Content["publication_role"].(string)
		if role != p.PublicationRole {
			return ErrConflict
		}
	} else if !globalDNSReconfiguration(r.Operation) && full.Content["publication_role"] != platformconfig.PublicationRoleCellRoutes || globalDNSReconfiguration(r.Operation) && full.Content["publication_role"] != nil && full.Content["publication_role"] != "" {
		return ErrConflict
	}
	if _, err := platformconfig.ValidateReleaseComposition(full); err != nil {
		return ErrConflict
	}
	if r.Operation == "activate_serving" || r.Operation == "refresh_serving" || r.Operation == "continuous_serving" || membershipReconfiguration(r.Operation) || sourcePolicyReconfiguration(r.Operation) {
		// Resolve the cohort against the exact current baseline before enabling
		// automatic publication; fresh candidate admission remains independent.
		target, err := platformproducer.Decode(a)
		if err != nil {
			return ErrConflict
		}
		if r.Operation == "edge_offline" {
			// Reject a change that the selected full cannot hand off before
			// advancing the producer fence. Publication still rechecks both
			// signed DNS children and the exact predecessor in its own transaction.
			ref, _, err := platformconfig.HostedAddressAuthority(full)
			if err != nil {
				return ErrConflict
			}
			validate := platformproducer.ValidateOfflineEdgeUpdate
			if ref != nil {
				validate = func(previous, next platformproducer.Policy, static, oldDNS, newDNS model.PlatformArtifact) error {
					_, err := platformproducer.ValidateHostedOfflineHandoff(previous, next, static, oldDNS, newDNS, full, nil)
					return err
				}
			}
			if err := validateProducerDNSInputChange(state, oldSources, target, keys, validate); err != nil {
				return err
			}
		}
		if _, err := platformconfig.ResolveTrafficCanary(full, target.Serving.CanaryRuleRef); err != nil {
			return ErrConflict
		}
		if release.VerificationState != model.PlatformArtifactVerificationStateVerified || release.VerifiedLKGGeneration != full.Generation {
			if r.Operation != "dns_availability_recovery" || !availabilityVerifiedRollbackBaseline(state, full, release, keys, now) {
				return ErrConflict
			}
		}
		if r.Operation == maintenanceRecovery {
			if err := validateMaintenanceRecovery(stateDNSRouteSourceReader(state), full, release, currentPolicy, a, r.VerificationEvidenceHash, req.IdempotencyKey, keys, nil); err != nil {
				return err
			}
		} else if (r.Operation == "refresh_serving" || r.Operation == "continuous_serving" || membershipReconfiguration(r.Operation) || sourcePolicyReconfiguration(r.Operation)) && (full.Metadata[platformproducer.PolicyReleaseMetadata] != r.PreviousPolicy.ReleaseID || !producerOwnsPublication(release)) {
			return ErrConflict
		}
		if r.Operation != maintenanceRecovery && (membershipReconfiguration(r.Operation) || sourcePolicyReconfiguration(r.Operation)) && (full.Metadata[platformproducer.StaticIntentIDMetadata] != oldSources.StaticIntentArtifactID || full.Metadata[platformproducer.StaticIntentDigestMetadata] != oldSources.StaticIntentDigest || full.Metadata[platformproducer.DNSPolicyIDMetadata] != oldSources.DNSPolicyArtifactID || full.Metadata[platformproducer.DNSPolicyDigestMetadata] != oldSources.DNSPolicyDigest) {
			return ErrConflict
		}
		if membershipReconfiguration(r.Operation) {
			if err := validateMembershipBaseline(state, oldSources, full, release); err != nil {
				return err
			}
		}
		if sourcePolicyReconfiguration(r.Operation) {
			if err := validatePhysicalDNSGrayBaseline(state, oldSources, release, r.Operation); err != nil {
				return err
			}
		}
	}
	if r.Operation == "retire_dns_selector" {
		if err := validateProducerDNSRetirement(state, oldSources, a, full, keys); err != nil {
			return err
		}
	}
	lkg := verifiedPlatformLKGSnapshotFromState(state, model.PlatformArtifactKindReleaseSet, p.TargetScope, now, keys)
	if lkg == nil || lkg.ArtifactID != full.ID || lkg.ContentHash != full.ContentHash || lkg.VerificationEvidenceHash != r.VerificationEvidenceHash || lkg.VerifiedByReleaseID != release.ID && (r.Operation != "dns_availability_recovery" || !availabilityVerifiedRollbackBaseline(state, full, release, keys, now)) {
		return ErrConflict
	}
	return nil
}

// Take both scope locks before any mutable reads. This follows the same
// producer-before-target order as automatic publication and LKG verification.
func pgLockProducerReconfiguration(ctx context.Context, tx *sql.Tx, id string, req model.PlatformArtifactReleaseRequest) error {
	if req.ProducerReconfiguration == nil {
		return nil
	}
	a, err := pgGetPlatformArtifactForUpdate(ctx, tx, id, false)
	if err != nil {
		return err
	}
	if a.ID != id {
		return ErrInvalidInput
	}
	p, err := validateProducerReconfigurationRequest(a, req)
	if err != nil {
		return err
	}
	if err := pgLockPromotionScope(ctx, tx, a.ScopeKey, true); err != nil {
		return err
	}
	return pgLockPromotionScope(ctx, tx, p.TargetScope, true)
}

func (s *Store) pgProducerReconfiguration(ctx context.Context, tx *sql.Tx, a model.PlatformArtifact, req model.PlatformArtifactReleaseRequest) error {
	if req.ProducerReconfiguration == nil {
		return nil
	}
	p, err := validateProducerReconfigurationRequest(a, req)
	if err != nil {
		return err
	}
	state := &storeProjection{PlatformArtifacts: []model.PlatformArtifact{a}}
	r := req.ProducerReconfiguration
	for _, ref := range []model.PlatformPublicationPrecondition{r.PreviousPolicy, r.ServingFull} {
		artifact, err := pgGetPlatformArtifactForUpdate(ctx, tx, ref.ArtifactID, true)
		if err != nil {
			return err
		}
		release, err := pgGetPlatformArtifactRelease(ctx, tx, ref.ReleaseID, false)
		if err != nil {
			return err
		}
		state.PlatformArtifacts = append(state.PlatformArtifacts, artifact)
		state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, release)
	}
	if membershipReconfiguration(r.Operation) || sourcePolicyReconfiguration(r.Operation) {
		index := platformArtifactIndex(state.PlatformArtifacts, r.PreviousPolicy.ArtifactID)
		if index < 0 {
			return ErrConflict
		}
		previous, err := platformproducer.Decode(state.PlatformArtifacts[index])
		if err != nil {
			return ErrConflict
		}
		if err := pgLoadProducerMembershipInputs(ctx, tx, state, previous, p); err != nil {
			return err
		}
	}
	if r.Operation == maintenanceRecovery {
		read := stateDNSRouteSourceReader(state)
		active, err := read.release(r.PreviousPolicy.ReleaseID)
		if err != nil {
			return err
		}
		if err := pgLoadHostedFleetHandoff(ctx, tx, state, r.ServingFull.ArtifactID, active); err != nil {
			return err
		}
		prior, err := read.artifact(r.ServingFull.ArtifactID)
		if err != nil {
			return err
		}
		id, err := releaseSetMemberID(prior, model.PlatformArtifactKindDNSAnswerBundle)
		if err != nil {
			return err
		}
		dns, err := pgGetPlatformArtifactForUpdate(ctx, tx, id, true)
		if err != nil {
			return err
		}
		state.PlatformArtifacts = append(state.PlatformArtifacts, dns)
	}
	if r.Operation == "retire_dns_selector" {
		if err := pgLoadDNSRetirementBaseline(ctx, tx, state, r.ServingFull.ArtifactID); err != nil {
			return err
		}
	}
	laneKeys := []string{
		platformsafety.ReleaseLaneKey(a.ArtifactKind, a.ScopeKey, "shadow"),
		platformsafety.ReleaseLaneKey(a.ArtifactKind, a.ScopeKey, "gray"),
		platformsafety.ReleaseLaneKey(a.ArtifactKind, a.ScopeKey, "full"),
		platformsafety.ReleaseLaneKey(model.PlatformArtifactKindReleaseSet, p.TargetScope, "full"),
	}
	includeGray := membershipReconfiguration(r.Operation) || sourcePolicyReconfiguration(r.Operation) || cellLifecycle(r.Operation)
	if includeGray {
		laneKeys = append(laneKeys, platformsafety.ReleaseLaneKey(model.PlatformArtifactKindReleaseSet, p.TargetScope, "gray"))
	}
	for _, key := range laneKeys {
		lane, err := pgGetPlatformReleaseLaneForUpdate(ctx, tx, key)
		if err == ErrNotFound {
			continue
		}
		if err != nil {
			return err
		}
		state.PlatformReleaseLanes = append(state.PlatformReleaseLanes, lane)
		if includeGray && lane.ArtifactKind == model.PlatformArtifactKindReleaseSet && lane.ReleaseChannel == "gray" && lane.ActiveReleaseID != "" {
			gray, err := pgGetPlatformArtifactRelease(ctx, tx, lane.ActiveReleaseID, false)
			if err != nil {
				return err
			}
			state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, gray)
		}
	}
	if cellLifecycle(r.Operation) {
		if err := s.pgLoadCellLifecycle(ctx, tx, state, p, r); err != nil {
			return err
		}
	}
	if existing, found, err := pgGetPlatformArtifactReleaseByIdempotency(ctx, tx, platformsafety.ReleaseLaneKey(a.ArtifactKind, a.ScopeKey, "shadow"), req.IdempotencyKey); err != nil {
		return err
	} else if found {
		state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, existing)
	}
	lkg, err := pgGetPlatformLKGForUpdate(ctx, tx, model.PlatformArtifactKindReleaseSet, p.TargetScope)
	if err != nil {
		return err
	}
	if lkg != nil {
		state.PlatformLKGSnapshots = append(state.PlatformLKGSnapshots, *lkg)
		if r.Operation == "dns_availability_recovery" || dependencyReconfiguration(r.Operation) {
			original, err := pgGetPlatformArtifactRelease(ctx, tx, lkg.VerifiedByReleaseID, false)
			if err != nil {
				return err
			}
			if platformArtifactReleaseIndex(state.PlatformArtifactReleases, original.ID) < 0 {
				state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, original)
			}
			message, err := scanPlatformReleaseMessage(tx.QueryRowContext(ctx, `SELECT id, release_id, artifact_id, artifact_kind, scope_key, scope_json, generation, release_channel, message_type, created_at, expires_at, ack_count FROM fugue_platform_release_messages WHERE release_id=$1 AND message_type=$2 ORDER BY created_at ASC LIMIT 1`, r.ServingFull.ReleaseID, model.PlatformReleaseMessageTypeRollback))
			if err == nil {
				state.PlatformReleaseMessages = append(state.PlatformReleaseMessages, message)
			} else if err != ErrNotFound {
				return err
			}
		}
	}
	if dependencyReconfiguration(r.Operation) {
		if err := pgLoadDependencyReconfiguration(ctx, tx, state, p); err != nil {
			return err
		}
	}
	return validateProducerReconfiguration(state, a, req, s.platformArtifactSigningKeyring(), time.Now().UTC())
}
