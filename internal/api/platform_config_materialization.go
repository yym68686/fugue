package api

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/runtimeobservation"
	"fugue/internal/store"
)

type platformConfigStoredInputs struct {
	Intent model.PlatformArtifact
	Policy model.PlatformArtifact
}

type platformConfigReferenceError struct{ reason string }

type platformCompilationSource struct {
	PolicyReleaseID    string
	SourceDigest       string
	StaticIntentID     string
	StaticIntentDigest string
	DNSPolicyID        string
	DNSPolicyDigest    string
	// Never decoded from runtime Facts or HTTP. Bound by the producer after
	// its independent verified-full selection, then checked again on serving.
	hostedSource       platformconfig.PreviousTrafficPublicationReference
	hostedClaim        string
	isolatedInput      string
	offlinePredecessor model.PlatformPublicationPrecondition
	appVersion         string
}

func (err *platformConfigReferenceError) Error() string { return err.reason }

// materializePlatformCompilation persists deterministic compiler output without
// touching release lanes or LKG. Existing inputs are retained verbatim on replay.
// An interrupted write may leave immutable drafts; a retry ensures the same
// identities and validates the complete parent before returning success.
func (s *Server) materializePlatformCompilation(ctx context.Context, compiled platformconfig.CompileResult, principal model.Principal, inputs *platformConfigStoredInputs, sources ...platformCompilationSource) (response platformConfigCompileResponse, resultErr error) {
	ctx = runtimeobservation.WithDatabaseOperation(ctx, "platform-compilation")
	started, phaseStarted, phase := time.Now(), time.Now(), "validate_source"
	durations := map[string]int64{}
	advance := func(next string) {
		durations[phase] += time.Since(phaseStarted).Milliseconds()
		phase, phaseStarted = next, time.Now()
	}
	defer func() {
		durations[phase] += time.Since(phaseStarted).Milliseconds()
		if s.log != nil && (resultErr != nil || time.Since(started) > 10*time.Second) {
			s.log.Printf("platform compilation storage timing scope=%s phase=%s elapsed_ms=%d durations_ms=%v error=%v", compiled.ReleaseSet.Scope, phase, time.Since(started).Milliseconds(), durations, resultErr)
		}
	}()
	if binding, present := compiled.InputSnapshot.Facts["configuration_producer"]; present {
		raw, ok := binding.(map[string]any)
		if !ok || len(raw) != 2 && len(raw) != 4 && len(raw) != 6 {
			return platformConfigCompileResponse{}, store.ErrInvalidInput
		}
		policyID, idOK := raw["policy_release_id"].(string)
		digest, digestOK := raw["source_digest"].(string)
		if !idOK || !digestOK || policyID == "" || !strings.HasPrefix(digest, "sha256:") || len(digest) != 71 {
			return platformConfigCompileResponse{}, store.ErrInvalidInput
		}
		decoded, err := hex.DecodeString(digest[7:])
		if err != nil || hex.EncodeToString(decoded) != digest[7:] {
			return platformConfigCompileResponse{}, store.ErrInvalidInput
		}
		source := platformCompilationSource{PolicyReleaseID: policyID, SourceDigest: digest}
		if len(raw) >= 4 {
			id, idOK := raw["static_intent_artifact_id"].(string)
			d, dOK := raw["static_intent_digest"].(string)
			if !idOK || id == "" || !dOK || !platformproducer.ValidDigest(d) {
				return platformConfigCompileResponse{}, store.ErrInvalidInput
			}
			source.StaticIntentID, source.StaticIntentDigest = id, d
		}
		if len(raw) == 6 {
			id, ok := raw["dns_policy_artifact_id"].(string)
			d, dok := raw["dns_policy_digest"].(string)
			if !ok || id == "" || !dok || !platformproducer.ValidDigest(d) {
				return platformConfigCompileResponse{}, store.ErrInvalidInput
			}
			source.DNSPolicyID, source.DNSPolicyDigest = id, d
		}
		if len(sources) == 0 {
			sources = append(sources, source)
		} else {
			bindingOnly := sources[0]
			bindingOnly.hostedSource = platformconfig.PreviousTrafficPublicationReference{}
			bindingOnly.hostedClaim = ""
			bindingOnly.isolatedInput = ""
			bindingOnly.offlinePredecessor = model.PlatformPublicationPrecondition{}
			bindingOnly.appVersion = ""
			if bindingOnly != source {
				return platformConfigCompileResponse{}, store.ErrConflict
			}
		}
	} else if len(sources) > 0 {
		return platformConfigCompileResponse{}, store.ErrInvalidInput
	}
	if len(sources) > 1 || len(sources) == 1 && (sources[0].PolicyReleaseID == "" || sources[0].SourceDigest == "") {
		return platformConfigCompileResponse{}, store.ErrInvalidInput
	}
	if err := ctx.Err(); err != nil {
		return platformConfigCompileResponse{}, err
	}
	if raw, ok := compiled.InputSnapshot.Facts[store.HostedSuccessorMetadata]; ok || len(sources) == 1 && sources[0].hostedClaim != "" {
		value, typed := raw.(string)
		if !typed || value == "" || len(sources) != 1 || sources[0].hostedClaim != value || len(compiled.InputSnapshot.HostedAddressReservations) == 0 {
			return platformConfigCompileResponse{}, store.ErrConflict
		}
	}
	if rs := compiled.InputSnapshot.HostedAddressReservations; len(rs) != 0 {
		ref, digest, e := platformconfig.HostedAddressAuthority(compiled.DNSArtifact)
		parentRef, parentDigest, pe := platformconfig.HostedAddressAuthority(compiled.ReleaseArtifact)
		expected, de := platformconfig.Digest(rs)
		if e != nil || pe != nil || de != nil || ref == nil || parentRef == nil || *ref != *parentRef || expected != digest || digest != parentDigest ||
			principal.ActorType != model.ActorTypeBootstrap || principal.ActorID != platformproducer.Actor || len(sources) != 1 || sources[0].StaticIntentID == "" || sources[0].DNSPolicyID == "" || sources[0].hostedSource != *ref {
			return platformConfigCompileResponse{}, store.ErrConflict
		}
		for _, r := range rs {
			if r.Source != *ref {
				return platformConfigCompileResponse{}, store.ErrConflict
			}
		}
	}
	if err := s.validateCellDNSCompilation(compiled); err != nil {
		return platformConfigCompileResponse{}, err
	}
	if err := s.validateRetainedTrafficCompilation(ctx, compiled); err != nil {
		return platformConfigCompileResponse{}, err
	}
	advance("compiler_input")
	if err := s.store.EnsurePlatformCompilationInputsContext(runtimeobservation.WithDatabaseOperation(ctx, "compiler-input-persist"), compiled); err != nil {
		return platformConfigCompileResponse{}, err
	}
	artifacts := []*model.PlatformArtifact{&compiled.RouteArtifact, &compiled.DNSArtifact, &compiled.TLSArtifact}
	if compiled.ReleaseSet.PublicationRole == platformconfig.PublicationRoleCellRoutes {
		artifacts = []*model.PlatformArtifact{&compiled.RouteArtifact, &compiled.TLSArtifact}
	}
	if compiled.ReleaseSet.PublicationRole == platformconfig.PublicationRoleCellDNS {
		artifacts = []*model.PlatformArtifact{&compiled.DNSArtifact}
	}
	validation := model.PlatformArtifactValidationResult{
		Name: "platform_config.compiler", Pass: true,
		Severity: model.RobustnessSeverityBlockPublish,
		Message:  "deterministic platform configuration compiler passed",
		Evidence: map[string]string{
			"intent_digest": compiled.Lineage.IntentDigest, "policy_digest": compiled.Lineage.PolicyDigest,
			"compiler_version": compiled.Lineage.CompilerVersion,
		},
	}
	parentValidation := model.PlatformArtifactValidationResult{
		Name: "platform_config.release_set", Pass: true,
		Severity: model.RobustnessSeverityBlockPublish,
		Message:  "route, DNS, and TLS artifacts are bound to one immutable release set",
	}
	if inputs == nil {
		artifacts = append([]*model.PlatformArtifact{&compiled.IntentArtifact, &compiled.PolicyArtifact}, artifacts...)
	} else {
		compiled.IntentArtifact, compiled.PolicyArtifact = inputs.Intent, inputs.Policy
		validation.Name, validation.Message = "platform_config.artifact_replay", "deterministic artifact replay passed"
		validation.Evidence = map[string]string{"intent_artifact": inputs.Intent.ID, "policy_artifact": inputs.Policy.ID}
		parentValidation.Name, parentValidation.Message = "platform_config.release_set_replay", "deterministic release set replay passed"
	}
	for _, artifact := range artifacts {
		if err := ctx.Err(); err != nil {
			return platformConfigCompileResponse{}, err
		}
		artifact.CreatedByType, artifact.CreatedByID = strings.TrimSpace(principal.ActorType), strings.TrimSpace(principal.ActorID)
		advance(artifact.ArtifactKind + ".creator")
		if err := s.preservePlatformArtifactCreator(artifact); err != nil {
			return platformConfigCompileResponse{}, err
		}
		advance(artifact.ArtifactKind + ".ensure")
		stored, _, err := s.store.EnsurePlatformArtifact(*artifact)
		if err != nil {
			return platformConfigCompileResponse{}, err
		}
		advance(artifact.ArtifactKind + ".validate")
		validated, err := s.store.ValidatePlatformArtifact(stored.ID, []model.PlatformArtifactValidationResult{validation})
		if err != nil {
			return platformConfigCompileResponse{}, err
		}
		*artifact = validated
	}
	if err := ctx.Err(); err != nil {
		return platformConfigCompileResponse{}, err
	}
	compiled.ReleaseSet.ArtifactIDs = []string{compiled.RouteArtifact.ID, compiled.DNSArtifact.ID, compiled.TLSArtifact.ID}
	if compiled.ReleaseSet.PublicationRole == platformconfig.PublicationRoleCellRoutes {
		compiled.ReleaseSet.ArtifactIDs = []string{compiled.RouteArtifact.ID, compiled.TLSArtifact.ID}
	}
	if compiled.ReleaseSet.PublicationRole == platformconfig.PublicationRoleCellDNS {
		compiled.ReleaseSet.ArtifactIDs = []string{compiled.DNSArtifact.ID}
	}
	advance("parent_build")
	parent := platformconfig.BuildReleaseSetArtifact(compiled.ReleaseSet, compiled.ReleaseSet.ArtifactIDs, time.Now().UTC())
	for _, k := range []string{platformconfig.HostedAddressReservationsDigestMetadata, platformconfig.HostedAddressSourceMetadata, platformconfig.HostedDeclarationRestoreMetadata, platformconfig.HostedFleetHandoffMetadata} {
		if value, ok := compiled.ReleaseArtifact.Metadata[k]; ok {
			parent.Metadata[k] = value
		}
	}
	if digest := compiled.ReleaseArtifact.Metadata[platformconfig.QualityEvidenceDigestMetadata]; digest != "" {
		parent.Metadata[platformconfig.QualityEvidenceDigestMetadata] = digest
	}
	if len(sources) == 1 {
		parent.Metadata[platformproducer.PolicyReleaseMetadata] = sources[0].PolicyReleaseID
		if binding := sources[0].appVersion; binding != "" {
			parent.Metadata[platformconfig.AppVersionPublicationMetadata] = binding
			if _, err := platformconfig.AppVersionPublicationFromArtifact(parent); err != nil ||
				principal.ActorType != model.ActorTypeBootstrap || principal.ActorID != platformproducer.Actor {
				return platformConfigCompileResponse{}, store.ErrConflict
			}
		}
		if sources[0].hostedClaim != "" {
			parent.Metadata[store.HostedSuccessorMetadata] = sources[0].hostedClaim
		}
		parent.Metadata[platformproducer.SourceDigestMetadata] = sources[0].SourceDigest
		if pin := sources[0].offlinePredecessor; pin != (model.PlatformPublicationPrecondition{}) {
			raw, err := json.Marshal(pin)
			if err != nil {
				return platformConfigCompileResponse{}, err
			}
			parent.Metadata[platformproducer.OfflinePredecessorMetadata] = string(raw)
		}
		if key := sources[0].isolatedInput; key != "" {
			if !platformproducer.ValidDigest(key) || sources[0].hostedClaim != "" {
				return platformConfigCompileResponse{}, store.ErrInvalidInput
			}
			parent.Metadata[isolatedBaselineInput] = key
		}
		if sources[0].StaticIntentID != "" {
			parent.Metadata[platformproducer.StaticIntentIDMetadata] = sources[0].StaticIntentID
			parent.Metadata[platformproducer.StaticIntentDigestMetadata] = sources[0].StaticIntentDigest
		}
		if sources[0].DNSPolicyID != "" {
			parent.Metadata[platformproducer.DNSPolicyIDMetadata] = sources[0].DNSPolicyID
			parent.Metadata[platformproducer.DNSPolicyDigestMetadata] = sources[0].DNSPolicyDigest
			if err := pinOfflineRecoveryEvidence(&parent, compiled.InputSnapshot); err != nil {
				return platformConfigCompileResponse{}, err
			}
		}
	}
	parent.CreatedByType, parent.CreatedByID = strings.TrimSpace(principal.ActorType), strings.TrimSpace(principal.ActorID)
	advance("parent_creator")
	if err := s.preservePlatformArtifactCreator(&parent); err != nil {
		return platformConfigCompileResponse{}, err
	}
	advance("parent_ensure")
	parent, _, err := s.store.EnsurePlatformArtifact(parent)
	if err != nil {
		return platformConfigCompileResponse{}, err
	}
	advance("parent_references")
	if result := s.validateReleaseSetReferences(parent); !result.Pass {
		return platformConfigCompileResponse{}, &platformConfigReferenceError{result.Message}
	}
	advance("parent_validate")
	compiled.ReleaseArtifact, err = s.store.ValidatePlatformArtifact(parent.ID, []model.PlatformArtifactValidationResult{parentValidation})
	if err != nil {
		return platformConfigCompileResponse{}, err
	}
	if inputs == nil {
		s.appendAudit(principal, "platform_config.compiled", "platform_release_set", compiled.ReleaseSet.Generation, "", map[string]string{
			"intent_digest": compiled.Lineage.IntentDigest, "policy_digest": compiled.Lineage.PolicyDigest,
			"compiler_version": compiled.Lineage.CompilerVersion, "release_artifact": compiled.ReleaseArtifact.ID,
		})
	}
	return platformConfigCompileResponse{
		Lineage: compiled.Lineage, ReleaseSet: compiled.ReleaseSet,
		IntentArtifact: compiled.IntentArtifact, PolicyArtifact: compiled.PolicyArtifact,
		RouteArtifact: compiled.RouteArtifact, DNSArtifact: compiled.DNSArtifact,
		TLSArtifact: compiled.TLSArtifact, ReleaseArtifact: compiled.ReleaseArtifact,
	}, nil
}
