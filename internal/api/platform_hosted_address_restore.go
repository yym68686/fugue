package api

import (
	"context"
	"fmt"
	"slices"
	"time"

	"fugue/internal/model"
	pc "fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

// A deployment setting opts into one exact historic declaration. No public
// route request (including preparation) can provide this publication authority.
func (s *Server) discoverHostedDeclarationRestore(ctx context.Context, policy platformproducer.Policy) (*pc.HostedDeclarationRestorePlan, model.PlatformArtifactRelease, error) {
	plan := s.hostedDeclarationRestore
	var empty model.PlatformArtifactRelease
	if plan == nil || policy.Mode != "serving" || policy.InputSource != "business-static-intent" ||
		policy.TargetScope != pc.GlobalScopeKey || policy.PublicationRole != "" {
		return nil, empty, nil
	}
	parent, full, found, err := s.store.GetActivePlatformArtifactWithReaderContext(ctx, model.PlatformArtifactKindReleaseSet, pc.GlobalScopeKey, model.PlatformArtifactReleaseChannelFull, nil)
	if err != nil || !found {
		return nil, empty, err
	}
	needsVerifiedFull := fmt.Errorf("shared DNS restore needs a newer verified full as its baseline")
	recovering := full.VerificationState != model.PlatformArtifactVerificationStateVerified
	if recovering {
		// An exact rollback may select the same signed artifact under a new,
		// not-yet-verified fence. Only prove this declaration is already present;
		// never use the rollback as a verified source to compile a restore.
		lkg, err := s.store.GetPlatformLKGContext(ctx, model.PlatformArtifactKindReleaseSet, pc.GlobalScopeKey)
		if err != nil {
			return nil, empty, err
		}
		if lkg == nil || lkg.ArtifactID != parent.ID || !platformsafety.EvaluatePlatformLKGSnapshot(*lkg, parent, s.bundleKeyring(), time.Now().UTC()).Pass {
			return nil, empty, needsVerifiedFull
		}
		verified, err := s.store.GetPlatformArtifactReleaseContext(ctx, lkg.VerifiedByReleaseID)
		if err != nil {
			return nil, empty, err
		}
		if !hostedRestoreExactRollback(parent, full, verified, plan.History.FencingToken) {
			return nil, empty, needsVerifiedFull
		}
	} else if full.FencingToken <= plan.History.FencingToken {
		return nil, empty, needsVerifiedFull
	}
	dns, err := consumerAssignmentChild(parent, model.PlatformArtifactKindDNSAnswerBundle, func(id string) (model.PlatformArtifact, error) {
		return s.store.GetPlatformArtifactContext(ctx, id)
	})
	if err != nil || s.store.VerifyPlatformArtifactIntegrity(parent) != nil || s.store.VerifyPlatformArtifactIntegrity(dns) != nil {
		return nil, empty, fmt.Errorf("shared DNS restore discovery lacks the verified current DNS child")
	}
	payload, err := pc.DecodeDNSArtifact(dns)
	if err != nil {
		return nil, empty, err
	}
	target, ok := pc.HostedExternalDNSSharedTarget(plan.Target, payload.Records, payload.ReadinessPlan)
	if !ok {
		return nil, empty, fmt.Errorf("shared DNS restore has no current external target")
	}
	if hostedRestoreDeclarationPresent(payload, target.Target, *plan) {
		if recovering {
			// Check the exact rollback message and recheck the lane head after
			// loading the artifacts. A moved head must be evaluated afresh.
			message, err := s.store.CurrentFullRollbackMessage(ctx, full)
			if err != nil {
				return nil, empty, err
			}
			if message == nil {
				return nil, empty, needsVerifiedFull
			}
		}
		// Idempotent after the first verified commit. Future compiles carry
		// custody from the active signed input, not from old history.
		return nil, empty, nil
	}
	if recovering {
		return nil, empty, needsVerifiedFull
	}
	return plan, full, nil
}

func hostedRestoreDeclarationPresent(payload pc.DNSArtifactPayload, target string, plan pc.HostedDeclarationRestorePlan) bool {
	return slices.ContainsFunc(payload.Records, func(r pc.DNSIntent) bool {
		return r.Hostname == target && r.Type == plan.Family && slices.Contains(r.Values, plan.Held.Address)
	})
}

// The caller has authenticated the historical verification through the
// signed LKG. On this branch a true result permits an absence-of-work check
// only; the normal producer and store gates still guard all publications.
func hostedRestoreExactRollback(parent model.PlatformArtifact, selected, verified model.PlatformArtifactRelease, historyFence int64) bool {
	matchesParent := func(r model.PlatformArtifactRelease) bool {
		return r.ArtifactKind == model.PlatformArtifactKindReleaseSet && r.ScopeKey == pc.GlobalScopeKey &&
			r.ReleaseChannel == model.PlatformArtifactReleaseChannelFull && r.ArtifactID == parent.ID &&
			r.Scope == parent.Scope && r.Generation == parent.Generation &&
			r.OverrideMode == model.PlatformArtifactOverrideModeNone && len(r.BypassedInvariants) == 0
	}
	return isProducedTraffic(selected) && selected.ID != "" && selected.ID != verified.ID &&
		selected.Status == model.PlatformArtifactReleaseStatusActive &&
		selected.VerificationState == model.PlatformArtifactVerificationStateServingUnverified &&
		selected.RollbackTargetGeneration == parent.Generation && selected.PinnedRollbackGeneration == parent.Generation &&
		verified.Status == model.PlatformArtifactReleaseStatusSuperseded &&
		verified.VerificationState == model.PlatformArtifactVerificationStateVerified && verified.VerifiedAt != nil &&
		verified.VerifiedLKGGeneration == parent.Generation &&
		verified.FencingToken > historyFence && selected.FencingToken > verified.FencingToken &&
		parent.Status == model.PlatformArtifactStatusValidated && parent.Generation != "" &&
		matchesParent(selected) && matchesParent(verified)
}

func (s *Server) compileHostedDeclarationRestore(ctx context.Context, policy platformproducer.Policy, authority, selected model.PlatformArtifactRelease,
	holds []pc.HostedAddressHold, req pc.CompileRequest, plan pc.HostedDeclarationRestorePlan) (pc.CompileResult, pc.PreviousTrafficPublicationReference, error) {
	var empty pc.CompileResult
	var noRef pc.PreviousTrafficPublicationReference
	source, err := s.readHostedAddressSource(ctx, policy, authority, holds)
	if err != nil {
		return empty, noRef, err
	}
	if source.Publication.ReleaseID != selected.ID || source.Publication.ReleaseSetID != selected.ArtifactID || source.Publication.FencingToken != selected.FencingToken {
		return empty, noRef, fmt.Errorf("shared DNS restore lost the current full before compilation")
	}
	history, err := s.store.ReadHostedDeclarationHistory(ctx, plan)
	if err != nil {
		return empty, noRef, err
	}
	result, err := pc.CompileHostedDeclarationRestore(req, source, plan, history)
	return result, source.Publication, err
}
