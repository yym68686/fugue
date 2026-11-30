package api

import (
	"context"
	"errors"
	"time"

	"fugue/internal/model"
	pc "fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/hostedpaths"
	"fugue/internal/store"
)

func (s *Server) pendingHostWorker(ctx context.Context, scope string) (func(platformproducer.Policy, model.PlatformArtifactRelease), func()) {
	inputs := hostedpaths.PendingInputs{
		ReadWakeHint: s.store.HostedPathWakeHint,
		OpenObservation: func(ctx context.Context) func() {
			return s.platformProducerRuntime().Worker(ctx, scope)
		},
		Capture: func(ctx context.Context, job hostedpaths.Job) error {
			return s.captureHostOffersWhilePending(ctx, scope, job)
		},
	}
	if s.log != nil {
		inputs.ReportReadFailure = func(err error) {
			s.log.Printf("independent host scheduling input unavailable: %v", err)
		}
		inputs.ReportDeferred = func(job hostedpaths.Job, err error) {
			s.log.Printf("independent host capture pending policy_release=%s error=%v", job.Authority.ID, err)
		}
	}
	return s.hostedCaptureGate.StartPending(ctx, scope, inputs)
}

// This lane only writes the existing host draft/selection protocol. It has
// no call to materialize, stage, release, or verify a global publication.
// The pending gray is never its compiler input or evidence.
func (s *Server) captureHostOffersWhilePending(parent context.Context, scope string, j hostedpaths.Job) (resultErr error) {
	ctx, cancel := context.WithTimeout(parent, 7*time.Minute)
	defer cancel()
	if !hostedpaths.CaptureAllowed(scope, j.Policy) {
		return nil
	}
	a, release, ok, e := s.store.GetActivePlatformArtifact(model.PlatformArtifactKindPolicySnapshot, scope, "shadow")
	if e != nil || !ok {
		return e
	}
	if release.ID != j.Authority.ID || release.FencingToken != j.Authority.FencingToken || release.ArtifactID != a.ID || a.Status != model.PlatformArtifactStatusValidated || s.store.VerifyPlatformArtifactIntegrity(a) != nil {
		return store.ErrConflict
	}
	p, e := platformproducer.Decode(a)
	if e != nil || !hostedpaths.CaptureAllowed(scope, p) {
		return e
	}
	pin := model.PlatformPublicationPrecondition{ArtifactID: a.ID, ContentHash: a.ContentHash, ReleaseID: release.ID, FencingToken: release.FencingToken}
	deferred, e := s.store.ProducerInputDeferred(ctx, scope, pin)
	if e != nil || deferred {
		return e
	}
	defer s.platformProducerRuntime().Input(scope)()
	if admit := s.captureAdmission(); admit != nil {
		finish, deferred, e := admit(ctx, scope, pin)
		if e != nil || deferred {
			return e
		}
		if finish == nil {
			return errors.New("independent host capture lacks its admission handle")
		}
		defer func() {
			done, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer stop()
			resultErr = errors.Join(resultErr, finish(done))
		}()
	}
	capture, cancelCapture := context.WithTimeout(ctx, 5*time.Minute)
	projection, e := s.capturePlatformIntentForProducer(capture, platformProducerPrincipal(), p)
	captureErr := capture.Err()
	cancelCapture()
	if e != nil {
		return e
	}
	if captureErr != nil {
		return captureErr
	}
	if projection.Intent.Scope != p.TargetScope || projection.Policy.Scope != p.TargetScope {
		return store.ErrConflict
	}
	s.reconcileHostedWithdrawals(ctx, p, release, projection)
	h, e := s.discoverHostedCapture(p, projection)
	if e != nil || h.phase == "" {
		return e
	}
	source, e := s.readHostedAddressSourceWith(ctx, p, release, projection.hostedAddressHolds, s.observeHostedDraftBase)
	if e != nil {
		return e
	}
	if source.Publication.ReleaseID != h.selected.ID || source.Publication.FencingToken != h.selected.FencingToken || source.Publication.ReleaseSetID != h.selected.ArtifactID {
		return store.ErrConflict
	}
	req := pc.CompileRequest{OmitOriginalInput: s.compilerInputOmitOriginal, Intent: projection.Intent, Policy: projection.Policy, RuntimeSnapshot: projection.RuntimeSnapshot}
	compiled, scoped, e := pc.CompileHostedPathWithCapture(req, source)
	if e != nil || scoped == nil {
		return e
	}
	return s.recordPathOffers(ctx, release, source, compiled, scoped)
}

func (s *Server) recordPathOffers(ctx context.Context, authority model.PlatformArtifactRelease, source pc.HostedAddressSource, compiled pc.CompileResult, scoped *pc.HostedTransitionCapture) error {
	proposalCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	ids, result := s.store.EnsureCompiledHostedPathProposals(proposalCtx, source, compiled, scoped)
	cancel()
	if s.log != nil {
		s.log.Printf("hosted path compiler proposals policy_release=%s base_release=%s ids=%v error=%v", authority.ID, source.Publication.ReleaseID, ids, result)
	}
	offerCtx, done := context.WithTimeout(ctx, 30*time.Second)
	defer done()
	for _, id := range ids {
		if e := offerCtx.Err(); e != nil {
			return errors.Join(result, e)
		}
		sequence, e := s.store.OfferCompiledHostedPreparation(offerCtx, source, id, func(in store.ProjectHostRouteInputs, p pc.HostedScopeProposal) (string, string, error) {
			b, err := matchHostedProjectIntent(in, p)
			if err != nil || b.Direction != "forward" {
				return "", "", errors.Join(store.ErrConflict, err)
			}
			return b.OwnerDigest, b.PathDigest, nil
		})
		if s.log != nil {
			s.log.Printf("hosted path preparation offer draft=%s sequence=%d error=%v", id, sequence, e)
		}
		result = errors.Join(result, e)
	}
	return result
}
