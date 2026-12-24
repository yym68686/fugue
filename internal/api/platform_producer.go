package api

import (
	"context"
	"errors"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/hostedpaths"
	"fugue/internal/platformproducer/materialization"
	"fugue/internal/platformsafety"
	"fugue/internal/store"
)

func platformProducerPrincipal() model.Principal {
	return platformproducer.Principal()
}

// One existing store advisory lock elects the producer. Policy and target CAS
// checks still run in the publication transaction: leadership is not authority.
func (s *Server) StartBackgroundPlatformConfiguration(ctx context.Context) {
	if s == nil || s.store == nil {
		return
	}
	s.producerCapture.Start()
	defer s.platformProducerRuntime().Manager()()
	// Registered participants close only after scope workers have returned.
	// Loss of the leader-lock connection is not evidence of that return.
	defer s.closePlatformProducerCaptureParticipant(ctx)
	scheduler := platformproducer.Scheduler{
		Log:           s.log,
		ListScopes:    s.store.ListPlatformProducerScopes,
		WithScopeLock: s.store.WithPlatformProducerScope,
		CurrentPolicyRelease: func(scope string) (string, error) {
			_, release, _, err := s.store.GetActivePlatformArtifact(model.PlatformArtifactKindPolicySnapshot, scope, "shadow")
			return release.ID, err
		},
		Reconcile: func(ctx context.Context, scope string, capture platformproducer.PendingHostCapture) (time.Duration, error) {
			return s.reconcilePlatformConfigurationScope(ctx, scope, nil, capture)
		},
		StartPendingCapture: s.pendingHostWorker,
		TrackScope:          s.platformProducerRuntime().Worker,
		RunOfflineRecovery:  s.runOfflineEdgeRecovery,
	}
	scheduler.Run(ctx)
}

func (s *Server) reconcilePlatformConfiguration(ctx context.Context) (time.Duration, error) {
	return s.reconcilePlatformConfigurationWithCapture(ctx, nil)
}

func (s *Server) reconcilePlatformConfigurationWithCapture(ctx context.Context, capture func(context.Context, model.Principal) (platformIntentProjectionResponse, error)) (time.Duration, error) {
	return s.reconcilePlatformConfigurationScope(ctx, platformproducer.Scope, capture)
}

func (s *Server) reconcilePlatformConfigurationScope(ctx context.Context, scope string, capture func(context.Context, model.Principal) (platformIntentProjectionResponse, error), pending ...func(platformproducer.Policy, model.PlatformArtifactRelease)) (interval time.Duration, resultErr error) {
	s.producerCapture.Start()
	interval = 30 * time.Second
	started, phaseStarted, phase := time.Now(), time.Now(), "load_policy"
	phaseDurations := map[string]int64{}
	decision := "policy_or_pending"
	advance := func(next string) {
		phaseDurations[phase] += time.Since(phaseStarted).Milliseconds()
		phase, phaseStarted = next, time.Now()
	}
	defer func() {
		phaseDurations[phase] += time.Since(phaseStarted).Milliseconds()
		if s.log != nil && (resultErr != nil || time.Since(started) > 30*time.Second) {
			s.log.Printf("platform configuration producer phase timing scope=%s phase=%s elapsed_ms=%d durations_ms=%v decision=%s error=%v", scope, phase, time.Since(started).Milliseconds(), phaseDurations, decision, resultErr)
		}
	}()
	if err := ctx.Err(); err != nil {
		return interval, err
	}
	policyArtifact, authority, found, err := s.store.GetActivePlatformArtifact(model.PlatformArtifactKindPolicySnapshot, scope, "shadow")
	if err != nil || !found {
		return interval, err
	}
	policy, err := platformproducer.Decode(policyArtifact)
	if err != nil || policyArtifact.Status != model.PlatformArtifactStatusValidated || s.store.VerifyPlatformArtifactIntegrity(policyArtifact) != nil {
		return interval, fmt.Errorf("signed producer policy unavailable")
	}
	interval = time.Duration(policy.IntervalSeconds) * time.Second
	if policy.Mode == "paused" {
		return interval, nil
	}
	if policy.Mode == "serving" {
		advance("reconcile_pending")
		handled, err := s.reconcilePendingProducedTraffic(ctx, policy, authority)
		if err != nil {
			return interval, err
		}
		if handled {
			if len(pending) == 1 && pending[0] != nil && hostedpaths.CaptureAllowed(scope, policy) {
				pending[0](policy, authority)
			}
			decision = "pending_observation"
			advance("refresh_pending_quality")
			return interval, s.refreshPendingProducerQuality(ctx, policy)
		}
		if policy.Serving.SinglePublication {
			done, err := s.store.HasVerifiedProducerPublication(policy.TargetScope, authority.ID)
			if err != nil || done {
				return interval, err
			}
		}
	}
	principal := platformProducerPrincipal()
	advance("read_previous")
	current, previous, haveCurrent, err := s.store.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, policy.TargetScope, "shadow")
	if err != nil {
		return interval, err
	}
	owned := haveCurrent && previous.ReleasedByType == model.ActorTypeBootstrap && previous.ReleasedByID == platformproducer.Actor && current.Metadata[platformproducer.PolicyReleaseMetadata] == authority.ID
	if owned && policy.Mode == "serving" && time.Since(previous.ReleasedAt) < time.Duration(policy.Serving.RolloutTimeoutSeconds)*time.Second {
		// Retry the exact shadow before replacing the assignment its newly
		// arrived executable-reader ACKs authenticate.
		handled, err := s.resumeProducedShadow(ctx, policy, authority, current)
		if handled || err != nil {
			if handled && err == nil && len(pending) == 1 && pending[0] != nil && hostedpaths.CaptureAllowed(scope, policy) {
				pending[0](policy, authority)
			}
			decision = "resume_shadow"
			return interval, err
		}
	}
	if owned && policy.Mode != "serving" {
		// Complete a prior publication interrupted before expectation preparation.
		if _, err := s.preparePlatformReleaseSetConsumers(ctx, principal, current, previous); err != nil {
			return interval, err
		}
	}
	// Keep pending safety recovery, timeout, no-new-input quality observation
	// and interrupted shadow preparation above this new-input-only boundary.
	// A ticket covers the entire capture/compile/persist/publication attempt.
	// Track this boundary even when durable admission is not installed. A
	// canceled worker remains observable until its entire function returns.
	advance("read_input_deferral")
	deferred, err := s.store.ProducerInputDeferred(ctx, scope, model.PlatformPublicationPrecondition{ArtifactID: policyArtifact.ID, ContentHash: policyArtifact.ContentHash, ReleaseID: authority.ID, FencingToken: authority.FencingToken})
	if err != nil {
		return interval, errors.Join(err, s.refreshPendingProducerQuality(ctx, policy))
	}
	if deferred {
		decision = "new_input_deferred"
		return interval, s.refreshPendingProducerQuality(ctx, policy)
	}
	if scope == platformproducer.Scope {
		_, done, acquired := s.hostedCaptureGate.Enter(ctx, false)
		if !acquired {
			decision = "returning_from_host_only_capture"
			return 30 * time.Second, s.refreshPendingProducerQuality(ctx, policy)
		}
		defer done()
	}
	defer s.platformProducerRuntime().Input(scope)()
	if admit := s.captureAdmission(); admit != nil {
		advance("admit_new_input")
		finish, deferred, err := admit(ctx, scope, model.PlatformPublicationPrecondition{ArtifactID: policyArtifact.ID, ContentHash: policyArtifact.ContentHash, ReleaseID: authority.ID, FencingToken: authority.FencingToken})
		if err != nil {
			return interval, err
		}
		if deferred {
			decision = "new_input_deferred"
			return interval, s.refreshPendingProducerQuality(ctx, policy)
		}
		if finish == nil {
			return interval, fmt.Errorf("producer capture admission missing completion handle")
		}
		defer func() {
			exitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			resultErr = errors.Join(resultErr, finish(exitCtx))
		}()
	}
	// A business capture can itself require the old full to have converged.
	// Do the independent, membership-only attempt before that dependency.
	advance("discover_offline_consumer_contraction")
	contraction, provenance, err := s.prepareOfflineContraction(ctx, policy, authority)
	if err != nil {
		return interval, err
	}
	if contraction != nil {
		decision = "offline_consumer_contraction"
		return interval, s.persistProducedCompilation(ctx, policy, authority, previous, principal, *contraction, provenance, "", advance)
	}
	if scope == platformproducer.Scope && capture == nil {
		advance("app_version_candidate")
		if compiled, source := s.prepareProducedAppVersion(ctx, policy, authority); compiled != nil {
			decision = "app_version_candidate"
			err := s.persistProducedCompilation(ctx, policy, authority, previous, principal, *compiled, source, "", advance)
			// A published shadow must have a chance to receive its own ACKs.
			// The next pass either resumes that exact parent or falls back.
			if err == nil || ctx.Err() != nil || store.PlatformReleaseFailureStage(err) != store.PlatformReleaseStageTrafficCapabilityPending {
				return interval, err
			}
			return interval, nil
		}
	}
	// Runtime capture includes several independently bounded network probes.
	// Neither a new phase nor a new deadline renews evidence timestamps or
	// relaxes policy, integrity, convergence or LKG checks.
	captureCtx, cancelCapture := context.WithTimeout(ctx, 5*time.Minute)
	defer cancelCapture()
	var projection platformIntentProjectionResponse
	var dnsRequest platformconfig.CompileRequest
	advance("capture_inputs")
	if policy.InputSource == platformproducer.DNSProducerInputSource {
		dnsRequest, err = s.captureDNSProducer(captureCtx, policy)
		projection.Intent, projection.Policy, projection.RuntimeSnapshot = dnsRequest.Intent, dnsRequest.Policy, dnsRequest.RuntimeSnapshot
	} else if capture != nil {
		projection, err = capture(captureCtx, principal)
	} else {
		projection, err = s.capturePlatformIntentForProducer(captureCtx, principal, policy)
	}
	if err != nil {
		return interval, err
	}
	if err := captureCtx.Err(); err != nil {
		return interval, err
	}
	cancelCapture()
	if scope == platformproducer.Scope && policy.Mode == "serving" {
		s.reconcileSiteWithdrawal(ctx)
	}
	s.reconcileHostedWithdrawals(ctx, policy, authority, projection)
	s.rememberProducerQualityPlan(policy, projection)
	advance("source_digest")
	captured := platformconfig.CompileRequest{
		OmitOriginalInput: s.compilerInputOmitOriginal, Intent: projection.Intent,
		Policy: projection.Policy, RuntimeSnapshot: projection.RuntimeSnapshot,
		PreviousTrafficPublication: dnsRequest.PreviousTrafficPublication,
	}
	compiler, sourceDigest, err := platformproducer.CompilationFingerprint(policy, authority.ID, captured, dnsRequest)
	if err != nil {
		return interval, err
	}
	hosted, err := s.discoverHostedCapture(policy, projection)
	if err != nil {
		return interval, err
	}
	handoff := hosted.producer != "" && hosted.producer != authority.ID
	var restore *platformconfig.HostedDeclarationRestorePlan
	var restoreBase model.PlatformArtifactRelease
	if !handoff {
		restore, restoreBase, err = s.discoverHostedDeclarationRestore(ctx, policy)
		if err != nil {
			return interval, err
		}
	}
	ordinaryOffers := hosted.ordinaryPathOffers()
	sourceDigest, err = hosted.sourceDigest(sourceDigest)
	if handoff && err == nil {
		sourceDigest, err = platformconfig.Digest([]any{platformconfig.HostedFleetHandoffMetadata, sourceDigest, hosted.selected.ID})
		ordinaryOffers = false
	}
	if err != nil {
		return interval, err
	}
	if restore != nil {
		sourceDigest, err = platformconfig.Digest([]any{platformconfig.HostedDeclarationRestoreMetadata, sourceDigest, restoreBase.ID, restore})
		if err != nil {
			return interval, err
		}
		ordinaryOffers = false // don't keep resubmitting a failed restore
	}
	var failed bool
	if policy.Mode == "serving" {
		failed, err = s.producedSourcePreviouslyFailed(policy.TargetScope, authority.ID, sourceDigest)
		if err != nil || (failed && !ordinaryOffers) {
			return interval, err
		}
	}
	unchanged := owned && current.Metadata[platformproducer.SourceDigestMetadata] == sourceDigest && time.Since(previous.ReleasedAt) < time.Duration(policy.RefreshSeconds)*time.Second
	if unchanged && !ordinaryOffers {
		decision = "unchanged_source"
		if policy.Mode == "serving" {
			// A rejected older candidate must not block capturing a corrected
			// source. Prepare only the candidate we are about to reuse, after
			// checking the durable failed-source marker.
			if _, err := s.preparePlatformReleaseSetConsumers(ctx, principal, current, previous); err != nil {
				return interval, err
			}
			return interval, s.stageProducedTraffic(ctx, policy, authority, current)
		}
		if s.log != nil {
			s.log.Printf("platform configuration producer unchanged policy_release=%s release=%s source_digest=%s", authority.ID, previous.ID, sourceDigest)
		}
		return interval, nil
	}
	decision = "initial_publication"
	if owned {
		decision = "source_changed"
		if current.Metadata[platformproducer.SourceDigestMetadata] == sourceDigest {
			decision = "refresh_due"
		}
	}
	req, err := platformproducer.BindCompilationInput(policy, authority.ID, sourceDigest, captured)
	if err != nil {
		return interval, err
	}
	advance("compile")
	var compiled platformconfig.CompileResult
	provenance = platformCompilationSource{PolicyReleaseID: authority.ID, SourceDigest: sourceDigest, StaticIntentID: policy.StaticIntentArtifactID, StaticIntentDigest: policy.StaticIntentDigest, DNSPolicyID: policy.DNSPolicyArtifactID, DNSPolicyDigest: policy.DNSPolicyDigest}
	if handoff {
		advance("compile_hosted_fleet_handoff")
		source, e := s.readHostedAddressSourceFor(ctx, policy, authority, projection.hostedAddressHolds, s.observeRetainedTrafficSource, true, nil)
		if e != nil {
			return interval, fmt.Errorf("hosted fleet handoff base unavailable: %w", e)
		}
		if source.Publication.ReleaseID != hosted.selected.ID || source.Publication.FencingToken != hosted.selected.FencingToken || source.Publication.ReleaseSetID != hosted.selected.ArtifactID {
			return interval, fmt.Errorf("hosted fleet handoff base changed before compilation")
		}
		compiled, err = platformconfig.CompileHostedFleetHandoff(req, source)
		provenance.HostedSource = source.Publication
	} else if restore != nil {
		advance("compile_hosted_declaration_restore")
		compiled, provenance.HostedSource, err = s.compileHostedDeclarationRestore(ctx, policy, authority, restoreBase, projection.hostedAddressHolds, req, *restore)
	} else if hosted.phase == "" {
		compiled, err = platformconfig.Compile(req)
	} else {
		source, e := s.readHostedAddressSource(ctx, policy, authority, projection.hostedAddressHolds)
		globalGate := e
		if errors.Is(e, errFullConsumerNotConverged) {
			source, e = s.readHostedAddressSourceWith(ctx, policy, authority, projection.hostedAddressHolds, s.observeHostedDraftBase)
		}
		if e != nil {
			return interval, e
		}
		if source.Publication.ReleaseID != hosted.selected.ID || source.Publication.FencingToken != hosted.selected.FencingToken || source.Publication.ReleaseSetID != hosted.selected.ArtifactID {
			return interval, fmt.Errorf("hosted address source changed before compilation")
		}
		var scoped *platformconfig.HostedTransitionCapture
		compiled, scoped, err = platformconfig.CompileHostedPathWithCapture(req, source)
		if err == nil && scoped != nil {
			advance("record_host_path_proposals")
			// Record the compiler-owned offer before constructing a scoped
			// successor. An offer is never itself a serving publication.
			s.recordPathOffers(ctx, authority, source, compiled, scoped)
		}
		if failed {
			// A failed ordinary shadow is not a failed hostname program.
			// Offer each current host above, but never re-stage this shadow.
			decision = "failed_global_source"
			return interval, err
		}
		managedCustody := false
		for _, r := range source.Inherited {
			managedCustody = managedCustody || r.Record.RecordKind == "hosted"
		}
		isolate := scoped != nil && (len(scoped.StableHosts) > 0 || (len(scoped.ExternalHosts) > 0 && len(scoped.Hosts) == 0 && !managedCustody))
		// A live complete gray may have replaced the full receipts. Only
		// an ordinary refresh can reuse the identical reservation roster.
		if globalGate != nil && !errors.Is(globalGate, errFullConsumerNotConverged) {
			return interval, globalGate
		}
		if globalGate != nil && err == nil && isolate && ordinaryOffers && len(source.Inherited) > 0 {
			allowed, checkErr := s.canRefreshReplicaBaseline(ctx, policy, authority.ID, source.Publication)
			if checkErr != nil {
				return interval, errors.Join(globalGate, checkErr)
			}
			if allowed {
				globalGate = nil
			}
		}
		if globalGate != nil {
			advance("compile_offline_consumer_contraction")
			compiled, err = s.compileHostedOfflineContraction(ctx, req, source, nil)
			if err != nil {
				return interval, errors.Join(globalGate, err)
			}
			provenance.OfflinePredecessor = model.PlatformPublicationPrecondition{
				ArtifactID: source.Publication.ReleaseSetID, ContentHash: source.Publication.ReleaseSetDigest,
				ReleaseID: source.Publication.ReleaseID, FencingToken: source.Publication.FencingToken,
			}
		} else if err == nil && isolate {
			baseline, e := platformconfig.IndependentManagedBaselineRequest(source, req, scoped)
			if e != nil {
				return interval, e
			}
			var ordinaryInput string
			if ordinaryOffers {
				ordinaryInput, e = isolatedBaselineDigest(baseline, authority.ID, compiler, source.EffectiveHolds)
				if e != nil {
					return interval, e
				}
			}
			if sameHostedBaseline(hosted, ordinaryInput, current, owned, previous.ReleasedAt, source.Authority.ExpiresAt, time.Now(), interval, time.Duration(policy.RefreshSeconds)*time.Second) {
				decision = "host_offers_on_current_baseline"
				return interval, nil
			}
			if unchanged && ordinaryInput != "" && current.Metadata[isolatedBaselineInput] == ordinaryInput && current.ID != hosted.selected.ArtifactID {
				// Same exact parent-bound shadow, not a replacement for a
				// different parent: finish the outstanding ordinary rollout.
				if _, err := s.preparePlatformReleaseSetConsumers(ctx, principal, current, previous); err != nil {
					return interval, err
				}
				return interval, s.stageProducedTraffic(ctx, policy, authority, current)
			}
			compiled, err = platformconfig.CompileIndependentManagedBaseline(source, baseline)
			provenance.IsolatedInput = ordinaryInput
		} else if err == nil {
			advance("compile_scoped_host_successor")
			successor, claim, selected, e := s.compileOfferedHostedSuccessor(ctx, req, source, scoped)
			if e != nil {
				if !errors.Is(e, platformconfig.ErrHostedSuccessorNeedsBaseline) || !canRefreshHostedBaseline(compiled, source, scoped) {
					return interval, e
				}
				advance("compile_hosted_baseline_refresh")
				compiled, err = platformconfig.CompileHostedBaselineRefresh(compiled, source, scoped)
				if err != nil {
					return interval, errors.Join(e, err)
				}
				if s.log != nil {
					s.log.Printf("hosted path successor deferred for baseline refresh base_release=%s error=%v", source.Publication.ReleaseID, e)
				}
			}
			if selected {
				compiled, provenance.HostedClaim = successor, claim
			}
		}
		if err == nil && len(compiled.InputSnapshot.HostedAddressReservations) > 0 {
			provenance.HostedSource = source.Publication
		}
	}
	if err == nil && policy.InputSource == platformproducer.DNSProducerInputSource {
		err = platformproducer.ValidateDNSProducerOutput(policy, compiled.DNSArtifact)
	}
	if err != nil {
		return interval, err
	}
	return interval, s.persistProducedCompilation(ctx, policy, authority, previous, principal, compiled, provenance, projection.BusinessSnapshotRevision, advance)
}

func (s *Server) persistProducedCompilation(ctx context.Context, policy platformproducer.Policy, authority, previous model.PlatformArtifactRelease, principal model.Principal, compiled platformconfig.CompileResult, provenance platformCompilationSource, businessRevision string, advance func(string)) error {
	publisher := materialization.Publisher{
		Store: s.store, Log: s.log, Persist: s.materializePlatformCompilation,
		Warm: s.warmDNSProducerPublication, Prepare: s.preparePlatformReleaseSetConsumers,
		Audit: s.appendAudit, Stage: s.stageProducedTraffic,
	}
	return publisher.Publish(ctx, materialization.Publication{
		Policy: policy, Authority: authority, Previous: previous, Principal: principal,
		Compilation: compiled, Source: provenance, BusinessRevision: businessRevision,
	}, advance)
}

func platformProducerSourceDigest(projection platformIntentProjectionResponse, authority string) (string, error) {
	return platformproducer.SourceDigest(projection.Intent, projection.Policy, projection.RuntimeSnapshot, authority)
}

func (s *Server) loadStaticPlatformIntent(id, digest string) (platformproducer.StaticIntentInput, error) {
	return s.loadStaticPlatformIntentContext(context.Background(), id, digest)
}

func (s *Server) loadStaticPlatformIntentContext(ctx context.Context, id, digest string) (platformproducer.StaticIntentInput, error) {
	a, err := s.store.GetPlatformArtifactContext(ctx, id)
	if err != nil {
		return platformproducer.StaticIntentInput{}, err
	}
	if a.ID != id || a.Status != model.PlatformArtifactStatusValidated || digest != "" && a.ContentHash != digest || s.store.VerifyPlatformArtifactIntegrity(a) != nil || !platformsafety.EvaluateArtifactIntegrity(a, s.bundleKeyring()).Pass {
		return platformproducer.StaticIntentInput{}, fmt.Errorf("static intent reference is not trusted")
	}
	return platformproducer.DecodeStaticIntent(a)
}
