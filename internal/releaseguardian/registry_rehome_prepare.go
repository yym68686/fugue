package releaseguardian

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"fugue/internal/declarativerelease"
)

// RegistryRehomeSuccessorReads exposes only the provider reads used to
// prepare a successor. It cannot reserve an intent, dry-run or apply.
type RegistryRehomeSuccessorReads interface {
	ObservePredecessor(context.Context, declarativerelease.PlanRelease, declarativerelease.TargetIdentity, declarativerelease.RegistryVerification, []byte, []NativeStaticService) (declarativerelease.Observation, error)
	ObserveCAS(context.Context, declarativerelease.PlanRelease, []byte) (declarativerelease.Observation, error)
	VerifyReferencedSecrets(context.Context, declarativerelease.PlanRelease, []byte) error
}

// PrepareSuccessor uses a settled, independently pinned current version,
// not the archived older rollback or a Kubernetes Monitor pointer. The
// caller must recheck the journal head before exposing the resulting draft.
func (v VerifiedRegistryRehomeBaseline) PrepareSuccessor(ctx context.Context, reads RegistryRehomeSuccessorReads, registry *IndependentRegistry,
	plan declarativerelease.Plan, artifact declarativerelease.ArtifactReceipt, manifest []byte) (ExecutionBundle, error) {
	var none ExecutionBundle
	baseline := v.Baseline
	if reads == nil || v.verified.report.BundleDigest == "" || v.verified.report.BundleDigest != baseline.RecoveryBundle || v.EvidenceDigest == "" ||
		v.state.LastVerified != baseline.Version() || v.state.Pending != "" ||
		digest(v.CurrentManifest) != baseline.Current.Target.ManifestDigest || len(plan.Releases) != 1 {
		return none, errors.New("successor preparation requires one release and a verified registry rehome journal head")
	}
	release := plan.Releases[0]
	source := v.verified.archive.forward.release
	if err := checkRegistryRehomeSuccessorRelease(baseline, source, release); err != nil {
		return none, err
	}
	cur := baseline.Current
	if !release.ExpectedPreviousPresent || release.ExpectedPreviousConfigSHA != cur.Target.ConfigSHA ||
		release.ExpectedPreviousManifestSHA != cur.Target.ManifestSHA || release.ExpectedPreviousOCIRevision != cur.Target.OCIRevision ||
		release.ExpectedPreviousImageDigest != cur.Artifact.RecoveryImage.IndexDigest ||
		release.Artifact.Repository+"@"+release.ExpectedPreviousImageDigest != cur.Target.ImageRef ||
		release.Artifact.Repository != artifact.Repository || artifact.ImmutableRef == cur.Target.ImageRef {
		return none, errors.New("successor release does not name the exact relocated current predecessor")
	}
	rendered, err := declarativerelease.RenderManifests(plan, baseline.Key.Component, artifact, bytes.NewReader(manifest), bytes.NewReader(v.CurrentManifest))
	if err != nil {
		return none, err
	}
	rendered, err = declarativerelease.BindGuardianLKG(plan, baseline.Key.Component, rendered, v.CurrentManifest)
	if err != nil || !bytes.Equal(rendered.LKG, v.CurrentManifest) {
		return none, errors.Join(errors.New("successor rendering changed the exact relocated predecessor"), err)
	}
	forward := declarativerelease.TargetIdentity{Present: true, ImageRef: artifact.ImmutableRef, ConfigSHA: artifact.ConfigSHA,
		ManifestSHA: artifact.ConfigSHA, OCIRevision: artifact.OCIRevision, ManifestDigest: rendered.ForwardDigest}
	a, err := VerifyNativeReleaseResourceSet(rendered.Forward, baseline.Workload, forward)
	if err != nil {
		return none, err
	}
	b, err := VerifyNativeReleaseResourceSet(rendered.LKG, baseline.Workload, cur.Target)
	if err != nil || !slices.Equal(a, b) {
		return none, errors.Join(errors.New("successor changes a read-only companion"), err)
	}
	if _, err := registry.VerifyRuntimeArtifact(ctx, artifact); err != nil {
		return none, fmt.Errorf("read successor image from independent registry: %w", err)
	}
	currentImage, err := v.VerifyCurrentArtifact(ctx, registry)
	if err != nil {
		return none, err
	}
	if err := reads.VerifyReferencedSecrets(ctx, release, rendered.Forward); err != nil {
		return none, err
	}
	if err := reads.VerifyReferencedSecrets(ctx, source, rendered.LKG); err != nil {
		return none, err
	}
	readCAS := func() (declarativerelease.Observation, error) {
		return reads.ObserveCAS(ctx, source, rendered.LKG)
	}
	before, err := readCAS()
	if err != nil {
		return none, err
	}
	review, err := InspectRegistryRehomeSubmission(v.verified.bundle.Review)
	if err != nil || before.UID != review.Source.Deployment.UID {
		return none, errors.Join(errors.New("relocated predecessor Deployment has been replaced"), err)
	}
	services, err := BindNativeStaticServices(baseline.Workload, declarativerelease.ExecutionPlan{
		Forward: forward, LKG: cur.Target, Prewrite: before,
	}, rendered.Forward, rendered.LKG)
	if err != nil {
		return none, err
	}
	for _, service := range services {
		matches := slices.ContainsFunc(review.Source.Services, func(s RegistryRehomeObservedService) bool {
			return s.Declaration.Identity == service.Declaration.Identity && s.Live.UID == service.Prewrite.UID
		})
		if !matches {
			return none, errors.New("relocated predecessor Service has been replaced")
		}
	}
	observed, err := reads.ObservePredecessor(ctx, source, cur.Target, currentImage, rendered.LKG, services)
	if err != nil || !observed.SameResourceCAS(before) || observed.ImageID == "" ||
		(observed.ImageID != cur.Artifact.RecoveryImage.IndexDigest && observed.ImageID != cur.Artifact.RecoveryImage.ManifestDigest) {
		return none, errors.Join(errors.New("relocated predecessor workload or running image changed during preparation"), err)
	}
	after, err := readCAS()
	if err != nil || !before.SameResourceCAS(after) {
		return none, errors.Join(errors.New("relocated predecessor resourceVersion changed during preparation"), err)
	}
	prepared, err := declarativerelease.PrepareObservedGuardianSuccessor(plan, baseline.Key.Component, artifact, rendered, observed, time.Now())
	if err != nil {
		return none, err
	}
	files := map[string][]byte{"forward.json": rendered.Forward, "lkg.json": rendered.LKG}
	for file, value := range map[string]any{"release-plan.json": plan, "artifact-receipt.json": artifact, "execution-plan.json": prepared} {
		files[file], err = declarativerelease.CanonicalJSON(value)
		if err != nil {
			return none, err
		}
	}
	bundle, err := DecodeExecutionBundle(files, baseline.Key)
	if err != nil {
		return none, err
	}
	if _, err := shadowRegistryRehomeSuccessor(v.verified, baseline, bundle); err != nil {
		return none, err
	}
	return bundle, nil
}
