package releaseguardian

import (
	"bytes"
	"context"
	"errors"
	"math"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	"github.com/google/go-containerregistry/pkg/name"
)

// DraftVerifiedRollback prepares an owner-reviewed return to the preceding
// verified release. The new execution uses the current release as its own
// compensation target, and the original receipts and manifests stay intact.
func (v VerifiedRegistryRehomeBaseline) DraftVerifiedRollback(ctx context.Context, journal *productioncontrol.Journal,
	reads RegistryRehomeSuccessorReads, registry *IndependentRegistry, request string) (productioncontrol.Submission, error) {
	var none productioncontrol.Submission
	if err := v.CheckPreparationHead(ctx, journal); err != nil {
		return none, err
	}
	if reads == nil || v.applied == nil || v.state.LastVerified.Generation > math.MaxInt64-2 {
		return none, errors.New("verified rollback requires a settled successor and an enrolled provider reader")
	}
	restore, historical, err := v.previousVerifiedRelease(ctx, journal)
	if err != nil {
		return none, err
	}
	plan, err := v.verifiedRollbackPlan(historical, restore)
	if err != nil {
		return none, err
	}
	_, target, forward, _, _ := historical.currentRelease()
	_, current, lkg, _, _ := v.currentRelease()
	if _, err := historical.VerifyCurrentArtifact(ctx, registry); err != nil {
		return none, err
	}
	currentImage, err := v.VerifyCurrentArtifact(ctx, registry)
	if err != nil {
		return none, err
	}
	observed, err := v.observeTransitionPrewrite(ctx, reads, plan.Releases[0], target, forward, currentImage)
	if err != nil {
		return none, err
	}
	rendered := declarativerelease.RenderedManifests{Forward: forward, LKG: lkg,
		ForwardDigest: target.ManifestDigest, LKGDigest: current.ManifestDigest}
	prepared, err := declarativerelease.PrepareObservedGuardianRollback(plan, v.Baseline.Key.Component, target,
		historical.retainedReceiptDigest(), rendered, observed, time.Now())
	if err != nil {
		return none, err
	}
	files := map[string][]byte{"forward.json": rendered.Forward, "lkg.json": rendered.LKG}
	for file, value := range map[string]any{"release-plan.json": plan, "execution-plan.json": prepared} {
		files[file], err = declarativerelease.CanonicalJSON(value)
		if err != nil {
			return none, err
		}
	}
	if artifact, ok := historical.retainedArtifact(); ok {
		files["artifact-receipt.json"], err = declarativerelease.CanonicalJSON(artifact)
		if err != nil {
			return none, err
		}
	}
	bundle, err := decodeExecutionBundle(files, v.Baseline.Key, &target)
	if err != nil {
		return none, err
	}
	if err := validateRegistryRehomeSuccessorFreshness(bundle); err != nil {
		return none, err
	}
	if err := v.validateVerifiedRollback(ctx, journal, restore, bundle); err != nil {
		return none, err
	}
	record, err := bundle.ReleaseRecord(v.Baseline.Key, v.state.LastVerified.Digest)
	if err != nil {
		return none, err
	}
	return v.draftSuccessorIntent(ctx, journal, request, registryRehomeReleaseIntent{
		Rollback: v.RollbackAnchor(), Restore: &restore, Record: record, Files: bundle.Files,
	})
}

func (v VerifiedRegistryRehomeBaseline) previousVerifiedRelease(ctx context.Context, journal *productioncontrol.Journal) (registryRehomeRestore, VerifiedRegistryRehomeBaseline, error) {
	var none registryRehomeRestore
	if v.applied == nil {
		return none, VerifiedRegistryRehomeBaseline{}, errors.New("verified rollback requires a settled successor")
	}
	anchor := v.applied.payload.Rollback
	historical, err := v.withVersion(ctx, journal, anchor.Version)
	if err != nil {
		return none, VerifiedRegistryRehomeBaseline{}, err
	}
	_, target, manifest, _, _ := historical.currentRelease()
	if anchor != historical.rollbackAnchor(anchor.Version) || target != v.applied.bundle.Prepared.LKG ||
		!bytes.Equal(manifest, v.applied.bundle.LKG) {
		return none, VerifiedRegistryRehomeBaseline{}, errors.New("verified rollback history differs from the previous sealed baseline")
	}
	return registryRehomeRestore{Anchor: anchor, Target: target}, historical, nil
}

func (v VerifiedRegistryRehomeBaseline) verifiedRollbackPlan(historical VerifiedRegistryRehomeBaseline, restore registryRehomeRestore) (declarativerelease.Plan, error) {
	source, current, _, currentIndex, _ := v.currentRelease()
	release, target, _, _, _ := historical.currentRelease()
	image, err := name.NewDigest(target.ImageRef, name.StrictValidation)
	currentImage, currentErr := name.NewDigest(current.ImageRef, name.StrictValidation)
	if err != nil || currentErr != nil || image.Context().Name() != currentImage.Context().Name() || current.ImageRef == target.ImageRef {
		return declarativerelease.Plan{}, errors.New("verified rollback requires two distinct immutable images from the independent repository")
	}
	if err := checkRegistryRehomeSuccessorRelease(v.Baseline, source, release); err != nil {
		return declarativerelease.Plan{}, err
	}
	release.Artifact.Repository = image.Context().Name()
	release.ExpectedPreviousPresent = true
	release.ExpectedPreviousConfigSHA, release.ExpectedPreviousManifestSHA = current.ConfigSHA, current.ManifestSHA
	release.ExpectedPreviousOCIRevision, release.ExpectedPreviousImageDigest = current.OCIRevision, currentIndex
	binding, err := declarativerelease.CanonicalJSON(restore)
	if err != nil {
		return declarativerelease.Plan{}, err
	}
	release.IntentDigest = digest(append([]byte("fugue.registry-rehome.verified-rollback.v1\x00"), binding...))
	release.ChangedPaths, release.IntentPath = nil, ""
	release.ManifestPath, release.ManifestVariables = "", nil
	release.IntentGeneration = 1
	plan := declarativerelease.Plan{APIVersion: declarativerelease.IntentAPIVersion, Kind: "ProductionReleasePlan",
		BaseSHA: current.ConfigSHA, HeadSHA: target.ConfigSHA, Releases: []declarativerelease.PlanRelease{release}}
	raw, err := declarativerelease.CanonicalJSON(plan)
	if err != nil {
		return declarativerelease.Plan{}, err
	}
	plan.PlanDigest = digest(raw)
	return plan, plan.ValidateBound()
}

func (v VerifiedRegistryRehomeBaseline) validateVerifiedRollback(ctx context.Context, journal *productioncontrol.Journal,
	restore registryRehomeRestore, bundle ExecutionBundle) error {
	expected, historical, err := v.previousVerifiedRelease(ctx, journal)
	if err != nil {
		return err
	}
	_, target, forward, _, _ := historical.currentRelease()
	_, current, lkg, _, _ := v.currentRelease()
	artifact, _ := historical.retainedArtifact()
	plan, err := v.verifiedRollbackPlan(historical, restore)
	if err != nil || expected != restore || bundle.Plan.PlanDigest != plan.PlanDigest ||
		bundle.Prepared.Forward != target || bundle.Prepared.LKG != current || bundle.Artifact != artifact ||
		bundle.Prepared.ArtifactDigest != historical.retainedReceiptDigest() ||
		!bytes.Equal(bundle.Forward, forward) || !bytes.Equal(bundle.LKG, lkg) {
		return errors.Join(errors.New("verified rollback differs from the exact retained release and current baseline"), err)
	}
	if _, err := BindNativeStaticServices(v.Baseline.Workload, bundle.Prepared, forward, lkg); err != nil {
		return err
	}
	return validateSuccessorSelector(bundle)
}

func (v VerifiedRegistryRehomeBaseline) retainedArtifact() (declarativerelease.ArtifactReceipt, bool) {
	if v.applied == nil || v.applied.bundle.Artifact.ReceiptDigest == "" {
		return declarativerelease.ArtifactReceipt{}, false
	}
	return v.applied.bundle.Artifact, true
}

func (v VerifiedRegistryRehomeBaseline) retainedReceiptDigest() string {
	if v.applied != nil {
		return v.applied.bundle.Prepared.ArtifactDigest
	}
	return v.Baseline.Current.Artifact.SourceReceiptDigest
}

func (v VerifiedRegistryRehomeBaseline) verifyReleaseArtifact(ctx context.Context, journal *productioncontrol.Journal,
	registry *IndependentRegistry, restore *registryRehomeRestore, bundle ExecutionBundle) (declarativerelease.RegistryVerification, error) {
	if restore == nil {
		return registry.VerifyRuntimeArtifact(ctx, bundle.Artifact)
	}
	historical, err := v.withVersion(ctx, journal, restore.Anchor.Version)
	if err != nil {
		return declarativerelease.RegistryVerification{}, err
	}
	return historical.VerifyCurrentArtifact(ctx, registry)
}
