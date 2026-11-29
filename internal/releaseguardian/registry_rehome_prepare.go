package releaseguardian

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	"github.com/google/go-containerregistry/pkg/name"
)

// PlanSuccessor derives a candidate plan from the authenticated release head.
// Preparation and approval still require independent artifact and provider evidence.
func (v VerifiedRegistryRehomeBaseline) PlanSuccessor(ctx context.Context, journal *productioncontrol.Journal, revision, host string) (declarativerelease.Plan, error) {
	if err := v.CheckPreparationHead(ctx, journal); err != nil {
		return declarativerelease.Plan{}, err
	}
	release, current, _, index, _ := v.currentRelease()
	anchor := v.RollbackAnchor()
	if !shaPattern.MatchString(revision) || revision == current.ConfigSHA || revision == current.OCIRevision ||
		!digestPattern.MatchString(anchor.AppliedProof) || anchor.Version.Generation >= int64(math.MaxInt)-2 {
		return declarativerelease.Plan{}, errors.New("candidate plan requires a distinct source revision and a settled verified predecessor")
	}
	image, err := name.NewDigest(current.ImageRef, name.StrictValidation)
	if err != nil || image.Name() != current.ImageRef || image.DigestStr() != index || image.Context().RegistryStr() != host {
		return declarativerelease.Plan{}, errors.New("candidate repository differs from the verified current image")
	}
	if _, err := NewIndependentRegistry(host, nil, nil); err != nil {
		return declarativerelease.Plan{}, err
	}
	if err := checkRegistryRehomeSuccessorRelease(v.Baseline, release, release); err != nil {
		return declarativerelease.Plan{}, err
	}
	binding, err := declarativerelease.CanonicalJSON(struct {
		Scope    productioncontrol.Scope      `json:"scope"`
		Previous RegistryRehomeRollbackAnchor `json:"previous"`
		Revision string                       `json:"revision"`
	}{v.Baseline.Scope, anchor, revision})
	if err != nil {
		return declarativerelease.Plan{}, err
	}
	release.Artifact.Repository = image.Context().Name()
	release.ExpectedPreviousPresent = true
	release.ExpectedPreviousConfigSHA, release.ExpectedPreviousManifestSHA = current.ConfigSHA, current.ManifestSHA
	release.ExpectedPreviousOCIRevision, release.ExpectedPreviousImageDigest = current.OCIRevision, index
	release.IntentDigest = digest(append([]byte("fugue.registry-rehome.successor-plan.v1\x00"), binding...))
	release.IntentGeneration = int(anchor.Version.Generation + 1)
	release.ChangedPaths, release.IntentPath = nil, ""
	release.ManifestPath, release.ManifestVariables = "", nil
	plan := declarativerelease.Plan{APIVersion: declarativerelease.IntentAPIVersion, Kind: "ProductionReleasePlan",
		BaseSHA: current.ConfigSHA, HeadSHA: revision, Releases: []declarativerelease.PlanRelease{release}}
	raw, err := declarativerelease.CanonicalJSON(plan)
	if err != nil {
		return declarativerelease.Plan{}, err
	}
	plan.PlanDigest = digest(raw)
	if err := plan.ValidateBound(); err != nil {
		return declarativerelease.Plan{}, err
	}
	if err := v.CheckPreparationHead(ctx, journal); err != nil {
		return declarativerelease.Plan{}, err
	}
	return plan, nil
}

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
	source, previous, current, index, _ := v.currentRelease()
	if reads == nil || v.verified.report.BundleDigest == "" || v.verified.report.BundleDigest != baseline.RecoveryBundle || v.EvidenceDigest == "" ||
		!v.matchesBaseline(v.state.LastVerified) || v.state.Pending != "" ||
		digest(current) != previous.ManifestDigest || len(plan.Releases) != 1 {
		return none, errors.New("successor preparation requires one release and a verified registry rehome journal head")
	}
	release := plan.Releases[0]
	if err := checkRegistryRehomeSuccessorRelease(baseline, source, release); err != nil {
		return none, err
	}
	if !release.ExpectedPreviousPresent || release.ExpectedPreviousConfigSHA != previous.ConfigSHA ||
		release.ExpectedPreviousManifestSHA != previous.ManifestSHA || release.ExpectedPreviousOCIRevision != previous.OCIRevision ||
		release.ExpectedPreviousImageDigest != index ||
		release.Artifact.Repository+"@"+release.ExpectedPreviousImageDigest != previous.ImageRef ||
		release.Artifact.Repository != artifact.Repository || artifact.ImmutableRef == previous.ImageRef {
		return none, errors.New("successor release does not name the exact relocated current predecessor")
	}
	rendered, err := declarativerelease.RenderManifests(plan, baseline.Key.Component, artifact, bytes.NewReader(manifest), bytes.NewReader(current))
	if err != nil {
		return none, err
	}
	rendered, err = declarativerelease.BindGuardianLKG(plan, baseline.Key.Component, rendered, current)
	if err != nil || !bytes.Equal(rendered.LKG, current) {
		return none, errors.Join(errors.New("successor rendering changed the exact relocated predecessor"), err)
	}
	forward := declarativerelease.TargetIdentity{Present: true, ImageRef: artifact.ImmutableRef, ConfigSHA: artifact.ConfigSHA,
		ManifestSHA: artifact.ConfigSHA, OCIRevision: artifact.OCIRevision, ManifestDigest: rendered.ForwardDigest}
	a, err := VerifyNativeReleaseResourceSet(rendered.Forward, baseline.Workload, forward)
	if err != nil {
		return none, err
	}
	b, err := VerifyNativeReleaseResourceSet(rendered.LKG, baseline.Workload, previous)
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
	observed, err := v.observeTransitionPrewrite(ctx, reads, release, forward, rendered.Forward, currentImage)
	if err != nil {
		return none, err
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
	if err := v.checkSuccessorBundle(bundle); err != nil {
		return none, err
	}
	return bundle, nil
}

func (v VerifiedRegistryRehomeBaseline) observeTransitionPrewrite(ctx context.Context, reads RegistryRehomeSuccessorReads,
	release declarativerelease.PlanRelease, forward declarativerelease.TargetIdentity, manifest []byte,
	currentImage declarativerelease.RegistryVerification) (declarativerelease.Observation, error) {
	var none declarativerelease.Observation
	source, previous, current, index, platform := v.currentRelease()
	if err := reads.VerifyReferencedSecrets(ctx, release, manifest); err != nil {
		return none, err
	}
	if err := reads.VerifyReferencedSecrets(ctx, source, current); err != nil {
		return none, err
	}
	readCAS := func() (declarativerelease.Observation, error) {
		return reads.ObserveCAS(ctx, source, current)
	}
	before, err := readCAS()
	if err != nil {
		return none, err
	}
	review, err := InspectRegistryRehomeSubmission(v.verified.bundle.Review)
	if err != nil || before.UID != review.Source.Deployment.UID {
		return none, errors.Join(errors.New("relocated predecessor Deployment has been replaced"), err)
	}
	services, err := BindNativeStaticServices(v.Baseline.Workload, declarativerelease.ExecutionPlan{
		Forward: forward, LKG: previous, Prewrite: before,
	}, manifest, current)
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
	observed, err := reads.ObservePredecessor(ctx, source, previous, currentImage, current, services)
	if err != nil || !observed.SameResourceCAS(before) || observed.ImageID == "" ||
		(observed.ImageID != index && observed.ImageID != platform) {
		return none, errors.Join(errors.New("relocated predecessor workload or running image changed during preparation"), err)
	}
	after, err := readCAS()
	if err != nil || !before.SameResourceCAS(after) {
		return none, errors.Join(errors.New("relocated predecessor resourceVersion changed during preparation"), err)
	}
	return observed, nil
}
