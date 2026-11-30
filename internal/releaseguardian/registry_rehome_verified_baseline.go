package releaseguardian

import (
	"context"
	"crypto/ed25519"
	"errors"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	"github.com/google/go-containerregistry/pkg/name"
	"k8s.io/client-go/kubernetes"
)

// VerifiedRegistryRehomeBaseline retains the original rehome evidence and,
// when present, the journal's latest verified successor. The exported baseline
// and manifests describe the original rehome. The rollback anchor resolves
// to the current verified journal version.
type VerifiedRegistryRehomeBaseline struct {
	Baseline         RegistryRehomeBaseline
	EvidenceDigest   string
	CurrentManifest  []byte
	RollbackManifest []byte
	verified         verifiedRegistryRehomeRecoveryBundle
	state            productioncontrol.ResourceState
	observer         ed25519.PublicKey
	witnesses        productioncontrol.WitnessReader
	applied          *journalReleasePredecessor
}

type journalReleasePredecessor struct {
	claim   productioncontrol.Claim
	result  productioncontrol.ExecutionResult
	payload registryRehomeReleaseIntent
	bundle  ExecutionBundle
	witness productioncontrol.ExecutionWitness
}

// RegistryRehomeRollbackAnchor names the journal version to restore and the
// independent applied evidence binding its retained manifest. Compensation
// can advance Version while preserving the content and applied evidence.
type RegistryRehomeRollbackAnchor struct {
	Version      productioncontrol.Version `json:"version"`
	IntentDigest string                    `json:"intentDigest"`
	BundleDigest string                    `json:"bundleDigest"`
	AppliedProof string                    `json:"appliedProofDigest"`
}

func (v VerifiedRegistryRehomeBaseline) RollbackAnchor() RegistryRehomeRollbackAnchor {
	return v.rollbackAnchor(v.state.LastVerified)
}

func (v VerifiedRegistryRehomeBaseline) rollbackAnchor(version productioncontrol.Version) RegistryRehomeRollbackAnchor {
	if v.applied != nil {
		return RegistryRehomeRollbackAnchor{version, v.applied.claim.IntentDigest, v.Baseline.RecoveryBundle, v.applied.result.EvidenceDigest}
	}
	return RegistryRehomeRollbackAnchor{version, v.Baseline.IntentDigest, v.Baseline.RecoveryBundle, v.EvidenceDigest}
}

func (v VerifiedRegistryRehomeBaseline) matchesBaseline(version productioncontrol.Version) bool {
	root := v.Baseline.Version()
	if v.applied != nil {
		root = v.applied.result.Verified
	}
	return version.Digest == root.Digest && version.Generation >= root.Generation
}

func (v VerifiedRegistryRehomeBaseline) currentRelease() (declarativerelease.PlanRelease, declarativerelease.TargetIdentity, []byte, string, string) {
	if v.applied != nil {
		b := v.applied.bundle
		if b.Artifact.ReceiptDigest != "" {
			return b.Release, b.Prepared.Forward, b.Forward, b.Artifact.TopDigest, b.Artifact.PlatformManifestDigest
		}
		mirror := v.Baseline.Current.Artifact.RecoveryImage
		return b.Release, b.Prepared.Forward, b.Forward, mirror.IndexDigest, mirror.ManifestDigest
	}
	current := v.Baseline.Current
	return v.verified.archive.forward.release, current.Target, v.CurrentManifest, current.Artifact.RecoveryImage.IndexDigest, current.Artifact.RecoveryImage.ManifestDigest
}

// CheckPreparationHead brackets slow read-only preparation. Pending work,
// including a claim that has settled back to the same digest, invalidates
// the observation rather than letting it authorize a second attempt.
func (v VerifiedRegistryRehomeBaseline) CheckPreparationHead(ctx context.Context, journal *productioncontrol.Journal) error {
	if journal == nil || !v.matchesBaseline(v.state.LastVerified) || v.state.Pending != "" {
		return errors.New("verified registry rehome predecessor has pending work or lacks a settled head")
	}
	head, err := journal.ReadResource(ctx, v.Baseline.Scope)
	if err != nil || head != v.state {
		return errors.Join(errors.New("verified registry rehome head changed during successor preparation"), err)
	}
	return nil
}

// VerifyCurrentArtifact checks the latest verified image against its retained
// receipt in the enrolled runtime registry.
func (v VerifiedRegistryRehomeBaseline) VerifyCurrentArtifact(ctx context.Context, registry *IndependentRegistry) (declarativerelease.RegistryVerification, error) {
	var none declarativerelease.RegistryVerification
	if registry == nil || registry.transport == nil || v.verified.report.BundleDigest == "" ||
		v.verified.report.BundleDigest != v.Baseline.RecoveryBundle {
		return none, errors.New("verified registry rehome root or independent registry is unavailable")
	}
	if artifact, ok := v.retainedArtifact(); ok {
		return registry.VerifyRuntimeArtifact(ctx, artifact)
	}
	current := v.Baseline.Current
	ref, err := name.NewDigest(current.Target.ImageRef, name.StrictValidation)
	if err != nil || ref.Name() != current.Target.ImageRef {
		return none, errors.New("verified registry rehome baseline has no exact current image")
	}
	ctx, cancel := context.WithTimeout(ctx, nativeRegistryDeadline)
	defer cancel()
	got, err := registry.verifyRecoveryMirror(ctx, RegistryRecoveryArtifact{
		Source: v.verified.archive.forward.version.Receipt, SourceReceiptDigest: current.Artifact.SourceReceiptDigest,
		DestinationRepository: ref.Context().Name(),
	})
	if err != nil || got != current.Artifact || got.RecoveryImage.Image != current.Target.ImageRef ||
		got.RecoveryImage.OCIRevision != current.Target.OCIRevision {
		return none, errors.Join(errors.New("independent current image differs from the signed registry rehome baseline"), err)
	}
	return got.RecoveryImage, nil
}

// SettleRegistryRehomeApplied records an independently attested baseline after
// the temporary writer closes. Provider credentials are read-only, and the
// journal principal must be permitted to append applied receipts and results.
func SettleRegistryRehomeApplied(ctx context.Context, client kubernetes.Interface, journal *productioncontrol.Journal,
	cluster, actor, intentDigest string, cutover KubeDeploymentCutover, provider productioncontrol.ParticipationKubernetesBinding,
	observer ed25519.PublicKey, recoveryRaw []byte, bundlePin string, registry *IndependentRegistry, route RegistryRehomeRoute, retained, evidence []byte) (productioncontrol.Recorded, error) {
	return settleRegistryRehomeApplied(ctx, client, journal, cluster, actor, intentDigest, cutover, provider, observer,
		recoveryRaw, bundlePin, registry, route, retained, evidence, readRegistryRehomeHTTP)
}

func settleRegistryRehomeApplied(ctx context.Context, client kubernetes.Interface, journal *productioncontrol.Journal,
	cluster, actor, intentDigest string, cutover KubeDeploymentCutover, provider productioncontrol.ParticipationKubernetesBinding,
	observer ed25519.PublicKey, recoveryRaw []byte, bundlePin string, registry *IndependentRegistry, route RegistryRehomeRoute,
	retained, evidence []byte, httpReader registryRehomeHTTPReader) (productioncontrol.Recorded, error) {
	if client == nil || cutover.Phase != KubeCutoverFrozen || cutover.validate() != nil ||
		provider.Validate() != nil || route.Validate() != nil || registry == nil {
		return productioncontrol.Recorded{}, errors.New("registry rehome applied settlement requires the enrolled frozen provider, route and independent registry")
	}
	scope := productioncontrol.Scope{ClusterID: cluster, ResourceID: nativeKubernetesResourceID(declarativerelease.ResourceIdentity{
		APIVersion: "apps/v1", Kind: "Deployment", Namespace: cutover.Namespace, Name: cutover.Deployment,
	})}
	reader, err := productioncontrol.NewRegistryRehomeAdmissionReader(journal, scope, observer)
	if err != nil {
		return productioncontrol.Recorded{}, err
	}
	return reader.CloseApplied(ctx, actor, intentDigest, evidence, func(ctx context.Context, proof productioncontrol.RegistryRehomeAppliedEvidence) error {
		return verifyRegistryRehomeAppliedReadback(ctx, client, journal, cutover, provider, observer, recoveryRaw, bundlePin, registry, route, retained, proof, httpReader)
	})
}

// VerifyRegistryRehomeAppliedReadback repeats the independently enrolled
// provider reads used by the dedicated applied-settlement journal. It does
// not write a result. The signed custody and write-closure claims still
// require independent evidence; they cannot be inferred from pod health.
func VerifyRegistryRehomeAppliedReadback(ctx context.Context, client kubernetes.Interface, journal *productioncontrol.Journal,
	cutover KubeDeploymentCutover, provider productioncontrol.ParticipationKubernetesBinding, observer ed25519.PublicKey,
	recoveryRaw []byte, bundlePin string, registry *IndependentRegistry, route RegistryRehomeRoute, retained []byte,
	proof productioncontrol.RegistryRehomeAppliedEvidence) error {
	return verifyRegistryRehomeAppliedReadback(ctx, client, journal, cutover, provider, observer, recoveryRaw, bundlePin,
		registry, route, retained, proof, readRegistryRehomeHTTP)
}

func verifyRegistryRehomeAppliedReadback(ctx context.Context, client kubernetes.Interface, journal *productioncontrol.Journal,
	cutover KubeDeploymentCutover, provider productioncontrol.ParticipationKubernetesBinding, observer ed25519.PublicKey,
	recoveryRaw []byte, bundlePin string, registry *IndependentRegistry, route RegistryRehomeRoute, retained []byte,
	proof productioncontrol.RegistryRehomeAppliedEvidence, httpReader registryRehomeHTTPReader) error {
	old, end, err := readRegistryRehomeServingReport(retained)
	if err != nil {
		return err
	}
	scope := productioncontrol.Scope{ClusterID: proof.ClusterID, ResourceID: proof.ResourceID}
	claim := productioncontrol.Claim{Scope: scope, Fence: proof.Fence, IntentDigest: proof.IntentDigest, ApprovalDigest: proof.ApprovalDigest}
	baseline, placement := old.Cutover.Baseline, old.Cutover.Placement
	if bundlePin != proof.BundleDigest || baseline.RecoveryBundle != bundlePin || baseline.BaselineDigest != proof.BaselineDigest ||
		baseline.Scope != scope || baseline.IntentDigest != proof.IntentDigest || placement.Claim != claim ||
		placement.Placement != registryRehomeIndependentPlacement || placement.AdmissionDigest != proof.AdmissionDigest ||
		placement.ReadbackDigest != proof.ReadbackDigest || old.EvidenceDigest != proof.ServingEvent || old.StateDigest != proof.ServingState ||
		end.Unix() > proof.ObservedAt || old.Route != route.WithImportDatabase(nil) {
		return errors.New("registry rehome applied evidence differs from the independently retained serving event and recovery pins")
	}
	reader, err := productioncontrol.NewRegistryRehomeAdmissionReader(journal, scope, observer)
	if err != nil {
		return err
	}
	admission, pin, err := reader.ReadAdmission(ctx, claim)
	start, startErr := time.Parse(time.RFC3339Nano, old.StartedAt)
	if err != nil || startErr != nil || pin != proof.AdmissionDigest || start.Unix() < admission.ExpiresAt {
		return errors.Join(errors.New("registry rehome applied evidence must follow expiry of its exact temporary write admission"), err)
	}
	fresh, err := observeRegistryRehomeServing(ctx, client, journal, scope.ClusterID, claim.IntentDigest, cutover, provider, observer,
		recoveryRaw, bundlePin, registry, route, httpReader)
	if err != nil {
		return err
	}
	return VerifyRetainedRegistryRehomeServing(retained, proof.ServingEvent, fresh)
}

// LoadVerifiedRegistryRehomeBaseline binds the recovered bytes to the exact
// applied receipt and the current durable head. A subsequent pending claim
// does not erase the last verified version. An unavailable journal or stale
// head is an error; callers must not fall back to a Git/legacy monitor version.
func LoadVerifiedRegistryRehomeBaseline(ctx context.Context, journal *productioncontrol.Journal, scope productioncontrol.Scope,
	observer ed25519.PublicKey, recoveryRaw []byte, independentlyPinnedBundle string) (VerifiedRegistryRehomeBaseline, error) {
	return LoadRegistryRehomeReleaseHead(ctx, journal, scope, observer, recoveryRaw, independentlyPinnedBundle, nil)
}

// LoadRegistryRehomeReleaseHead opens the authenticated latest release,
// including a successor to the original registry rehome. It permits a
// separate pending claim while retaining the verified content.
func LoadRegistryRehomeReleaseHead(ctx context.Context, journal *productioncontrol.Journal, scope productioncontrol.Scope,
	observer ed25519.PublicKey, raw []byte, pin string, witnesses productioncontrol.WitnessReader) (VerifiedRegistryRehomeBaseline, error) {
	v, err := loadAppliedRegistryRehomeBaseline(ctx, journal, scope, observer, raw, pin)
	if err != nil {
		return VerifiedRegistryRehomeBaseline{}, err
	}
	v.witnesses = witnesses
	v, err = v.withVersion(ctx, journal, v.state.LastVerified)
	if err != nil {
		return VerifiedRegistryRehomeBaseline{}, err
	}
	head, err := journal.ReadResource(ctx, scope)
	if err != nil || head != v.state {
		return VerifiedRegistryRehomeBaseline{}, errors.Join(errors.New("verified release head changed while resolving settlement evidence"), err)
	}
	return v, nil
}

func loadAppliedRegistryRehomeBaseline(ctx context.Context, journal *productioncontrol.Journal, scope productioncontrol.Scope,
	observer ed25519.PublicKey, recoveryRaw []byte, independentlyPinnedBundle string) (VerifiedRegistryRehomeBaseline, error) {
	var none VerifiedRegistryRehomeBaseline
	reader, err := productioncontrol.NewRegistryRehomeAdmissionReader(journal, scope, observer)
	if err != nil {
		return none, err
	}
	verified, err := verifyRegistryRehomeRecoveryBundle(recoveryRaw, independentlyPinnedBundle)
	if err != nil {
		return none, err
	}
	_, baseline, err := buildRegistryRehomeBaseline(verified)
	if err != nil || baseline.Scope != scope {
		return none, errors.Join(errors.New("registry rehome recovery bundle belongs to another scope"), err)
	}
	before, err := journal.ReadResource(ctx, scope)
	if err != nil {
		return none, err
	}
	closure, result, err := reader.ReadApplied(ctx, baseline.IntentDigest)
	if err != nil || result.Verified != baseline.Version() || closure.BundleDigest != baseline.RecoveryBundle {
		return none, errors.Join(errors.New("registry rehome applied receipt does not bind the pinned recovery bundle"), err)
	}
	current, _, err := registryRehomeReleaseInput(verified, "current")
	if err != nil {
		return none, err
	}
	rollback, _, err := registryRehomeReleaseInput(verified, "rollback")
	if err != nil {
		return none, err
	}
	after, err := journal.ReadResource(ctx, scope)
	if err != nil || after != before {
		return none, errors.Join(errors.New("registry rehome verified head changed during recovery"), err)
	}
	return VerifiedRegistryRehomeBaseline{Baseline: baseline, EvidenceDigest: result.EvidenceDigest, CurrentManifest: current, RollbackManifest: rollback,
		verified: verified, state: before, observer: append(ed25519.PublicKey(nil), observer...)}, nil
}
