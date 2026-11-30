package releaseguardian

import (
	"context"
	"crypto/ed25519"
	"errors"
	"math"
	"slices"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// RegistryRehomeSuccessorObservation supplies the observation half of a
// terminal witness. The observer must separately prove provider write closure
// and retain both records before signing.
type RegistryRehomeSuccessorObservation struct {
	Enrollment   RegistryRehomeSuccessorEnrollment       `json:"frozenEnrollment"`
	Claim        productioncontrol.Claim                 `json:"claim"`
	LastVerified productioncontrol.Version               `json:"lastVerified"`
	Serving      productioncontrol.Version               `json:"serving"`
	Outcome      productioncontrol.Outcome               `json:"outcome"`
	Target       declarativerelease.TargetIdentity       `json:"target"`
	Artifact     declarativerelease.RegistryVerification `json:"artifact"`
	Placement    rehomePlacement                         `json:"placement"`
	registryRehomeHealthEvidence
	StartedAt      string `json:"startedAt"`
	FinishedAt     string `json:"finishedAt"`
	EvidenceDigest string `json:"evidenceDigest,omitempty"`
}

// ObserveRegistryRehomeSuccessorServing requires the plain frozen policy for
// the enrolled Deployment. It only reads Kubernetes, the journal, the
// independent registry, and the approved health endpoints.
func ObserveRegistryRehomeSuccessorServing(ctx context.Context, client kubernetes.Interface, journal *productioncontrol.Journal,
	cluster, intentDigest string, enrollment RegistryRehomeSuccessorEnrollment, observer ed25519.PublicKey,
	recoveryRaw []byte, recoveryPin string, registry *IndependentRegistry, route RegistryRehomeRoute,
	witnesses productioncontrol.WitnessReader) (RegistryRehomeSuccessorObservation, error) {
	return observeRegistryRehomeSuccessorServing(ctx, client, journal, cluster, intentDigest, enrollment, observer,
		recoveryRaw, recoveryPin, registry, route, readRegistryRehomeHTTP, witnesses)
}

func observeRegistryRehomeSuccessorServing(ctx context.Context, client kubernetes.Interface, journal *productioncontrol.Journal,
	cluster, intentDigest string, enrollment RegistryRehomeSuccessorEnrollment, observer ed25519.PublicKey,
	recoveryRaw []byte, recoveryPin string, registry *IndependentRegistry, route RegistryRehomeRoute,
	readHTTP registryRehomeHTTPReader, witnesses productioncontrol.WitnessReader) (RegistryRehomeSuccessorObservation, error) {
	var none RegistryRehomeSuccessorObservation
	frozen := enrollment.Cutover
	id := declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "Deployment", Namespace: frozen.Namespace, Name: frozen.Deployment}
	if client == nil || journal == nil || registry == nil || readHTTP == nil || route.Validate() != nil ||
		frozen.Phase != KubeCutoverFrozen || frozen.validate() != nil || enrollment.Provider.Validate() != nil || !componentPattern.MatchString(cluster) {
		return none, errors.New("successor observation requires the frozen enrolled provider and independent health readers")
	}
	scope := productioncontrol.Scope{ClusterID: cluster, ResourceID: nativeKubernetesResourceID(id)}
	v, err := LoadRegistryRehomeReleaseHead(ctx, journal, scope, observer, recoveryRaw, recoveryPin, witnesses)
	if err != nil {
		return none, err
	}
	reviewed, err := v.readSuccessor(ctx, journal, intentDigest)
	if err != nil {
		return none, err
	}
	intent, bundle := reviewed.intent, reviewed.bundle
	if v.Baseline.Key != frozen.Key || v.Baseline.Workload != id || bundle.Prepared.Prewrite.Generation > math.MaxInt64-2 {
		return none, errors.New("successor observation does not match the frozen release scope")
	}
	claim, result, err := journal.ReadExecution(ctx, scope, intentDigest)
	if err != nil || result != nil || v.state.Pending != intentDigest || v.state.LastFence != claim.Fence ||
		v.state.LastVerified != (productioncontrol.Version{Generation: intent.Generation, Digest: intent.CurrentDigest}) {
		return none, errors.Join(productioncontrol.ErrStaleFence, err)
	}
	services, err := BindNativeStaticServices(id, bundle.Prepared, bundle.Forward, bundle.LKG)
	if err != nil {
		return none, err
	}
	check := func(ctx context.Context) error {
		if err := verifyJournalDeploymentProvider(ctx, client, enrollment); err != nil {
			return err
		}
		head, err := journal.ReadResource(ctx, scope)
		if err != nil || head != v.state {
			return errors.Join(productioncontrol.ErrStaleFence, err)
		}
		return nil
	}
	if err := check(ctx); err != nil {
		return none, err
	}
	deployments := client.AppsV1().Deployments(id.Namespace)
	live, err := deployments.Get(ctx, id.Name, metav1.GetOptions{})
	pre := bundle.Prepared.Prewrite
	if err != nil || live.DeletionTimestamp != nil || string(live.UID) != pre.UID || live.ResourceVersion == "" {
		return none, errors.Join(errors.New("exact enrolled successor Deployment is unavailable"), err)
	}
	out := RegistryRehomeSuccessorObservation{Enrollment: enrollment, Claim: claim, LastVerified: v.state.LastVerified,
		Serving: v.state.LastVerified, Target: bundle.Prepared.LKG, Outcome: productioncontrol.NotApplied,
		registryRehomeHealthEvidence: registryRehomeHealthEvidence{Route: route}}
	release, _, manifest, _, _ := v.currentRelease()
	switch live.Generation {
	case pre.Generation:
		out.Artifact, err = v.VerifyCurrentArtifact(ctx, registry)
	case pre.Generation + 1:
		out.Outcome = productioncontrol.Applied
		out.Serving = productioncontrol.Version{Generation: intent.Generation + 1, Digest: intent.TargetDigest}
		out.Target, release, manifest = bundle.Prepared.Forward, bundle.Release, bundle.Forward
		out.Artifact, err = v.verifyReleaseArtifact(ctx, journal, registry, reviewed.restore, bundle)
	case pre.Generation + 2:
		out.Outcome = productioncontrol.Restored
		out.Serving.Generation++
		out.Artifact, err = v.VerifyCurrentArtifact(ctx, registry)
	default:
		return none, errors.New("live Deployment generation is outside the approved successor transition")
	}
	if err != nil {
		return none, err
	}
	if out.Outcome != productioncontrol.NotApplied {
		if err := journal.VerifyReleaseLaunch(ctx, claim); err != nil {
			return none, err
		}
	}
	if err := nativeDeploymentConverged(live, id, out.Target, manifest, release); err != nil {
		return none, err
	}
	if err := verifyRegistryRehomeReady(live); err != nil {
		return none, err
	}
	if err := VerifyNativeStaticServices(ctx, client.CoreV1(), manifest, services); err != nil {
		return none, err
	}
	// Only the image fields are used to match Pods; no new artifact receipt is issued.
	image := declarativerelease.ArtifactReceipt{ImmutableRef: out.Artifact.Image, TopDigest: out.Artifact.IndexDigest,
		PlatformManifestDigest: out.Artifact.ManifestDigest}
	store := KubeStore{client: client}
	pods, err := store.nativeServingPods(ctx, live, image)
	if err != nil {
		return none, err
	}
	refs := make([]RecoveryRecordRef, 0, len(services))
	for _, svc := range services {
		refs = append(refs, RecoveryRecordRef{Name: svc.Declaration.Identity.Name, UID: svc.Prewrite.UID, ResourceVersion: svc.Prewrite.ResourceVersion})
	}
	out.Placement = rehomePlacement{Deployment: recoveryRef(live), Generation: live.Generation, Pods: pods, Services: refs}
	healthCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	now := time.Now().UTC()
	out.StartedAt = now.Format(time.RFC3339Nano)
	if err := readRegistryRehomeServingHealth(healthCtx, client, release, frozen.Key, id, out.Placement,
		intentDigest, readHTTP, &out.registryRehomeHealthEvidence, now); err != nil {
		return none, err
	}
	fresh, err := deployments.Get(healthCtx, id.Name, metav1.GetOptions{})
	if err != nil || recoveryRef(fresh) != out.Placement.Deployment {
		return none, errors.Join(errors.New("successor Deployment changed during serving observation"), err)
	}
	freshPods, err := store.nativeServingPods(healthCtx, fresh, image)
	if err != nil || !slices.Equal(freshPods, out.Placement.Pods) {
		return none, errors.Join(errors.New("successor Pods changed during serving observation"), err)
	}
	if err := VerifyNativeStaticServices(healthCtx, client.CoreV1(), manifest, services); err != nil {
		return none, err
	}
	if err := check(healthCtx); err != nil {
		return none, err
	}
	if err := healthCtx.Err(); err != nil {
		return none, err
	}
	out.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
	raw, err := declarativerelease.CanonicalJSON(out)
	if err != nil {
		return none, err
	}
	out.EvidenceDigest = digest(append([]byte("fugue.registry-rehome.successor-serving.v1\x00"), raw...))
	return out, nil
}

func verifyJournalDeploymentProvider(ctx context.Context, client kubernetes.Interface, e RegistryRehomeSuccessorEnrollment) error {
	ns, err := client.CoreV1().Namespaces().Get(ctx, e.Cutover.Namespace, metav1.GetOptions{})
	if err != nil || ns.DeletionTimestamp != nil || ns.Name != e.Cutover.Namespace || string(ns.UID) != e.Provider.NamespaceUID {
		return errors.Join(errors.New("successor namespace differs from the enrolled provider"), err)
	}
	pairs, err := DeploymentCutoverPolicies(e.Cutover)
	if err != nil {
		return err
	}
	if err := VerifyKubeCutoverPolicyPairs(ctx, client, pairs); err != nil {
		return err
	}
	_, err = client.AdmissionregistrationV1().ValidatingWebhookConfigurations().Get(ctx, pairs[1].Policy.Name+"-rehome", metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		return errors.Join(errors.New("temporary rehome admission has not been removed"), err)
	}
	return nil
}
