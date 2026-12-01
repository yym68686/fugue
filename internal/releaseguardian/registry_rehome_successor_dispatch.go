package releaseguardian

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"reflect"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian/participation"
	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authentication/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type RegistryRehomeSuccessorEnrollment struct {
	Cutover  KubeDeploymentCutover                            `json:"cutover"`
	Provider productioncontrol.ParticipationKubernetesBinding `json:"provider"`
}

type RegistryRehomeSuccessorBoundary struct {
	PolicyScopeDigest    string `json:"policyScopeDigest"`
	ReleaseBindingDigest string `json:"releaseBindingDigest"`
}

// ReviewRegistryRehomeSuccessorBoundary binds technical evidence to the
// byte-exact recorded intent, approval digest and independently enrolled
// provider. Rendering this review reads only the journal.
func (v VerifiedRegistryRehomeBaseline) ReviewRegistryRehomeSuccessorBoundary(ctx context.Context, j *productioncontrol.Journal,
	e RegistryRehomeSuccessorEnrollment, intentDigest, approvalDigest string) (RegistryRehomeSuccessorBoundary, error) {
	if err := v.CheckPreparationHead(ctx, j); err != nil {
		return RegistryRehomeSuccessorBoundary{}, err
	}
	release, err := v.readSuccessor(ctx, j, intentDigest)
	if err != nil {
		return RegistryRehomeSuccessorBoundary{}, err
	}
	intent, bundle := release.intent, release.bundle
	if err := validateRegistryRehomeSuccessorFreshness(bundle); err != nil {
		return RegistryRehomeSuccessorBoundary{}, err
	}
	if err := validateSuccessorSelector(bundle); err != nil {
		return RegistryRehomeSuccessorBoundary{}, err
	}
	if err := v.validateSuccessorServingContracts(bundle); err != nil {
		return RegistryRehomeSuccessorBoundary{}, err
	}
	return registryRehomeSuccessorBoundary(e, v, intent, bundle, intentDigest, approvalDigest)
}

func registryRehomeSuccessorBoundary(e RegistryRehomeSuccessorEnrollment, v VerifiedRegistryRehomeBaseline, intent productioncontrol.Intent,
	bundle ExecutionBundle, intentDigest, approvalDigest string) (RegistryRehomeSuccessorBoundary, error) {
	var none RegistryRehomeSuccessorBoundary
	scope, err := DeploymentCutoverScope(e.Cutover, intent.ClusterID)
	id := v.Baseline.Workload
	if err != nil || e.Cutover.Phase != KubeCutoverJournal || e.Provider.Validate() != nil || scope != v.Baseline.Scope ||
		e.Cutover.Key != v.Baseline.Key || id != bundle.Prepared.Prewrite.Primary ||
		v.RollbackAnchor().Version != (productioncontrol.Version{Generation: intent.Generation, Digest: intent.CurrentDigest}) ||
		!digestPattern.MatchString(approvalDigest) {
		return none, errors.New("successor release does not match the journal-owned provider enrollment")
	}
	companions, err := v.bindStaticCompanions(bundle.Prepared, bundle.Forward, bundle.LKG)
	if err != nil {
		return none, err
	}
	policy, err := declarativerelease.CanonicalJSON(e)
	if err != nil {
		return none, err
	}
	policyDomain := "fugue.cutover.journal-policy.v1\x00"
	if len(companions.review.Draft.RBAC) != 0 {
		fences, err := registryRehomeCompanionPolicies(companions.review)
		if err != nil {
			return none, err
		}
		policy, err = declarativerelease.CanonicalJSON(struct {
			Enrollment  RegistryRehomeSuccessorEnrollment
			Permissions []KubeCutoverPolicy
		}{e, fences})
		if err != nil {
			return none, err
		}
		policyDomain = "fugue.cutover.journal-policy.v2\x00"
	}
	raw, err := declarativerelease.CanonicalJSON(struct {
		Intent, Approval, Execution string
		Rollback                    RegistryRehomeRollbackAnchor
	}{intentDigest, approvalDigest, bundle.Prepared.PlanDigest, v.RollbackAnchor()})
	if err != nil {
		return none, err
	}
	return RegistryRehomeSuccessorBoundary{
		PolicyScopeDigest:    digest(append([]byte(policyDomain), policy...)),
		ReleaseBindingDigest: digest(append([]byte("fugue.cutover.journal-release.v1\x00"), raw...)),
	}, nil
}

// RegistryRehomeSuccessorRuntime supplies the existing declarative provider
// reads and health checks. The dispatcher replaces Apply with its own CAS
// writer. Successive attempts never share a runtime or a proof cache.
type RegistryRehomeSuccessorRuntime interface {
	declarativerelease.Cluster
	RegistryRehomeSuccessorReads
	BindSuccessorArtifacts(RegistryRehomeSuccessorArtifacts) error
	BindManifestTransition(declarativerelease.PlanRelease, []byte, []byte) error
}

type RegistryRehomeSuccessorArtifacts struct {
	Forward, Rollback declarativerelease.RegistryVerification
}

type RegistryRehomeSuccessorDispatch struct {
	Claim  productioncontrol.Claim             `json:"claim"`
	Result *declarativerelease.ExecutionResult `json:"result,omitempty"`
}

// DispatchRegistryRehomeSuccessor runs a release from the imported
// baseline. A trusted observer closes the attempt separately, including any
// delayed provider requests. On interruption the journal retains its LKG.
func DispatchRegistryRehomeSuccessor(ctx context.Context, j *productioncontrol.Journal, cluster string,
	e RegistryRehomeSuccessorEnrollment, kube *rest.Config, registry *IndependentRegistry, runtime RegistryRehomeSuccessorRuntime,
	observer ed25519.PublicKey, recoveryRaw, evidence []byte, bundlePin, actor, intentDigest, approvalDigest string,
	witnesses productioncontrol.WitnessReader) (RegistryRehomeSuccessorDispatch, error) {
	var out RegistryRehomeSuccessorDispatch
	if j == nil || runtime == nil || registry == nil {
		return out, errors.New("successor dispatch requires an enrolled journal, registry, and runtime")
	}
	scope, err := DeploymentCutoverScope(e.Cutover, cluster)
	if err != nil || e.Cutover.Phase != KubeCutoverJournal || e.Provider.Validate() != nil {
		return out, errors.New("invalid journal-owned Deployment enrollment")
	}
	v, err := loadAppliedRegistryRehomeBaseline(ctx, j, scope, observer, recoveryRaw, bundlePin)
	if err != nil {
		return out, err
	}
	v.witnesses = witnesses
	release, err := v.readSuccessor(ctx, j, intentDigest)
	if err != nil {
		return out, err
	}
	intent, bundle := release.intent, release.bundle
	claim, _, err := j.ReadExecution(ctx, v.Baseline.Scope, intentDigest)
	if err == nil {
		if claim.ApprovalDigest != approvalDigest {
			return out, productioncontrol.ErrStaleFence
		}
		out.Claim = claim
		return out, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	v, err = v.withVersion(ctx, j, v.state.LastVerified)
	if err != nil {
		return out, err
	}
	boundary, err := registryRehomeSuccessorBoundary(e, v, intent, bundle, intentDigest, approvalDigest)
	if err != nil {
		return out, err
	}
	if err := j.VerifyIndependentObserverKey(observer); err != nil {
		return out, err
	}
	proof, err := readSignedDeploymentCutoverEvidence(evidence, observer)
	if err != nil {
		return out, err
	}
	client, err := boundRegistryReleaseWriter(kube, e.Provider)
	if err != nil {
		return out, err
	}
	who, err := client.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil || who.Status.UserInfo.Username != e.Cutover.Guardian {
		return out, errors.Join(errors.New("Kubernetes did not authenticate the enrolled Guardian writer"), err)
	}
	checkProvider := func(ctx context.Context) error {
		if err := proof.verifyDigests(boundary.PolicyScopeDigest, boundary.ReleaseBindingDigest); err != nil {
			return err
		}
		return verifyJournalDeploymentProvider(ctx, client, e)
	}
	if err := checkProvider(ctx); err != nil {
		return out, err
	}
	if err := v.CheckPreparationHead(ctx, j); err != nil {
		return out, err
	}
	companions, err := v.bindStaticCompanions(bundle.Prepared, bundle.Forward, bundle.LKG)
	if err != nil {
		return out, err
	}
	if err := validateSuccessorSelector(bundle); err != nil {
		return out, err
	}
	if err := v.validateSuccessorServingContracts(bundle); err != nil {
		return out, err
	}
	forward, err := v.verifyReleaseArtifact(ctx, j, registry, release.restore, bundle)
	if err != nil {
		return out, err
	}
	rollback, err := v.VerifyCurrentArtifact(ctx, registry)
	if err != nil {
		return out, err
	}
	source, _, _, _, _ := v.currentRelease()
	if err := companions.Verify(ctx, client); err != nil {
		return out, err
	}
	observed, err := runtime.ObservePredecessor(ctx, source, bundle.Prepared.LKG, rollback, bundle.LKG, companions)
	if err != nil || !observed.SameResourceCAS(bundle.Prepared.Prewrite) {
		return out, errors.Join(errors.New("successor predecessor changed after the reviewed prewrite"), err)
	}
	if err := runtime.BindSuccessorArtifacts(RegistryRehomeSuccessorArtifacts{forward, rollback}); err != nil {
		return out, err
	}
	if err := runtime.VerifyReferencedSecrets(ctx, bundle.Release, bundle.Forward); err != nil {
		return out, err
	}
	if err := runtime.BindManifestTransition(bundle.Release, bundle.Forward, bundle.LKG); err != nil {
		return out, err
	}
	if err := validateRegistryRehomeSuccessorFreshness(bundle); err != nil {
		return out, err
	}
	if err := checkProvider(ctx); err != nil {
		return out, err
	}
	if err := companions.Verify(ctx, client); err != nil {
		return out, err
	}
	if err := v.CheckPreparationHead(ctx, j); err != nil {
		return out, err
	}
	importWorker := e.Cutover.Key.Component == productioncontrol.DatabaseImportReleaseComponent
	if importWorker {
		if err := j.RequireDatabaseImportReleaseReady(ctx, scope); err != nil {
			return out, err
		}
	}
	claim, created, err := j.ReserveExecution(ctx, actor, intentDigest, approvalDigest)
	out.Claim = claim
	if err != nil || !created {
		return out, err
	}
	if importWorker {
		if err := j.WaitDatabaseImportReleaseDrained(ctx, claim); err != nil {
			return out, err
		}
	}
	launched, err := j.ReserveReleaseLaunch(ctx, actor, intent, release.raw, claim.Fence)
	if err != nil || !launched {
		return out, errors.Join(errors.New("successor could not acquire its one launch reservation"), err)
	}
	execution := &registryRehomeExecutionCluster{Cluster: runtime, source: source, lkg: bundle.Prepared.LKG,
		apply: newRegistryRehomeSuccessorApply(client, j, claim, bundle, source, companions, checkProvider, runtime.VerifyReferencedSecrets)}
	var result declarativerelease.ExecutionResult
	if release.restore == nil {
		result = declarativerelease.ExecuteJournalRehomeSuccessor(ctx, execution, bundle.Plan, bundle.Prepared, bundle.Forward, bundle.LKG)
	} else {
		result = declarativerelease.ExecuteJournalRehomeRollback(ctx, execution, bundle.Plan, bundle.Prepared, bundle.Forward, bundle.LKG, release.restore.Target)
	}
	out.Result = &result
	return out, nil
}

func validateSuccessorSelector(bundle ExecutionBundle) error {
	id := bundle.Prepared.Prewrite.Primary
	forward, err := declarativerelease.ResourceSetItem(bundle.Forward, id)
	if err != nil {
		return err
	}
	rollback, err := declarativerelease.ResourceSetItem(bundle.LKG, id)
	if err != nil {
		return err
	}
	next, _ := forward["spec"].(map[string]any)
	previous, _ := rollback["spec"].(map[string]any)
	if !reflect.DeepEqual(next["selector"], previous["selector"]) {
		return errors.New("approved successor and rollback must preserve the same Deployment selector")
	}
	return nil
}

func (v VerifiedRegistryRehomeBaseline) validateSuccessorServingContracts(bundle ExecutionBundle) error {
	source, _, _, _, _ := v.currentRelease()
	for _, release := range []declarativerelease.PlanRelease{source, bundle.Release} {
		if _, _, err := registryRehomeServingProbes(release, v.Baseline.Key, v.Baseline.Workload); err != nil {
			return err
		}
	}
	return nil
}

type registryRehomeExecutionCluster struct {
	declarativerelease.Cluster
	source declarativerelease.PlanRelease
	lkg    declarativerelease.TargetIdentity
	apply  func(context.Context, declarativerelease.TargetIdentity, []byte) error
}

func (c *registryRehomeExecutionCluster) Observe(ctx context.Context, release declarativerelease.PlanRelease, target declarativerelease.TargetIdentity, raw []byte) (declarativerelease.Observation, error) {
	if target == c.lkg {
		release = c.source
	}
	return c.Cluster.Observe(ctx, release, target, raw)
}

func (c *registryRehomeExecutionCluster) WaitHealthy(ctx context.Context, release declarativerelease.PlanRelease, target declarativerelease.TargetIdentity, raw []byte) (declarativerelease.Observation, error) {
	if target == c.lkg {
		release = c.source
	}
	return c.Cluster.WaitHealthy(ctx, release, target, raw)
}

func (c *registryRehomeExecutionCluster) Apply(ctx context.Context, _ declarativerelease.PlanRelease, target declarativerelease.TargetIdentity, raw []byte) error {
	return c.apply(ctx, target, raw)
}

func (*registryRehomeExecutionCluster) DryRunApply(context.Context, declarativerelease.PlanRelease, []byte) error {
	return errors.New("journal successor does not perform provider dry-run writes")
}

func (*registryRehomeExecutionCluster) Delete(context.Context, declarativerelease.PlanRelease, []byte, declarativerelease.Observation) error {
	return errors.New("journal successor cannot delete the enrolled Deployment")
}

func (*registryRehomeExecutionCluster) DeleteCreated(context.Context, declarativerelease.PlanRelease, []byte, declarativerelease.Observation, declarativerelease.Observation) error {
	// Every resource had to exist at prewrite. Nothing can be deleted as part
	// of compensation, including a companion whose live identity changed.
	return nil
}

func newRegistryRehomeSuccessorApply(client kubernetes.Interface, j *productioncontrol.Journal, claim productioncontrol.Claim, bundle ExecutionBundle,
	source declarativerelease.PlanRelease, companions RegistryRehomeStaticCompanions, checkProvider func(context.Context) error,
	checkSecrets func(context.Context, declarativerelease.PlanRelease, []byte) error) func(context.Context, declarativerelease.TargetIdentity, []byte) error {
	id, pre := bundle.Prepared.Prewrite.Primary, bundle.Prepared.Prewrite
	forwardAttempted, forwardConfirmed, rollbackAttempted := false, false, false
	return func(ctx context.Context, target declarativerelease.TargetIdentity, raw []byte) error {
		reject := func(err error) error { return errors.Join(declarativerelease.ErrWriteRejected, err) }
		expected, previous, priorManifest, release, generation := bundle.Forward, bundle.Prepared.LKG, bundle.LKG, source, pre.Generation
		switch {
		case target == bundle.Prepared.Forward && !forwardAttempted:
			forwardAttempted = true
		case target == bundle.Prepared.LKG && forwardConfirmed && !rollbackAttempted && pre.Generation < math.MaxInt64:
			rollbackAttempted = true
			expected, previous, priorManifest, release, generation = bundle.LKG, bundle.Prepared.Forward, bundle.Forward, bundle.Release, pre.Generation+1
		default:
			return reject(errors.New("successor write is outside the approved apply and compensation order"))
		}
		destination := bundle.Release
		if target == bundle.Prepared.LKG {
			destination = source
		}
		if err := checkSecrets(ctx, destination, expected); err != nil {
			return reject(err)
		}
		if err := checkProvider(ctx); err != nil {
			return reject(err)
		}
		if err := companions.Verify(ctx, client); err != nil {
			return reject(err)
		}
		live, err := client.AppsV1().Deployments(id.Namespace).Get(ctx, id.Name, metav1.GetOptions{})
		if err != nil || live.DeletionTimestamp != nil || string(live.UID) != pre.UID || live.Generation != generation ||
			(target == bundle.Prepared.Forward && live.ResourceVersion != pre.ResourceVersion) {
			return reject(errors.Join(errors.New("successor live Deployment differs from the exact prewrite"), err))
		}
		if err := nativeDeploymentConverged(live, id, previous, priorManifest, release); err != nil {
			return reject(err)
		}
		item, err := declarativerelease.ResourceSetItem(raw, id)
		if err != nil {
			return reject(err)
		}
		wanted, err := declarativerelease.ResourceSetItem(expected, id)
		if err != nil {
			return reject(err)
		}
		meta, _ := wanted["metadata"].(map[string]any)
		meta["uid"], meta["resourceVersion"] = pre.UID, live.ResourceVersion
		got, gotErr := declarativerelease.CanonicalJSON(item)
		want, wantErr := declarativerelease.CanonicalJSON(wanted)
		if gotErr != nil || wantErr != nil || !bytes.Equal(got, want) {
			return reject(errors.New("successor does not bind the approved Deployment bytes to the current UID and resourceVersion"))
		}
		err = patchRegistryRehomeSuccessor(ctx, client.AppsV1().RESTClient(), live, id, previous, priorManifest, target, expected, bundle.Release, func(ctx context.Context) error {
			if err := checkProvider(ctx); err != nil {
				return err
			}
			if err := companions.Verify(ctx, client); err != nil {
				return err
			}
			if bundle.Release.ComponentID == productioncontrol.DatabaseImportReleaseComponent {
				drained, err := j.DatabaseImportReleaseDrained(ctx, claim.Scope, claim.IntentDigest)
				if err != nil {
					return err
				}
				if !drained {
					return errNativeImportDrainPending
				}
			}
			return j.VerifyOpenClaim(ctx, claim)
		})
		if err == nil && target == bundle.Prepared.Forward {
			forwardConfirmed = true
		}
		return err
	}
}

// Patch only the approved difference between manifests. The rehome's
// temporary writer acquired Kubernetes field ownership of the mirror
// reference, so taking ownership of the whole object with SSA would conflict.
func patchRegistryRehomeSuccessor(ctx context.Context, client rest.Interface, live *appsv1.Deployment,
	id declarativerelease.ResourceIdentity, previous declarativerelease.TargetIdentity, oldRaw []byte,
	target declarativerelease.TargetIdentity, nextRaw []byte, release declarativerelease.PlanRelease, check func(context.Context) error) error {
	reject := func(err error) error { return errors.Join(declarativerelease.ErrWriteRejected, err) }
	old, err := declarativerelease.ResourceSetItem(oldRaw, id)
	if err != nil {
		return reject(err)
	}
	next, err := declarativerelease.ResourceSetItem(nextRaw, id)
	if err != nil {
		return reject(err)
	}
	before, err := declarativerelease.CanonicalJSON(old)
	if err != nil {
		return reject(err)
	}
	meta, ok := next["metadata"].(map[string]any)
	if !ok {
		return reject(errors.New("successor Deployment metadata is missing"))
	}
	meta["uid"], meta["resourceVersion"] = string(live.UID), live.ResourceVersion
	after, err := declarativerelease.CanonicalJSON(next)
	if err != nil {
		return reject(err)
	}
	patch, err := strategicpatch.CreateTwoWayMergePatch(before, after, appsv1.Deployment{})
	if err != nil || live.Generation == math.MaxInt64 || previous == target {
		return reject(errors.Join(errors.New("successor has no exact reviewed Deployment delta"), err))
	}
	current, err := json.Marshal(live)
	if err != nil {
		return reject(err)
	}
	projection, err := strategicpatch.StrategicMergePatch(current, patch, appsv1.Deployment{})
	var wanted appsv1.Deployment
	if err != nil || json.Unmarshal(projection, &wanted) != nil || !reflect.DeepEqual(wanted.Spec.Selector, live.Spec.Selector) ||
		nativeDeploymentConverged(&wanted, id, target, nextRaw, release) != nil || reflect.DeepEqual(wanted.Spec, live.Spec) {
		return reject(errors.Join(errors.New("reviewed patch cannot produce the target from the live Deployment"), err))
	}
	if err := check(ctx); err != nil {
		return reject(err)
	}
	var updated appsv1.Deployment
	err = client.Patch(types.StrategicMergePatchType).Namespace(id.Namespace).Resource("deployments").Name(id.Name).
		Param("fieldManager", release.Workload.FieldManager).MaxRetries(0).Body(patch).Do(ctx).Into(&updated)
	if err != nil {
		if apierrors.IsConflict(err) || apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) ||
			apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) || apierrors.IsNotFound(err) {
			return reject(err)
		}
		return fmt.Errorf("%w: successor Deployment CAS: %v", declarativerelease.ErrWriteOutcomeUnknown, err)
	}
	if updated.Name != id.Name || updated.Namespace != id.Namespace || updated.UID != live.UID ||
		updated.ResourceVersion == "" || updated.ResourceVersion == live.ResourceVersion ||
		updated.Generation != live.Generation+1 || updated.DeletionTimestamp != nil ||
		nativeDeploymentConverged(&updated, id, target, nextRaw, release) != nil {
		return fmt.Errorf("%w: successor response differs from the approved Deployment", declarativerelease.ErrWriteOutcomeUnknown)
	}
	return nil
}

func boundRegistryReleaseWriter(config *rest.Config, provider productioncontrol.ParticipationKubernetesBinding) (kubernetes.Interface, error) {
	if config == nil || config.Insecure || config.ExecProvider != nil || config.AuthProvider != nil ||
		config.Transport != nil || config.WrapTransport != nil || config.Proxy != nil || config.Dial != nil ||
		config.Impersonate.UserName != "" || config.Impersonate.UID != "" || len(config.Impersonate.Groups) != 0 || len(config.Impersonate.Extra) != 0 {
		return nil, errors.New("registry release requires TLS and dedicated Kubernetes credentials")
	}
	cfg, err := participation.BindKubernetesConfig(config, provider)
	if err != nil {
		return nil, err
	}
	cfg.NextProtos = []string{"http/1.1"}
	tls, err := rest.TLSConfigFor(cfg)
	if err != nil {
		return nil, err
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	wrapper, err := rest.HTTPWrappersForConfig(cfg, &http.Transport{
		Protocols: protocols, TLSClientConfig: tls, DisableKeepAlives: true,
	})
	if err != nil {
		return nil, fmt.Errorf("construct enrolled Guardian transport: %w", err)
	}
	return kubernetes.NewForConfigAndClient(cfg, &http.Client{Transport: wrapper, Timeout: 8 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }})
}
