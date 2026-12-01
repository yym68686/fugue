package releaseguardian

import (
	"context"
	"crypto/ed25519"
	"errors"
	"net/http"
	"reflect"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	admission "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// RenderRegistryRehomeKubeFence renders separate stages, not an applyable
// bundle. The operator must establish fail-closed webhook admission before
// replacing the plain freeze's workload policy with the exception.
func RenderRegistryRehomeKubeFence(enrollment RegistryRehomeKubeEnrollment) (RegistryRehomeFencePreview, error) {
	gate, err := enrollment.render()
	if err != nil {
		return RegistryRehomeFencePreview{}, err
	}
	return RegistryRehomeFencePreview{Webhook: gate.hook, Policies: gate.pairs}, nil
}

type RegistryRehomeFencePreview struct {
	Webhook  *admission.ValidatingWebhookConfiguration `json:"webhook"`
	Policies []KubeCutoverPolicy                       `json:"policies"`
}

type RegistryRehomeAdmissionPreview struct {
	IntentDigest          string `json:"intentDigest"`
	PolicyScopeDigest     string `json:"policyScopeDigest"`
	ProviderWriteDigest   string `json:"providerWriteDigest"`
	DeploymentPatchDigest string `json:"deploymentPatchDigest"`
	ResourceVersion       string `json:"deploymentResourceVersion"`
	PermissionsFences     int    `json:"permissionsFences,omitempty"`
}

// RegistryRehomeKubeEnrollment binds the only Kubernetes object which a
// one-shot registry rehome writer can update. The cutover must still be in
// its frozen phase; this enrollment grants no permissions and installs no
// admission policy.
type RegistryRehomeKubeEnrollment struct {
	Cutover                   KubeDeploymentCutover                            `json:"cutover"`
	Provider                  productioncontrol.ParticipationKubernetesBinding `json:"provider"`
	Writer                    string                                           `json:"writer"`
	DeploymentUID             string                                           `json:"deploymentUID"`
	DeploymentResourceVersion string                                           `json:"deploymentResourceVersion"`
	DeploymentGeneration      int64                                            `json:"deploymentGeneration"`
	AdmissionEndpoint         string                                           `json:"admissionEndpoint"`
	AdmissionCABundle         []byte                                           `json:"admissionCABundle,omitempty"`
}

// ObserveRegistryRehomeAdmissionPreview computes the same policy and write
// digests from an exact submission and a pinned live read. For permissions
// companions this is the proposed boundary only; execution still rejects
// the draft. It neither checks installed admission nor certifies revocation
// or drainage.
// The caller must bind a read-only client to enrollment.Provider.
func ObserveRegistryRehomeAdmissionPreview(ctx context.Context, client kubernetes.Interface, enrollment RegistryRehomeKubeEnrollment,
	submission productioncontrol.Submission, expectedIntent string, raw []byte, archiveDigest string) (RegistryRehomeAdmissionPreview, error) {
	return observeRegistryRehomeAdmissionBoundary(ctx, client, enrollment, submission, expectedIntent, raw, archiveDigest, false)
}

// ObserveInstalledRegistryRehomeAdmission verifies the exact stored webhook,
// Deployment policies and permissions fences around the reviewed patch read.
// It does not send dry-run patches, test provider propagation, or check old
// credential revocation or request drainage.
func ObserveInstalledRegistryRehomeAdmission(ctx context.Context, client kubernetes.Interface, enrollment RegistryRehomeKubeEnrollment,
	submission productioncontrol.Submission, expectedIntent string, raw []byte, archiveDigest string) (RegistryRehomeAdmissionPreview, error) {
	return observeRegistryRehomeAdmissionBoundary(ctx, client, enrollment, submission, expectedIntent, raw, archiveDigest, true)
}

func observeRegistryRehomeAdmissionBoundary(ctx context.Context, client kubernetes.Interface, enrollment RegistryRehomeKubeEnrollment,
	submission productioncontrol.Submission, expectedIntent string, raw []byte, archiveDigest string, installed bool) (RegistryRehomeAdmissionPreview, error) {
	var none RegistryRehomeAdmissionPreview
	if client == nil {
		return none, errors.New("registry rehome admission preview requires read-only provider access")
	}
	gate, err := enrollment.render()
	if err != nil {
		return none, err
	}
	intent, err := submission.Intent.Digest()
	if err != nil || intent != expectedIntent {
		return none, errors.New("registry rehome admission preview differs from the reviewed intent")
	}
	review, err := InspectRegistryRehomeSubmission(submission)
	id := review.Draft.Workload
	if err != nil || review.Source.Key != enrollment.Cutover.Key || review.Draft.Component != enrollment.Cutover.MonitorComponent ||
		id.Namespace != enrollment.Cutover.Namespace || id.Name != enrollment.Cutover.Deployment {
		return none, errors.Join(errors.New("registry rehome admission preview differs from the exact workload enrollment"), err)
	}
	archive, err := readReleaseRecoveryArchive(raw, archiveDigest)
	if err != nil {
		return none, err
	}
	if _, _, err := deriveRegistryRehomeRecovery(archive, review); err != nil {
		return none, err
	}
	cas, preview, err := inspectRegistryRehomeWrite(ctx, client, gate, review, archive, installed)
	if err != nil {
		return none, err
	}
	preview.IntentDigest = intent
	preview.DeploymentPatchDigest = digest(cas.patch)
	preview.ResourceVersion = cas.source.ResourceVersion
	return preview, nil
}

// inspectRegistryRehomeWrite is the common provider-side preflight for the
// standalone observer and dispatcher. Callers bind the intent and sealed
// archive first; the dispatcher separately verifies its writer identity.
// This function issues only named GETs and never reserves a write.
func inspectRegistryRehomeWrite(ctx context.Context, client kubernetes.Interface, gate registryRehomeKubeFence,
	review RegistryRehomeReview, archive verifiedReleaseRecoveryArchive, installed bool) (rehomeDeploymentCAS, RegistryRehomeAdmissionPreview, error) {
	fail := func(err error) (rehomeDeploymentCAS, RegistryRehomeAdmissionPreview, error) {
		return rehomeDeploymentCAS{}, RegistryRehomeAdmissionPreview{}, err
	}
	gate, err := gate.withCompanionPolicies(review)
	if err != nil {
		return fail(err)
	}
	id := review.Draft.Workload
	checkNamespace := func() error {
		ns, err := client.CoreV1().Namespaces().Get(ctx, id.Namespace, metav1.GetOptions{})
		if err != nil || ns == nil || ns.DeletionTimestamp != nil || string(ns.UID) != gate.provider.NamespaceUID {
			return errors.Join(errors.New("registry rehome namespace differs from the enrolled provider"), err)
		}
		return nil
	}
	checkBoundary := func() error {
		if err := checkNamespace(); err != nil {
			return err
		}
		if installed {
			return gate.verify(ctx, client)
		}
		return nil
	}
	if err := checkBoundary(); err != nil {
		return fail(err)
	}
	checkSource := func() error {
		observed, err := observeRegistryRehomeSource(ctx, client, archive, review.Source.Key.Group)
		if err != nil || !reflect.DeepEqual(observed, review.Source) {
			return errors.Join(errors.New("live release no longer matches the reviewed rehome source"), err)
		}
		return nil
	}
	if err := checkSource(); err != nil {
		return fail(err)
	}
	live, err := client.AppsV1().Deployments(id.Namespace).Get(ctx, id.Name, metav1.GetOptions{})
	if err != nil {
		return fail(err)
	}
	cas, err := prepareRegistryRehomeDeploymentCAS(review, live)
	if err != nil {
		return fail(err)
	}
	policy, write, err := gate.digests(cas)
	if err != nil {
		return fail(err)
	}
	if installed || len(gate.permissions) != 0 {
		if err := checkSource(); err != nil {
			return fail(err)
		}
	}
	if installed {
		if err := checkBoundary(); err != nil {
			return fail(err)
		}
	}
	return cas, RegistryRehomeAdmissionPreview{
		PolicyScopeDigest: policy, ProviderWriteDigest: write, PermissionsFences: len(gate.permissions),
	}, nil
}

// RegistryRehomeKubernetesDispatchResult reports a durable claim and whether
// this invocation submitted the single provider write. A submitted write is
// not proof of verified health or a settled LKG.
type RegistryRehomeKubernetesDispatchResult struct {
	Claim     productioncontrol.Claim `json:"claim"`
	Submitted bool                    `json:"submitted"`
	Workload  RecoveryRecordRef       `json:"workload,omitempty"`
}

// DispatchRegistryRehomeKubernetes constructs the exact provider fence from
// an independently enrolled frozen Deployment and attempts at most the
// journal's single-use write. It never creates or updates the fence itself.
func DispatchRegistryRehomeKubernetes(ctx context.Context, config *rest.Config, enrollment RegistryRehomeKubeEnrollment,
	cluster string, ledger *productioncontrol.Journal, observer ed25519.PublicKey, archive []byte, archiveDigest,
	actor, intentDigest, approvalDigest string, evidence []byte) (RegistryRehomeKubernetesDispatchResult, error) {
	var none RegistryRehomeKubernetesDispatchResult
	if config == nil || enrollment.Cutover.Phase != KubeCutoverFrozen {
		return none, errors.New("registry rehome dispatch requires an enrolled frozen Deployment")
	}
	gate, err := enrollment.render()
	if err != nil {
		return none, err
	}
	dispatcher, err := newRegistryRehomeDispatcher(config, gate, cluster, ledger, observer, archive, archiveDigest)
	if err != nil {
		return none, err
	}
	return dispatcher.dispatch(ctx, actor, intentDigest, approvalDigest, evidence)
}

// NewRegistryRehomeKubernetesAdmissionHandler creates the independent
// provider-side read-only admission check. The approved digests are fixed at
// construction time, never obtained from AdmissionReview; provider state is
// looked up using the journal reader each time a live write is admitted.
func NewRegistryRehomeKubernetesAdmissionHandler(enrollment RegistryRehomeKubeEnrollment, cluster string,
	submission productioncontrol.Submission, intentDigest, approvalDigest string,
	ledger *productioncontrol.Journal, observer ed25519.PublicKey) (http.Handler, error) {
	return newRegistryRehomeKubernetesAdmissionHandler(enrollment, cluster, submission, intentDigest, approvalDigest, ledger, observer, nil, nil, "")
}

// NewRegistryRehomeKubernetesAdmissionWithPermissions adds an independent
// Kubernetes reader and the pinned archive used to verify permission objects.
// Neither is taken from the admitted request.
func NewRegistryRehomeKubernetesAdmissionWithPermissions(enrollment RegistryRehomeKubeEnrollment, cluster string,
	submission productioncontrol.Submission, intentDigest, approvalDigest string, ledger *productioncontrol.Journal, observer ed25519.PublicKey,
	config *rest.Config, raw []byte, pin string) (http.Handler, error) {
	client, err := newRegistryRehomePermissionsReader(config, enrollment.Provider)
	if err != nil {
		return nil, err
	}
	return newRegistryRehomeKubernetesAdmissionHandler(enrollment, cluster, submission, intentDigest, approvalDigest, ledger, observer, client, raw, pin)
}

func newRegistryRehomeKubernetesAdmissionHandler(enrollment RegistryRehomeKubeEnrollment, cluster string,
	submission productioncontrol.Submission, intentDigest, approvalDigest string, ledger *productioncontrol.Journal, observer ed25519.PublicKey,
	client kubernetes.Interface, raw []byte, pin string) (http.Handler, error) {
	if ledger == nil || enrollment.Cutover.Phase != KubeCutoverFrozen || !digestPattern.MatchString(approvalDigest) {
		return nil, errors.New("registry rehome admission requires an enrolled frozen Deployment and read-only journal")
	}
	identity, err := submission.Intent.Digest()
	if err != nil || identity != intentDigest || submission.Intent.ClusterID != cluster ||
		submission.Intent.Operation != productioncontrol.ComponentRegistryMove ||
		submission.Intent.ResourceID != nativeKubernetesResourceID(declarativerelease.ResourceIdentity{
			APIVersion: "apps/v1", Kind: "Deployment", Namespace: enrollment.Cutover.Namespace, Name: enrollment.Cutover.Deployment,
		}) {
		return nil, errors.New("registry rehome admission submission does not match its fixed journal scope")
	}
	review, err := InspectRegistryRehomeSubmission(submission)
	if err != nil || review.Source.Key != enrollment.Cutover.Key || review.Draft.Component != enrollment.Cutover.MonitorComponent ||
		review.Draft.Workload.Namespace != enrollment.Cutover.Namespace ||
		review.Draft.Workload.Name != enrollment.Cutover.Deployment {
		return nil, errors.Join(errors.New("registry rehome admission submission differs from its exact workload enrollment"), err)
	}
	scope := productioncontrol.Scope{ClusterID: cluster, ResourceID: submission.Intent.ResourceID}
	reader, err := productioncontrol.NewRegistryRehomeAdmissionReader(ledger, scope, observer)
	if err != nil {
		return nil, err
	}
	gate, err := enrollment.render()
	if err != nil {
		return nil, err
	}
	var boundary func(context.Context) error
	if client != nil {
		if len(review.Draft.RBAC) == 0 {
			return nil, errors.New("permissions admission reader requires a version 2 review")
		}
		archive, err := readReleaseRecoveryArchive(raw, pin)
		if err != nil {
			return nil, err
		}
		if _, _, err := deriveRegistryRehomeRecovery(archive, review); err != nil {
			return nil, err
		}
		gate, err = gate.withCompanionPolicies(review)
		if err != nil {
			return nil, err
		}
		boundary = func(ctx context.Context) error {
			return verifyRegistryRehomeAdmissionPermissions(ctx, client, gate, review, archive)
		}
	}
	return registryRehomeAdmissionWithBoundary(gate, review, func(ctx context.Context) error {
		return ledger.VerifyRecordedApproval(ctx, submission.Intent, approvalDigest)
	}, func(ctx context.Context, policy, write string) error {
		if enrollment.Cutover.Key.Component == productioncontrol.DatabaseImportReleaseComponent {
			drained, err := ledger.DatabaseImportReleaseDrained(ctx, scope, intentDigest)
			if err != nil {
				return err
			}
			if !drained {
				return errNativeImportDrainPending
			}
		}
		return reader.VerifyPendingIntentWrite(ctx, intentDigest, approvalDigest, policy, write)
	}, boundary)
}

func verifyRegistryRehomeAdmissionPermissions(ctx context.Context, client kubernetes.Interface,
	gate registryRehomeKubeFence, review RegistryRehomeReview, archive verifiedReleaseRecoveryArchive) error {
	ctx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()
	ns, err := client.CoreV1().Namespaces().Get(ctx, gate.cutover.Namespace, metav1.GetOptions{})
	if err != nil || ns == nil || ns.Name != gate.cutover.Namespace || ns.DeletionTimestamp != nil || string(ns.UID) != gate.provider.NamespaceUID {
		return errors.Join(errors.New("permissions admission namespace does not match the enrolled provider"), err)
	}
	return verifyFrozenRegistryRehomeCompanions(ctx, client, review, archive)
}

func (enrollment RegistryRehomeKubeEnrollment) render() (registryRehomeKubeFence, error) {
	scope := registryRehomeKubeScope{Writer: enrollment.Writer, UID: enrollment.DeploymentUID,
		ResourceVersion: enrollment.DeploymentResourceVersion, Generation: enrollment.DeploymentGeneration}
	return renderRegistryRehomeKubeFence(enrollment.Cutover, enrollment.Provider, scope,
		enrollment.AdmissionEndpoint, enrollment.AdmissionCABundle)
}
