package releaseguardian

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	"fugue/internal/testfixture/kubeadmission"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
)

type registryRehomeSuccessorTestEvidence struct {
	publicationTestEvidence
	claim  productioncontrol.Claim
	intent productioncontrol.Intent
	result productioncontrol.ExecutionResult
}

func (e registryRehomeSuccessorTestEvidence) VerifyTerminal(_ context.Context, c productioncontrol.Claim, i productioncontrol.Intent, r productioncontrol.ExecutionResult) error {
	if c != e.claim || i != e.intent || r != e.result {
		return errors.New("successor settlement differs from the isolated fixture")
	}
	return nil
}

type registryRehomeWitnessFiles map[string][]byte

func (f registryRehomeWitnessFiles) ReadExecutionWitness(_ context.Context, ref string) ([]byte, error) {
	raw, ok := f[ref]
	if !ok {
		return nil, errors.New("missing isolated terminal witness")
	}
	return raw, nil
}

func registryRehomeTestProvider(t *testing.T, ctx context.Context, client kubernetes.Interface, config *rest.Config, namespace string) productioncontrol.ParticipationKubernetesBinding {
	t.Helper()
	ns, err := client.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
	ca, _ := pem.Decode(config.CAData)
	if err != nil || ca == nil {
		t.Fatalf("fixture provider enrollment: %v", err)
	}
	return productioncontrol.ParticipationKubernetesBinding{Endpoint: config.Host, CADigest: digest(ca.Bytes), NamespaceUID: string(ns.UID)}
}

func prepareRegistryRehomeSuccessorFixture(t *testing.T, raw []byte, baseline RegistryRehomeBaseline, live rehomePlacement,
	old declarativerelease.PlanRelease, image declarativerelease.ArtifactReceipt,
	change func(*declarativerelease.ExecutionPlan)) map[string][]byte {
	t.Helper()
	lkg, input, err := ExportRegistryRehomeReleaseInput(raw, baseline.RecoveryBundle, "current")
	if err != nil {
		t.Fatal(err)
	}
	previous := baseline.Current
	return prepareJournalSuccessorFixture(t, baseline.Key, baseline.Workload, live, old, previous.Target,
		previous.Artifact.RecoveryImage.IndexDigest, lkg, input.Companions, image, change)
}

func prepareJournalSuccessorFixture(t *testing.T, key Key, workload declarativerelease.ResourceIdentity, live rehomePlacement,
	old declarativerelease.PlanRelease, previous declarativerelease.TargetIdentity, previousIndex string, lkg []byte,
	companions []declarativerelease.ResourceIdentity, image declarativerelease.ArtifactReceipt,
	change func(*declarativerelease.ExecutionPlan)) map[string][]byte {
	t.Helper()
	release := guardianPlanRelease(key, image.OCIRevision, previous.ConfigSHA, previousIndex, old.Delivery)
	release.ExpectedPreviousManifestSHA, release.ExpectedPreviousOCIRevision = previous.ManifestSHA, previous.OCIRevision
	release.Health = old.Health
	release.Artifact.Repository = image.Repository
	plan := guardianPlan(t, previous.ConfigSHA, image.OCIRevision, release)
	receipt, err := declarativerelease.MaterializeArtifactReceipt(plan, key.Component, declarativerelease.RegistryVerification{
		Image: image.ImmutableRef, IndexDigest: image.TopDigest, ManifestDigest: image.PlatformManifestDigest, ConfigDigest: image.ConfigDigest,
		OCIRevision: image.OCIRevision, Platform: image.Platform, Verification: "registry_manifest_config_and_layer_get",
		BlobCount: 2, LayerProbeCount: 1, RequestCount: 4, TotalLayerBytes: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	manifest, _ := guardianManifests(t, plan, receipt)
	set, err := declarativerelease.DecodeResourceSet(bytes.NewReader(lkg))
	if err != nil {
		t.Fatal(err)
	}
	item, err := declarativerelease.ResourceSetItem(manifest, workload)
	if err != nil {
		t.Fatal(err)
	}
	// Retain the approved Pod HTTP port when materializing the new image.
	podSpec := func(item map[string]any) map[string]any {
		return item["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	}
	podSpec(item)["containers"].([]any)[0].(map[string]any)["ports"] =
		podSpec(set.Items[0])["containers"].([]any)[0].(map[string]any)["ports"]
	set.Items[0] = item
	forward, err := declarativerelease.CanonicalJSON(set)
	if err != nil {
		t.Fatal(err)
	}
	target := declarativerelease.TargetIdentity{Present: true, ImageRef: image.ImmutableRef, ConfigSHA: image.OCIRevision,
		ManifestSHA: image.OCIRevision, OCIRevision: image.OCIRevision, ManifestDigest: digest(forward)}
	prepared := guardianPrepared(t, plan, plan.Releases[0], receipt, target, previous, time.Now().UTC())
	p := &prepared.Prewrite
	p.UID, p.ResourceVersion, p.Generation, p.ObservedGeneration = live.Deployment.UID, live.Deployment.ResourceVersion, live.Generation, live.Generation
	p.Resources[0].UID, p.Resources[0].ResourceVersion, p.Resources[0].Generation = p.UID, p.ResourceVersion, p.Generation
	for _, id := range companions {
		observation := declarativerelease.ResourceObservation{Identity: id, Present: true, ObjectDigest: testDigest, FieldManagers: []string{release.Workload.FieldManager}}
		for _, ref := range live.Services {
			if id.Kind == "Service" && ref.Name == id.Name && id.Namespace == workload.Namespace {
				observation.UID, observation.ResourceVersion = ref.UID, ref.ResourceVersion
			}
		}
		for _, ref := range live.RBAC {
			if ref.Live.Identity == id {
				observation.UID, observation.ResourceVersion, observation.Generation = ref.Live.UID, ref.ResourceVersion, ref.Live.Generation
			}
		}
		if observation.UID == "" || observation.ResourceVersion == "" {
			t.Fatalf("missing fixture companion %v", id)
		}
		p.Resources = append(p.Resources, observation)
	}
	if change != nil {
		change(&prepared)
	}
	prepared.PlanDigest = ""
	unsigned, _ := declarativerelease.CanonicalJSON(prepared)
	prepared.PlanDigest = digest(unsigned)
	files := map[string][]byte{"forward.json": forward, "lkg.json": lkg}
	for name, value := range map[string]any{"release-plan.json": plan, "artifact-receipt.json": receipt, "execution-plan.json": prepared} {
		files[name], _ = declarativerelease.CanonicalJSON(value)
	}
	return files
}

type fixtureRehomeSuccessorReads struct {
	client kubernetes.Interface
	cas    declarativerelease.Observation
	reads  int
	drift  bool
}

type fixtureRehomeSuccessorRuntime struct {
	*fixtureRehomeSuccessorReads
	declarativerelease.Cluster
	failImage string
}

func (r *fixtureRehomeSuccessorRuntime) ObserveCAS(ctx context.Context, release declarativerelease.PlanRelease, raw []byte) (declarativerelease.Observation, error) {
	cas, err := r.fixtureRehomeSuccessorReads.ObserveCAS(ctx, release, raw)
	if err != nil {
		return cas, err
	}
	live, err := r.client.AppsV1().Deployments(cas.Primary.Namespace).Get(ctx, cas.Primary.Name, metav1.GetOptions{})
	if err != nil {
		return cas, err
	}
	cas.Generation, cas.ResourceVersion = live.Generation, live.ResourceVersion
	cas.Resources[0].Generation, cas.Resources[0].ResourceVersion = live.Generation, live.ResourceVersion
	return cas, nil
}

func (r *fixtureRehomeSuccessorRuntime) WaitHealthy(ctx context.Context, release declarativerelease.PlanRelease,
	target declarativerelease.TargetIdentity, raw []byte) (declarativerelease.Observation, error) {
	observed, err := r.ObserveCAS(ctx, release, raw)
	if err != nil {
		return observed, err
	}
	live, err := r.client.AppsV1().Deployments(observed.Primary.Namespace).Get(ctx, observed.Primary.Name, metav1.GetOptions{})
	if err != nil {
		return observed, err
	}
	if err := nativeDeploymentConverged(live, observed.Primary, target, raw, release); err != nil {
		return observed, err
	}
	if target.ImageRef == r.failImage {
		return observed, errors.New("fixture candidate failed health")
	}
	observed.ImageRef, observed.ConfigSHA, observed.ManifestSHA, observed.OCIRevision = target.ImageRef, target.ConfigSHA, target.ManifestSHA, target.OCIRevision
	observed.ObservedGeneration = observed.Generation
	return observed, nil
}

func (*fixtureRehomeSuccessorRuntime) Converged(context.Context, declarativerelease.PlanRelease, []byte) error {
	return nil
}

func (*fixtureRehomeSuccessorRuntime) VerifyOwnershipConverged(context.Context, declarativerelease.PlanRelease, []byte) error {
	return nil
}

func (*fixtureRehomeSuccessorRuntime) BindManifestTransition(declarativerelease.PlanRelease, []byte, []byte) error {
	return nil
}

func (*fixtureRehomeSuccessorRuntime) BindSuccessorArtifacts(p RegistryRehomeSuccessorArtifacts) error {
	if p.Forward.Image == "" || p.Rollback.Image == "" || p.Forward.Image == p.Rollback.Image {
		return errors.New("fixture runtime did not receive both independently verified images")
	}
	return nil
}

func (r *fixtureRehomeSuccessorReads) ObserveCAS(context.Context, declarativerelease.PlanRelease, []byte) (declarativerelease.Observation, error) {
	r.reads++
	got := r.cas
	if r.reads > 1 && r.drift {
		got.Resources = append([]declarativerelease.ResourceObservation(nil), got.Resources...)
		got.Resources[1].ResourceVersion = "99999"
	}
	return got, nil
}

func (r *fixtureRehomeSuccessorReads) VerifyReferencedSecrets(context.Context, declarativerelease.PlanRelease, []byte) error {
	return nil
}

func (r *fixtureRehomeSuccessorReads) ObservePredecessor(ctx context.Context, _ declarativerelease.PlanRelease,
	target declarativerelease.TargetIdentity, image declarativerelease.RegistryVerification, manifest []byte, companions RegistryRehomeStaticCompanions) (declarativerelease.Observation, error) {
	if target.ImageRef != image.Image || r.cas.ImageRef != image.Image || len(companions.services) != 1 {
		return declarativerelease.Observation{}, errors.New("invalid fixture predecessor")
	}
	return r.cas, companions.Verify(ctx, r.client)
}

func TestRegistryRehomeKubernetesFenceAtProvider(t *testing.T) {
	base := registryRehomeTestDeployment()
	base.UID, base.ResourceVersion, base.Generation = "", "", 0
	frozen := cutoverFixture()
	frozen.Namespace, frozen.Deployment = base.Namespace, base.Name
	const writer = "system:serviceaccount:fixture-identities:temporary-rehome"
	const legacy = "system:serviceaccount:fixture-identities:old-publisher"
	cfg, principals := kubeadmission.Start(t, writer, legacy, frozen.Guardian, frozen.DeploymentStatusWriter)
	admin := admissionClient(t, cfg, "")
	mover := admissionClient(t, principals[writer], "")
	old := admissionClient(t, principals[legacy], "")
	ordinary := admissionClient(t, principals[frozen.Guardian], "")
	controller := admissionClient(t, principals[frozen.DeploymentStatusWriter], "")
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	createAdmissionTestNamespace(t, ctx, admin, base.Namespace)
	workloads := admin.AppsV1().Deployments(base.Namespace)
	source, err := workloads.Create(ctx, base.DeepCopy(), metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	review := registryRehomeTestReview(t, source)
	cas, err := prepareRegistryRehomeDeploymentCAS(review, source)
	if err != nil {
		t.Fatal(err)
	}
	policies := admin.AdmissionregistrationV1()
	fenced := registryRehomeKubeScope{writer, string(source.UID), source.ResourceVersion, source.Generation}
	var handler atomic.Pointer[registryRehomeAdmissionHandler]
	var unavailable atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h := handler.Load(); h != nil && !unavailable.Load() {
			h.ServeHTTP(w, r)
		} else {
			http.Error(w, "fixture admission unavailable", http.StatusServiceUnavailable)
		}
	}))
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	provider := registryRehomeTestProvider(t, ctx, admin, cfg, base.Namespace)
	gate, err := renderRegistryRehomeKubeFence(frozen, provider, fenced, server.URL+registryRehomeAdmissionPath, ca)
	if err != nil {
		t.Fatal(err)
	}
	policyDigest, providerDigest, err := gate.digests(cas)
	if err != nil {
		t.Fatal(err)
	}
	var pending atomic.Bool
	var liveChecks atomic.Int32
	validator, err := registryRehomeAdmissionServer(gate, review, func(context.Context) error { return nil }, func(_ context.Context, policy, provider string) error {
		liveChecks.Add(1)
		if !pending.Load() || policy != policyDigest || provider != providerDigest {
			return errors.New("fixture has no exact pending signed claim")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	handler.Store(validator)
	patch := func(client kubernetes.Interface, payload []byte, dry bool) error {
		opts := metav1.PatchOptions{}
		if dry {
			opts.DryRun = []string{metav1.DryRunAll}
		}
		_, err := client.AppsV1().Deployments(base.Namespace).Patch(ctx, base.Name, types.JSONPatchType, payload, opts)
		return err
	}
	waitForCutover(t, ctx, admin, frozen, func(context.Context) (bool, error) {
		return isCutoverDenial(patch(mover, cas.patch, true)), nil
	})
	if err := gate.verify(ctx, mover); err == nil {
		t.Fatal("plain freeze was accepted as enrolled exact admission")
	}
	if _, err := policies.ValidatingWebhookConfigurations().Create(ctx, gate.hook, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, pair := range gate.pairs {
		oldPolicy, err := policies.ValidatingAdmissionPolicies().Get(ctx, pair.Policy.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		next := pair.Policy.DeepCopy()
		next.ResourceVersion = oldPolicy.ResourceVersion
		if _, err := policies.ValidatingAdmissionPolicies().Update(ctx, next, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	var probeErr error
	if err := wait.PollUntilContextTimeout(ctx, 150*time.Millisecond, 12*time.Second, true, func(context.Context) (bool, error) {
		probeErr = patch(mover, cas.patch, true)
		return probeErr == nil, nil
	}); err != nil {
		t.Fatalf("exact dry-run did not reach the provider admission gate: %v (last response %v)", err, probeErr)
	}
	if err := gate.verify(ctx, mover); err != nil {
		t.Fatalf("exact enforced policy failed readback: %v", err)
	}
	denied := func(err error, fragment string) {
		t.Helper()
		if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), fragment) {
			t.Fatalf("expected a forbidden request from %q, got %v", fragment, err)
		}
	}
	denied(patch(mover, cas.patch, false), "no matching live journal claim")
	for _, client := range []kubernetes.Interface{old, ordinary, admin} {
		denied(patch(client, cas.patch, true), "Fugue")
	}
	pending.Store(true)
	for _, op := range []rehomePatchOperation{
		{"replace", "/spec/replicas", 3},
		{"replace", "/spec/template/spec/imagePullSecrets/0/name", "unreviewed-credentials"},
		{"replace", "/spec/template/spec/containers/0/args/0", "unexpected-argument"},
		{"replace", "/metadata/labels/app", "unexpected-label"},
	} {
		var changes []rehomePatchOperation
		if err := json.Unmarshal(cas.patch, &changes); err != nil {
			t.Fatal(err)
		}
		p, err := json.Marshal(append(changes, op))
		if err != nil {
			t.Fatal(err)
		}
		denied(patch(mover, p, false), "object differs from the reviewed image-only change")
	}
	if liveChecks.Load() != 1 {
		t.Fatalf("authorized wrong proposals or ran authorization on dry-run: %d checks", liveChecks.Load())
	}
	unavailable.Store(true)
	if err := patch(mover, cas.patch, false); err == nil || !strings.Contains(err.Error(), "failed calling webhook") {
		t.Fatalf("missing provider webhook did not fail closed: %v", err)
	}
	if _, err := controller.AppsV1().Deployments(base.Namespace).UpdateStatus(ctx, source.DeepCopy(),
		metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}}); err != nil {
		t.Fatalf("normal status reconciliation must remain independent of the rehome webhook: %v", err)
	}
	if rv, err := workloads.Get(ctx, base.Name, metav1.GetOptions{}); err != nil || rv.ResourceVersion != source.ResourceVersion {
		t.Fatalf("a rejected request changed the Deployment: %v", err)
	}
	unavailable.Store(false)
	applied, err := writeRegistryRehomeDeploymentOnce(ctx, mover.AppsV1().RESTClient(), cas)
	if err != nil || applied.Generation != source.Generation+1 || liveChecks.Load() != 2 {
		t.Fatalf("the exact journalled image-only CAS did not commit: %v", err)
	}
	if err := patch(mover, cas.patch, false); err == nil {
		t.Fatal("consumed provider CAS was replayed")
	}
	// The bundle is restricted to the exact Deployment, not the namespace's
	// unrelated workloads or controllers.
	unrelated := base.DeepCopy()
	unrelated.Name += "-unrelated"
	if _, err := workloads.Create(ctx, unrelated, metav1.CreateOptions{}); err != nil {
		t.Fatalf("unrelated workload was included in rehome fence: %v", err)
	}
}

func TestRegistryRehomeKubernetesDispatchWithJournal(t *testing.T) {
	testRegistryRehomeKubernetesWithJournal(t, "FUGUE_TEST_REHOME_DISPATCH_DATABASE_URL", true, false, false)
}

func TestRegistryRehomeKubernetesNoWriteSettlement(t *testing.T) {
	testRegistryRehomeKubernetesWithJournal(t, "FUGUE_TEST_REHOME_NO_WRITE_DATABASE_URL", false, false, false)
}

func TestRegistryRehomeKubernetesDispatchWithStaticPermissions(t *testing.T) {
	testRegistryRehomeKubernetesWithJournal(t, "FUGUE_TEST_REHOME_PERMISSIONS_DATABASE_URL", true, true, false)
}

func TestRegistryRehomeKubernetesDispatchStandaloneBackupWorker(t *testing.T) {
	testRegistryRehomeKubernetesWithJournal(t, "FUGUE_TEST_REHOME_BACKUP_WORKER_DATABASE_URL", true, false, true)
}

func TestRegistryRehomeKubernetesRBACShadow(t *testing.T) {
	cfg, _ := kubeadmission.Start(t)
	client := admissionClient(t, cfg, "")
	ctx := t.Context()
	const roleName = "fixture-read"
	const bindingName = "fixture-bind"
	role := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: roleName},
		Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"get"}}}}
	binding := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: bindingName},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: roleName},
		Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Name: "fixture", Namespace: "default"}}}
	roles, bindings := client.RbacV1().ClusterRoles(), client.RbacV1().ClusterRoleBindings()
	liveRole, err := roles.Create(ctx, role, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	liveBinding, err := bindings.Create(ctx, binding, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	makeRead := func(kind string, original, live metav1.Object) func() (RegistryRehomeObservedCompanion, error) {
		t.Helper()
		id := declarativerelease.ResourceIdentity{APIVersion: registryRehomeRBACVersion, Kind: kind, Name: original.GetName()}
		item, err := rehomeJSONMap(original)
		if err != nil {
			t.Fatal(err)
		}
		// Use a sealed declaration without system-owned metadata/defaults.
		item["metadata"] = map[string]any{"name": id.Name}
		item["apiVersion"], item["kind"] = id.APIVersion, id.Kind
		decl, err := registryRehomeCompanionShape(item, id, "default")
		if err != nil {
			t.Fatal(err)
		}
		read := func() (RegistryRehomeObservedCompanion, error) {
			return readRegistryRehomeRBAC(ctx, client, id, item, decl)
		}
		if observed, err := read(); err != nil || observed.Live.UID != string(live.GetUID()) || observed.ResourceVersion != live.GetResourceVersion() {
			t.Fatalf("read-only RBAC observation did not bind the live object: %+v %v", observed, err)
		}
		return read
	}
	readRole := makeRead("ClusterRole", role, liveRole)
	readBinding := makeRead("ClusterRoleBinding", binding, liveBinding)
	liveRole.Rules[0].Verbs = append(liveRole.Rules[0].Verbs, "list")
	if _, err := roles.Update(ctx, liveRole, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	liveBinding.Subjects = append(liveBinding.Subjects, rbacv1.Subject{Kind: "ServiceAccount", Name: "unexpected", Namespace: "default"})
	if _, err := bindings.Update(ctx, liveBinding, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, read := range []func() (RegistryRehomeObservedCompanion, error){readRole, readBinding} {
		if _, err := read(); err == nil || !strings.Contains(err.Error(), "RBAC access differs") {
			t.Fatalf("accepted drifted RBAC: %v", err)
		}
	}
}

func fixturePermissions(t *testing.T, ctx context.Context, admin kubernetes.Interface, archive verifiedReleaseRecoveryArchive) {
	t.Helper()
	ids, err := declarativerelease.ResourceSetIdentities(archive.forward.forward)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if !registryRehomeRBACIdentity(id) {
			continue
		}
		if id.Namespace != "" && id.Namespace != archive.report.Pair.Namespace {
			if _, err := admin.CoreV1().Namespaces().Get(ctx, id.Namespace, metav1.GetOptions{}); apierrors.IsNotFound(err) {
				createAdmissionTestNamespace(t, ctx, admin, id.Namespace)
			} else if err != nil {
				t.Fatal(err)
			}
		}
		item, err := declarativerelease.ResourceSetItem(archive.forward.forward, id)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := declarativerelease.CanonicalJSON(item)
		if err != nil {
			t.Fatal(err)
		}
		switch id.Kind {
		case "ClusterRole":
			v := &rbacv1.ClusterRole{}
			if err := json.Unmarshal(raw, v); err != nil {
				t.Fatal(err)
			}
			_, err = admin.RbacV1().ClusterRoles().Create(ctx, v, metav1.CreateOptions{})
		case "ClusterRoleBinding":
			v := &rbacv1.ClusterRoleBinding{}
			if err := json.Unmarshal(raw, v); err != nil {
				t.Fatal(err)
			}
			_, err = admin.RbacV1().ClusterRoleBindings().Create(ctx, v, metav1.CreateOptions{})
		case "Role":
			v := &rbacv1.Role{}
			if err := json.Unmarshal(raw, v); err != nil {
				t.Fatal(err)
			}
			_, err = admin.RbacV1().Roles(id.Namespace).Create(ctx, v, metav1.CreateOptions{})
		case "RoleBinding":
			v := &rbacv1.RoleBinding{}
			if err := json.Unmarshal(raw, v); err != nil {
				t.Fatal(err)
			}
			_, err = admin.RbacV1().RoleBindings(id.Namespace).Create(ctx, v, metav1.CreateOptions{})
		case "ServiceAccount":
			v := &corev1.ServiceAccount{}
			if err := json.Unmarshal(raw, v); err != nil {
				t.Fatal(err)
			}
			_, err = admin.CoreV1().ServiceAccounts(id.Namespace).Create(ctx, v, metav1.CreateOptions{})
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

func fixtureBackupObservation(t *testing.T, ctx context.Context, db *sql.DB, dsn string) (RegistryRehomeRoute, func(*corev1.Pod)) {
	t.Helper()
	const worker = "fugue_backup_execution_worker"
	const reader = "fixture_backup_release_reader"
	provider := productioncontrol.BackupExecutionObserver{Role: reader}
	if err := db.QueryRowContext(ctx, `SELECT system_identifier::text,current_database() FROM pg_control_system()`).Scan(&provider.SystemID, &provider.Database); err != nil {
		t.Fatal(err)
	}
	exec := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE ROLE ` + worker + ` LOGIN;
		CREATE ROLE ` + reader + ` LOGIN PASSWORD 'isolated-fixture';
		REVOKE CREATE ON SCHEMA public FROM PUBLIC;
		CREATE SCHEMA fugue_backup_execution;
		REVOKE ALL ON SCHEMA fugue_backup_execution FROM PUBLIC;
		CREATE TABLE public.fugue_meta (key text PRIMARY KEY, value text, updated_at timestamptz);
		INSERT INTO public.fugue_meta VALUES ('backup-execution/owner/v1','worker',statement_timestamp()-interval '1 hour');
		CREATE FUNCTION fugue_backup_execution.record_scan_v1(text)
			RETURNS timestamptz LANGUAGE sql AS 'SELECT statement_timestamp()';
		REVOKE ALL ON FUNCTION fugue_backup_execution.record_scan_v1(text) FROM PUBLIC;
		GRANT USAGE ON SCHEMA fugue_backup_execution TO ` + worker + `, ` + reader + `;
		GRANT EXECUTE ON FUNCTION fugue_backup_execution.record_scan_v1(text) TO ` + worker + `;
		GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO ` + reader)
	observationSQL := os.Getenv("FUGUE_TEST_REHOME_BACKUP_OBSERVATION_SQL")
	if observationSQL == "" {
		observationSQL = "../schemamigrate/backup_execution_observation.sql"
	}
	raw, err := os.ReadFile(observationSQL)
	if err != nil {
		t.Fatal(err)
	}
	exec(string(raw))
	exec(`GRANT SELECT ON fugue_backup_execution.worker_observation_v1 TO ` + reader)
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(reader, "isolated-fixture")
	readDB, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { readDB.Close() })
	return (RegistryRehomeRoute{BackupDatabase: provider}).WithWorkerDatabase(readDB), func(pod *corev1.Pod) {
		t.Helper()
		// Envtest has no kubelet or running Worker. Simulate its scan while
		// all evidence reads go through the actual restricted provider view.
		if _, err := db.ExecContext(ctx, `INSERT INTO public.fugue_meta VALUES ('backup-execution/scan/v1',$1,statement_timestamp())
			ON CONFLICT (key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at`, string(pod.UID)); err != nil {
			t.Fatal(err)
		}
	}
}

func testRegistryRehomeKubernetesWithJournal(t *testing.T, dbEnv string, writeWorkload, permissions, backupWorker bool) {
	t.Helper()
	dsn := os.Getenv(dbEnv)
	if dsn == "" {
		t.Skipf("set %s to a disposable empty PostgreSQL database", dbEnv)
	}
	const writer = "system:serviceaccount:fixture-identities:rehome-dispatch"
	const statusWriter = "system:serviceaccount:fixture-identities:deployment-status"
	const readIdentity = "system:serviceaccount:fixture-identities:permissions-reader"
	guardian := cutoverFixture().Guardian
	cfg, clients := kubeadmission.Start(t, writer, statusWriter, guardian, readIdentity)
	admin, mover := admissionClient(t, cfg, ""), admissionClient(t, clients[writer], "")
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var existing bool
	if err := db.QueryRowContext(ctx, `SELECT to_regnamespace('fugue_control') IS NOT NULL`).Scan(&existing); err != nil || existing {
		t.Fatalf("fixture requires an empty database: %v", err)
	}
	if err := productioncontrol.ApplySchema(ctx, db); err != nil {
		t.Fatal(err)
	}
	images := map[string]registryTestContent{}
	oldImage, oldLayer := registryImageFixture(t, images, "fixture/rehome", strings.Repeat("2", 40), false)
	servingImage, _ := registryImageFixture(t, images, "fixture/rehome", strings.Repeat("3", 40), true)
	nextImage, nextLayer := registryImageFixture(t, images, "fixture/rehome", testSHA, true)
	followupImage, _ := registryImageFixture(t, images, "fixture/rehome", strings.Repeat("5", 40), true)
	const repoPath = "/v2/fixture/rehome/manifests/"
	for _, d := range []string{oldImage.TopDigest, servingImage.TopDigest} {
		images[repoPath+"fugue-recovery-sha256-"+strings.TrimPrefix(d, "sha256:")] = images[repoPath+d]
	}
	mode := "serving"
	if permissions {
		mode = "rbac worker serving"
	}
	if backupWorker {
		mode = "backup worker"
	}
	synthetic, _, _ := rehomeArchiveFixture(t, oldImage, servingImage, mode)
	initial, err := readReleaseRecoveryArchive(synthetic, digest(synthetic))
	if err != nil {
		t.Fatal(err)
	}
	if backupWorker && (initial.forward.release.Delivery != nil || initial.forward.release.ComponentID != productioncontrol.BackupExecutionReleaseComponent) {
		t.Fatal("expected the standalone Worker rather than the legacy Guardian lane")
	}
	seed := fakeRehomeProvider(t, synthetic, initial)
	pair := initial.report.Pair
	id := recoveryWorkloadKey(initial.forward.workload).resource
	createAdmissionTestNamespace(t, ctx, admin, id.Namespace)
	if permissions {
		fixturePermissions(t, ctx, admin, initial)
	}
	maps, err := seed.CoreV1().ConfigMaps(id.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range maps.Items {
		m.UID, m.ResourceVersion = "", ""
		if _, err := admin.CoreV1().ConfigMaps(id.Namespace).Create(ctx, &m, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	companions, err := seed.CoreV1().Services(id.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, svc := range companions.Items {
		svc.UID, svc.ResourceVersion = "", ""
		if _, err := admin.CoreV1().Services(id.Namespace).Create(ctx, &svc, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	x, err := seed.AppsV1().Deployments(id.Namespace).Get(ctx, id.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	x.UID, x.ResourceVersion, x.Generation = "", "", 0
	x.Spec.Template.Labels = map[string]string{"app": "rehome-fixture"}
	x.Spec.Selector = &metav1.LabelSelector{MatchLabels: x.Spec.Template.Labels}
	apps := admin.AppsV1().Deployments(id.Namespace)
	x, err = apps.Create(ctx, x, metav1.CreateOptions{FieldManager: initial.forward.release.Workload.FieldManager})
	if err != nil {
		t.Fatal(err)
	}
	x.Status.ObservedGeneration, x.Status.Replicas, x.Status.UpdatedReplicas, x.Status.ReadyReplicas, x.Status.AvailableReplicas = x.Generation, 1, 1, 1, 1
	x, err = apps.UpdateStatus(ctx, x, metav1.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	raw, archive, err := CaptureReleaseRecoveryArchive(ctx, admin.CoreV1(), id.Namespace, pair.Component)
	if err != nil {
		t.Fatal(err)
	}
	group := "global"
	source, err := ObserveRegistryRehomeSource(ctx, admin, raw, archive.ArchiveDigest, group)
	if err != nil {
		t.Fatal(err)
	}
	owner, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	observer, witness, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	scope := productioncontrol.Scope{ClusterID: "isolated-rehome", ResourceID: nativeKubernetesResourceID(id)}
	ledger, err := productioncontrol.NewJournal(db, productioncontrol.Approvers{"fixture-owner": {ClusterID: scope.ClusterID, PublicKey: owner}})
	if err != nil {
		t.Fatal(err)
	}
	baseline := productioncontrol.Baseline{Scope: scope, Verified: source.Version, EvidenceDigest: digest([]byte("fixture baseline"))}
	execution, err := productioncontrol.NewExecutionJournal(ledger, publicationTestEvidence{baseline})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := execution.AnchorResource(ctx, "fixture-observer", baseline); !ok || err != nil {
		t.Fatalf("baseline: %v %v", ok, err)
	}
	var duringRegistryRead atomic.Pointer[func()]
	registry, err := NewIndependentRegistry(testNativeRegistry, nil, registryRoundTrip(func(r *http.Request) (*http.Response, error) {
		if f := duringRegistryRead.Swap(nil); f != nil {
			(*f)()
		}
		o, ok := images[r.URL.Path]
		if !ok && r.URL.Path != "/v2/" {
			return nil, errors.New("missing fixture registry object")
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {string(o.mediaType)}},
			ContentLength: int64(len(o.body)), Body: io.NopCloser(bytes.NewReader(o.body)), Request: r}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	s, err := DraftRegistryRehomeSubmission(ctx, admin, ledger, registry, raw, archive.ArchiveDigest, group, scope.ClusterID, "fixture-request", servingImage.Repository)
	if err != nil {
		t.Fatal(err)
	}
	recorded, err := ledger.RecordIntent(ctx, "fixture-owner", s.Intent, s.Payload)
	if err != nil {
		t.Fatal(err)
	}
	ct := cutoverFixture()
	ct.Key, ct.MonitorComponent, ct.Namespace, ct.Deployment = source.Key, pair.Component, id.Namespace, id.Name
	ct.DeploymentStatusWriter = statusWriter
	var handler atomic.Pointer[http.Handler]
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h := handler.Load(); h != nil {
			(*h).ServeHTTP(w, r)
			return
		}
		http.Error(w, "fixture not configured", http.StatusServiceUnavailable)
	}))
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	provider := registryRehomeTestProvider(t, ctx, admin, cfg, x.Namespace)
	enrollment := RegistryRehomeKubeEnrollment{Cutover: ct, Provider: provider, Writer: writer, DeploymentUID: string(x.UID),
		DeploymentResourceVersion: x.ResourceVersion, DeploymentGeneration: x.Generation,
		AdmissionEndpoint: server.URL + registryRehomeAdmissionPath, AdmissionCABundle: ca}
	gate, err := enrollment.render()
	if err != nil {
		t.Fatal(err)
	}
	preview, err := RenderRegistryRehomeKubeFence(enrollment)
	if err != nil || preview.Webhook.Name != gate.hook.Name || len(preview.Policies) != len(gate.pairs) {
		t.Fatalf("unexpected staged fence preview: %+v %v", preview, err)
	}
	dispatcher, err := newRegistryRehomeDispatcher(clients[writer], gate, scope.ClusterID, ledger, observer, raw, archive.ArchiveDigest)
	if err != nil {
		t.Fatal(err)
	}
	dispatch := func(approval string, evidence []byte) (RegistryRehomeKubernetesDispatchResult, error) {
		return DispatchRegistryRehomeKubernetes(ctx, clients[writer], enrollment, scope.ClusterID, ledger,
			observer, raw, archive.ArchiveDigest, "fixture-mover", recorded.Digest, approval, evidence)
	}
	if got, err := dispatch(testDigest, nil); err == nil || got.Submitted {
		t.Fatalf("unapproved submission attempted a write: %+v %v", got, err)
	}
	a, err := productioncontrol.SignApproval(s.Intent, "fixture-owner", key, time.Now(), 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	approval, err := ledger.RecordApproval(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	claim := productioncontrol.Claim{Scope: scope, Fence: 1, IntentDigest: recorded.Digest, ApprovalDigest: approval.Digest}
	if _, err := db.ExecContext(ctx, `
		DO $$ BEGIN CREATE ROLE fugue_fixture_rehome_reader NOLOGIN;
		EXCEPTION WHEN duplicate_object THEN NULL; END $$;
		DO $$ BEGIN CREATE ROLE fugue_fixture_rehome_settler NOLOGIN;
		EXCEPTION WHEN duplicate_object THEN NULL; END $$;
		GRANT USAGE ON SCHEMA fugue_control TO fugue_fixture_rehome_reader;
		GRANT SELECT ON fugue_control.intents, fugue_control.approvals, fugue_control.execution_claims,
			fugue_control.execution_results, fugue_control.resource_baselines, fugue_control.registry_rehome_admissions,
			fugue_control.registry_rehome_applied, fugue_control.execution_launches
		TO fugue_fixture_rehome_reader;
		GRANT fugue_fixture_rehome_reader TO fugue_fixture_rehome_settler;
		GRANT INSERT ON fugue_control.registry_rehome_applied, fugue_control.execution_results TO fugue_fixture_rehome_settler;
	`); err != nil {
		t.Fatal(err)
	}
	dbConfig, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	readerDB := stdlib.OpenDB(*dbConfig, stdlib.OptionAfterConnect(func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `SET ROLE fugue_fixture_rehome_reader`)
		return err
	}))
	defer readerDB.Close()
	readerLedger, err := productioncontrol.NewJournal(readerDB, productioncontrol.Approvers{"fixture-owner": {ClusterID: scope.ClusterID, PublicKey: owner}})
	if err != nil {
		t.Fatal(err)
	}
	settlerDB := stdlib.OpenDB(*dbConfig, stdlib.OptionAfterConnect(func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `SET ROLE fugue_fixture_rehome_settler`)
		return err
	}))
	defer settlerDB.Close()
	settlerLedger, err := productioncontrol.NewJournal(settlerDB, productioncontrol.Approvers{"fixture-owner": {ClusterID: scope.ClusterID, PublicKey: owner}})
	if err != nil {
		t.Fatal(err)
	}
	makeHandler := func(approval string) (http.Handler, error) {
		if permissions {
			return NewRegistryRehomeKubernetesAdmissionWithPermissions(enrollment, scope.ClusterID, s, recorded.Digest, approval, readerLedger, observer,
				clients[readIdentity], raw, archive.ArchiveDigest)
		}
		return NewRegistryRehomeKubernetesAdmissionHandler(enrollment, scope.ClusterID, s, recorded.Digest, approval, readerLedger, observer)
	}
	h, err := makeHandler(approval.Digest)
	if err != nil {
		t.Fatal(err)
	}
	handler.Store(&h)
	shadow, err := InspectRegistryRehomeSubmission(s)
	if err != nil {
		t.Fatal(err)
	}
	cas, err := prepareRegistryRehomeDeploymentCAS(shadow, x)
	if err != nil {
		t.Fatal(err)
	}
	patch := func(dry bool) error {
		opts := metav1.PatchOptions{}
		if dry {
			opts.DryRun = []string{metav1.DryRunAll}
		}
		_, err := mover.AppsV1().Deployments(id.Namespace).Patch(ctx, id.Name, types.JSONPatchType, cas.patch, opts)
		return err
	}
	waitForCutover(t, ctx, admin, ct, func(context.Context) (bool, error) { return isCutoverDenial(patch(true)), nil })
	admission := admin.AdmissionregistrationV1()
	var permissionPairs []KubeCutoverPolicy
	if permissions {
		pairs, err := RegistryRehomeCompanionFreeze(raw, archive.ArchiveDigest, s, recorded.Digest)
		if err != nil || len(pairs) != 7 {
			t.Fatalf("permissions fixture does not bind all seven static objects: %v", err)
		}
		permissionPairs = pairs
		for _, pair := range pairs {
			if _, err := admission.ValidatingAdmissionPolicies().Create(ctx, pair.Policy, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := admission.ValidatingAdmissionPolicyBindings().Create(ctx, pair.Binding, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	weakenPermissionFreeze := func(t *testing.T) func() {
		t.Helper()
		bindings := admission.ValidatingAdmissionPolicyBindings()
		original, err := bindings.Get(ctx, permissionPairs[0].Binding.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		weak := original.DeepCopy()
		weak.Spec.ValidationActions = []admissionv1.ValidationAction{admissionv1.Audit}
		weak, err = bindings.Update(ctx, weak, metav1.UpdateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return func() {
			original.ResourceVersion = weak.ResourceVersion
			if _, err := bindings.Update(ctx, original, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := admission.ValidatingWebhookConfigurations().Create(ctx, gate.hook, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	next := gate.pairs[1].Policy.DeepCopy()
	before, err := admission.ValidatingAdmissionPolicies().Get(ctx, next.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	next.ResourceVersion = before.ResourceVersion
	if _, err := admission.ValidatingAdmissionPolicies().Update(ctx, next, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 150*time.Millisecond, 12*time.Second, true, func(context.Context) (bool, error) {
		return patch(true) == nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	unapproved, err := makeHandler(testDigest)
	if err != nil {
		t.Fatal(err)
	}
	handler.Store(&unapproved)
	if err := patch(true); !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), "no matching current journal approval") {
		t.Fatalf("provider reported a successful dry-run for an unapproved intent: %v", err)
	}
	handler.Store(&h)
	if err := patch(false); err == nil || !strings.Contains(err.Error(), "no matching live journal claim") {
		t.Fatalf("provider accepted a write before durable claim: %v", err)
	}
	_, policy, write, err := dispatcher.preflight(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	admissionPreview, err := ObserveRegistryRehomeAdmissionPreview(ctx, admin, enrollment, s, recorded.Digest, raw, archive.ArchiveDigest)
	if err != nil || admissionPreview.PolicyScopeDigest != policy || admissionPreview.ProviderWriteDigest != write ||
		admissionPreview.DeploymentPatchDigest != digest(cas.patch) || admissionPreview.ResourceVersion != x.ResourceVersion {
		t.Fatalf("preview does not match dispatch preflight: %+v %v", admissionPreview, err)
	}
	stale := enrollment
	stale.DeploymentResourceVersion = "stale-version"
	if _, err := ObserveRegistryRehomeAdmissionPreview(ctx, admin, stale, s, recorded.Digest, raw, archive.ArchiveDigest); err == nil {
		t.Fatal("preview accepted stale provider enrollment")
	}
	proof := productioncontrol.RegistryRehomeAdmission{ClusterID: scope.ClusterID, ResourceID: scope.ResourceID,
		IntentDigest: claim.IntentDigest, ApprovalDigest: claim.ApprovalDigest, Fence: claim.Fence, PolicyScope: policy, ProviderWrite: write,
		EndpointAdmission: digest([]byte("fixture endpoint")), LegacyRevocation: digest([]byte("fixture revocation")),
		LegacyRequestDrain: digest([]byte("fixture drain")), ForwardNodePull: digest([]byte("fixture forward pull")),
		RollbackNodePull: digest([]byte("fixture rollback pull")), RegistryRetention: digest([]byte("fixture retention"))}
	signProof := func(ttl time.Duration) ([]byte, string) {
		t.Helper()
		now := time.Now()
		proof.ObservedAt, proof.ExpiresAt = now.Unix(), now.Add(ttl).Unix()
		msg, err := proof.SigningInput()
		if err != nil {
			t.Fatal(err)
		}
		proof.Signature = ed25519.Sign(witness, msg)
		wire, pin, err := productioncontrol.EncodeRegistryRehomeAdmission(proof)
		if err != nil {
			t.Fatal(err)
		}
		return wire, pin
	}
	if writeWorkload {
		bindings := admission.ValidatingAdmissionPolicyBindings()
		binding, err := bindings.Get(ctx, gate.pairs[1].Binding.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		weak := binding.DeepCopy()
		weak.Spec.ValidationActions = []admissionv1.ValidationAction{admissionv1.Audit}
		weak, err = bindings.Update(ctx, weak, metav1.UpdateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		wire, _ := signProof(time.Minute)
		got, err := dispatch(approval.Digest, wire)
		if err == nil || !strings.Contains(err.Error(), "does not enforce the expected policy") ||
			got.Submitted || got.Claim != (productioncontrol.Claim{}) {
			t.Fatalf("weakened binding did not stop dispatch before claiming: %+v %v", got, err)
		}
		if _, _, err := readerLedger.ReadExecution(ctx, scope, recorded.Digest); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("rejected dispatch left an execution entry: %v", err)
		}
		current, err := apps.Get(ctx, id.Name, metav1.GetOptions{})
		if err != nil || recoveryRef(current) != recoveryRef(x) {
			t.Fatalf("rejected dispatch changed the Deployment: %v", err)
		}
		binding.ResourceVersion = weak.ResourceVersion
		if _, err := bindings.Update(ctx, binding, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if permissions {
		restoreFreeze := weakenPermissionFreeze(t)
		wire, _ := signProof(time.Minute)
		got, err := dispatch(approval.Digest, wire)
		if err == nil || !strings.Contains(err.Error(), "does not enforce") || got.Submitted || got.Claim.Fence != 0 {
			t.Fatalf("weakened companion freeze did not block initial dispatch: %+v %v", got, err)
		}
		if _, _, err := readerLedger.ReadExecution(ctx, scope, recorded.Digest); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("rejected permissions freeze left an execution entry: %v", err)
		}
		restoreFreeze()
	}
	wire, admissionDigest := signProof(8 * time.Second)
	if writeWorkload {
		got, err := dispatch(approval.Digest, wire)
		if err != nil || !got.Submitted || got.Claim != claim || got.Workload.UID != string(x.UID) {
			t.Fatalf("provider dispatch: %+v %v", got, err)
		}
	} else {
		// Simulate a process stopping after durable reservation and before the
		// provider call. Runtime replay must not issue the withheld request.
		got, created, err := dispatcher.journal.Reserve(ctx, "fixture-mover", recorded.Digest, approval.Digest, wire)
		if err != nil || !created || got != claim {
			t.Fatalf("reserve exact no-write fixture: %+v %v", got, err)
		}
	}
	replay, err := dispatch(approval.Digest, nil)
	if err != nil || replay.Submitted || replay.Claim != claim {
		t.Fatalf("restart did not stay inspection-only: %+v %v", replay, err)
	}
	state, err := readerLedger.ReadResource(ctx, scope)
	if err != nil || state.Pending != claim.IntentDigest || state.LastVerified != source.Version {
		t.Fatalf("provider response settled an unverified release: %+v %v", state, err)
	}
	observe := func(enrolled productioncontrol.ParticipationKubernetesBinding) (RegistryRehomePendingObservation, error) {
		return ObserveFrozenRegistryRehomePending(ctx, admin, readerLedger, scope.ClusterID, claim.IntentDigest, ct, enrolled, observer, raw, archive.ArchiveDigest)
	}
	if _, err := observe(provider); err == nil || !strings.Contains(err.Error(), "plain Deployment freeze readback") {
		t.Fatalf("placement readback accepted an open temporary write exception: %v", err)
	}
	pairs, err := DeploymentCutoverPolicies(ct)
	if err != nil {
		t.Fatal(err)
	}
	closed := pairs[1].Policy.DeepCopy()
	open, err := admission.ValidatingAdmissionPolicies().Get(ctx, closed.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	closed.ResourceVersion = open.ResourceVersion
	if _, err := admission.ValidatingAdmissionPolicies().Update(ctx, closed, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := admission.ValidatingWebhookConfigurations().Delete(ctx, gate.hook.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admission.ValidatingWebhookConfigurations().Get(ctx, gate.hook.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("temporary registry rehome exception was not removed: %v", err)
	}
	if writeWorkload {
		if _, err := observe(provider); err == nil || !strings.Contains(err.Error(), "placement has not converged") {
			t.Fatalf("nonconverged rollout was accepted after the freeze: %v", err)
		}
	}
	controller := admissionClient(t, clients[ct.DeploymentStatusWriter], "")
	pod := readyProviderRehomeFixture(t, ctx, admin, controller, id.Namespace, id.Name)
	badProvider := provider
	badProvider.NamespaceUID = "other-instance"
	if _, err := observe(badProvider); err == nil || !strings.Contains(err.Error(), "enrolled provider") {
		t.Fatalf("wrong namespace instance was accepted: %v", err)
	}
	observed, err := observe(provider)
	wantPlacement := registryRehomeIndependentPlacement
	if !writeWorkload {
		wantPlacement = registryRehomeOriginalPlacement
	}
	if err != nil || observed.Claim != claim || observed.AdmissionDigest != admissionDigest || observed.LastVerified != source.Version ||
		observed.Placement != wantPlacement || observed.ProviderReadback.Deployment.UID != string(x.UID) ||
		len(observed.ProviderReadback.Pods) != 1 || len(observed.ProviderReadback.Services) != 1 || !digestPattern.MatchString(observed.ReadbackDigest) {
		t.Fatalf("pending placement readback did not bind the existing claim: %+v %v", observed, err)
	}
	if len(observed.ProviderReadback.RBAC) != len(shadow.Draft.RBAC) {
		t.Fatal("pending placement dropped permission evidence")
	}
	if after, err := readerLedger.ReadResource(ctx, scope); err != nil || after != state {
		t.Fatalf("observation mutated the journal: %+v %v", after, err)
	}
	bundle, bundleReport, err := BuildRegistryRehomeRecoveryBundle(raw, archive.ArchiveDigest, s)
	if err != nil {
		t.Fatal(err)
	}
	joint := func(pin string) (RegistryRehomeCutoverReadback, error) {
		return ObserveRegistryRehomeCutover(ctx, admin, readerLedger, scope.ClusterID, claim.IntentDigest, ct, provider, observer, bundle, pin, registry)
	}
	if _, err := joint(otherDigest); err == nil {
		t.Fatal("joint readback accepted an unpinned bundle")
	}
	if writeWorkload {
		combined, err := joint(bundleReport.BundleDigest)
		if err != nil || combined.Recovery != bundleReport || combined.Placement.ReadbackDigest != observed.ReadbackDigest {
			t.Fatalf("joint verification did not bind both mirrors to the pending placement: %+v %v", combined, err)
		}
		_, proposed, err := BuildRegistryRehomeBaseline(bundle, bundleReport.BundleDigest)
		if err != nil || combined.Baseline != proposed || combined.Baseline.Predecessor != state.LastVerified ||
			combined.Baseline.Scope != claim.Scope || combined.Baseline.Version().Digest == s.Intent.TargetDigest {
			t.Fatalf("joint readback did not identify the exact next baseline without settling it: %+v %v", combined.Baseline, err)
		}
		retainedLayer := images[oldLayer]
		delete(images, oldLayer)
		if _, err := joint(bundleReport.BundleDigest); err == nil || !strings.Contains(err.Error(), "verify rollback recovery mirror") {
			t.Fatalf("joint readback did not check the full rollback image: %v", err)
		}
		images[oldLayer] = retainedLayer
		t.Run("successor prewrite uses actual relocated state", func(t *testing.T) {
			makeFiles := func(change func(*declarativerelease.ExecutionPlan)) map[string][]byte {
				return prepareRegistryRehomeSuccessorFixture(t, bundle, proposed, combined.Placement.ProviderReadback, initial.forward.release, nextImage, change)
			}
			preflight := func(files map[string][]byte) (RegistryRehomeSuccessorPreflight, error) {
				return ObserveRegistryRehomeSuccessorPreflight(ctx, admin, readerLedger, scope.ClusterID, claim.IntentDigest, ct,
					provider, observer, bundle, bundleReport.BundleDigest, registry, files)
			}
			files := makeFiles(nil)
			if backupWorker {
				if _, err := DecodeExecutionBundle(files, proposed.Key); err == nil {
					t.Fatal("legacy Guardian accepted a standalone journal Worker bundle")
				}
				if baseline, err := decodeRegistryRehomeExecutionBundle(files, proposed.Key, nil); err != nil || baseline.Release.Delivery != nil {
					t.Fatalf("journal bundle did not retain its standalone delivery: %v", err)
				}
			}
			preview, err := preflight(files)
			if err != nil || preview.Cutover.Baseline != proposed || preview.Cutover.Placement.Claim != claim ||
				preview.Successor.Rollback != proposed.Current.Target || preview.ForwardImage.Image != nextImage.ImmutableRef {
				t.Fatalf("live successor compare: %+v, %v", preview, err)
			}
			for _, change := range []func(*declarativerelease.ExecutionPlan){
				func(p *declarativerelease.ExecutionPlan) { p.Prewrite.ResourceVersion = "99999" },
				func(p *declarativerelease.ExecutionPlan) { p.Prewrite.Resources[1].ResourceVersion = "99999" },
				func(p *declarativerelease.ExecutionPlan) {
					p.PreparedAt = time.Now().Add(-24 * time.Hour).UTC().Format(time.RFC3339Nano)
				},
			} {
				if _, err := preflight(makeFiles(change)); err == nil {
					t.Fatal("stale successor prewrite was accepted")
				}
			}
			layer := images[nextLayer]
			delete(images, nextLayer)
			if _, err := preflight(files); err == nil || !strings.Contains(err.Error(), "read successor image") {
				t.Fatalf("missing candidate image layer accepted: %v", err)
			}
			images[nextLayer] = layer
			if after, err := readerLedger.ReadResource(ctx, scope); err != nil || after != state {
				t.Fatalf("live successor comparison changed the journal: %+v, %v", after, err)
			}
		})
		svc, err := admin.CoreV1().Services(id.Namespace).Create(ctx, &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "fixture-serving"},
			Spec: corev1.ServiceSpec{Selector: pod.Labels,
				Ports: []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("http")}}},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		slicesClient := admin.DiscoveryV1().EndpointSlices(id.Namespace)
		endpoints, err := slicesClient.Create(ctx, &discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{Name: "fixture-endpoints", Labels: map[string]string{discoveryv1.LabelServiceName: svc.Name},
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(svc, corev1.SchemeGroupVersion.WithKind("Service"))}},
			AddressType: discoveryv1.AddressTypeIPv4,
			Ports:       []discoveryv1.EndpointPort{{Name: ptr.To("http"), Port: ptr.To[int32](8080)}},
			Endpoints: []discoveryv1.Endpoint{{Addresses: []string{pod.Status.PodIP},
				TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID},
				Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)}}},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		route := RegistryRehomeRoute{Service: svc.Name, ServicePort: "http", Address: "192.0.2.10:443", Host: "route.example.test", Path: "/healthz", Expected: "ready"}
		writeScan := func(*corev1.Pod) {}
		if backupWorker {
			route, writeScan = fixtureBackupObservation(t, ctx, db, dsn)
			writeScan(pod)
		}
		runServing := func(probe registryRehomeHTTPReader) (RegistryRehomeServingObservation, error) {
			return observeRegistryRehomeServing(ctx, admin, readerLedger, scope.ClusterID, claim.IntentDigest, ct, provider, observer,
				bundle, bundleReport.BundleDigest, registry, route, probe)
		}
		probe := func(_ context.Context, address, host, path, marker string) (string, error) {
			if backupWorker {
				if address != pod.Status.PodIP+":9090" || host != "" || path != "/readyz" || marker != "ok" {
					return "", errors.New("expected exact Worker readiness probe")
				}
				return digest([]byte("ok")), nil
			}
			if path != "/healthz" || marker != "ready" ||
				(host == "" && address != pod.Status.PodIP+":8080") || (host != "" && (host != route.Host || address != route.Address)) {
				t.Errorf("unexpected probe %q %q %q %q", address, host, path, marker)
			}
			return digest([]byte("ready")), nil
		}
		health, err := runServing(probe)
		if err != nil || health.Cutover.Baseline != proposed || health.Cutover.Placement.Claim != claim ||
			len(health.PodHTTP) != 1 || health.PodHTTP[0].PodUID != string(pod.UID) ||
			!digestPattern.MatchString(health.EvidenceDigest) || !digestPattern.MatchString(health.StateDigest) {
			t.Fatalf("missing exact serving evidence: %+v %v", health, err)
		}
		if backupWorker {
			if len(health.PublicHTTP) != 0 || health.BackupScan == nil || health.BackupScan.PodUID != string(pod.UID) {
				t.Fatalf("private Worker requires independent durable scan evidence: %+v", health)
			}
		} else if len(health.PublicHTTP) != 1 || health.Service.UID != string(svc.UID) || len(health.EndpointSlices) != 1 {
			t.Fatalf("missing exact public serving route: %+v", health)
		}
		writeScan(pod)
		repeated, err := runServing(probe)
		if err != nil || repeated.StateDigest != health.StateDigest || repeated.EvidenceDigest == health.EvidenceDigest {
			t.Fatalf("same provider state and new probe times must retain one state digest and distinct event digests: %+v %v", repeated, err)
		}
		var retained bytes.Buffer
		if err := json.NewEncoder(&retained).Encode(health); err != nil {
			t.Fatal(err)
		}
		if err := VerifyRetainedRegistryRehomeServing(retained.Bytes(), health.EvidenceDigest, repeated); err != nil {
			t.Fatalf("authentic repeated provider observation did not match retained event: %v", err)
		}
		for _, tc := range []struct {
			raw   []byte
			pin   string
			fresh RegistryRehomeServingObservation
		}{
			{retained.Bytes(), otherDigest, repeated},
			{retained.Bytes(), health.EvidenceDigest, health},
			{bytes.Replace(retained.Bytes(), []byte(health.StateDigest), []byte(otherDigest), 1), health.EvidenceDigest, repeated},
			{append([]byte(`{"startedAt":"duplicate",`), retained.Bytes()[1:]...), health.EvidenceDigest, repeated},
		} {
			if err := VerifyRetainedRegistryRehomeServing(tc.raw, tc.pin, tc.fresh); err == nil {
				t.Fatal("accepted a replay, wrong pin or tampered event")
			}
		}
		different, err := runServing(func(ctx context.Context, address, host, path, expected string) (string, error) {
			if backupWorker || host != "" {
				return digest([]byte("ready with different content")), nil
			}
			return probe(ctx, address, host, path, expected)
		})
		if err != nil || different.StateDigest == health.StateDigest {
			t.Fatalf("different probe response did not change the state digest: %+v %v", different, err)
		}
		if err := VerifyRetainedRegistryRehomeServing(retained.Bytes(), health.EvidenceDigest, different); err == nil {
			t.Fatal("accepted retained evidence for a changed provider observation")
		}
		wantProbeFailure := "public HTTPS route probe failed"
		if backupWorker {
			wantProbeFailure = "Worker readiness probe failed"
		}
		if _, err := runServing(func(ctx context.Context, address, host, path, expected string) (string, error) {
			if backupWorker || host != "" {
				return "", errors.New("fixture route offline")
			}
			return probe(ctx, address, host, path, expected)
		}); err == nil || !strings.Contains(err.Error(), wantProbeFailure) {
			t.Fatalf("accepted failed external health: %v", err)
		}
		if !backupWorker {
			if _, err := runServing(func(ctx context.Context, address, host, path, expected string) (string, error) {
				if host != "" {
					copy := endpoints.DeepCopy()
					copy.Ports[0].Port = ptr.To[int32](8081)
					if _, err := slicesClient.Update(ctx, copy, metav1.UpdateOptions{}); err != nil {
						t.Fatal(err)
					}
				}
				return probe(ctx, address, host, path, expected)
			}); err == nil || !strings.Contains(err.Error(), "endpoint inventory changed") {
				t.Fatalf("accepted endpoint drift during HTTPS probe: %v", err)
			}
		}
		changeCompanion := func() {
			services := admin.CoreV1().Services(id.Namespace)
			name := observed.ProviderReadback.Services[0].Name
			service, err := services.Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Error(err)
				return
			}
			if service.Annotations == nil {
				service.Annotations = map[string]string{}
			}
			service.Annotations["fixture.invalid/changed"] = "true"
			if _, err := services.Update(ctx, service, metav1.UpdateOptions{}); err != nil {
				t.Error(err)
			}
		}
		duringRegistryRead.Store(&changeCompanion)
		if _, err := joint(bundleReport.BundleDigest); err == nil || !strings.Contains(err.Error(), "changed during independent mirror verification") {
			t.Fatalf("joint readback accepted provider drift during registry verification: %v", err)
		}
		if after, err := readerLedger.ReadResource(ctx, scope); err != nil || after != state {
			t.Fatalf("joint verification mutated the journal: %+v %v", after, err)
		}
		if _, err := LoadVerifiedRegistryRehomeBaseline(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest); err == nil {
			t.Fatal("read-only loader used an independently verified but uncommitted candidate")
		}
		if err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 9*time.Second, true, func(context.Context) (bool, error) {
			return time.Now().Unix() >= proof.ExpiresAt, nil
		}); err != nil {
			t.Fatal(err)
		}
		ep, err := slicesClient.Get(ctx, endpoints.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ep.Ports[0].Port = ptr.To[int32](8080)
		if _, err := slicesClient.Update(ctx, ep, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		terminal, err := runServing(probe)
		if err != nil {
			t.Fatal(err)
		}
		retained.Reset()
		if err := json.NewEncoder(&retained).Encode(terminal); err != nil {
			t.Fatal(err)
		}
		afterExpiry := time.Now()
		closure := productioncontrol.RegistryRehomeAppliedEvidence{ClusterID: scope.ClusterID, ResourceID: scope.ResourceID,
			IntentDigest: claim.IntentDigest, ApprovalDigest: claim.ApprovalDigest, Fence: claim.Fence, AdmissionDigest: admissionDigest,
			BaselineDigest: proposed.BaselineDigest, BundleDigest: proposed.RecoveryBundle, ReadbackDigest: terminal.Cutover.Placement.ReadbackDigest,
			ServingEvent: terminal.EvidenceDigest, ServingState: terminal.StateDigest, ObservedAt: afterExpiry.Unix(), ExpiresAt: afterExpiry.Add(time.Minute).Unix(),
			EndpointFreeze: digest([]byte("fixture post-expiry freeze")), WriterRevocation: digest([]byte("fixture post-expiry revocation")),
			RequestDrain: digest([]byte("fixture post-expiry drain")), BackupReadback: digest([]byte("fixture post-expiry backup readback"))}
		closeWith := func(p productioncontrol.RegistryRehomeAppliedEvidence, j *productioncontrol.Journal) (productioncontrol.Recorded, error) {
			writeScan(pod)
			msg, err := p.SigningInput()
			if err != nil {
				t.Fatal(err)
			}
			p.Signature = ed25519.Sign(witness, msg)
			wire, _, err := productioncontrol.EncodeRegistryRehomeAppliedEvidence(p)
			if err != nil {
				t.Fatal(err)
			}
			return settleRegistryRehomeApplied(ctx, admin, j, scope.ClusterID, "fixture-applied-settler", claim.IntentDigest,
				ct, provider, observer, bundle, bundleReport.BundleDigest, registry, route, retained.Bytes(), wire, probe)
		}
		bad := closure
		bad.BaselineDigest = otherDigest
		if got, err := closeWith(bad, settlerLedger); err == nil || got.Created {
			t.Fatalf("closed a mismatched baseline: %+v %v", got, err)
		}
		if got, err := closeWith(closure, readerLedger); err == nil || got.Created {
			t.Fatalf("read-only principal appended a result: %+v %v", got, err)
		}
		got, err := closeWith(closure, settlerLedger)
		if err != nil || !got.Created {
			t.Fatalf("could not record a verified relocated baseline: %+v %v", got, err)
		}
		if replay, err := closeWith(closure, readerLedger); err != nil || replay.Created || replay.Digest != got.Digest {
			t.Fatalf("read-only restart did not replay the exact result: %+v %v", replay, err)
		}
		loaded, err := LoadVerifiedRegistryRehomeBaseline(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest)
		if err != nil || loaded.Baseline != proposed || loaded.EvidenceDigest != got.Digest ||
			digest(loaded.CurrentManifest) != proposed.Current.Target.ManifestDigest || digest(loaded.RollbackManifest) != proposed.Rollback.Target.ManifestDigest {
			t.Fatalf("could not recover exact retained manifests from verified head: %+v %v", loaded.Baseline, err)
		}
		if _, err := LoadVerifiedRegistryRehomeBaseline(ctx, readerLedger, scope, observer, bundle, otherDigest); err == nil {
			t.Fatal("verified loader accepted a different recovery pin")
		}
		t.Run("prepare successor from applied LKG and read-only provider", func(t *testing.T) {
			files := prepareRegistryRehomeSuccessorFixture(t, bundle, proposed, terminal.Cutover.Placement.ProviderReadback, initial.forward.release, nextImage, nil)
			fixture, err := decodeRegistryRehomeExecutionBundle(files, proposed.Key, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := loaded.CheckPreparationHead(ctx, readerLedger); err != nil {
				t.Fatal(err)
			}
			plan, err := loaded.PlanSuccessor(ctx, readerLedger, nextImage.OCIRevision, registry.host)
			if err != nil {
				t.Fatal(err)
			}
			repeated, err := loaded.PlanSuccessor(ctx, readerLedger, nextImage.OCIRevision, registry.host)
			if err != nil || plan.PlanDigest != repeated.PlanDigest || plan.HeadSHA != nextImage.OCIRevision ||
				plan.BaseSHA != proposed.Current.Target.ConfigSHA || plan.Releases[0].Artifact.Repository != nextImage.Repository ||
				int64(plan.Releases[0].IntentGeneration) != proposed.Version().Generation+1 {
				t.Fatalf("could not reproduce plan from settled head: %+v %v", repeated, err)
			}
			for _, invalid := range []struct{ revision, host string }{
				{proposed.Current.Target.OCIRevision, registry.host},
				{nextImage.OCIRevision, "ghcr.io"},
			} {
				if _, err := loaded.PlanSuccessor(ctx, readerLedger, invalid.revision, invalid.host); err == nil {
					t.Fatal("accepted a candidate from the active revision or another registry")
				}
			}
			receipt, err := registry.VerifyCandidateArtifact(ctx, plan, proposed.Key.Component, nextImage.TopDigest,
				nextImage.PlatformManifestDigest, nextImage.ConfigDigest)
			if err != nil {
				t.Fatal(err)
			}
			cas := fixture.Prepared.Prewrite
			reads := &fixtureRehomeSuccessorReads{client: admin, cas: cas}
			prepared, err := loaded.PrepareSuccessor(ctx, reads, registry, plan, receipt, fixture.Forward)
			if err != nil || prepared.Prepared.LKG != proposed.Current.Target || prepared.Prepared.LKG == proposed.Rollback.Target ||
				!bytes.Equal(prepared.LKG, loaded.CurrentManifest) || reads.reads != 2 ||
				loaded.RollbackAnchor().AppliedProof != got.Digest || loaded.RollbackAnchor().Version != proposed.Version() {
				t.Fatalf("did not prepare from the read-only applied baseline: %s, reads=%d, %v", prepared.Prepared.PlanDigest, reads.reads, err)
			}
			replaced := cas
			replaced.Resources = append([]declarativerelease.ResourceObservation(nil), cas.Resources...)
			replaced.UID, replaced.Resources[0].UID = "new-instance", "new-instance"
			for _, bad := range []*fixtureRehomeSuccessorReads{{client: admin, cas: replaced}, {client: admin, cas: cas, drift: true}} {
				if _, err := loaded.PrepareSuccessor(ctx, bad, registry, fixture.Plan, fixture.Artifact, fixture.Forward); err == nil {
					t.Fatal("accepted a replaced workload or changed Service snapshot")
				}
			}
			config := "/v2/fixture/rehome/blobs/" + servingImage.ConfigDigest
			previous := images[config]
			delete(images, config)
			_, err = loaded.PrepareSuccessor(ctx, reads, registry, fixture.Plan, fixture.Artifact, fixture.Forward)
			images[config] = previous
			if err == nil || !strings.Contains(err.Error(), "independent current image") {
				t.Fatalf("prepared without the applied LKG artifact: %v", err)
			}
			if err := loaded.CheckPreparationHead(ctx, readerLedger); err != nil {
				t.Fatal(err)
			}
			submission, err := loaded.DraftSuccessor(ctx, readerLedger, "fixture-successor", prepared.Files)
			if err != nil {
				t.Fatal(err)
			}
			if submission.Intent.CurrentDigest != proposed.BaselineDigest || submission.Intent.RollbackDigest != proposed.BaselineDigest {
				t.Fatal("release intent does not use the settled journal baseline")
			}
			review, err := InspectRegistryRehomeSuccessorSubmission(submission)
			if err != nil || review == nil || review.Rollback != loaded.RollbackAnchor() || review.Forward != prepared.Prepared.Forward ||
				review.RollbackTarget != proposed.Current.Target || review.ExecutionPlan != prepared.Prepared.PlanDigest {
				t.Fatalf("owner review lost the release or rollback binding: %+v %v", review, err)
			}
			record, err := ledger.RecordIntent(ctx, "fixture-owner", submission.Intent, submission.Payload)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := readNativeReleaseIntent(ctx, readerLedger.ReadIntent, scope.ClusterID, record.Digest); err == nil {
				t.Fatal("legacy publisher accepted the new rollback contract")
			}
			readRollback := func(intent string) (RegistryRehomeSuccessorRollback, error) {
				return ReadRegistryRehomeSuccessorRollback(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest, intent, registry, nil)
			}
			checkRollback := func(lastVerified productioncontrol.Version) {
				t.Helper()
				rollback, err := readRollback(record.Digest)
				if err != nil || rollback.Anchor != loaded.RollbackAnchor() || rollback.LastVerifiedVersion != lastVerified || rollback.Target != proposed.Current.Target ||
					rollback.Artifact.Image != proposed.Current.Target.ImageRef || !bytes.Equal(rollback.Manifest, prepared.LKG) {
					t.Fatalf("independent bootstrap failed to recover release rollback: %v", err)
				}
			}
			checkRollback(proposed.Version())
			var tampered registryRehomeReleaseIntent
			if err := decodeStrict(submission.Payload, &tampered); err != nil {
				t.Fatal(err)
			}
			tampered.Rollback.AppliedProof = otherDigest
			tamperedBytes, err := declarativerelease.CanonicalJSON(tampered)
			if err != nil {
				t.Fatal(err)
			}
			other, err := productioncontrol.NewIntent(scope.ClusterID, scope.ResourceID, "fixture-other", productioncontrol.ComponentRelease,
				proposed.Version().Generation, proposed.BaselineDigest, submission.Intent.TargetDigest, proposed.BaselineDigest, tamperedBytes)
			if err != nil {
				t.Fatal(err)
			}
			otherRecord, err := ledger.RecordIntent(ctx, "fixture-owner", other, tamperedBytes)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := readRollback(otherRecord.Digest); err == nil {
				t.Fatal("accepted a different applied proof")
			}
			approve := func(s productioncontrol.Submission) string {
				t.Helper()
				approval, err := productioncontrol.SignApproval(s.Intent, "fixture-owner", key, time.Now(), time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				recorded, err := ledger.RecordApproval(ctx, approval)
				if err != nil {
					t.Fatal(err)
				}
				return recorded.Digest
			}
			approvalDigest := approve(submission)
			// Change the head during the registry read. The bootstrap must reject
			// an observation spanning publication of a new claim.
			var reserveErr error
			var created bool
			var successorClaim productioncontrol.Claim
			changeHead := func() {
				successorClaim, created, reserveErr = execution.ReserveExecution(ctx, "fixture-successor", record.Digest, approvalDigest)
			}
			unclaimedIntent := submission.Intent
			unclaimedIntent.RequestID = "fixture-unclaimed"
			unclaimed, err := ledger.RecordIntent(ctx, "fixture-owner", unclaimedIntent, submission.Payload)
			if err != nil {
				t.Fatal(err)
			}
			duringRegistryRead.Store(&changeHead)
			if _, err := readRollback(record.Digest); !errors.Is(err, productioncontrol.ErrStaleFence) ||
				reserveErr != nil || !created {
				t.Fatalf("accepted rollback across a head change: %v (claim: %v %v)", err, created, reserveErr)
			}
			if _, err := readRollback(unclaimed.Digest); !errors.Is(err, productioncontrol.ErrResourceBusy) {
				t.Fatalf("unclaimed intent used another intent's pending fence: %v", err)
			}
			pending, err := LoadVerifiedRegistryRehomeBaseline(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest)
			if err != nil {
				t.Fatal(err)
			}
			checkRollback(proposed.Version())
			if _, err := pending.PlanSuccessor(ctx, readerLedger, nextImage.OCIRevision, registry.host); err == nil {
				t.Fatal("planned a release with a pending claim")
			}
			if _, err := pending.DraftSuccessor(ctx, readerLedger, "fixture-next", prepared.Files); err == nil {
				t.Fatal("drafted another release with a pending claim")
			}
			settleSuccessor := func(current productioncontrol.Intent, claim productioncontrol.Claim, out productioncontrol.ExecutionResult) {
				t.Helper()
				settlement, err := productioncontrol.NewExecutionJournal(ledger, registryRehomeSuccessorTestEvidence{
					claim: claim, intent: current, result: out,
				})
				if err != nil {
					t.Fatal(err)
				}
				if settled, err := settlement.CompleteExecution(ctx, "fixture-successor-observer", claim, out); err != nil || !settled {
					t.Fatalf("could not settle isolated successor: %v", err)
				}
			}
			restored := productioncontrol.Version{Generation: submission.Intent.Generation + 1, Digest: submission.Intent.RollbackDigest}
			settleSuccessor(submission.Intent, successorClaim, productioncontrol.ExecutionResult{Outcome: productioncontrol.Restored, Verified: restored,
				EvidenceDigest: digest([]byte("fixture compensated successor"))})
			checkRollback(restored)
			if _, err := readRollback(unclaimed.Digest); !errors.Is(err, productioncontrol.ErrStaleFence) {
				t.Fatalf("unclaimed intent used the old generation after compensation: %v", err)
			}
			reloaded, err := LoadVerifiedRegistryRehomeBaseline(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest)
			if err != nil {
				t.Fatal(err)
			}
			retryBundle, err := reloaded.PrepareSuccessor(ctx, &fixtureRehomeSuccessorReads{client: admin, cas: cas},
				registry, fixture.Plan, fixture.Artifact, fixture.Forward)
			if err != nil {
				t.Fatal(err)
			}
			retry, err := reloaded.DraftSuccessor(ctx, readerLedger, "fixture-after-compensation", retryBundle.Files)
			if err != nil || retry.Intent.Generation != restored.Generation || retry.Intent.RollbackDigest != restored.Digest {
				t.Fatalf("retry did not adopt the verified compensation generation: %v", err)
			}
			retryRecord, err := ledger.RecordIntent(ctx, "fixture-owner", retry.Intent, retry.Payload)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := readRollback(retryRecord.Digest); err != nil || got.Anchor.Version != restored || got.Anchor.AppliedProof != loaded.EvidenceDigest {
				t.Fatalf("retry lost the relocated rollback content or its original receipt: %+v %v", got.Anchor, err)
			}
			nextApproval := approve(retry)
			journalCutover := ct
			journalCutover.Phase = KubeCutoverJournal
			enrolled := RegistryRehomeSuccessorEnrollment{Cutover: journalCutover, Provider: provider}
			boundary, err := reloaded.ReviewRegistryRehomeSuccessorBoundary(ctx, readerLedger, enrolled, retryRecord.Digest, nextApproval)
			if err != nil {
				t.Fatal(err)
			}
			seen := time.Now()
			readyProof := DeploymentCutoverAttestation{PolicyScopeDigest: boundary.PolicyScopeDigest, ReleaseBindingDigest: boundary.ReleaseBindingDigest,
				EndpointAdmission: digest([]byte("fixture journal endpoint")), LegacyRevocation: digest([]byte("fixture legacy writer")),
				LegacyRequestDrain: digest([]byte("fixture legacy drain")), NativeGuardian: digest([]byte("fixture native writer")),
				NodeArtifactPulls: digest([]byte("fixture artifact pulls")), RegistryRetention: digest([]byte("fixture retention")),
				ObservedAt: seen.Unix(), ExpiresAt: seen.Add(time.Minute).Unix()}
			witnessFiles := make(registryRehomeWitnessFiles)
			dispatchSuccessor := func(intent, approval string, proof DeploymentCutoverAttestation, prewrite declarativerelease.Observation, failImage string) (RegistryRehomeSuccessorDispatch, error) {
				t.Helper()
				message, err := proof.SigningInput()
				if err != nil {
					t.Fatal(err)
				}
				proof.Signature = ed25519.Sign(witness, message)
				signed, err := declarativerelease.CanonicalJSON(proof)
				if err != nil {
					t.Fatal(err)
				}
				runtime := &fixtureRehomeSuccessorRuntime{fixtureRehomeSuccessorReads: &fixtureRehomeSuccessorReads{client: admin, cas: prewrite}, failImage: failImage}
				return DispatchRegistryRehomeSuccessor(ctx, ledger, scope.ClusterID, enrolled, clients[guardian], registry, runtime, observer,
					bundle, signed, bundleReport.BundleDigest, "fixture-successor", intent, approval, witnessFiles)
			}
			if got, err := dispatchSuccessor(retryRecord.Digest, nextApproval, readyProof, cas, ""); err == nil || got.Claim.Fence != 0 {
				t.Fatalf("could dispatch while workload was still frozen: %+v, %v", got, err)
			}
			native := admissionClient(t, clients[guardian], "")
			freezeSuccessor := func() {
				t.Helper()
				waitForCutover(t, ctx, admin, ct, func(ctx context.Context) (bool, error) {
					workload, err := apps.Get(ctx, id.Name, metav1.GetOptions{})
					if err != nil {
						return false, err
					}
					opts := metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}}
					_, err = native.AppsV1().Deployments(id.Namespace).Update(ctx, workload, opts)
					return isCutoverDenial(err), nil
				})
			}
			observeSuccessor := func(ref string, enrollment RegistryRehomeSuccessorEnrollment) (RegistryRehomeSuccessorObservation, error) {
				return observeRegistryRehomeSuccessorServing(ctx, admin, readerLedger, scope.ClusterID, ref, enrollment,
					observer, bundle, bundleReport.BundleDigest, registry, route, probe, witnessFiles)
			}
			frozenEnrollment := RegistryRehomeSuccessorEnrollment{Cutover: ct, Provider: provider}
			settleObserved := func(observed RegistryRehomeSuccessorObservation) {
				t.Helper()
				finished, err := time.Parse(time.RFC3339Nano, observed.FinishedAt)
				if err != nil {
					t.Fatal(err)
				}
				proof := productioncontrol.ExecutionWitness{Kind: productioncontrol.TerminalWitness, KeyID: "provider-observer",
					ClusterID: scope.ClusterID, ResourceID: scope.ResourceID, IntentDigest: observed.Claim.IntentDigest,
					ApprovalDigest: observed.Claim.ApprovalDigest, Fence: observed.Claim.Fence, Outcome: observed.Outcome,
					Generation: observed.Serving.Generation, VerifiedDigest: observed.Serving.Digest,
					ObservationDigest: observed.EvidenceDigest, AuthorityDigest: digest([]byte("fixture writer stopped and freeze verified")),
					ObservedAt: finished.Unix(), ExpiresAt: finished.Add(time.Minute).Unix()}
				msg, err := proof.SigningInput()
				if err != nil {
					t.Fatal(err)
				}
				proof.Signature = ed25519.Sign(witness, msg)
				raw, ref, err := productioncontrol.EncodeExecutionWitness(proof)
				if err != nil {
					t.Fatal(err)
				}
				witnessFiles[ref] = raw
				settler, err := productioncontrol.NewWitnessedExecutionJournal(settlerLedger, witnessFiles,
					map[string]productioncontrol.TrustedWitness{proof.KeyID: {Scope: scope, PublicKey: observer}})
				if err != nil {
					t.Fatal(err)
				}
				verified := productioncontrol.ExecutionResult{Outcome: observed.Outcome, Verified: observed.Serving, EvidenceDigest: ref}
				if created, err := settler.CompleteExecution(ctx, "fixture-successor-observer", observed.Claim, verified); err != nil || !created {
					t.Fatalf("independent witness did not settle the isolated release: %v", err)
				}
			}
			simulateRollout := func(previous *corev1.Pod) *corev1.Pod {
				t.Helper()
				pods := admin.CoreV1().Pods(id.Namespace)
				if err := pods.Delete(ctx, previous.Name, metav1.DeleteOptions{GracePeriodSeconds: ptr.To[int64](0)}); err != nil {
					t.Fatal(err)
				}
				ready := readyProviderRehomeFixture(t, ctx, admin, controller, id.Namespace, id.Name)
				writeScan(ready)
				current, err := slicesClient.Get(ctx, endpoints.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				current.Endpoints[0].TargetRef = &corev1.ObjectReference{Kind: "Pod", Namespace: ready.Namespace, Name: ready.Name, UID: ready.UID}
				if _, err := slicesClient.Update(ctx, current, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
				return ready
			}
			waitForCutover(t, ctx, admin, journalCutover, func(ctx context.Context) (bool, error) {
				workload, err := apps.Get(ctx, id.Name, metav1.GetOptions{})
				if err != nil {
					return false, err
				}
				opts := metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}}
				_, err = native.AppsV1().Deployments(id.Namespace).Update(ctx, workload, opts)
				return err == nil, nil
			})
			dry := metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}
			if _, err := native.CoreV1().ConfigMaps(id.Namespace).Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: statusName(journalCutover.Key)}}, dry); !isCutoverDenial(err) {
				t.Fatalf("journal writer can mutate a legacy status ConfigMap: %v", err)
			}
			if got, err := dispatchSuccessor(retryRecord.Digest, otherDigest, readyProof, cas, ""); err == nil || got.Claim.Fence != 0 {
				t.Fatalf("dispatch accepted an approval outside its technical proof: %+v, %v", got, err)
			}
			if permissions {
				restoreFreeze := weakenPermissionFreeze(t)
				if got, err := dispatchSuccessor(retryRecord.Digest, nextApproval, readyProof, cas, ""); err == nil || !strings.Contains(err.Error(), "does not enforce") || got.Claim.Fence != 0 {
					t.Fatalf("successor accepted a weakened static permissions freeze: %+v %v", got, err)
				}
				if _, _, err := readerLedger.ReadExecution(ctx, scope, retryRecord.Digest); !errors.Is(err, sql.ErrNoRows) {
					t.Fatalf("rejected successor left an execution entry: %v", err)
				}
				restoreFreeze()
			}
			got, err := dispatchSuccessor(retryRecord.Digest, nextApproval, readyProof, cas, retryBundle.Prepared.Forward.ImageRef)
			if err != nil || got.Result == nil || got.Result.Status != "compensated" || got.Result.ForwardApplyCount != 1 || got.Result.LKGApplyCount != 1 {
				t.Fatalf("journal successor dispatch: %+v, result=%+v, %v", got.Claim, got.Result, err)
			}
			if replay, err := dispatchSuccessor(retryRecord.Digest, nextApproval, readyProof, cas, ""); err != nil || replay.Claim != got.Claim || replay.Result != nil {
				t.Fatalf("successor replay was not inspection-only: %+v, %v", replay, err)
			}
			if head, err := ledger.ReadResource(ctx, scope); err != nil || head.LastVerified != restored || head.Pending != retryRecord.Digest {
				t.Fatalf("successor writer advanced the settled version: %+v, %v", head, err)
			}
			compensated := productioncontrol.Version{Generation: retry.Intent.Generation + 1, Digest: retry.Intent.RollbackDigest}
			if _, err := observeSuccessor(retryRecord.Digest, frozenEnrollment); err == nil {
				t.Fatal("observer accepted a Deployment with live Guardian write authority")
			}
			freezeSuccessor()
			if _, err := observeSuccessor(retryRecord.Digest, frozenEnrollment); err == nil {
				t.Fatal("observer accepted compensation before its rollout converged")
			}
			compensationPod := simulateRollout(pod)
			compensationObservation, err := observeSuccessor(retryRecord.Digest, frozenEnrollment)
			if err != nil || compensationObservation.Outcome != productioncontrol.Restored || compensationObservation.Serving != compensated ||
				compensationObservation.LastVerified != restored || compensationObservation.Claim != got.Claim ||
				len(compensationObservation.PodHTTP) != 1 || compensationObservation.PodHTTP[0].PodUID != string(compensationPod.UID) ||
				!digestPattern.MatchString(compensationObservation.EvidenceDigest) {
				t.Fatalf("independent compensation observation: %+v, %v", compensationObservation, err)
			}
			settleObserved(compensationObservation)
			live, err := apps.Get(ctx, id.Name, metav1.GetOptions{})
			if err != nil || live.Generation != cas.Generation+2 || live.Spec.Template.Spec.Containers[0].Image != proposed.Current.Target.ImageRef {
				t.Fatalf("compensation did not restore the exact live image: %v", err)
			}
			postCompensation, err := LoadVerifiedRegistryRehomeBaseline(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest)
			if err != nil {
				t.Fatal(err)
			}
			newCAS := got.Result.Final
			newCAS.ResourceVersion = live.ResourceVersion
			for index := range newCAS.Resources {
				if newCAS.Resources[index].Identity == id {
					newCAS.Resources[index].ResourceVersion = live.ResourceVersion
				}
			}
			finalBundle, err := postCompensation.PrepareSuccessor(ctx, &fixtureRehomeSuccessorReads{client: admin, cas: newCAS},
				registry, fixture.Plan, fixture.Artifact, fixture.Forward)
			if err != nil {
				t.Fatal(err)
			}
			final, err := postCompensation.DraftSuccessor(ctx, readerLedger, "fixture-after-live-compensation", finalBundle.Files)
			if err != nil {
				t.Fatal(err)
			}
			finalRecord, err := ledger.RecordIntent(ctx, "fixture-owner", final.Intent, final.Payload)
			if err != nil {
				t.Fatal(err)
			}
			finalApproval := approve(final)
			finalBinding, err := postCompensation.ReviewRegistryRehomeSuccessorBoundary(ctx, readerLedger, enrolled, finalRecord.Digest, finalApproval)
			if err != nil {
				t.Fatal(err)
			}
			readyProof.PolicyScopeDigest, readyProof.ReleaseBindingDigest = finalBinding.PolicyScopeDigest, finalBinding.ReleaseBindingDigest
			waitForCutover(t, ctx, admin, journalCutover, func(ctx context.Context) (bool, error) {
				workload, err := apps.Get(ctx, id.Name, metav1.GetOptions{})
				if err != nil {
					return false, err
				}
				opts := metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}}
				_, err = native.AppsV1().Deployments(id.Namespace).Update(ctx, workload, opts)
				return err == nil, nil
			})
			finalDispatch, err := dispatchSuccessor(finalRecord.Digest, finalApproval, readyProof, newCAS, "")
			if err != nil || finalDispatch.Result == nil || finalDispatch.Result.Status != "verified" || finalDispatch.Result.ForwardApplyCount != 1 {
				t.Fatalf("successor dispatch after live compensation: %+v, %v", finalDispatch.Result, err)
			}
			current, err := apps.Get(ctx, id.Name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			// A controller write between the final read and the provider
			// request must make the stale successor CAS harmless.
			err = patchRegistryRehomeSuccessor(ctx, native.AppsV1().RESTClient(), current, id,
				finalBundle.Prepared.Forward, finalBundle.Forward, finalBundle.Prepared.LKG, finalBundle.LKG, finalBundle.Release,
				func(ctx context.Context) error {
					update := current.DeepCopy()
					update.Status.ObservedGeneration = current.Generation
					_, err := controller.AppsV1().Deployments(id.Namespace).UpdateStatus(ctx, update, metav1.UpdateOptions{})
					return err
				})
			if !errors.Is(err, declarativerelease.ErrWriteRejected) {
				t.Fatalf("stale rollback CAS accepted by Kubernetes: %v", err)
			}
			afterCAS, err := apps.Get(ctx, id.Name, metav1.GetOptions{})
			if err != nil || afterCAS.Generation != current.Generation ||
				afterCAS.Spec.Template.Spec.Containers[0].Image != finalBundle.Prepared.Forward.ImageRef {
				t.Fatalf("stale CAS changed the serving candidate: %v", err)
			}
			next := productioncontrol.Version{Generation: final.Intent.Generation + 1, Digest: final.Intent.TargetDigest}
			freezeSuccessor()
			finalPod := simulateRollout(compensationPod)
			if permissions {
				restoreFreeze := weakenPermissionFreeze(t)
				if _, err := observeSuccessor(finalRecord.Digest, frozenEnrollment); err == nil || !strings.Contains(err.Error(), "does not enforce") {
					t.Fatalf("terminal observer accepted a weakened permissions freeze: %v", err)
				}
				restoreFreeze()
			}
			applied, err := observeSuccessor(finalRecord.Digest, frozenEnrollment)
			if err != nil || applied.Outcome != productioncontrol.Applied || applied.Serving != next || applied.Claim != finalDispatch.Claim ||
				len(applied.PodHTTP) != 1 || applied.PodHTTP[0].PodUID != string(finalPod.UID) ||
				applied.Artifact.Image != finalBundle.Artifact.ImmutableRef || !digestPattern.MatchString(applied.EvidenceDigest) {
				t.Fatalf("independent candidate observation: %+v, %v", applied, err)
			}
			if head, err := readerLedger.ReadResource(ctx, scope); err != nil || head.LastVerified != compensated || head.Pending != finalRecord.Digest {
				t.Fatalf("independent serving observation changed the journal: %+v, %v", head, err)
			}
			recoverCurrent := func(witnesses productioncontrol.WitnessReader) (RegistryRehomeSuccessorRecovery, error) {
				return ReadRegistryRehomeSuccessorRecovery(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest,
					finalRecord.Digest, witnesses, registry)
			}
			if _, err := recoverCurrent(witnessFiles); err == nil {
				t.Fatal("unsettled candidate was accepted as a verified recovery version")
			}
			settleObserved(applied)
			checkRollback(next)
			recovered, err := recoverCurrent(witnessFiles)
			if err != nil || recovered.Claim != applied.Claim || recovered.CurrentVersion != next || recovered.CurrentArtifact.Image != finalBundle.Artifact.ImmutableRef ||
				recovered.RollbackArtifact.Image != proposed.Current.Target.ImageRef || recovered.RollbackAnchor.Version != compensated ||
				recovered.ServingEvidence != applied.EvidenceDigest || !bytes.Equal(recovered.CurrentManifest, finalBundle.Forward) ||
				!bytes.Equal(recovered.RollbackManifest, loaded.CurrentManifest) {
				t.Fatalf("did not recover both exact release manifests and artifacts: %v", err)
			}
			if _, err := recoverCurrent(registryRehomeWitnessFiles{}); err == nil {
				t.Fatal("recovered an applied release without the independent terminal witness")
			}
			lostLayer := images[nextLayer]
			delete(images, nextLayer)
			_, err = recoverCurrent(witnessFiles)
			images[nextLayer] = lostLayer
			if err == nil {
				t.Fatal("recovered a release with a missing candidate layer")
			}
			if _, err := LoadVerifiedRegistryRehomeBaseline(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest); err == nil {
				t.Fatal("historical rollback replaced the current verification baseline")
			}
			head, err := LoadRegistryRehomeReleaseHead(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest, witnessFiles)
			if err != nil || head.RollbackAnchor().Version != next || head.RollbackAnchor().IntentDigest != finalRecord.Digest ||
				head.RollbackAnchor().AppliedProof != recovered.TerminalWitness {
				t.Fatalf("applied candidate is not the next journal predecessor: %v", err)
			}
			var serviceIDs []declarativerelease.ResourceIdentity
			for _, resource := range finalBundle.Prepared.Prewrite.Resources {
				if resource.Identity != id {
					serviceIDs = append(serviceIDs, resource.Identity)
				}
			}
			followupFiles := prepareJournalSuccessorFixture(t, proposed.Key, id, applied.Placement, finalBundle.Release, applied.Target,
				applied.Artifact.IndexDigest, recovered.CurrentManifest, serviceIDs, followupImage, nil)
			followupFixture, err := decodeRegistryRehomeExecutionBundle(followupFiles, proposed.Key, nil)
			if err != nil {
				t.Fatal(err)
			}
			followupCAS := followupFixture.Prepared.Prewrite
			rootRestore, err := head.DraftVerifiedRollback(ctx, readerLedger, &fixtureRehomeSuccessorReads{client: admin, cas: followupCAS},
				registry, "fixture-draft-original-imported-release")
			if err != nil {
				t.Fatalf("draft the independently imported release without issuing a synthetic receipt: %v", err)
			}
			original, rootExecution, err := decodeRegistryRehomeReleaseIntent(rootRestore)
			if err != nil || original.Restore == nil || original.Restore.Anchor != recovered.RollbackAnchor ||
				rootExecution.Artifact.ReceiptDigest != "" || !bytes.Equal(rootExecution.Forward, loaded.CurrentManifest) {
				t.Fatalf("rollback to the import did not preserve its exact manifest and original receipt: %v", err)
			}
			followup, err := head.PrepareSuccessor(ctx, &fixtureRehomeSuccessorReads{client: admin, cas: followupCAS},
				registry, followupFixture.Plan, followupFixture.Artifact, followupFixture.Forward)
			if err != nil || followup.Prepared.LKG != applied.Target || !bytes.Equal(followup.LKG, finalBundle.Forward) {
				t.Fatalf("follow-up release did not use the verified previous candidate as LKG: %v", err)
			}
			proposeFollowup := func(head VerifiedRegistryRehomeBaseline, prepared ExecutionBundle, request string) (productioncontrol.Submission, string, string) {
				t.Helper()
				submission, err := head.DraftSuccessor(ctx, readerLedger, request, prepared.Files)
				if err != nil {
					t.Fatal(err)
				}
				record, err := ledger.RecordIntent(ctx, "fixture-owner", submission.Intent, submission.Payload)
				if err != nil {
					t.Fatal(err)
				}
				approval := approve(submission)
				binding, err := head.ReviewRegistryRehomeSuccessorBoundary(ctx, readerLedger, enrolled, record.Digest, approval)
				if err != nil {
					t.Fatal(err)
				}
				readyProof.PolicyScopeDigest, readyProof.ReleaseBindingDigest = binding.PolicyScopeDigest, binding.ReleaseBindingDigest
				waitForCutover(t, ctx, admin, journalCutover, func(ctx context.Context) (bool, error) {
					workload, err := apps.Get(ctx, id.Name, metav1.GetOptions{})
					if err != nil {
						return false, err
					}
					_, err = native.AppsV1().Deployments(id.Namespace).Update(ctx, workload, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
					return err == nil, nil
				})
				return submission, record.Digest, approval
			}
			submitted, ref, approval := proposeFollowup(head, followup, "fixture-from-verified-successor")
			out, err := dispatchSuccessor(ref, approval, readyProof, followupCAS, followup.Prepared.Forward.ImageRef)
			if err != nil || out.Result == nil || out.Result.Status != "compensated" || out.Result.LKGApplyCount != 1 {
				t.Fatalf("follow-up release did not compensate to its immediate predecessor: %+v, %v", out.Result, err)
			}
			pendingHead, err := LoadRegistryRehomeReleaseHead(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest, witnessFiles)
			if err != nil || pendingHead.RollbackAnchor() != head.RollbackAnchor() {
				t.Fatalf("pending follow-up displaced its verified predecessor: %v", err)
			}
			if err := pendingHead.CheckPreparationHead(ctx, readerLedger); err == nil {
				t.Fatal("allowed preparation while the follow-up was pending")
			}
			freezeSuccessor()
			restoredPod := simulateRollout(finalPod)
			restoring, err := observeSuccessor(ref, frozenEnrollment)
			if err != nil || restoring.Outcome != productioncontrol.Restored || restoring.Serving.Digest != next.Digest ||
				restoring.Target != applied.Target || restoring.Artifact.Image != nextImage.ImmutableRef {
				t.Fatalf("independent readback did not verify the immediate predecessor: %v", err)
			}
			rollback, err := ReadRegistryRehomeSuccessorRollback(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest, ref, registry, witnessFiles)
			if err != nil || rollback.Anchor != head.RollbackAnchor() || !bytes.Equal(rollback.Manifest, finalBundle.Forward) {
				t.Fatalf("restart did not recover the pending follow-up rollback: %v", err)
			}
			settleObserved(restoring)
			latest, err := LoadRegistryRehomeReleaseHead(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest, witnessFiles)
			if err != nil || latest.RollbackAnchor().Version != restoring.Serving || restoring.Serving.Generation <= submitted.Intent.Generation {
				t.Fatalf("compensation did not advance the verified generation: %v", err)
			}
			retryFiles := prepareJournalSuccessorFixture(t, proposed.Key, id, restoring.Placement, finalBundle.Release, applied.Target,
				applied.Artifact.IndexDigest, recovered.CurrentManifest, serviceIDs, followupImage, nil)
			retryFixture, err := decodeRegistryRehomeExecutionBundle(retryFiles, proposed.Key, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, appliedRef, appliedApproval := proposeFollowup(latest, retryFixture, "fixture-publish-followup")
			again, err := dispatchSuccessor(appliedRef, appliedApproval, readyProof, retryFixture.Prepared.Prewrite, "")
			if err != nil || again.Result == nil || again.Result.Status != "verified" {
				t.Fatalf("follow-up publish after compensation: %+v, %v", again.Result, err)
			}
			freezeSuccessor()
			secondPod := simulateRollout(restoredPod)
			observedAgain, err := observeSuccessor(appliedRef, frozenEnrollment)
			if err != nil || observedAgain.Outcome != productioncontrol.Applied || observedAgain.Artifact.Image != followupImage.ImmutableRef {
				t.Fatalf("follow-up serving verification: %v", err)
			}
			settleObserved(observedAgain)
			pair, err := ReadRegistryRehomeSuccessorRecovery(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest, appliedRef, witnessFiles, registry)
			if err != nil || pair.CurrentVersion != observedAgain.Serving || pair.RollbackTarget != applied.Target ||
				pair.RollbackArtifact.Image != nextImage.ImmutableRef || !bytes.Equal(pair.RollbackManifest, finalBundle.Forward) {
				t.Fatalf("recovery did not follow its latest two verified candidates: %v", err)
			}
			onlyCurrentWitness := registryRehomeWitnessFiles{pair.TerminalWitness: witnessFiles[pair.TerminalWitness]}
			if _, err := ReadRegistryRehomeSuccessorRecovery(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest,
				appliedRef, onlyCurrentWitness, registry); err == nil {
				t.Fatal("recovered the follow-up without the independent witness for its rollback")
			}

			// A rollback of a healthy, already-settled release must use the
			// independently retained predecessor with no build or rerender.
			secondHead, err := LoadRegistryRehomeReleaseHead(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest, witnessFiles)
			if err != nil {
				t.Fatal(err)
			}
			revertFixture, err := decodeRegistryRehomeExecutionBundle(prepareJournalSuccessorFixture(t, proposed.Key, id, observedAgain.Placement,
				retryFixture.Release, observedAgain.Target, observedAgain.Artifact.IndexDigest, pair.CurrentManifest, serviceIDs, nextImage, nil), proposed.Key, nil)
			if err != nil {
				t.Fatal(err)
			}
			rollbackCAS := revertFixture.Prepared.Prewrite
			prepareRestore := func(current VerifiedRegistryRehomeBaseline, prewrite declarativerelease.Observation, request string) (productioncontrol.Submission, ExecutionBundle) {
				t.Helper()
				s, err := current.DraftVerifiedRollback(ctx, readerLedger, &fixtureRehomeSuccessorReads{client: admin, cas: prewrite}, registry, request)
				if err != nil {
					t.Fatal(err)
				}
				review, err := InspectRegistryRehomeSuccessorSubmission(s)
				if err != nil || review == nil || review.Restore == nil || review.Rollback != current.RollbackAnchor() {
					t.Fatalf("rollback approval does not expose both anchors: %+v, %v", review, err)
				}
				_, prepared, err := decodeRegistryRehomeReleaseIntent(s)
				if err != nil {
					t.Fatal(err)
				}
				return s, prepared
			}
			authorizeRestore := func(current VerifiedRegistryRehomeBaseline, s productioncontrol.Submission) (string, string) {
				t.Helper()
				rec, err := ledger.RecordIntent(ctx, "fixture-owner", s.Intent, s.Payload)
				if err != nil {
					t.Fatal(err)
				}
				approval := approve(s)
				binding, err := current.ReviewRegistryRehomeSuccessorBoundary(ctx, readerLedger, enrolled, rec.Digest, approval)
				if err != nil {
					t.Fatal(err)
				}
				readyProof.PolicyScopeDigest, readyProof.ReleaseBindingDigest = binding.PolicyScopeDigest, binding.ReleaseBindingDigest
				seen := time.Now()
				readyProof.ObservedAt, readyProof.ExpiresAt = seen.Unix(), seen.Add(time.Minute).Unix()
				waitForCutover(t, ctx, admin, journalCutover, func(ctx context.Context) (bool, error) {
					workload, err := apps.Get(ctx, id.Name, metav1.GetOptions{})
					if err != nil {
						return false, err
					}
					_, err = native.AppsV1().Deployments(id.Namespace).Update(ctx, workload, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
					return err == nil, nil
				})
				return rec.Digest, approval
			}
			revert, revertBundle := prepareRestore(secondHead, rollbackCAS, "fixture-restore-verified-prior")
			if backupWorker {
				if revertBundle.Release.Delivery != nil {
					t.Fatal("private Worker rollback synthesized legacy Guardian delivery")
				}
				if _, err := declarativerelease.DecodeRetainedGuardianRollback(bytes.NewReader(revertBundle.Files["execution-plan.json"]),
					revertBundle.Plan, revertBundle.Forward, revertBundle.LKG, revertBundle.Prepared.Forward); err == nil {
					t.Fatal("ordinary Guardian accepted the private Worker journal rollback")
				}
			}
			if !bytes.Equal(revertBundle.Forward, pair.RollbackManifest) || !bytes.Equal(revertBundle.LKG, pair.CurrentManifest) ||
				revertBundle.Artifact != finalBundle.Artifact || revert.Intent.TargetDigest == pair.RollbackAnchor.Version.Digest {
				t.Fatal("rollback did not reuse exact artifact and manifest with a new journal transition")
			}
			rebuildRestore := func(payload registryRehomeReleaseIntent, request string) (productioncontrol.Submission, string) {
				t.Helper()
				raw, err := declarativerelease.CanonicalJSON(payload)
				if err != nil {
					t.Fatal(err)
				}
				i := revert.Intent
				i, err = productioncontrol.NewIntent(i.ClusterID, i.ResourceID, request, i.Operation, i.Generation,
					i.CurrentDigest, i.TargetDigest, i.RollbackDigest, raw)
				if err != nil {
					t.Fatal(err)
				}
				rec, err := ledger.RecordIntent(ctx, "fixture-owner", i, raw)
				if err != nil {
					t.Fatal(err)
				}
				return productioncontrol.Submission{Intent: i, Payload: raw}, rec.Digest
			}
			restorePayload, _, err := decodeRegistryRehomeReleaseIntent(revert)
			if err != nil {
				t.Fatal(err)
			}
			changed := restorePayload
			inexact := *changed.Restore
			inexact.Anchor.AppliedProof = digest([]byte("an unrelated witness"))
			changed.Restore = &inexact
			wrong, wrongRef := rebuildRestore(changed, "fixture-restore-inexact-history")
			if _, err = secondHead.ReviewRegistryRehomeSuccessorBoundary(ctx, readerLedger, enrolled, wrongRef, approve(wrong)); err == nil {
				t.Fatal("rollback accepted an inexact historical witness")
			}
			stalePrewrite := revertBundle.Prepared
			stalePrewrite.PreparedAt = time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano)
			stalePrewrite.PlanDigest = ""
			unsigned, err := declarativerelease.CanonicalJSON(stalePrewrite)
			if err != nil {
				t.Fatal(err)
			}
			stalePrewrite.PlanDigest = digest(unsigned)
			stale := restorePayload
			stale.Files = make(map[string][]byte, len(restorePayload.Files))
			for name, raw := range restorePayload.Files {
				stale.Files[name] = raw
			}
			stale.Files["execution-plan.json"], err = declarativerelease.CanonicalJSON(stalePrewrite)
			if err != nil {
				t.Fatal(err)
			}
			staleSubmission, staleRef := rebuildRestore(stale, "fixture-expired-rollback")
			if _, err := secondHead.ReviewRegistryRehomeSuccessorBoundary(ctx, readerLedger, enrolled, staleRef,
				approve(staleSubmission)); err == nil || !strings.Contains(err.Error(), "stale") {
				t.Fatalf("expired rollback did not fail the prewrite window: %v", err)
			}
			revertRef, revertApproval := authorizeRestore(secondHead, revert)
			if got, err := dispatchSuccessor(revertRef, staleRef, readyProof, rollbackCAS, ""); err == nil || got.Claim.Fence != 0 {
				t.Fatalf("rollback admitted evidence bound to another approval: %+v, %v", got, err)
			}
			first, err := dispatchSuccessor(revertRef, revertApproval, readyProof, rollbackCAS, "")
			if err != nil || first.Result == nil || first.Result.Status != "verified" || first.Result.ForwardApplyCount != 1 {
				t.Fatalf("approved rollback did not apply exactly once: %+v, %v", first.Result, err)
			}
			replayed, err := dispatchSuccessor(revertRef, revertApproval, readyProof, rollbackCAS, "")
			if err != nil || replayed.Claim != first.Claim || replayed.Result != nil {
				t.Fatalf("rollback replay did not preserve the original claim: %+v, %v", replayed, err)
			}
			freezeSuccessor()
			simulateRollout(secondPod)
			rolledBack, err := observeSuccessor(revertRef, frozenEnrollment)
			if err != nil || rolledBack.Outcome != productioncontrol.Applied || rolledBack.Artifact.Image != nextImage.ImmutableRef ||
				rolledBack.Serving.Digest != revert.Intent.TargetDigest {
				t.Fatalf("observer did not verify the historical image at the new journal generation: %v", err)
			}
			settleObserved(rolledBack)
			reversePair, err := ReadRegistryRehomeSuccessorRecovery(ctx, readerLedger, scope, observer, bundle, bundleReport.BundleDigest,
				revertRef, witnessFiles, registry)
			if err != nil || reversePair.CurrentArtifact.Image != nextImage.ImmutableRef || reversePair.RollbackArtifact.Image != followupImage.ImmutableRef ||
				!bytes.Equal(reversePair.CurrentManifest, pair.RollbackManifest) || !bytes.Equal(reversePair.RollbackManifest, pair.CurrentManifest) {
				t.Fatalf("independent recovery did not retain the restored and replaced releases: %v", err)
			}
		})
		return
	}
	if _, err := joint(bundleReport.BundleDigest); err == nil || !strings.Contains(err.Error(), "has not reached the independent placement") {
		t.Fatalf("joint readback accepted the original placement: %v", err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 8*time.Second, true, func(context.Context) (bool, error) {
		return time.Now().Unix() >= proof.ExpiresAt, nil
	}); err != nil {
		t.Fatal(err)
	}
	// These are signed fixture facts, not assertions about real outage health.
	proofTime := time.Now()
	closure := productioncontrol.RegistryRehomeNoWriteEvidence{ClusterID: claim.ClusterID, ResourceID: claim.ResourceID,
		IntentDigest: claim.IntentDigest, ApprovalDigest: claim.ApprovalDigest, Fence: claim.Fence,
		AdmissionDigest: admissionDigest, ArchiveDigest: archive.ArchiveDigest, ReadbackDigest: observed.ReadbackDigest,
		EndpointFreeze: digest([]byte("fixture closed endpoints")), WriterRevocation: digest([]byte("fixture mover revoked")),
		RequestDrain: digest([]byte("fixture mover drained")), ServingHealth: digest([]byte("fixture original healthy")),
		ObservedAt: proofTime.Unix(), ExpiresAt: proofTime.Add(time.Minute).Unix()}
	settle := func(c productioncontrol.RegistryRehomeNoWriteEvidence) (productioncontrol.Recorded, error) {
		msg, err := c.SigningInput()
		if err != nil {
			t.Fatal(err)
		}
		c.Signature = ed25519.Sign(witness, msg)
		encoded, _, err := productioncontrol.EncodeRegistryRehomeNoWriteEvidence(c)
		if err != nil {
			t.Fatal(err)
		}
		return SettleRegistryRehomeWithoutWrite(ctx, admin, ledger, scope.ClusterID, "fixture-settler", claim.IntentDigest, ct, provider,
			observer, raw, archive.ArchiveDigest, encoded)
	}
	drift := closure
	drift.ReadbackDigest = digest([]byte("fixture other readback"))
	if got, err := settle(drift); err == nil || got.Created {
		t.Fatalf("settlement did not repeat exact enrolled provider readback: %+v %v", got, err)
	}
	if got, err := settle(closure); err != nil || !got.Created {
		t.Fatalf("exact frozen no-write claim did not settle: %+v %v", got, err)
	}
	if after, err := readerLedger.ReadResource(ctx, scope); err != nil || after.Pending != "" || after.LastVerified != state.LastVerified || after.LastFence != state.LastFence {
		t.Fatalf("no-write settlement advanced the LKG or fence: %+v %v", after, err)
	}
}

// Envtest has API admission and storage, but no Deployment controller or
// kubelet. Simulate only their observations; this is not a node-pull drill.
func readyProviderRehomeFixture(t *testing.T, ctx context.Context, admin, controller kubernetes.Interface, namespace, deployment string) *corev1.Pod {
	t.Helper()
	apps := admin.AppsV1().Deployments(namespace)
	d, err := apps.Get(ctx, deployment, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	set, err := admin.AppsV1().ReplicaSets(namespace).Create(ctx, &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{GenerateName: deployment + "-rollout-", OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(d, appsv1.SchemeGroupVersion.WithKind("Deployment"))}},
		Spec:       appsv1.ReplicaSetSpec{Replicas: d.Spec.Replicas, Selector: d.Spec.Selector, Template: d.Spec.Template},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pods := admin.CoreV1().Pods(namespace)
	pod, err := pods.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: set.Name + "-0", OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(set, appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))}, Labels: d.Spec.Template.Labels},
		Spec:       d.Spec.Template.Spec,
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	statuses := func(containers []corev1.Container) []corev1.ContainerStatus {
		var out []corev1.ContainerStatus
		for _, c := range containers {
			out = append(out, corev1.ContainerStatus{Name: c.Name, Image: c.Image, ImageID: c.Image, Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(time.Now().Add(-time.Minute))}}})
		}
		return out
	}
	pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.12.34.5", Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		ContainerStatuses: statuses(pod.Spec.Containers), InitContainerStatuses: statuses(pod.Spec.InitContainers)}
	pod, err = pods.UpdateStatus(ctx, pod, metav1.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	d.Status.ObservedGeneration, d.Status.Replicas, d.Status.UpdatedReplicas, d.Status.ReadyReplicas, d.Status.AvailableReplicas = d.Generation, 1, 1, 1, 1
	if _, err := controller.AppsV1().Deployments(namespace).UpdateStatus(ctx, d, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	return pod
}
