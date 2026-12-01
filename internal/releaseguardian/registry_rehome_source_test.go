package releaseguardian

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	admissionreview "k8s.io/api/admission/v1"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

type rehomeResourceStub func(context.Context, productioncontrol.Scope) (productioncontrol.ResourceState, error)

func (f rehomeResourceStub) ReadResource(ctx context.Context, scope productioncontrol.Scope) (productioncontrol.ResourceState, error) {
	return f(ctx, scope)
}

func TestRegistryRehomePinnedNamedRecoveryReads(t *testing.T) {
	objects := map[string]registryTestContent{}
	rollback, _ := registryImageFixture(t, objects, "fixture/rehome", strings.Repeat("2", 40), false)
	forward, _ := registryImageFixture(t, objects, "fixture/rehome", strings.Repeat("3", 40), true)
	raw, _, _ := rehomeArchiveFixture(t, rollback, forward, "rbac worker")
	archive, err := readReleaseRecoveryArchive(raw, digest(raw))
	if err != nil {
		t.Fatal(err)
	}
	pair := archive.report.Pair
	for _, tc := range []struct {
		mode, name, want string
		secondRead       bool
	}{
		{mode: "only named reads"},
		{mode: "pointer version already refreshed", name: pair.Pointer.Name},
		{mode: "pointer replaced", name: pair.Pointer.Name, want: "no longer selects"},
		{mode: "different forward selected", name: pair.Pointer.Name, want: "no longer selects"},
		{mode: "rollback replaced", name: pair.Rollback.Record.Name, want: "differs from the archived identity"},
		{mode: "pointer changes during read", name: pair.Pointer.Name, want: "changed during observation", secondRead: true},
		{mode: "rollback changes during read", name: pair.Rollback.Record.Name, want: "changed during observation", secondRead: true},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			client := fakeRehomeProvider(t, raw, archive)
			canRead := map[string]bool{pair.Pointer.Name: true, pair.Forward.Record.Name: true, pair.Rollback.Record.Name: true}
			reads := map[string]int{}
			client.PrependReactor("*", "*", func(action clienttesting.Action) (bool, runtime.Object, error) {
				get, ok := action.(clienttesting.GetAction)
				if !ok || action.GetResource().Resource != "configmaps" || action.GetNamespace() != pair.Namespace || !canRead[get.GetName()] {
					t.Errorf("unexpected provider request: %v", action)
					return true, nil, errors.New("credential only permits named GET")
				}
				reads[get.GetName()]++
				if get.GetName() != tc.name || (tc.secondRead && reads[get.GetName()] != 2) {
					return false, nil, nil
				}
				obj, err := client.Tracker().Get(get.GetResource(), get.GetNamespace(), get.GetName())
				if err != nil {
					return true, nil, err
				}
				live := obj.(*corev1.ConfigMap).DeepCopy()
				switch tc.mode {
				case "pointer version already refreshed", "pointer changes during read":
					live.ResourceVersion += "-next"
				case "different forward selected":
					var state declarativerelease.MonitorState
					if err := json.Unmarshal([]byte(live.Data["state.json"]), &state); err != nil {
						return true, nil, err
					}
					state.RecordDigest, state.ConfigSHA = pair.Rollback.Monitor.RecordDigest, pair.Rollback.Monitor.ConfigSHA
					value, err := json.Marshal(state)
					if err != nil {
						return true, nil, err
					}
					live.Data["state.json"], live.Data["recordName"] = string(value), pair.Rollback.Record.Name
					live.Labels["fugue.pro/config-sha"] = state.ConfigSHA
				default:
					live.UID = "replacement-uid"
				}
				return true, live, nil
			})
			err := revalidateSealedRecoveryPair(t.Context(), client.CoreV1(), pair)
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("err = %v, want %q", err, tc.want)
				}
				if tc.mode == "different forward selected" && len(reads) != 1 {
					t.Fatalf("followed a pointer away from the pinned forward record: %v", reads)
				}
				return
			}
			if err != nil || len(reads) != 3 || reads[pair.Pointer.Name] != 2 ||
				reads[pair.Forward.Record.Name] != 2 || reads[pair.Rollback.Record.Name] != 2 {
				t.Fatalf("observations = %v, err = %v", reads, err)
			}
		})
	}
}

func TestRegistryRehomeApprovalReadyDraft(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"verified", "RBAC verified", "RBAC worker verified", "RBAC worker subject drift",
		"RBAC worker pull secret drift", "RBAC drift", "RBAC version changed", "busy journal", "wrong head",
		"replacement Deployment", "Service drift", "journal changed", "pending legacy pointer", "patch projection drift"} {
		t.Run(mode, func(t *testing.T) {
			objects := map[string]registryTestContent{}
			rollback, _ := registryImageFixture(t, objects, "fixture/rehome", strings.Repeat("2", 40), false)
			forward, _ := registryImageFixture(t, objects, "fixture/rehome", strings.Repeat("3", 40), true)
			for _, image := range []declarativerelease.ArtifactReceipt{forward, rollback} {
				root := "/v2/fixture/rehome/manifests/"
				objects[root+"fugue-recovery-sha256-"+strings.TrimPrefix(image.TopDigest, "sha256:")] = objects[root+image.TopDigest]
			}
			fixture := ""
			if strings.HasPrefix(mode, "RBAC") {
				fixture = "rbac"
			}
			if strings.HasPrefix(mode, "RBAC worker") {
				fixture = "rbac worker"
			}
			raw, _, _ := rehomeArchiveFixture(t, rollback, forward, fixture)
			pin := digest(raw)
			archive, err := readReleaseRecoveryArchive(raw, pin)
			if err != nil {
				t.Fatal(err)
			}
			client := fakeRehomeProvider(t, raw, archive)
			source, err := ObserveRegistryRehomeSource(ctx, client, raw, pin, "global")
			if err != nil {
				t.Fatal(err)
			}
			if mode == "Service drift" {
				s, err := client.CoreV1().Services("fugue-system").Get(ctx, "test-tls", metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				s.Spec.Ports[0].Port++
				if _, err := client.CoreV1().Services(s.Namespace).Update(ctx, s, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "RBAC drift" {
				roles := client.RbacV1().ClusterRoles()
				role, err := roles.Get(ctx, "fixture-read", metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				role.Rules[0].Verbs = append(role.Rules[0].Verbs, "list")
				if _, err := roles.Update(ctx, role, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "RBAC worker subject drift" {
				bindings := client.RbacV1().RoleBindings("fixture-storage")
				binding, err := bindings.Get(ctx, "fixture-worker-read", metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				binding.Subjects[0].Name = "unexpected-subject"
				if _, err := bindings.Update(ctx, binding, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "RBAC worker pull secret drift" {
				accounts := client.CoreV1().ServiceAccounts(source.Deployment.Identity.Namespace)
				account, err := accounts.Get(ctx, "fixture-sa", metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				account.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "unexpected-pull-secret"}}
				if _, err := accounts.Update(ctx, account, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "pending legacy pointer" {
				desired := DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: "api", Group: "global", Generation: 2, RecordDigest: otherDigest}
				value, _ := json.Marshal(desired)
				key := desired.Key()
				_, err := client.CoreV1().ConfigMaps("fugue-system").Create(ctx, &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: desiredName(key), Namespace: "fugue-system", UID: "pending-uid", ResourceVersion: "200", Labels: guardianLabels(key)},
					Data:       map[string]string{"desired.json": string(value)},
				}, metav1.CreateOptions{})
				if err != nil {
					t.Fatal(err)
				}
			}
			client.ClearActions()
			alias := ""
			if mode == "pending legacy pointer" {
				alias = otherDigest
			}
			readPlan, err := PlanRegistryRehomeSourceReads(raw, pin, "global", alias)
			if err != nil || readPlan.ArchiveDigest != pin || readPlan.Key != source.Key {
				t.Fatalf("observer read plan = %+v, err = %v", readPlan, err)
			}
			client.PrependReactor("list", "*", func(action clienttesting.Action) (bool, runtime.Object, error) {
				t.Errorf("draft attempted to list instead of reading independently pinned names: %v", action)
				return true, nil, errors.New("list denied")
			})
			if mode == "patch projection drift" {
				deploymentReads := 0
				client.PrependReactor("get", "deployments", func(clienttesting.Action) (bool, runtime.Object, error) {
					deploymentReads++
					if deploymentReads != 3 {
						return false, nil, nil
					}
					d := source.Deployment.Identity
					obj, err := client.Tracker().Get(appsv1.SchemeGroupVersion.WithResource("deployments"), d.Namespace, d.Name)
					if err != nil {
						return true, nil, err
					}
					changed := obj.(*appsv1.Deployment).DeepCopy()
					changed.Spec.Replicas = ptr.To[int32](23)
					return true, changed, nil
				})
			}
			count, reads := 0, 0
			journal := rehomeResourceStub(func(_ context.Context, scope productioncontrol.Scope) (productioncontrol.ResourceState, error) {
				count++
				out := productioncontrol.ResourceState{Baseline: productioncontrol.Baseline{Scope: scope}, LastVerified: source.Version}
				switch {
				case mode == "busy journal":
					out.Pending = testDigest
				case mode == "wrong head" || (mode == "journal changed" && count == 2):
					out.LastVerified.Digest = otherDigest
				}
				return out, nil
			})
			registry, err := NewIndependentRegistry(testNativeRegistry, nil, registryRoundTrip(func(req *http.Request) (*http.Response, error) {
				reads++
				if mode == "RBAC version changed" && reads == 1 {
					res := rbacv1.SchemeGroupVersion.WithResource("clusterrolebindings")
					obj, err := client.Tracker().Get(res, "", "fixture-bind")
					if err != nil {
						t.Fatal(err)
					}
					binding := obj.(*rbacv1.ClusterRoleBinding).DeepCopy()
					binding.ResourceVersion = "200"
					if err := client.Tracker().Update(res, binding, ""); err != nil {
						t.Fatal(err)
					}
				}
				if mode == "replacement Deployment" && reads == 1 {
					d := source.Deployment.Identity
					obj, err := client.Tracker().Get(appsv1.SchemeGroupVersion.WithResource("deployments"), d.Namespace, d.Name)
					if err != nil {
						t.Fatal(err)
					}
					deployment := obj.(*appsv1.Deployment).DeepCopy()
					deployment.UID = "replacement-uid"
					if err := client.Tracker().Update(appsv1.SchemeGroupVersion.WithResource("deployments"), deployment, d.Namespace); err != nil {
						t.Fatal(err)
					}
				}
				content, found := objects[req.URL.Path]
				if !found && req.URL.Path != "/v2/" {
					return nil, errors.New("unexpected mock registry path")
				}
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {string(content.mediaType)}},
					ContentLength: int64(len(content.body)), Body: io.NopCloser(strings.NewReader(string(content.body))), Request: req}, nil
			}))
			if err != nil {
				t.Fatal(err)
			}
			s, err := DraftRegistryRehomeSubmission(ctx, client, journal, registry, raw, pin, "global", "fixture", "request-1", forward.Repository)
			if mode == "verified" || mode == "RBAC verified" || mode == "RBAC worker verified" {
				if err != nil || s.Intent.Operation != productioncontrol.ComponentRegistryMove || s.Intent.ResourceID != "kubernetes/fugue-system/deployment/edge-control-de" {
					t.Fatalf("draft=%+v: %v", s.Intent, err)
				}
				review, err := InspectRegistryRehomeSubmission(s)
				if err != nil || review.Source.Deployment.UID != "deployment-uid" || review.Source.Services[0].Live.UID != "service-uid" ||
					review.Draft.DraftDigest != s.Intent.TargetDigest || s.Intent.RollbackDigest != source.Version.Digest {
					t.Fatalf("review=%+v: %v", review, err)
				}
				shadow, err := ObserveRegistryRehomeShadow(ctx, client, registry, raw, pin, "global", "fixture", "request-1", forward.Repository)
				wantIntent, _ := s.Intent.Digest()
				if err != nil || shadow.IntentDigest != wantIntent || !digestPattern.MatchString(shadow.DeploymentPatchDigest) ||
					shadow.DeploymentResourceVersion != "100" || !reflect.DeepEqual(shadow.Review, review) ||
					!reflect.DeepEqual(shadow.Submission, s) {
					t.Fatalf("unanchored shadow differs from the anchored draft: %v", err)
				}
				{
					id := review.Source.Deployment.Identity
					c := cutoverFixture()
					c.Key, c.MonitorComponent, c.Namespace, c.Deployment = review.Source.Key, review.Draft.Component, id.Namespace, id.Name
					tls := httptest.NewTLSServer(http.NotFoundHandler())
					defer tls.Close()
					ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: id.Namespace, UID: "fixture-namespace"}}
					if err := client.Tracker().Add(ns); err != nil {
						t.Fatal(err)
					}
					e := RegistryRehomeKubeEnrollment{
						Cutover: c, Provider: productioncontrol.ParticipationKubernetesBinding{
							Endpoint: "https://fixture.example.test", CADigest: testDigest, NamespaceUID: string(ns.UID),
						},
						Writer: "system:serviceaccount:isolated-identity:rehome-writer", DeploymentUID: review.Source.Deployment.UID,
						DeploymentGeneration: review.Source.Deployment.Generation, DeploymentResourceVersion: shadow.DeploymentResourceVersion,
						AdmissionEndpoint: tls.URL + registryRehomeAdmissionPath,
						AdmissionCABundle: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tls.Certificate().Raw}),
					}
					p, err := ObserveRegistryRehomeAdmissionPreview(ctx, client, e, s, wantIntent, raw, pin)
					if err != nil || p.IntentDigest != wantIntent || p.DeploymentPatchDigest != shadow.DeploymentPatchDigest ||
						p.PermissionsFences != len(review.Draft.RBAC) ||
						!digestPattern.MatchString(p.PolicyScopeDigest) || !digestPattern.MatchString(p.ProviderWriteDigest) {
						t.Fatalf("admission preview disagrees with read-only shadow: %+v %v", p, err)
					}
					verifyRegistryRehomePreviewPolicyDigest(t, client, e, review, p)
					if mode == "RBAC worker verified" {
						verifyInstalledRegistryRehomeAdmissionFixture(t, raw, pin, archive, s, e, p)
					}
					e.Provider.NamespaceUID = "a-recreated-namespace"
					if _, err := ObserveRegistryRehomeAdmissionPreview(ctx, client, e, s, wantIntent, raw, pin); err == nil {
						t.Fatal("admission preview accepted a different namespace identity")
					}
				}
				if mode != "verified" {
					count := 2
					if mode == "RBAC worker verified" {
						count = 7
						verifyRegistryRehomeCompanionFreezeFixture(t, raw, pin, s, wantIntent, review)
					}
					if len(review.Source.RBAC) != count || len(review.Draft.RBAC) != count || review.Draft.Schema != registryRehomeDraftV2 {
						t.Fatalf("RBAC readback was not bound to the draft: %+v", review)
					}
					dispatcher := &registryRehomeDispatcher{scope: productioncontrol.Scope{ClusterID: s.Intent.ClusterID, ResourceID: s.Intent.ResourceID},
						archive: archive, gate: registryRehomeKubeFence{cutover: KubeDeploymentCutover{Key: source.Key}}}
					if _, _, _, err := dispatcher.preflight(ctx, s); err == nil {
						t.Fatal("RBAC draft without provider enrollment passed the dispatch boundary")
					}
					if _, err := registryRehomeAdmissionServer(registryRehomeKubeFence{}, review, nil, nil); err == nil || !strings.Contains(err.Error(), "shadow-only") {
						t.Fatalf("RBAC shadow draft passed the webhook boundary: %v", err)
					}
					bundle, report, err := BuildRegistryRehomeRecoveryBundle(raw, pin, s)
					if err != nil {
						t.Fatal(err)
					}
					if _, input, err := ExportRegistryRehomeReleaseInput(bundle, report.BundleDigest, "rollback"); err != nil || len(input.Companions) != count+1 {
						t.Fatalf("recovery bundle dropped unchanged RBAC: %+v %v", input, err)
					}
				}
				if _, err := productioncontrol.NewIntent("fixture", "registry/edge-control-de", "request-1", s.Intent.Operation,
					s.Intent.Generation, s.Intent.CurrentDigest, s.Intent.TargetDigest, s.Intent.RollbackDigest, s.Payload); err == nil {
					t.Fatal("accepted a separate registry lane for the Deployment")
				}
				review.Source.MonitorDigest = otherDigest
				altered, _ := declarativerelease.CanonicalJSON(review)
				alteredIntent, err := productioncontrol.NewIntent("fixture", s.Intent.ResourceID, "request-2", s.Intent.Operation,
					s.Intent.Generation, s.Intent.CurrentDigest, s.Intent.TargetDigest, s.Intent.RollbackDigest, altered)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := InspectRegistryRehomeSubmission(productioncontrol.Submission{Intent: alteredIntent, Payload: altered}); err == nil {
					t.Fatal("accepted a differently bound predecessor in a re-sealed intent")
				}
			} else {
				want := map[string]string{"busy journal": "settled journal", "wrong head": "settled journal", "replacement Deployment": "provider changed",
					"RBAC drift": "RBAC access differs", "RBAC version changed": "provider changed",
					"RBAC worker subject drift": "RBAC access differs", "RBAC worker pull secret drift": "RBAC access differs",
					"Service drift": "differs from its sealed declaration", "journal changed": "journal head changed", "pending legacy pointer": "read retained Guardian release alias",
					"patch projection drift": "cannot build a reviewed image-only patch"}[mode]
				if err == nil || !strings.Contains(err.Error(), want) || len(s.Payload) != 0 {
					t.Fatalf("accepted drifted draft=%+v err=%v want=%q", s.Intent, err, want)
				}
			}
			observed := make(map[RegistryRehomeObserverRead]bool)
			for _, action := range client.Actions() {
				get, ok := action.(clienttesting.GetAction)
				if !ok || action.GetVerb() != "get" || action.GetSubresource() != "" {
					t.Fatalf("draft requested a provider operation other than named GET: %v", action)
				}
				if get.GetResource().Resource == "namespaces" && get.GetName() == source.Deployment.Identity.Namespace &&
					(mode == "verified" || mode == "RBAC verified" || mode == "RBAC worker verified") {
					// The separate admission preview requires its own enrolled
					// Namespace witness; source review does not.
					continue
				}
				observed[RegistryRehomeObserverRead{get.GetNamespace(), get.GetResource().Group, get.GetResource().Resource, get.GetName(), get.GetVerb()}] = true
			}
			for _, read := range readPlan.Reads {
				delete(observed, read)
			}
			if len(observed) != 0 {
				t.Fatalf("source review requested reads missing from its privilege plan: %v", observed)
			}
			if mode == "RBAC worker verified" {
				// Four ConfigMaps, one workload, one Service and seven RBAC companions.
				if len(readPlan.Reads) != 13 {
					t.Fatalf("source plan requested excess or missing privileges: %+v", readPlan)
				}
				if invalid, err := PlanRegistryRehomeSourceReads(raw, pin, "global", "*"); err == nil || len(invalid.Reads) != 0 {
					t.Fatalf("invalid alias widened observer scope: %+v %v", invalid, err)
				}
			}
		})
	}
}

func verifyRegistryRehomePreviewPolicyDigest(t *testing.T, client *fake.Clientset, e RegistryRehomeKubeEnrollment, review RegistryRehomeReview, preview RegistryRehomeAdmissionPreview) {
	t.Helper()
	ctx := t.Context()
	live, err := client.AppsV1().Deployments(e.Cutover.Namespace).Get(ctx, e.Cutover.Deployment, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cas, err := prepareRegistryRehomeDeploymentCAS(review, live)
	if err != nil {
		t.Fatal(err)
	}
	g, err := e.render()
	if err != nil {
		t.Fatal(err)
	}
	v1Policy, v1Write, err := g.digests(cas)
	if err != nil || v1Write != preview.ProviderWriteDigest {
		t.Fatalf("companion policies must not change the single Deployment write: %v", err)
	}
	oldInput, err := declarativerelease.CanonicalJSON(map[string]any{"Provider": g.provider, "Pairs": g.pairs, "Hook": g.hook})
	if err != nil || v1Policy != digest(append([]byte("fugue.registry-rehome.kube-policy.v1\x00"), oldInput...)) {
		t.Fatalf("v1 policy digest changed: %v", err)
	}
	if len(review.Draft.RBAC) == 0 {
		if v1Policy != preview.PolicyScopeDigest {
			t.Fatal("v1 preview did not retain its policy digest")
		}
		return
	}
	g, err = g.withCompanionPolicies(review)
	if err != nil {
		t.Fatal(err)
	}
	if scoped, _, err := g.digests(cas); err != nil || scoped != preview.PolicyScopeDigest || scoped == v1Policy {
		t.Fatalf("preview policy digest is not bound to the v2 fence: %v", err)
	}
	for i := range g.permissions {
		changed := g
		changed.permissions = append([]KubeCutoverPolicy(nil), g.permissions...)
		changed.permissions[i].Binding = changed.permissions[i].Binding.DeepCopy()
		changed.permissions[i].Binding.Spec.ValidationActions = []admissionv1.ValidationAction{admissionv1.Audit}
		if scoped, write, err := changed.digests(cas); err != nil || scoped == preview.PolicyScopeDigest || write != v1Write {
			t.Fatalf("changed companion binding %d was not bound solely to the policy digest: %v", i, err)
		}
	}
}

func verifyInstalledRegistryRehomeAdmissionFixture(t *testing.T, raw []byte, pin string, archive verifiedReleaseRecoveryArchive,
	s productioncontrol.Submission, e RegistryRehomeKubeEnrollment, want RegistryRehomeAdmissionPreview) {
	t.Helper()
	client := fakeRehomeProvider(t, raw, archive)
	if err := client.Tracker().Add(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: e.Cutover.Namespace, UID: types.UID(e.Provider.NamespaceUID),
	}}); err != nil {
		t.Fatal(err)
	}
	g, err := e.render()
	if err != nil {
		t.Fatal(err)
	}
	check := func() (RegistryRehomeAdmissionPreview, error) {
		return ObserveInstalledRegistryRehomeAdmission(t.Context(), client, e, s, want.IntentDigest, raw, pin)
	}
	requireDenied := func(message string) {
		t.Helper()
		got, err := check()
		if got != (RegistryRehomeAdmissionPreview{}) || err == nil || !strings.Contains(err.Error(), message) {
			t.Fatalf("installed admission readback = %+v, %v; want denial %q", got, err, message)
		}
	}
	requireDenied("read registry rehome webhook")
	if err := client.Tracker().Add(g.hook.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	companions, err := RegistryRehomeCompanionFreeze(raw, pin, s, want.IntentDigest)
	if err != nil || len(companions) != 7 {
		t.Fatalf("rendered permissions = %d, %v", len(companions), err)
	}
	add := func(pairs []KubeCutoverPolicy) {
		t.Helper()
		for _, pair := range pairs {
			for _, obj := range []runtime.Object{pair.Policy.DeepCopy(), pair.Binding.DeepCopy()} {
				if err := client.Tracker().Add(obj); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	add(g.pairs)
	add(companions[:len(companions)-1])
	requireDenied(companions[len(companions)-1].Policy.Name)
	add(companions[len(companions)-1:])
	if got, err := check(); got != want || err != nil {
		t.Fatalf("installed admission readback differs from preview: %+v, %v", got, err)
	}
	verifyRehomeAdmissionPermissionsRequest(t, client, g, s, archive, companions[0], want)
	// A binding that weakens only after the initial boundary read must fail.
	name := companions[0].Binding.Name
	reads := 0
	client.PrependReactor("get", "validatingadmissionpolicybindings", func(action clienttesting.Action) (bool, runtime.Object, error) {
		get := action.(clienttesting.GetAction)
		if get.GetName() != name {
			return false, nil, nil
		}
		reads++
		if reads != 2 {
			return false, nil, nil
		}
		weak := companions[0].Binding.DeepCopy()
		weak.Spec.ValidationActions = []admissionv1.ValidationAction{admissionv1.Audit}
		return true, weak, nil
	})
	requireDenied("does not enforce")
	for _, action := range client.Actions() {
		if action.GetVerb() != "get" {
			t.Fatalf("installed admission observer sent a non-GET: %v", action)
		}
	}
}

func verifyRehomeAdmissionPermissionsRequest(t *testing.T, client *fake.Clientset, gate registryRehomeKubeFence,
	s productioncontrol.Submission, archive verifiedReleaseRecoveryArchive, companion KubeCutoverPolicy, want RegistryRehomeAdmissionPreview) {
	t.Helper()
	ctx := t.Context()
	review, err := InspectRegistryRehomeSubmission(s)
	if err != nil {
		t.Fatal(err)
	}
	gate, err = gate.withCompanionPolicies(review)
	if err != nil {
		t.Fatal(err)
	}
	journalReads := 0
	h, err := registryRehomeAdmissionWithBoundary(gate, review, func(context.Context) error {
		journalReads++
		return nil
	}, func(_ context.Context, policy, write string) error {
		journalReads++
		if policy != want.PolicyScopeDigest || write != want.ProviderWriteDigest {
			t.Errorf("claim was not checked with the full permissions scope: %s, %s", policy, write)
		}
		return nil
	}, func(ctx context.Context) error {
		return verifyRegistryRehomeAdmissionPermissions(ctx, client, gate, review, archive)
	})
	if err != nil {
		t.Fatal(err)
	}
	id := review.Draft.Workload
	deploy, err := client.AppsV1().Deployments(id.Namespace).Get(ctx, id.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	deploy.TypeMeta = metav1.TypeMeta{APIVersion: id.APIVersion, Kind: id.Kind}
	cas, err := prepareRegistryRehomeDeploymentCAS(review, deploy)
	if err != nil {
		t.Fatal(err)
	}
	cas.expected.Generation++
	proposed, err := json.Marshal(cas.expected)
	if err != nil {
		t.Fatal(err)
	}
	original, err := json.Marshal(deploy)
	if err != nil {
		t.Fatal(err)
	}
	send := func(dryRun, allow bool) {
		t.Helper()
		req := admissionreview.AdmissionReview{
			TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"},
			Request: &admissionreview.AdmissionRequest{UID: "request-uid", Namespace: id.Namespace, Name: id.Name,
				Kind:      metav1.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"},
				Resource:  metav1.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
				Operation: admissionreview.Update, DryRun: &dryRun, UserInfo: authv1.UserInfo{Username: gate.scope.Writer},
				Object: runtime.RawExtension{Raw: proposed}, OldObject: runtime.RawExtension{Raw: original}},
		}
		raw, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		httpRequest := httptest.NewRequest(http.MethodPost, registryRehomeAdmissionPath+"?timeout=4s", bytes.NewReader(raw))
		httpRequest.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httpRequest)
		var result admissionreview.AdmissionReview
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || w.Code != http.StatusOK ||
			result.Response == nil || result.Response.UID != req.Request.UID || result.Response.Allowed != allow {
			t.Fatalf("admission dry-run=%v allow=%v: HTTP %d %s", dryRun, allow, w.Code, w.Body.String())
		}
		if !allow && (result.Response.Result == nil || !strings.Contains(result.Response.Result.Message, "permissions freeze")) {
			t.Fatalf("unexpected reason for refusal: %+v", result.Response.Result)
		}
	}
	send(true, true)
	send(false, true)
	weak := companion.Binding.DeepCopy()
	weak.Spec.ValidationActions = []admissionv1.ValidationAction{admissionv1.Audit}
	bindingGVR := admissionv1.SchemeGroupVersion.WithResource("validatingadmissionpolicybindings")
	if err := client.Tracker().Update(bindingGVR, weak, ""); err != nil {
		t.Fatal(err)
	}
	send(true, false)
	send(false, false)
	if err := client.Tracker().Update(bindingGVR, companion.Binding.DeepCopy(), ""); err != nil {
		t.Fatal(err)
	}
	nsGVR := corev1.SchemeGroupVersion.WithResource("namespaces")
	ns, err := client.Tracker().Get(nsGVR, "", id.Namespace)
	if err != nil {
		t.Fatal(err)
	}
	recreated := ns.(*corev1.Namespace).DeepCopy()
	recreated.UID = "different-namespace-uid"
	if err := client.Tracker().Update(nsGVR, recreated, ""); err != nil {
		t.Fatal(err)
	}
	send(false, false)
	if err := client.Tracker().Update(nsGVR, ns, ""); err != nil {
		t.Fatal(err)
	}
	if journalReads != 2 {
		t.Fatalf("rejected permissions boundary reached journal verification: %d calls", journalReads)
	}
}

func verifyRegistryRehomeCompanionFreezeFixture(t *testing.T, raw []byte, pin string, s productioncontrol.Submission, intent string, review RegistryRehomeReview) {
	t.Helper()
	pairs, err := RegistryRehomeCompanionFreeze(raw, pin, s, intent)
	if err != nil || len(pairs) != 7 || len(pairs) != len(review.Draft.RBAC) {
		t.Fatalf("permissions freeze = %+v, err = %v", pairs, err)
	}
	names := map[string]bool{}
	for i, pair := range pairs {
		id := review.Draft.RBAC[i].Identity
		match := pair.Policy.Spec.MatchConstraints.ResourceRules
		actions := pair.Binding.Spec.ValidationActions
		group, resource, _ := registryRehomeRBACResource(id)
		if pair.Policy.Name != pair.Binding.Name || names[pair.Policy.Name] || pair.Binding.Spec.PolicyName != pair.Policy.Name ||
			!reflect.DeepEqual(actions, []admissionv1.ValidationAction{admissionv1.Deny, admissionv1.Audit}) ||
			len(match) != 1 || !reflect.DeepEqual(match[0].APIGroups, []string{group}) ||
			!reflect.DeepEqual(match[0].Resources, []string{resource}) ||
			!reflect.DeepEqual(match[0].Operations, []admissionv1.OperationType{admissionv1.Create, admissionv1.Update, admissionv1.Delete}) ||
			pair.Policy.Spec.Validations[0].Expression != "variables.targetName != "+strconv.Quote(id.Name) ||
			*pair.Policy.Spec.FailurePolicy != admissionv1.Fail {
			t.Fatalf("permissions fence changed the exact scope: %+v", pair.Policy)
		}
		conditions := pair.Policy.Spec.MatchConditions
		if id.Namespace == "" && (*match[0].Scope != admissionv1.ClusterScope || len(conditions) != 0) ||
			id.Namespace != "" && (*match[0].Scope != admissionv1.NamespacedScope || len(conditions) != 1 ||
				conditions[0].Expression != "request.namespace == "+strconv.Quote(id.Namespace)) {
			t.Fatalf("permissions fence crosses a namespace boundary: %+v", pair.Policy)
		}
		names[pair.Policy.Name] = true
	}
	archive, err := readReleaseRecoveryArchive(raw, pin)
	if err != nil {
		t.Fatal(err)
	}
	client := fakeRehomeProvider(t, raw, archive)
	check := func() ([]KubeCutoverPolicy, error) {
		return ObserveRegistryRehomeCompanionFreeze(t.Context(), client, raw, pin, s, intent)
	}
	if got, err := check(); err == nil || len(got) != 0 {
		t.Fatalf("missing policies yielded evidence: %+v, %v", got, err)
	}
	if got, err := RegistryRehomeCompanionFreeze(raw, pin, s, otherDigest); err == nil || len(got) != 0 {
		t.Fatalf("different verified intent reached rendering: %+v, %v", got, err)
	}
	if got, err := RegistryRehomeCompanionFreeze(raw, otherDigest, s, intent); err == nil || len(got) != 0 {
		t.Fatalf("different archive pin reached rendering: %+v, %v", got, err)
	}
	for _, pair := range pairs {
		for _, object := range []runtime.Object{pair.Policy.DeepCopy(), pair.Binding.DeepCopy()} {
			if err := client.Tracker().Add(object); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got, err := check(); err != nil || !reflect.DeepEqual(got, pairs) {
		t.Fatalf("exact installed policy readback: %+v, %v", got, err)
	}
	checkClosure := func() error {
		return verifyFrozenRegistryRehomeCompanions(t.Context(), client, review, archive)
	}
	if err := checkClosure(); err != nil {
		t.Fatalf("settlement companion checks rejected intact freeze: %v", err)
	}
	prepared := archive.forward.prepared
	prepared.LKG = archive.rollback.prepared.Forward
	prepared.Prewrite = declarativerelease.Observation{Primary: review.Draft.Workload, Present: true,
		UID: review.Source.Deployment.UID, ResourceVersion: "100", Generation: review.Source.Deployment.Generation}
	pre := &prepared.Prewrite
	pre.Resources = append(pre.Resources, declarativerelease.ResourceObservation{Identity: pre.Primary,
		Present: true, UID: pre.UID, ResourceVersion: pre.ResourceVersion, Generation: pre.Generation})
	for _, service := range review.Source.Services {
		pre.Resources = append(pre.Resources, declarativerelease.ResourceObservation{Identity: service.Live.Identity,
			Present: true, UID: service.Live.UID, ResourceVersion: "101", Generation: service.Live.Generation})
	}
	for _, companion := range review.Source.RBAC {
		pre.Resources = append(pre.Resources, declarativerelease.ResourceObservation{Identity: companion.Live.Identity,
			Present: true, UID: companion.Live.UID, ResourceVersion: companion.ResourceVersion, Generation: companion.Live.Generation})
	}
	bind := func(p declarativerelease.ExecutionPlan, forward, rollback []byte) (RegistryRehomeStaticCompanions, error) {
		return bindRegistryRehomeStaticCompanions(review.Draft.Workload, review, archive, p, forward, rollback)
	}
	bound, err := bind(prepared, archive.forward.forward, archive.rollback.forward)
	if err != nil {
		t.Fatalf("successor binding rejected the original seven frozen permissions: %v", err)
	}
	if err := bound.Verify(t.Context(), client); err != nil {
		t.Fatalf("successor binding cannot read sealed permissions and original Service: %v", err)
	}
	for _, declaration := range review.Draft.RBAC {
		if !bound.Contains(declaration.Identity) {
			t.Fatalf("successor omitted static companion %+v", declaration.Identity)
		}
	}
	if bound.Contains(review.Draft.Workload) {
		t.Fatal("successor misclassified the writable Deployment as static")
	}
	// Even agreement between both submitted manifests is insufficient: the
	// original freeze, not the new plan, defines the immutable declarations.
	withAdditionalVerb := func(raw []byte) []byte {
		return bytes.ReplaceAll(raw, []byte(`"verbs":["get"]`), []byte(`"verbs":["get","list"]`))
	}
	if _, err := bind(prepared, withAdditionalVerb(archive.forward.forward), withAdditionalVerb(archive.rollback.forward)); err == nil {
		t.Fatal("successor accepted new permissions in both versions")
	}
	last := len(pre.Resources) - 1
	originalVersion := pre.Resources[last].ResourceVersion
	pre.Resources[last].ResourceVersion += "-changed"
	if _, err := bind(prepared, archive.forward.forward, archive.rollback.forward); err == nil {
		t.Fatal("successor accepted a permission resourceVersion outside the original freeze")
	}
	pre.Resources[last].ResourceVersion = originalVersion
	// The protected account can drift without a generation change. Treat a new
	// resource version as unknown, even if its rules still compare equal.
	var accountID declarativerelease.ResourceIdentity
	for _, companion := range review.Draft.RBAC {
		if companion.Identity.Kind == "ServiceAccount" {
			accountID = companion.Identity
			break
		}
	}
	if accountID.Name == "" {
		t.Fatal("fixture has no ServiceAccount")
	}
	gvr := corev1.SchemeGroupVersion.WithResource("serviceaccounts")
	account, err := client.Tracker().Get(gvr, accountID.Namespace, accountID.Name)
	if err != nil {
		t.Fatal(err)
	}
	revised := account.(*corev1.ServiceAccount).DeepCopy()
	revised.ResourceVersion += "-changed"
	if err := client.Tracker().Update(gvr, revised, accountID.Namespace); err != nil {
		t.Fatal(err)
	}
	if err := checkClosure(); err == nil || !strings.Contains(err.Error(), "differs from the reviewed source") {
		t.Fatalf("settlement companion checks accepted different resource version: %v", err)
	}
	if err := bound.Verify(t.Context(), client); err == nil {
		t.Fatal("successor accepted permission resourceVersion drift")
	}
	if err := client.Tracker().Update(gvr, account, accountID.Namespace); err != nil {
		t.Fatal(err)
	}
	changed := pairs[0].Binding.DeepCopy()
	changed.Spec.ValidationActions = []admissionv1.ValidationAction{admissionv1.Audit}
	if err := client.Tracker().Update(admissionv1.SchemeGroupVersion.WithResource("validatingadmissionpolicybindings"), changed, ""); err != nil {
		t.Fatal(err)
	}
	if got, err := check(); err == nil || len(got) != 0 || !strings.Contains(err.Error(), "does not enforce") {
		t.Fatalf("weakened binding yielded evidence: %+v, %v", got, err)
	}
	if err := checkClosure(); err == nil || !strings.Contains(err.Error(), "does not enforce") {
		t.Fatalf("settlement companion checks accepted weakened binding: %v", err)
	}
	if err := bound.Verify(t.Context(), client); err == nil {
		t.Fatal("successor accepted an Audit-only permissions freeze")
	}
	for _, action := range client.Actions() {
		if action.GetVerb() != "get" {
			t.Fatalf("freeze observer attempted non-GET: %v", action)
		}
	}
}

func fakeRehomeProvider(t *testing.T, raw []byte, archive verifiedReleaseRecoveryArchive) *fake.Clientset {
	t.Helper()
	var decoded sealedRecoveryArchive
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	pair := archive.report.Pair
	state, _ := json.Marshal(decoded.State)
	pointer := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: pair.Pointer.Name, UID: types.UID(pair.Pointer.UID),
		Namespace: pair.Namespace, ResourceVersion: pair.Pointer.ResourceVersion, Labels: recoveryMonitorLabels(pair.Forward.Monitor)},
		Data: map[string]string{"recordName": pair.Forward.Record.Name, "state.json": string(state)}}
	immutable := true
	objects := []runtime.Object{pointer}
	for _, record := range []sealedRecoveryRecord{archive.forward, archive.rollback} {
		ref := record.version.Record
		objects = append(objects, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ref.Name, UID: types.UID(ref.UID),
			Namespace: pair.Namespace, ResourceVersion: ref.ResourceVersion, Labels: recoveryMonitorLabels(record.version.Monitor)}, Immutable: &immutable, Data: record.files})
	}
	workload := recoveryWorkloadKey(archive.forward.workload).resource
	deploy := &appsv1.Deployment{}
	service := &corev1.Service{}
	for id, dst := range map[declarativerelease.ResourceIdentity]any{
		workload: deploy, {APIVersion: "v1", Kind: "Service", Namespace: pair.Namespace, Name: "test-tls"}: service,
	} {
		m, err := declarativerelease.ResourceSetItem(archive.forward.forward, id)
		if err != nil {
			t.Fatal(err)
		}
		encoded, _ := json.Marshal(m)
		if err := json.Unmarshal(encoded, dst); err != nil {
			t.Fatal(err)
		}
	}
	deploy.UID, deploy.ResourceVersion, deploy.Generation = "deployment-uid", "100", 1
	deploy.Status = appsv1.DeploymentStatus{ObservedGeneration: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	service.UID, service.ResourceVersion = "service-uid", "101"
	ids, err := declarativerelease.ResourceSetIdentities(archive.forward.forward)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if !registryRehomeRBACIdentity(id) {
			continue
		}
		var dst interface {
			metav1.Object
			runtime.Object
		}
		switch id.Kind {
		case "ClusterRole":
			dst = &rbacv1.ClusterRole{}
		case "ClusterRoleBinding":
			dst = &rbacv1.ClusterRoleBinding{}
		case "Role":
			dst = &rbacv1.Role{}
		case "RoleBinding":
			dst = &rbacv1.RoleBinding{}
		case "ServiceAccount":
			dst = &corev1.ServiceAccount{}
		default:
			t.Fatalf("unexpected RBAC fixture kind %q", id.Kind)
		}
		item, err := declarativerelease.ResourceSetItem(archive.forward.forward, id)
		if err != nil {
			t.Fatal(err)
		}
		encoded, _ := json.Marshal(item)
		if err := json.Unmarshal(encoded, dst); err != nil {
			t.Fatal(err)
		}
		dst.SetUID(types.UID(id.Name + "-uid"))
		dst.SetResourceVersion("102")
		objects = append(objects, dst)
	}
	return fake.NewSimpleClientset(append(objects, deploy, service)...)
}
