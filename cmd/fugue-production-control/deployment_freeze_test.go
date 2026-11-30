package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
	clientconfig "k8s.io/client-go/tools/clientcmd/api"
)

func TestDeploymentFreezeRendersAndObservesExactProviderState(t *testing.T) {
	for _, mode := range []string{"exact", "policy drift", "predecessor drift", "writer phase"} {
		t.Run(mode, func(t *testing.T) {
			cutover := releaseguardian.KubeDeploymentCutover{
				Key: releaseguardian.Key{Component: "api", Group: "global"}, Namespace: "test-system", Deployment: "api",
				MonitorComponent: "api", ComponentLease: "api", Phase: releaseguardian.KubeCutoverFrozen,
				Publisher: "system:serviceaccount:test-system:publisher", Guardian: "system:serviceaccount:test-system:guardian",
				CanaryProber: "system:serviceaccount:test-system:canary", DeploymentStatusWriter: "system:kube-controller-manager",
			}
			pairs, err := releaseguardian.DeploymentCutoverPolicies(cutover)
			if err != nil {
				t.Fatal(err)
			}
			resources := map[string]any{
				"/api/v1/namespaces/test-system": &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "test-system", UID: "namespace-uid"}},
			}
			const policies = "/apis/admissionregistration.k8s.io/v1/"
			for _, p := range pairs {
				resources[policies+"validatingadmissionpolicies/"+p.Policy.Name] = p.Policy.DeepCopy()
				resources[policies+"validatingadmissionpolicybindings/"+p.Binding.Name] = p.Binding.DeepCopy()
			}
			if mode == "policy drift" {
				resources[policies+"validatingadmissionpolicybindings/"+pairs[0].Binding.Name] = nil
			}
			var deploymentReads atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer reader-token" {
					t.Errorf("unexpected provider request %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				value := resources[r.URL.Path]
				if r.URL.Path == "/apis/apps/v1/namespaces/test-system/deployments/api" {
					reads := deploymentReads.Add(1)
					rv := "42"
					if mode == "predecessor drift" && reads > 1 {
						rv = "43"
					}
					value = &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
						Name: "api", Namespace: "test-system", UID: "deployment-uid", ResourceVersion: rv, Generation: 8,
					}}
				}
				if value == nil {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				_ = json.NewEncoder(w).Encode(value)
			}))
			defer server.Close()
			if mode == "writer phase" {
				cutover.Phase = releaseguardian.KubeCutoverJournal
			}
			ca := server.Certificate().Raw
			enrollment := releaseguardian.RegistryRehomeKubeEnrollment{
				Cutover: cutover, DeploymentUID: "deployment-uid", DeploymentResourceVersion: "42", DeploymentGeneration: 8,
				Provider: productioncontrol.ParticipationKubernetesBinding{
					Endpoint: server.URL, CADigest: fmt.Sprintf("sha256:%x", sha256.Sum256(ca)), NamespaceUID: "namespace-uid",
				},
			}
			tmp := t.TempDir()
			enrollmentPath := filepath.Join(tmp, "enrollment.json")
			raw, err := json.Marshal(enrollment)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(enrollmentPath, raw, 0600); err != nil {
				t.Fatal(err)
			}
			kubeconfig := clientconfig.Config{
				Clusters: map[string]*clientconfig.Cluster{"cluster": {
					Server: server.URL, CertificateAuthorityData: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca}),
				}},
				AuthInfos: map[string]*clientconfig.AuthInfo{"reader": {Token: "reader-token"}},
				Contexts:  map[string]*clientconfig.Context{"reader": {Cluster: "cluster", AuthInfo: "reader"}},
			}
			kubeconfigPath := filepath.Join(tmp, "config")
			if err := clientcmd.WriteToFile(kubeconfig, kubeconfigPath); err != nil {
				t.Fatal(err)
			}
			var rendered, observed bytes.Buffer
			err = run(t.Context(), []string{"render-deployment-freeze", enrollmentPath}, &rendered, time.Now)
			if mode == "writer phase" {
				if err == nil || rendered.Len() != 0 {
					t.Fatal("freeze renderer accepted a writer phase")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var list deploymentFreezeList
			if err := json.Unmarshal(rendered.Bytes(), &list); err != nil || list.Kind != "List" || len(list.Items) != 6 ||
				strings.Contains(rendered.String(), "ValidatingWebhookConfiguration") {
				t.Fatalf("unexpected freeze list: %v", err)
			}
			err = run(t.Context(), []string{"observe-deployment-freeze", enrollmentPath, kubeconfigPath, "reader"}, &observed, time.Now)
			if mode != "exact" {
				if err == nil || observed.Len() != 0 {
					t.Fatalf("drifted freeze produced a successful observation: %v %s", err, &observed)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var evidence struct {
				PolicyObjectsDigest string `json:"policyObjectsDigest"`
				PersistedReadback   bool   `json:"persistedReadback"`
			}
			if err := json.Unmarshal(observed.Bytes(), &evidence); err != nil || !evidence.PersistedReadback ||
				evidence.PolicyObjectsDigest != fmt.Sprintf("sha256:%x", sha256.Sum256(bytes.TrimSpace(rendered.Bytes()))) {
				t.Fatalf("invalid freeze evidence: %v %s", err, &observed)
			}
		})
	}
}
