package main

import (
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

func TestLegacyKubeCredentialSetChecksEveryInventoriedPair(t *testing.T) {
	first, second := newLegacyKubeSetCredential(t), newLegacyKubeSetCredential(t)
	for _, mode := range []string{"all rejected", "one accepted", "stale during preflight", "drift after other probe", "duplicate endpoint", "duplicate certificate"} {
		t.Run(mode, func(t *testing.T) {
			var leftProbes, rightProbes atomic.Int32
			var leftStale, rightStale, rightIsLater atomic.Bool
			left := legacyKubeSetTarget(t, &leftProbes, &leftStale, func(string) int {
				if mode == "drift after other probe" && !rightIsLater.Load() {
					rightStale.Store(true)
				}
				return http.StatusUnauthorized
			})
			right := legacyKubeSetTarget(t, &rightProbes, &rightStale, func(cert string) int {
				if mode == "one accepted" && cert == second.fingerprint {
					return http.StatusOK
				}
				if mode == "drift after other probe" && rightIsLater.Load() {
					leftStale.Store(true)
				}
				return http.StatusUnauthorized
			})
			rightIsLater.Store(right.enrollment.Provider.Endpoint > left.enrollment.Provider.Endpoint)
			sources := []legacyKubeCredentialTarget{left, right}
			credentials := []legacyKubeCredentialMaterial{first, second}
			switch mode {
			case "stale during preflight":
				rightStale.Store(true)
			case "duplicate endpoint":
				sources[1] = left
			case "duplicate certificate":
				credentials[1] = first
			}
			now := func() time.Time { return time.Unix(20, 0) }
			report, err := checkLegacyKubeCredentialSet(t.Context(), sources, credentials, now)
			switch mode {
			case "all rejected", "one accepted":
				want := mode == "all rejected"
				if (err == nil) != want || report.AllInventoriedPairs != want || len(report.Checks) != 4 ||
					leftProbes.Load() != 2 || rightProbes.Load() != 2 || report.InventoryDigest == "" {
					t.Fatalf("wrong result for %s: %+v (probes %d/%d), %v", mode, report, leftProbes.Load(), rightProbes.Load(), err)
				}
				seen := make(map[[2]string]bool)
				for _, check := range report.Checks {
					seen[[2]string{check.Endpoint, check.CertificateDigest}] = true
					if check.ObservedAt != now().UTC() {
						t.Fatalf("pair is missing its observation time: %+v", check)
					}
				}
				if len(seen) != 4 {
					t.Fatal("report replaced a missing pair with a duplicate")
				}
				// Order in the operator profile does not change the reviewed inventory.
				again, _ := checkLegacyKubeCredentialSet(t.Context(), []legacyKubeCredentialTarget{right, left},
					[]legacyKubeCredentialMaterial{second, first}, now)
				if report.InventoryDigest != again.InventoryDigest {
					t.Fatal("inventory digest depends on input order")
				}
			case "drift after other probe":
				if err == nil || report.AllInventoriedPairs || len(report.Checks) != 4 {
					t.Fatalf("later endpoint could not invalidate the earlier read: %+v, %v", report, err)
				}
			default:
				if err == nil || report.AllInventoriedPairs || leftProbes.Load() != 0 || rightProbes.Load() != 0 {
					t.Fatalf("unsafe probe on invalid inventory or preflight: %+v, %v", report, err)
				}
			}
		})
	}
}

func newLegacyKubeSetCredential(t *testing.T) legacyKubeCredentialMaterial {
	t.Helper()
	cert, key, fingerprint := legacyKubeCredentialFixture(t)
	material, err := inventoriedLegacyKubeCredential(&rest.Config{TLSClientConfig: rest.TLSClientConfig{CertData: cert, KeyData: key}}, fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	return material
}

func legacyKubeSetTarget(t *testing.T, probes *atomic.Int32, stale *atomic.Bool, result func(string) int) legacyKubeCredentialTarget {
	t.Helper()
	const deployment = "/apis/apps/v1/namespaces/system/deployments/api"
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Error("credential probe attempted a non-GET request")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") == "Bearer fixture-reader" {
			switch r.URL.Path {
			case "/api/v1/namespaces/system":
				_ = json.NewEncoder(w).Encode(corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "system", UID: "namespace-uid"}})
			case deployment:
				rv := "12"
				if stale.Load() {
					rv = "13"
				}
				_ = json.NewEncoder(w).Encode(appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
					Name: "api", Namespace: "system", UID: "deployment-uid", ResourceVersion: rv, Generation: 6,
				}})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
			return
		}
		probes.Add(1)
		if r.URL.Path != deployment || r.Header.Get("Authorization") != "" || len(r.TLS.PeerCertificates) != 1 {
			t.Error("legacy probe was not an exact certificate-only GET")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		code := result(fmt.Sprintf("sha256:%x", sha256.Sum256(r.TLS.PeerCertificates[0].Raw)))
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(metav1.Status{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
			Status:   metav1.StatusFailure, Code: int32(code), Reason: metav1.StatusReasonUnauthorized,
		})
	}))
	server.TLS = &tls.Config{ClientAuth: tls.RequestClientCert}
	server.StartTLS()
	t.Cleanup(server.Close)
	ca := server.Certificate()
	enrollment := releaseguardian.RegistryRehomeKubeEnrollment{
		Cutover: releaseguardian.KubeDeploymentCutover{Namespace: "system", Deployment: "api", Phase: releaseguardian.KubeCutoverFrozen},
		Provider: productioncontrol.ParticipationKubernetesBinding{
			Endpoint: server.URL, NamespaceUID: "namespace-uid", CADigest: fmt.Sprintf("sha256:%x", sha256.Sum256(ca.Raw)),
		},
		DeploymentUID: "deployment-uid", DeploymentResourceVersion: "12", DeploymentGeneration: 6,
	}
	target, err := prepareLegacyKubeCredentialTarget(enrollment, &rest.Config{Host: server.URL, BearerToken: "fixture-reader",
		TLSClientConfig: rest.TLSClientConfig{CAData: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw})}})
	if err != nil {
		t.Fatal(err)
	}
	return target
}
