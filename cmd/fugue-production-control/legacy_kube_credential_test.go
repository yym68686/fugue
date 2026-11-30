package main

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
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

func TestLegacyKubeCredentialRequiresVerifiedAuthenticationRejection(t *testing.T) {
	cert, key, fingerprint := legacyKubeCredentialFixture(t)
	for _, tc := range []struct {
		name         string
		status       int
		rejection    bool
		unavailable  bool
		noTLSClient  bool
		badDigest    bool
		sharedReader bool
	}{
		{name: "credential remains accepted", status: http.StatusOK},
		{name: "exact cert rejected", status: http.StatusUnauthorized, rejection: true},
		{name: "RBAC denial", status: http.StatusForbidden},
		{name: "unavailable", status: http.StatusServiceUnavailable},
		{name: "wrong response format", status: http.StatusUnauthorized, unavailable: true},
		{name: "certificate not requested", status: http.StatusUnauthorized, noTLSClient: true},
		{name: "wrong inventoried certificate", status: http.StatusUnauthorized, badDigest: true},
		{name: "reader reuses legacy credential", status: http.StatusUnauthorized, sharedReader: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var probes, reads atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet {
					t.Errorf("unexpected method %s", r.Method)
					http.Error(w, "", http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Header.Get("Authorization") == "Bearer fixture-reader":
					reads.Add(1)
					switch r.URL.Path {
					case "/api/v1/namespaces/system":
						_ = json.NewEncoder(w).Encode(corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "system", UID: "namespace-uid"}})
					case "/apis/apps/v1/namespaces/system/deployments/api":
						_ = json.NewEncoder(w).Encode(appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "system", UID: "deployment-uid"}})
					default:
						t.Errorf("reader requested unexpected resource %s", r.URL.Path)
						w.WriteHeader(http.StatusNotFound)
					}
				default:
					probes.Add(1)
					if r.URL.Path != "/apis/apps/v1/namespaces/system/deployments/api" || r.Header.Get("Authorization") != "" {
						t.Error("probe did not use the exact protected GET with certificate-only authentication")
					}
					if !tc.noTLSClient && (len(r.TLS.PeerCertificates) != 1 ||
						fmt.Sprintf("sha256:%x", sha256.Sum256(r.TLS.PeerCertificates[0].Raw)) != fingerprint) {
						t.Error("probe did not present the inventoried certificate")
					}
					w.WriteHeader(tc.status)
					if !tc.unavailable {
						_ = json.NewEncoder(w).Encode(metav1.Status{
							TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
							Status:   metav1.StatusFailure, Code: int32(tc.status), Reason: metav1.StatusReasonUnauthorized,
						})
					}
				}
			}))
			server.TLS = &tls.Config{}
			if !tc.noTLSClient {
				server.TLS.ClientAuth = tls.RequestClientCert
			}
			server.StartTLS()
			defer server.Close()
			serverCA := server.Certificate()
			ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverCA.Raw})
			enrollment := releaseguardian.RegistryRehomeKubeEnrollment{
				Cutover: releaseguardian.KubeDeploymentCutover{Namespace: "system", Deployment: "api"},
				Provider: productioncontrol.ParticipationKubernetesBinding{
					Endpoint: server.URL, NamespaceUID: "namespace-uid", CADigest: fmt.Sprintf("sha256:%x", sha256.Sum256(serverCA.Raw)),
				},
				DeploymentUID: "deployment-uid",
			}
			reader := &rest.Config{Host: server.URL, BearerToken: "fixture-reader", TLSClientConfig: rest.TLSClientConfig{CAData: ca}}
			legacy := &rest.Config{Host: server.URL, TLSClientConfig: rest.TLSClientConfig{CAData: ca, CertData: cert, KeyData: key}}
			if tc.sharedReader {
				reader = legacy
			}
			expected := fingerprint
			if tc.badDigest {
				expected = "sha256:" + strings.Repeat("a", 64)
			}
			got, err := checkLegacyKubeCredential(context.Background(), enrollment, reader, legacy, expected)
			switch {
			case tc.badDigest || tc.sharedReader:
				if err == nil || probes.Load() != 0 || reads.Load() != 0 {
					t.Fatalf("unexpected traffic with invalid input: reads=%d probes=%d err=%v", reads.Load(), probes.Load(), err)
				}
			case tc.noTLSClient:
				if err == nil || probes.Load() != 1 || got.RejectionObserved {
					t.Fatalf("missing TLS client authentication was accepted: %+v %v", got, err)
				}
			default:
				if err != nil || got.HTTPStatus != tc.status || got.RejectionObserved != tc.rejection ||
					got.Endpoint != server.URL || got.CertificateDigest != fingerprint || reads.Load() != 4 || probes.Load() != 1 {
					t.Fatalf("unexpected observation: %+v, reads=%d probes=%d err=%v", got, reads.Load(), probes.Load(), err)
				}
			}
		})
	}
}

func legacyKubeCredentialFixture(t *testing.T) ([]byte, []byte, string) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "fixture-legacy"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	cert, err := x509.CreateCertificate(nil, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}),
		fmt.Sprintf("sha256:%x", sha256.Sum256(cert))
}
