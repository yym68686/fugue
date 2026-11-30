package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"fugue/internal/releaseguardian"
	"fugue/internal/releaseguardian/participation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

type legacyKubeCredentialObservation struct {
	Endpoint             string    `json:"endpoint"`
	ServerCADigest       string    `json:"serverCADigest"`
	NamespaceUID         string    `json:"namespaceUID"`
	DeploymentUID        string    `json:"deploymentUID"`
	CertificateDigest    string    `json:"certificateDigest"`
	CertificateExpiresAt time.Time `json:"certificateExpiresAt"`
	ObservedAt           time.Time `json:"observedAt"`
	HTTPStatus           int       `json:"httpStatus"`
	RejectionObserved    bool      `json:"rejectionObserved"`
}

func observeLegacyKubeCredential(ctx context.Context, args []string, out io.Writer, now func() time.Time) error {
	if len(args) != 6 {
		return errors.New(usage)
	}
	var enrollment releaseguardian.RegistryRehomeKubeEnrollment
	raw, err := readFile(args[4], 32<<10, false)
	if err != nil {
		return err
	}
	if decodeRecoveryMirrorJSON(raw, &enrollment) != nil || enrollment.DeploymentUID == "" || enrollment.Cutover.Phase != releaseguardian.KubeCutoverFrozen {
		return errors.New("credential observation requires a frozen cutover enrollment with an exact protected Deployment")
	}
	if _, err := releaseguardian.DeploymentCutoverPolicies(enrollment.Cutover); err != nil {
		return err
	}
	reader, err := readKubeObservationConfig(args[0], args[1])
	if err != nil {
		return err
	}
	legacy, err := readKubeObservationConfig(args[2], args[3])
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	observation, err := checkLegacyKubeCredential(ctx, enrollment, reader, legacy, args[5])
	if err != nil {
		return err
	}
	observation.ObservedAt = now().UTC()
	if err := json.NewEncoder(out).Encode(observation); err != nil {
		return err
	}
	if !observation.RejectionObserved {
		return errors.New("the endpoint did not prove that it rejects the exact legacy credential")
	}
	return nil
}

func checkLegacyKubeCredential(ctx context.Context, enrollment releaseguardian.RegistryRehomeKubeEnrollment, reader, legacy *rest.Config, expectedDigest string) (legacyKubeCredentialObservation, error) {
	var none legacyKubeCredentialObservation
	reader, err := participation.BindKubernetesConfig(reader, enrollment.Provider)
	if err != nil {
		return none, err
	}
	if (reader.BearerToken == "" && reader.BearerTokenFile == "") ||
		reader.Username != "" || reader.Password != "" || len(reader.CertData) != 0 ||
		len(reader.KeyData) != 0 || reader.CertFile != "" || reader.KeyFile != "" {
		return none, errors.New("independent Kubernetes reader requires a separate bearer token identity")
	}
	legacy, err = participation.BindKubernetesConfig(legacy, enrollment.Provider)
	if err != nil {
		return none, err
	}
	cert, leaf, err := loadLegacyKubeCertificate(legacy)
	if err != nil {
		return none, err
	}
	fingerprint := fmt.Sprintf("sha256:%x", sha256.Sum256(leaf.Raw))
	if fingerprint != expectedDigest {
		return none, errors.New("legacy Kubernetes certificate differs from the inventoried certificate")
	}
	kube, err := sealedRecoveryObserver(reader)
	if err != nil {
		return none, err
	}
	probe := enrollment.Cutover
	readProtected := func() error {
		namespace, err := kube.CoreV1().Namespaces().Get(ctx, probe.Namespace, metav1.GetOptions{})
		if err != nil || namespace.Name != probe.Namespace || string(namespace.UID) != enrollment.Provider.NamespaceUID {
			return errors.New("independent reader could not confirm the protected namespace at the pinned endpoint")
		}
		live, err := kube.AppsV1().Deployments(probe.Namespace).Get(ctx, probe.Deployment, metav1.GetOptions{})
		if err != nil || live.Namespace != probe.Namespace || live.Name != probe.Deployment ||
			string(live.UID) != enrollment.DeploymentUID {
			return errors.New("independent reader could not confirm the protected Deployment at the pinned endpoint")
		}
		return nil
	}
	if err := readProtected(); err != nil {
		return none, err
	}
	tlsConfig, err := rest.TLSConfigFor(&rest.Config{TLSClientConfig: rest.TLSClientConfig{CAData: legacy.CAData}})
	if err != nil || tlsConfig == nil {
		return none, errors.New("could not pin the Kubernetes server CA for the legacy credential probe")
	}
	var presented atomic.Bool
	tlsConfig.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		presented.Store(true)
		return &cert, nil
	}
	transport := &http.Transport{TLSClientConfig: tlsConfig, DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	path := "/apis/apps/v1/namespaces/" + probe.Namespace + "/deployments/" + probe.Deployment
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, enrollment.Provider.Endpoint+path, nil)
	if err != nil {
		return none, errors.New("could not construct the legacy credential probe")
	}
	req.Header.Set("Accept", "application/json")
	response, err := client.Do(req)
	if err != nil {
		return none, errors.New("legacy credential probe did not receive a verified HTTP response from the Kubernetes endpoint")
	}
	defer response.Body.Close()
	if !presented.Load() {
		return none, errors.New("Kubernetes did not request the inventoried client certificate during TLS")
	}
	rejected := false
	if response.StatusCode == http.StatusUnauthorized {
		var status metav1.Status
		raw, err := io.ReadAll(io.LimitReader(response.Body, (16<<10)+1))
		rejected = err == nil && len(raw) <= 16<<10 && json.Unmarshal(raw, &status) == nil &&
			status.Kind == "Status" && status.APIVersion == "v1" && status.Status == metav1.StatusFailure &&
			status.Reason == metav1.StatusReasonUnauthorized && status.Code == http.StatusUnauthorized
	}
	if err := readProtected(); err != nil {
		return none, err
	}
	return legacyKubeCredentialObservation{
		Endpoint: enrollment.Provider.Endpoint, ServerCADigest: enrollment.Provider.CADigest,
		NamespaceUID: enrollment.Provider.NamespaceUID, DeploymentUID: enrollment.DeploymentUID,
		CertificateDigest: fingerprint, CertificateExpiresAt: leaf.NotAfter.UTC(), HTTPStatus: response.StatusCode, RejectionObserved: rejected,
	}, nil
}

func loadLegacyKubeCertificate(config *rest.Config) (tls.Certificate, *x509.Certificate, error) {
	var none tls.Certificate
	if config.Insecure || config.Username != "" || config.Password != "" || config.BearerToken != "" || config.BearerTokenFile != "" ||
		config.ExecProvider != nil || config.AuthProvider != nil || config.Proxy != nil || config.Transport != nil || config.WrapTransport != nil || config.Dial != nil ||
		config.Impersonate.UserName != "" || config.Impersonate.UID != "" || len(config.Impersonate.Groups) != 0 || len(config.Impersonate.Extra) != 0 {
		return none, nil, errors.New("legacy Kubernetes probe requires an exclusive static X.509 identity")
	}
	certPEM, keyPEM := config.CertData, config.KeyData
	var err error
	if len(certPEM) == 0 && config.CertFile != "" {
		certPEM, err = readFile(config.CertFile, 16<<10, false)
		if err != nil {
			return none, nil, errors.New("legacy Kubernetes client certificate file is unavailable")
		}
	}
	if len(keyPEM) == 0 && config.KeyFile != "" {
		keyPEM, err = readFile(config.KeyFile, 16<<10, true)
		if err != nil {
			return none, nil, errors.New("legacy Kubernetes client key file is unavailable")
		}
		defer clear(keyPEM)
	}
	if len(certPEM) > 16<<10 || len(keyPEM) > 16<<10 {
		return none, nil, errors.New("legacy Kubernetes client certificate or key exceeds its size bound")
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil || cert.Leaf == nil {
		return none, nil, errors.New("legacy Kubernetes client certificate and key do not form a valid pair")
	}
	return cert, cert.Leaf, nil
}
