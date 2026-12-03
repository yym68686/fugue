package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net/http"
	"net/url"
	"path/filepath"
	"regexp"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	materialComponent = "fugue-observation-identity"
	materialNamespace = "fugue-system"
	materialHost      = materialComponent + "." + materialNamespace + ".svc"
	materialLabel     = "fugue.pro/diagnostic-trust"
	materialLifetime  = 30 * 24 * time.Hour
	materialMinUsable = 24 * time.Hour
)

var (
	errMaterial       = errors.New("diagnostic material is unavailable or disagrees with the declared identity")
	materialVersion   = regexp.MustCompile(`^r[1-9][0-9]{0,8}$`)
	materialObjectUID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
)

type materialDeclaration struct {
	version, clusterUID, namespaceUID string
}

type materialObjects interface {
	Namespaces() coreclient.NamespaceInterface
	Secrets(string) coreclient.SecretInterface
	ConfigMaps(string) coreclient.ConfigMapInterface
}

func runProvisionMaterial(ctx context.Context, kubeconfig string, spec materialDeclaration, apply bool) error {
	if !filepath.IsAbs(kubeconfig) || filepath.Clean(kubeconfig) != kubeconfig || kubeconfig == "/" {
		return errMaterial
	}
	rules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: kubeconfig}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
	if err != nil || cfg.Insecure || (len(cfg.CAData) == 0 && cfg.CAFile == "") || cfg.ExecProvider != nil || cfg.AuthProvider != nil {
		return errMaterial
	}
	target, err := url.Parse(cfg.Host)
	if err != nil || target.Scheme != "https" || target.Hostname() == "" || target.User != nil ||
		target.RawQuery != "" || target.Fragment != "" || target.Path != "" && target.Path != "/" {
		return errMaterial
	}
	// Deployment credentials and key data are never forwarded through an
	// environment proxy or a redirect. The chosen cluster must still match
	// both namespace incarnations before either key object is accessed.
	cfg.Proxy = func(*http.Request) (*url.URL, error) { return nil, nil }
	cfg.Timeout = 5 * time.Second
	transport, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return errMaterial
	}
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client, err := coreclient.NewForConfigAndClient(cfg, transport)
	if err != nil {
		return errMaterial
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	return provisionMaterial(ctx, client, spec, time.Now(), apply)
}

// provisionMaterial is create-only. Retrying a partial release must reuse
// that generation's Secret; rotating trust always requires a new generation.
// It never returns private or public key bytes to the release runner.
func provisionMaterial(ctx context.Context, kube materialObjects, spec materialDeclaration, now time.Time, apply bool) error {
	if !materialVersion.MatchString(spec.version) || !materialObjectUID.MatchString(spec.clusterUID) ||
		!materialObjectUID.MatchString(spec.namespaceUID) || spec.clusterUID == spec.namespaceUID {
		return errMaterial
	}
	for _, obj := range [][2]string{{"kube-system", spec.clusterUID}, {materialNamespace, spec.namespaceUID}} {
		ns, err := kube.Namespaces().Get(ctx, obj[0], metav1.GetOptions{})
		if err != nil || ns == nil || ns.Name != obj[0] || string(ns.UID) != obj[1] || ns.DeletionTimestamp != nil ||
			ns.Status.Phase != corev1.NamespaceActive {
			return errMaterial
		}
	}
	name := materialComponent + "-" + spec.version
	secrets, configs := kube.Secrets(materialNamespace), kube.ConfigMaps(materialNamespace)
	keyset, secErr := secrets.Get(ctx, name, metav1.GetOptions{})
	trust, trustErr := configs.Get(ctx, name, metav1.GetOptions{})
	if secErr != nil && !apierrors.IsNotFound(secErr) || trustErr != nil && !apierrors.IsNotFound(trustErr) {
		return errMaterial
	}
	immutable := true
	metadata := func() metav1.ObjectMeta {
		return metav1.ObjectMeta{
			Name: name, Namespace: materialNamespace, Labels: map[string]string{materialLabel: spec.version},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Namespace", Name: materialNamespace, UID: types.UID(spec.namespaceUID)}},
		}
	}
	if apierrors.IsNotFound(secErr) {
		// Never create a replacement key under an existing trust name. Its
		// previous public trust may already be mounted on active consumers.
		if !apierrors.IsNotFound(trustErr) {
			return errMaterial
		}
		if !apply {
			return nil
		}
		files, err := makeMaterial(materialHost, now.UTC().Truncate(time.Second))
		if err != nil {
			return errMaterial
		}
		data := make(map[string][]byte, len(files))
		for _, file := range files {
			data[file.name] = file.data
		}
		keyset, secErr = secrets.Create(ctx, &corev1.Secret{
			ObjectMeta: metadata(), Type: corev1.SecretTypeOpaque, Immutable: &immutable, Data: data,
		}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(secErr) {
			keyset, secErr = secrets.Get(ctx, name, metav1.GetOptions{})
		}
		if secErr != nil {
			return errMaterial
		}
	}
	validMeta := func(o metav1.Object) bool {
		owners := o.GetOwnerReferences()
		return o.GetName() == name && o.GetNamespace() == materialNamespace && o.GetUID() != "" &&
			o.GetLabels()[materialLabel] == spec.version && o.GetDeletionTimestamp() == nil &&
			len(owners) == 1 && owners[0].APIVersion == "v1" && owners[0].Kind == "Namespace" &&
			owners[0].Name == materialNamespace && string(owners[0].UID) == spec.namespaceUID
	}
	if keyset == nil || !validMeta(keyset) || keyset.Immutable == nil || !*keyset.Immutable ||
		keyset.Type != corev1.SecretTypeOpaque || !validMaterial(keyset.Data, now) {
		return errMaterial
	}
	public := map[string]string{
		"issuer-tls-ca.crt": string(keyset.Data["issuer-tls-ca.crt"]),
		"diagnostic-ca.crt": string(keyset.Data["diagnostic-ca.crt"]),
	}
	if apierrors.IsNotFound(trustErr) {
		if !apply {
			return nil
		}
		trust, trustErr = configs.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metadata(), Immutable: &immutable, Data: public,
		}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(trustErr) {
			trust, trustErr = configs.Get(ctx, name, metav1.GetOptions{})
		}
	}
	if trustErr != nil || trust == nil || !validMeta(trust) || trust.Immutable == nil || !*trust.Immutable ||
		len(trust.BinaryData) != 0 || len(trust.Data) != len(public) {
		return errMaterial
	}
	for key, want := range public {
		if trust.Data[key] != want {
			return errMaterial
		}
	}
	return nil
}

func validMaterial(data map[string][]byte, now time.Time) bool {
	if len(data) != 5 {
		return false
	}
	for _, name := range []string{"issuer-tls.crt", "issuer-tls.key", "issuer-tls-ca.crt", "diagnostic-ca.crt", "diagnostic-ca.key"} {
		if len(data[name]) == 0 || len(data[name]) > 4096 {
			return false
		}
	}
	validWindow := func(c *x509.Certificate) bool {
		return c != nil && c.BasicConstraintsValid && !now.Before(c.NotBefore) &&
			!now.Add(materialMinUsable).After(c.NotAfter) && c.NotAfter.Sub(c.NotBefore) <= materialLifetime+time.Minute
	}
	parseRoot := func(name string) *x509.Certificate {
		block, tail := pem.Decode(data[name])
		if block == nil || block.Type != "CERTIFICATE" || len(bytes.TrimSpace(tail)) != 0 {
			return nil
		}
		c, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !validWindow(c) || !c.IsCA || !c.MaxPathLenZero ||
			c.KeyUsage != x509.KeyUsageCertSign || c.CheckSignatureFrom(c) != nil {
			return nil
		}
		if key, ok := c.PublicKey.(*ecdsa.PublicKey); !ok || key.Curve != elliptic.P256() {
			return nil
		}
		return c
	}
	https, diagnostics := parseRoot("issuer-tls-ca.crt"), parseRoot("diagnostic-ca.crt")
	if https == nil || diagnostics == nil || len(https.ExtKeyUsage) != 1 || https.ExtKeyUsage[0] != x509.ExtKeyUsageServerAuth ||
		len(diagnostics.ExtKeyUsage) != 0 || len(diagnostics.UnknownExtKeyUsage)+len(https.UnknownExtKeyUsage) != 0 ||
		bytes.Equal(https.RawSubjectPublicKeyInfo, diagnostics.RawSubjectPublicKeyInfo) {
		return false
	}
	keyBlock, rest := pem.Decode(data["diagnostic-ca.key"])
	if keyBlock == nil || keyBlock.Type != "PRIVATE KEY" || len(bytes.TrimSpace(rest)) != 0 {
		return false
	}
	parsedKey, err := x509.ParsePKCS8PrivateKey(keyBlock.Bytes)
	key, ok := parsedKey.(*ecdsa.PrivateKey)
	if err != nil || !ok || key.Curve != elliptic.P256() || !key.PublicKey.Equal(diagnostics.PublicKey) {
		return false
	}
	pair, err := tls.X509KeyPair(data["issuer-tls.crt"], data["issuer-tls.key"])
	if err != nil || len(pair.Certificate) != 1 || !validWindow(pair.Leaf) || !independentTLSLeaf(diagnostics, pair.Leaf) {
		return false
	}
	leaf := pair.Leaf
	if leaf.IsCA || leaf.KeyUsage != x509.KeyUsageDigitalSignature || leaf.NotAfter.After(https.NotAfter) ||
		len(leaf.DNSNames) != 1 || leaf.DNSNames[0] != materialHost || len(leaf.EmailAddresses)+len(leaf.IPAddresses)+len(leaf.URIs) != 0 ||
		len(leaf.ExtKeyUsage) != 1 || leaf.ExtKeyUsage[0] != x509.ExtKeyUsageServerAuth || len(leaf.UnknownExtKeyUsage) != 0 ||
		bytes.Equal(https.RawSubjectPublicKeyInfo, leaf.RawSubjectPublicKeyInfo) {
		return false
	}
	roots := x509.NewCertPool()
	roots.AddCert(https)
	_, err = leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: materialHost, CurrentTime: now})
	return err == nil
}
