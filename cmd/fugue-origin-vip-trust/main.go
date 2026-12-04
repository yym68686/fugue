// fugue-origin-vip-trust creates isolated, named trust generations. It does
// not configure a listener, enroll a workload, or change any live Service.
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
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
	namespace     = "fugue-system"
	trustLabel    = "fugue.pro/origin-vip-trust"
	trustIdentity = "fugue.pro/origin-vip-trust-declaration"
	trustValidity = 90 * 24 * time.Hour
	minRemaining  = 7 * 24 * time.Hour
)

var (
	generationPattern = regexp.MustCompile(`^r[1-9][0-9]{0,5}$`)
	uidPattern        = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)
	authorityPattern  = regexp.MustCompile(`^edge-control-[a-z0-9]+(-[a-z0-9]+)*$`)
	errTrust          = errors.New("VIP trust generation differs from its declared identity")
)

type declaration struct {
	Schema       string      `json:"schema"`
	ClusterUID   string      `json:"clusterUID"`
	NamespaceUID string      `json:"namespaceUID"`
	Generation   string      `json:"generation"`
	Authorities  []authority `json:"authorities"`
}

type authority struct {
	Name      string `json:"name"`
	UID       string `json:"uid"`
	ClusterIP string `json:"clusterIP"`
	GroupID   string `json:"groupID"`
}

func (d declaration) valid() bool {
	if d.Schema != "fugue.origin-vip-trust/v1" || !generationPattern.MatchString(d.Generation) ||
		!uidPattern.MatchString(d.ClusterUID) || !uidPattern.MatchString(d.NamespaceUID) || d.ClusterUID == d.NamespaceUID ||
		len(d.Authorities) == 0 || len(d.Authorities) > 16 {
		return false
	}
	names, ids, ips, groups := map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, a := range d.Authorities {
		ip, err := netip.ParseAddr(a.ClusterIP)
		if !authorityPattern.MatchString(a.Name) || len(a.Name) > 42 || !uidPattern.MatchString(a.UID) ||
			len(a.GroupID) > 63 || !strings.HasPrefix(a.GroupID, "edge-group-") ||
			!authorityPattern.MatchString("edge-control-"+strings.TrimPrefix(a.GroupID, "edge-group-")) ||
			err != nil || !ip.IsPrivate() || !ip.IsGlobalUnicast() || ip.Zone() != "" || ip.String() != a.ClusterIP ||
			names[a.Name] || ids[a.UID] || ips[a.ClusterIP] || groups[a.GroupID] {
			return false
		}
		names[a.Name], ids[a.UID], ips[a.ClusterIP], groups[a.GroupID] = true, true, true, true
	}
	return true
}

func main() {
	flags := flag.NewFlagSet("origin-vip-trust", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	path := flags.String("declaration", "", "release trust declaration")
	kubeconfig := flags.String("kubeconfig", "", "secure production kubeconfig")
	apply := flags.Bool("apply", false, "create missing immutable objects")
	if flags.Parse(os.Args[1:]) != nil || flags.NArg() != 0 {
		fmt.Fprintln(os.Stderr, errTrust)
		os.Exit(1)
	}
	if err := run(*path, *kubeconfig, *apply); err != nil {
		// Kubernetes errors may include input. Never print key data.
		fmt.Fprintln(os.Stderr, "VIP trust staging failed:", err)
		os.Exit(1)
	}
	fmt.Println("Dedicated origin authority trust verified; no serving configuration changed.")
}

func run(path, kubeconfig string, apply bool) error {
	f, err := os.Open(path)
	if err != nil {
		return errors.New("read release declaration")
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, (16<<10)+1))
	var d declaration
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err != nil || len(raw) > 16<<10 || dec.Decode(&d) != nil || dec.Decode(new(any)) != io.EOF || !d.valid() {
		return errors.New("invalid release declaration")
	}
	if !filepath.IsAbs(kubeconfig) || filepath.Clean(kubeconfig) != kubeconfig || kubeconfig == "/" {
		return errors.New("explicit kubeconfig required")
	}
	rules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: kubeconfig}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
	if err != nil || cfg.Insecure || (len(cfg.CAData) == 0 && cfg.CAFile == "") || cfg.ExecProvider != nil || cfg.AuthProvider != nil {
		return errors.New("authenticated Kubernetes client required")
	}
	target, err := url.Parse(cfg.Host)
	if err != nil || target.Scheme != "https" || target.Hostname() == "" || target.User != nil ||
		target.RawQuery != "" || target.Fragment != "" || (target.Path != "" && target.Path != "/") {
		return errors.New("explicit HTTPS Kubernetes endpoint required")
	}
	cfg.Proxy = func(*http.Request) (*url.URL, error) { return nil, nil }
	cfg.Timeout = 5 * time.Second
	transport, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return errors.New("initialize Kubernetes transport")
	}
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	api, err := coreclient.NewForConfigAndClient(cfg, transport)
	if err != nil {
		return errors.New("initialize Kubernetes client")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return provision(ctx, api, d, time.Now(), apply)
}

type kubeObjects interface {
	Namespaces() coreclient.NamespaceInterface
	Services(string) coreclient.ServiceInterface
	Secrets(string) coreclient.SecretInterface
	ConfigMaps(string) coreclient.ConfigMapInterface
}

func provision(ctx context.Context, kube kubeObjects, d declaration, now time.Time, apply bool) error {
	if !d.valid() {
		return errTrust
	}
	for name, uid := range map[string]string{"kube-system": d.ClusterUID, namespace: d.NamespaceUID} {
		ns, err := kube.Namespaces().Get(ctx, name, metav1.GetOptions{})
		if err != nil || string(ns.UID) != uid || ns.DeletionTimestamp != nil || ns.Status.Phase != corev1.NamespaceActive {
			return errors.New("cluster or namespace predecessor not active")
		}
	}
	for _, a := range d.Authorities {
		svc, err := kube.Services(namespace).Get(ctx, a.Name, metav1.GetOptions{})
		if err != nil || !matchesService(svc, a) {
			return errors.New("authority Service identity or address changed")
		}
	}
	for _, a := range d.Authorities {
		if err := provisionAuthority(ctx, kube, d, a, now, apply); err != nil {
			return err
		}
	}
	name := "fugue-origin-vip-proof-" + d.Generation
	_, err := getOrCreateSecret(ctx, kube.Secrets(namespace), d, name, apply, true, func() (map[string][]byte, error) {
		raw := make([]byte, 32)
		if _, err := rand.Read(raw); err != nil {
			return nil, errTrust
		}
		return map[string][]byte{"key": []byte(base64.RawURLEncoding.EncodeToString(raw))}, nil
	})
	return err
}

func matchesService(s *corev1.Service, a authority) bool {
	return s != nil && s.Namespace == namespace && s.Name == a.Name && string(s.UID) == a.UID &&
		s.DeletionTimestamp == nil && s.Spec.Type == corev1.ServiceTypeClusterIP && s.Spec.ClusterIP == a.ClusterIP &&
		s.Spec.Selector["app.kubernetes.io/component"] == "edge-control" &&
		s.Spec.Selector["app.kubernetes.io/name"] == "fugue-edge-control" &&
		s.Spec.Selector["app.kubernetes.io/instance"] == a.Name && s.Spec.Selector["fugue.io/edge-group-id"] == a.GroupID && len(s.Spec.Selector) == 4
}

func objectMeta(d declaration, name string) metav1.ObjectMeta {
	declared, _ := json.Marshal(d) // declaration consists only of strings and a list of records.
	return metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: map[string]string{trustLabel: d.Generation},
		Annotations:     map[string]string{trustIdentity: fmt.Sprintf("%x", sha256.Sum256(declared))},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Namespace", Name: namespace, UID: types.UID(d.NamespaceUID)}}}
}

func matchesGeneration(d declaration, o metav1.Object, name string, immutable *bool) bool {
	want := objectMeta(d, name)
	return o.GetName() == want.Name && o.GetNamespace() == want.Namespace && o.GetUID() != "" &&
		o.GetDeletionTimestamp() == nil && immutable != nil && *immutable && o.GetLabels()[trustLabel] == d.Generation &&
		o.GetAnnotations()[trustIdentity] == want.Annotations[trustIdentity] &&
		reflect.DeepEqual(o.GetOwnerReferences(), want.OwnerReferences)
}

func getOrCreateSecret(ctx context.Context, secrets coreclient.SecretInterface, d declaration, name string, apply, proof bool, generate func() (map[string][]byte, error)) (*corev1.Secret, error) {
	secret, err := secrets.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) && !apply {
		return nil, nil
	}
	if apierrors.IsNotFound(err) {
		data, genErr := generate()
		if genErr != nil {
			return nil, errTrust
		}
		immutable := true
		secret, err = secrets.Create(ctx, &corev1.Secret{ObjectMeta: objectMeta(d, name), Type: corev1.SecretTypeOpaque,
			Immutable: &immutable, Data: data}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			secret, err = secrets.Get(ctx, name, metav1.GetOptions{})
		}
	}
	if err != nil || secret == nil || !matchesGeneration(d, secret, name, secret.Immutable) || secret.Type != corev1.SecretTypeOpaque {
		return nil, errTrust
	}
	if proof {
		raw, err := base64.RawURLEncoding.Strict().DecodeString(string(secret.Data["key"]))
		if len(secret.Data) != 1 || err != nil || len(raw) != 32 {
			return nil, errTrust
		}
	}
	return secret, nil
}

func provisionAuthority(ctx context.Context, kube kubeObjects, d declaration, a authority, now time.Time, apply bool) error {
	name := a.Name + "-worker-tls-" + d.Generation
	host := a.Name + "." + namespace + ".svc"
	configs := kube.ConfigMaps(namespace)
	trust, trustErr := configs.Get(ctx, name, metav1.GetOptions{})
	if trustErr != nil && !apierrors.IsNotFound(trustErr) {
		return errTrust
	}
	secret, err := getOrCreateSecret(ctx, kube.Secrets(namespace), d, name, apply, false, func() (map[string][]byte, error) {
		// Existing trust may already be mounted somewhere. Do not replace its
		// key under an unchanged generation even after an accidental deletion.
		if trustErr == nil {
			return nil, errTrust
		}
		return createTLS(host, now)
	})
	if err != nil || (secret == nil && trustErr == nil) {
		return errTrust
	}
	if secret == nil {
		return nil
	}
	if !verifyTLS(secret.Data, host, now) {
		return errTrust
	}
	ca := string(secret.Data["ca.crt"])
	if apierrors.IsNotFound(trustErr) && !apply {
		return nil
	}
	if apierrors.IsNotFound(trustErr) {
		immutable := true
		trust, trustErr = configs.Create(ctx, &corev1.ConfigMap{ObjectMeta: objectMeta(d, name), Immutable: &immutable,
			Data: map[string]string{"ca.crt": ca}}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(trustErr) {
			trust, trustErr = configs.Get(ctx, name, metav1.GetOptions{})
		}
	}
	if trustErr != nil || trust == nil || !matchesGeneration(d, trust, name, trust.Immutable) ||
		len(trust.BinaryData) != 0 || len(trust.Data) != 1 || trust.Data["ca.crt"] != ca {
		return errTrust
	}
	return nil
}

func createTLS(host string, now time.Time) (map[string][]byte, error) {
	now = now.UTC().Truncate(time.Second)
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, errTrust
	}
	defer clear(key)
	leafPub, leafKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, errTrust
	}
	defer clear(leafKey)
	serial := func() (*big.Int, error) { return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128)) }
	rootID, err := serial()
	if err != nil || rootID.Sign() == 0 {
		return nil, errTrust
	}
	leafID, err := serial()
	if err != nil || leafID.Sign() == 0 {
		return nil, errTrust
	}
	root := &x509.Certificate{SerialNumber: rootID, Subject: pkix.Name{CommonName: host + " origin authority CA"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(trustValidity), IsCA: true, BasicConstraintsValid: true,
		MaxPathLenZero: true, KeyUsage: x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	leaf := &x509.Certificate{SerialNumber: leafID, DNSNames: []string{host}, NotBefore: root.NotBefore, NotAfter: root.NotAfter,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	rootDER, err := x509.CreateCertificate(rand.Reader, root, root, pub, key)
	if err != nil {
		return nil, errTrust
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, root, leafPub, key)
	if err != nil {
		return nil, errTrust
	}
	leafKeyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		return nil, errTrust
	}
	defer clear(leafKeyDER)
	return map[string][]byte{
		"ca.crt":  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootDER}),
		"tls.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		"tls.key": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: leafKeyDER}),
	}, nil
}

func verifyTLS(data map[string][]byte, host string, now time.Time) bool {
	if len(data) != 3 {
		return false
	}
	rootBlock, tail := pem.Decode(data["ca.crt"])
	if rootBlock == nil || rootBlock.Type != "CERTIFICATE" || len(bytes.TrimSpace(tail)) != 0 {
		return false
	}
	root, err := x509.ParseCertificate(rootBlock.Bytes)
	if err != nil || !root.IsCA || !root.MaxPathLenZero || root.KeyUsage != x509.KeyUsageCertSign || root.CheckSignatureFrom(root) != nil ||
		!serverOnly(root) || root.Subject.CommonName != host+" origin authority CA" || !boundedCert(root, now) {
		return false
	}
	pair, err := tls.X509KeyPair(data["tls.crt"], data["tls.key"])
	if err != nil || len(pair.Certificate) != 1 || pair.Leaf == nil {
		return false
	}
	leaf := pair.Leaf
	if leaf.IsCA || !boundedCert(leaf, now) || leaf.KeyUsage != x509.KeyUsageDigitalSignature || !serverOnly(leaf) ||
		len(leaf.DNSNames) != 1 || leaf.DNSNames[0] != host || len(leaf.IPAddresses)+len(leaf.EmailAddresses)+len(leaf.URIs) != 0 ||
		!strings.EqualFold(leaf.Issuer.CommonName, root.Subject.CommonName) || bytes.Equal(leaf.RawSubjectPublicKeyInfo, root.RawSubjectPublicKeyInfo) {
		return false
	}
	pool := x509.NewCertPool()
	pool.AddCert(root)
	_, err = leaf.Verify(x509.VerifyOptions{DNSName: host, Roots: pool, CurrentTime: now})
	return err == nil
}

func boundedCert(c *x509.Certificate, now time.Time) bool {
	return c.BasicConstraintsValid && c.PublicKeyAlgorithm == x509.Ed25519 && !now.Before(c.NotBefore) &&
		!c.NotAfter.Before(now.Add(minRemaining)) && c.NotAfter.Sub(c.NotBefore) <= trustValidity+time.Minute
}

func serverOnly(c *x509.Certificate) bool {
	return len(c.ExtKeyUsage) == 1 && c.ExtKeyUsage[0] == x509.ExtKeyUsageServerAuth && len(c.UnknownExtKeyUsage) == 0
}
