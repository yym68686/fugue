// fugue-observation-identity runs the Passive ASN diagnostic issuer or the
// credential refresh helper. Neither mode opens the Fugue database or API.
package main

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"fugue/internal/observationdiagnostics"
	"fugue/internal/observationdiagnostics/issuer"
	"fugue/internal/staticedgecontract"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := run(ctx, os.Args[1:], log.Default()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string, logger *log.Logger) error {
	if len(args) == 0 {
		return errors.New("expected issuer, renew, bootstrap-material or provision-material")
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	// Malformed arguments must not be copied to process logs.
	flags.SetOutput(io.Discard)
	switch args[0] {
	case "issuer":
		addr := flags.String("listen", "", "TLS bind address")
		denyAll := flags.Bool("deny-all", false, "refuse all requests without loading a signer or a Kubernetes client")
		bindings := flags.String("bindings", "", "admitted workload declarations file")
		bindingJSON := flags.String("bindings-json", "", "public binding document pinned by the Pod template")
		tlsCert := flags.String("tls-cert", "", "issuer server certificate chain")
		tlsKey := flags.String("tls-key", "", "issuer server key")
		caCert := flags.String("signing-ca", "", "dedicated diagnostic leaf signing CA")
		caKey := flags.String("signing-key", "", "PKCS#8 signing key")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *addr == "" {
			return errors.New("invalid diagnostic issuer arguments")
		}
		if *denyAll && (*bindings != "" || *bindingJSON != "") {
			return errors.New("standby cannot load credentials or bindings")
		}
		var admitted []issuer.Binding
		if !*denyAll {
			var err error
			admitted, err = loadBindings(*bindings, *bindingJSON)
			if err != nil {
				return err
			}
		}
		return serveIssuer(ctx, *addr, admitted, *tlsCert, *tlsKey, *caCert, *caKey, *denyAll)
	case "renew":
		origin := flags.String("issuer-origin", "", "trusted HTTPS issuer origin")
		ca := flags.String("issuer-tls-ca", "", "issuer HTTPS trust bundle")
		token := flags.String("token", "", "projected enrollment audience token")
		dir := flags.String("credentials", "", "private bundle destination")
		trust := flags.String("diagnostic-ca", "", "read-only diagnostic trust bundle, defaults to ca.crt in credentials")
		role := flags.String("role", "", "worker, front or dns")
		namespace := flags.String("namespace", "", "server Pod namespace")
		uid := flags.String("pod-uid", "", "server Pod UID")
		shareGroup := flags.Bool("share-server-bundle-with-pod-group", false, "allow a sibling serving process in the private volume group to read the server bundle")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 {
			return errors.New("invalid diagnostic renewal arguments")
		}
		return renew(ctx, logger, *origin, *ca, *token, *dir, *trust, *role, *namespace, *uid, *shareGroup)
	case "bootstrap-material":
		dir := flags.String("output", "", "new private directory, outside all release artifacts")
		service := flags.String("service", "", "the exact issuer Service name")
		namespace := flags.String("namespace", "", "the issuer Service namespace")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 {
			return errors.New("invalid diagnostic material arguments")
		}
		return bootstrapMaterial(*dir, *service, *namespace, time.Now())
	case "provision-material":
		version := flags.String("generation", "", "immutable material generation")
		cluster := flags.String("cluster-uid", "", "expected kube-system namespace UID")
		namespace := flags.String("namespace-uid", "", "expected fugue-system namespace UID")
		kubeconfig := flags.String("kubeconfig", "", "explicit secure deployment kubeconfig")
		apply := flags.Bool("apply", false, "create the missing generation through the declarative release lane")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 {
			return errMaterial
		}
		return runProvisionMaterial(ctx, *kubeconfig, materialDeclaration{*version, *cluster, *namespace}, *apply)
	case "verify-enrollment":
		port := flags.Int("tunnel-port", 0, "local tunnel to the verified issuer Pod")
		https := flags.String("issuer-tls-ca", "", "public issuer HTTPS trust path")
		diagnostic := flags.String("diagnostic-ca", "", "public workload certificate trust path")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 {
			return errProbe
		}
		return verifyEnrollment(ctx, *port, *https, *diagnostic, os.Stdin)
	default:
		return errors.New("expected issuer, renew, bootstrap-material or provision-material")
	}
}

func readFile(path string, limit int64) ([]byte, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
		return nil, errors.New("invalid diagnostic identity file path")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("diagnostic identity file unavailable")
	}
	defer f.Close()
	if stat, err := f.Stat(); err != nil || !stat.Mode().IsRegular() {
		return nil, errors.New("invalid diagnostic identity file")
	}
	out, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(out) == 0 || int64(len(out)) > limit {
		return nil, errors.New("invalid diagnostic identity file")
	}
	return out, nil
}

func loadBindings(path, inline string) ([]issuer.Binding, error) {
	const limit = 64 << 10
	if (path == "") == (inline == "") || len(inline) > limit {
		return nil, errors.New("expected one bounded diagnostic binding document")
	}
	if path == "" {
		return parseBindings([]byte(inline))
	}
	raw, err := readFile(path, limit)
	if err != nil {
		return nil, err
	}
	return parseBindings(raw)
}

func parseBindings(data []byte) ([]issuer.Binding, error) {
	const schema = "fugue.passive-asn-diagnostic-binding/v1"
	var config struct {
		Schema   string           `json:"schema"`
		Bindings []issuer.Binding `json:"bindings"`
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if _, err := staticedgecontract.CanonicalJSON(data); err != nil {
		return nil, errors.New("invalid diagnostic enrollment bindings")
	}
	if d.Decode(&config) != nil || d.Decode(&struct{}{}) != io.EOF || config.Schema != schema ||
		len(config.Bindings) == 0 || len(config.Bindings) > 64 {
		return nil, errors.New("invalid diagnostic enrollment bindings")
	}
	return config.Bindings, nil
}

func readSigner(certPath, keyPath string) (*x509.Certificate, crypto.Signer, error) {
	certPEM, err := readFile(certPath, 16<<10)
	if err != nil {
		return nil, nil, err
	}
	keyPEM, err := readFile(keyPath, 16<<10)
	if err != nil {
		return nil, nil, err
	}
	certBlock, certRest := pem.Decode(certPEM)
	keyBlock, keyRest := pem.Decode(keyPEM)
	invalid := errors.New("invalid diagnostic signing credential")
	if certBlock == nil || certBlock.Type != "CERTIFICATE" || len(bytes.TrimSpace(certRest)) != 0 ||
		keyBlock == nil || keyBlock.Type != "PRIVATE KEY" || len(bytes.TrimSpace(keyRest)) != 0 {
		return nil, nil, invalid
	}
	ca, err := x509.ParseCertificate(certBlock.Bytes)
	if err != nil {
		return nil, nil, invalid
	}
	key, err := x509.ParsePKCS8PrivateKey(keyBlock.Bytes)
	signer, ok := key.(crypto.Signer)
	if err != nil || !ok {
		return nil, nil, invalid
	}
	return ca, signer, nil
}

func serveIssuer(ctx context.Context, addr string, bindings []issuer.Binding, tlsCertPath, tlsKeyPath, caPath, keyPath string, denyAll bool) error {
	if denyAll && (len(bindings) != 0 || caPath != "" || keyPath != "" || tlsCertPath != "" || tlsKeyPath != "") {
		return errors.New("deny-all diagnostic issuer cannot load credentials or bindings")
	}
	enrollment := issuer.NewDenyAll()
	var tlsPair tls.Certificate
	var err error
	if denyAll {
		tlsPair, err = standbyTLSPair()
		if err != nil {
			return err
		}
	} else {
		tlsPair, err = readTLSPair(tlsCertPath, tlsKeyPath)
		if err != nil {
			return err
		}
		enrollment, err = configuredIssuer(bindings, caPath, keyPath, tlsPair.Leaf)
		if err != nil {
			return err
		}
		if err := enrollment.VerifyReviewer(ctx); err != nil {
			return err
		}
	}
	listen, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return errors.New("diagnostic issuer could not listen")
	}
	defer listen.Close()
	server := enrollment.Server(addr)
	server.TLSConfig.Certificates = []tls.Certificate{tlsPair}
	done := make(chan error, 1)
	go func() { done <- server.ServeTLS(listen, "", "") }()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return errors.New("diagnostic issuer could not serve")
		}
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 7*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return errors.New("diagnostic issuer did not drain")
		}
	}
	return nil
}

// This in-memory, self-signed server leaf is for Pod health and the release
// runner's Kubernetes-authenticated Pod tunnel only. No client trusts it.
func standbyTLSPair() (tls.Certificate, error) {
	unavailable := errors.New("standby HTTPS keypair unavailable")
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, unavailable
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return tls.Certificate{}, unavailable
	}
	now := time.Now()
	leaf := &x509.Certificate{
		SerialNumber: serial.Add(serial, big.NewInt(1)), NotBefore: now.Add(-time.Minute), NotAfter: now.AddDate(1, 0, 0),
		BasicConstraintsValid: true, DNSNames: []string{"localhost"},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, unavailable
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}

func readTLSPair(certPath, keyPath string) (tls.Certificate, error) {
	certPEM, err := readFile(certPath, 32<<10)
	if err != nil {
		return tls.Certificate{}, err
	}
	keyPEM, err := readFile(keyPath, 16<<10)
	if err != nil {
		return tls.Certificate{}, err
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil || pair.Leaf == nil || pair.Leaf.IsCA {
		return tls.Certificate{}, errors.New("issuer HTTPS must use a separate TLS leaf and key")
	}
	now := time.Now()
	if now.Before(pair.Leaf.NotBefore) || !now.Before(pair.Leaf.NotAfter) {
		return tls.Certificate{}, errors.New("issuer HTTPS leaf is not currently valid")
	}
	return pair, nil
}

func configuredIssuer(bindings []issuer.Binding, caPath, keyPath string, tlsLeaf *x509.Certificate) (*issuer.Issuer, error) {
	ca, key, err := readSigner(caPath, keyPath)
	if err != nil {
		return nil, err
	}
	if !independentTLSLeaf(ca, tlsLeaf) {
		return nil, errors.New("issuer HTTPS must use a separate TLS leaf and key")
	}
	cluster, err := issuer.InCluster()
	if err != nil {
		return nil, err
	}
	return issuer.New(cluster, ca, key, bindings)
}

func independentTLSLeaf(signingCA, serving *x509.Certificate) bool {
	return signingCA != nil && serving != nil && !serving.IsCA &&
		!bytes.Equal(signingCA.RawSubjectPublicKeyInfo, serving.RawSubjectPublicKeyInfo) &&
		serving.CheckSignatureFrom(signingCA) != nil
}

func renew(ctx context.Context, logger *log.Logger, origin, caPath, tokenPath, dir, trust, role, namespace, uid string, shareGroup bool) error {
	if shareGroup && role != observationdiagnostics.Front && role != observationdiagnostics.DNS {
		return errors.New("only a diagnostic server bundle may be shared with the Pod group")
	}
	ca, err := readFile(caPath, 32<<10)
	if err != nil {
		return err
	}
	fetch, err := observationdiagnostics.HTTPSCertificateFetcher(origin, ca, func() ([]byte, error) {
		return readFile(tokenPath, observationdiagnostics.EnrollmentTokenLimit)
	})
	if err != nil {
		return err
	}
	var renewal *observationdiagnostics.Renewal
	switch role {
	case issuer.Worker:
		if namespace != "" || uid != "" {
			return errors.New("worker renewal does not take a server identity")
		}
		renewal, err = observationdiagnostics.NewWorkerRenewalWithTrust(dir, trust, fetch)
	case observationdiagnostics.Front, observationdiagnostics.DNS:
		if shareGroup {
			renewal, err = observationdiagnostics.NewSharedServerRenewalWithTrust(dir, trust, namespace, uid, role, fetch)
		} else {
			renewal, err = observationdiagnostics.NewServerRenewalWithTrust(dir, trust, namespace, uid, role, fetch)
		}
	default:
		return errors.New("invalid diagnostic renewal role")
	}
	if err != nil {
		return err
	}
	renewal.Run(ctx, func(err error) {
		if err != nil {
			logger.Print("diagnostic credential renewal unavailable; retrying")
		}
	})
	return nil
}
