package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

// bootstrapMaterial generates independent trust for the operator HTTPS
// endpoint and diagnostic mTLS leaves. It never emits key material, talks
// to the cluster, or overwrites a pending or previously provisioned set.
func bootstrapMaterial(dir, service, namespace string, now time.Time) error {
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || filepath.Dir(dir) == dir ||
		len(validation.IsDNS1035Label(service)) != 0 || len(validation.IsDNS1123Label(namespace)) != 0 {
		return errors.New("invalid diagnostic material destination or service identity")
	}
	files, err := makeMaterial(service+"."+namespace+".svc", now.UTC().Truncate(time.Second))
	if err != nil {
		return errors.New("could not generate diagnostic trust material")
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return errors.New("could not create new diagnostic material directory")
	}
	var written []string
	for _, file := range files {
		path := filepath.Join(dir, file.name)
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err == nil {
			written = append(written, path)
			_, err = f.Write(file.data)
			if closeErr := f.Close(); err == nil {
				err = closeErr
			}
		}
		if err != nil {
			for _, path := range written {
				_ = os.Remove(path)
			}
			_ = os.Remove(dir)
			return errors.New("could not write diagnostic trust material")
		}
	}
	return nil
}

type materialFile struct {
	name string
	data []byte
}

func makeMaterial(name string, now time.Time) ([]materialFile, error) {
	template := func(subject string) (*x509.Certificate, error) {
		serial, err := rand.Int(rand.Reader, new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 128), big.NewInt(1)))
		if err != nil {
			return nil, err
		}
		return &x509.Certificate{Subject: pkix.Name{CommonName: subject},
			SerialNumber: serial.Add(serial, big.NewInt(1)), NotBefore: now.Add(-time.Minute),
			NotAfter: now.Add(materialLifetime), BasicConstraintsValid: true}, nil
	}
	makeRoot := func(subject string, usages []x509.ExtKeyUsage) ([]byte, *x509.Certificate, *ecdsa.PrivateKey, error) {
		root, err := template(subject)
		if err != nil {
			return nil, nil, nil, err
		}
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return nil, nil, nil, err
		}
		root.IsCA = true
		root.MaxPathLenZero = true
		root.KeyUsage = x509.KeyUsageCertSign
		root.ExtKeyUsage = usages
		der, err := x509.CreateCertificate(rand.Reader, root, root, key.Public(), key)
		if err != nil {
			return nil, nil, nil, err
		}
		cert, err := x509.ParseCertificate(der)
		return der, cert, key, err
	}
	httpsTrust, httpsCA, httpsCAKey, err := makeRoot("Fugue diagnostic enrollment HTTPS only", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	if err != nil {
		return nil, err
	}
	leaf, err := template("Fugue diagnostic issuer HTTPS")
	if err != nil {
		return nil, err
	}
	leaf.DNSNames = []string{name}
	leaf.KeyUsage = x509.KeyUsageDigitalSignature
	leaf.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	tlsKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	server, err := x509.CreateCertificate(rand.Reader, leaf, httpsCA, tlsKey.Public(), httpsCAKey)
	if err != nil {
		return nil, err
	}
	diagnosticTrust, _, signingKey, err := makeRoot("Fugue diagnostic leaf signing only", nil)
	if err != nil {
		return nil, err
	}
	serverKeyDER, err := x509.MarshalPKCS8PrivateKey(tlsKey)
	if err != nil {
		return nil, err
	}
	signerKeyDER, err := x509.MarshalPKCS8PrivateKey(signingKey)
	if err != nil {
		return nil, err
	}
	certPEM := func(der []byte) []byte { return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}) }
	keyPEM := func(der []byte) []byte { return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}) }
	// The HTTPS CA private key is intentionally never persisted or mounted.
	return []materialFile{
		{"issuer-tls.crt", certPEM(server)}, {"issuer-tls.key", keyPEM(serverKeyDER)}, {"issuer-tls-ca.crt", certPEM(httpsTrust)},
		{"diagnostic-ca.crt", certPEM(diagnosticTrust)}, {"diagnostic-ca.key", keyPEM(signerKeyDER)},
	}, nil
}
