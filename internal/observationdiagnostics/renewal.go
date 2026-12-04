package observationdiagnostics

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"time"
)

// FetchCertificate sends only a CSR to an authenticated issuer. Its transport
// must verify the issuer before sending the caller's dedicated Pod token.
type FetchCertificate func(ctx context.Context, derCSR []byte) (derLeaf []byte, err error)

// Renewal has one caller per credentials directory. The directory must be
// private to this workload, with ca.crt provisioned out of band, and shared
// read-only with the process that uses the diagnostics certificate.
type Renewal struct {
	files              credentialFiles
	name               string
	usage              x509.ExtKeyUsage
	fetch              FetchCertificate
	sharedServerBundle bool
}

// SharedServerBundleSubdir is a private group directory inside the
// Pod-scoped emptyDir. Kubelet's volume root need not itself be private.
const SharedServerBundleSubdir = "server"

func NewWorkerRenewal(directory string, fetch FetchCertificate) (*Renewal, error) {
	return NewWorkerRenewalWithTrust(directory, "", fetch)
}

func NewWorkerRenewalWithTrust(directory, trustFile string, fetch FetchCertificate) (*Renewal, error) {
	return newRenewal(credentialFiles{directory, trustFile}, WorkerName, x509.ExtKeyUsageClientAuth, fetch)
}

func NewServerRenewal(directory, namespace, uid, role string, fetch FetchCertificate) (*Renewal, error) {
	return NewServerRenewalWithTrust(directory, "", namespace, uid, role, fetch)
}

func NewServerRenewalWithTrust(directory, trustFile, namespace, uid, role string, fetch FetchCertificate) (*Renewal, error) {
	name, err := serverName(namespace, uid, role)
	if err != nil {
		return nil, err
	}
	return newRenewal(credentialFiles{directory, trustFile}, name, x509.ExtKeyUsageServerAuth, fetch)
}

// NewSharedServerRenewalWithTrust is for a dedicated Pod volume whose group
// is shared with a serving process running under a different UID. Only the
// sidecar mounts it writable. Worker credentials always remain owner-only.
func NewSharedServerRenewalWithTrust(directory, trustFile, namespace, uid, role string, fetch FetchCertificate) (*Renewal, error) {
	if trustFile == "" {
		return nil, errors.New("shared diagnostic server bundle requires independent trust")
	}
	r, err := NewServerRenewalWithTrust(directory, trustFile, namespace, uid, role, fetch)
	if err != nil {
		return nil, err
	}
	if err := prepareSharedBundleDirectory(directory); err != nil {
		return nil, err
	}
	r.sharedServerBundle = true
	return r, nil
}

func prepareSharedBundleDirectory(directory string) error {
	if filepath.Base(directory) != SharedServerBundleSubdir {
		return errors.New("invalid diagnostic shared server bundle path")
	}
	parent, err := os.Lstat(filepath.Dir(directory))
	if err != nil || !parent.IsDir() || parent.Mode()&os.ModeSetgid == 0 {
		return errors.New("diagnostic server bundle volume has no group inheritance")
	}
	switch err := os.Mkdir(directory, 0750); {
	case err == nil:
		if err := os.Chmod(directory, os.ModeSetgid|0750); err != nil {
			return errors.New("diagnostic server bundle directory mode unavailable")
		}
	case !errors.Is(err, os.ErrExist):
		return errors.New("diagnostic server bundle directory unavailable")
	}
	if !sharedDirectoryMode(directory) {
		return errors.New("diagnostic server bundle group is not isolated")
	}
	return nil
}

func newRenewal(files credentialFiles, name string, usage x509.ExtKeyUsage, fetch FetchCertificate) (*Renewal, error) {
	if !files.validate() || fetch == nil {
		return nil, errors.New("invalid diagnostic renewal configuration")
	}
	return &Renewal{files: files, name: name, usage: usage, fetch: fetch}, nil
}

const (
	minRenewedLifetime = 4 * time.Minute
	maxRenewedLifetime = 10 * time.Minute
	renewBefore        = 3 * time.Minute
)

// Refresh retains the current bundle on failure. It returns the validity
// deadline of the retained or newly issued certificate on success.
func (r *Renewal) Refresh(ctx context.Context) (time.Time, error) {
	now := time.Now()
	if _, pair, err := r.files.verified(r.name, r.usage); err == nil &&
		pair.Leaf.NotAfter.Sub(now) > renewBefore &&
		pair.Leaf.NotAfter.Sub(pair.Leaf.NotBefore) <= maxRenewedLifetime &&
		exactLeafUsage(pair.Leaf, r.usage) && (!r.sharedServerBundle || sharedBundleMode(r.files.directory)) {
		return pair.Leaf.NotAfter, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	roots, err := loadRoots(r.files.trustPath(r.files.directory))
	if err != nil {
		return time.Time{}, errors.New("diagnostic renewal trust unavailable")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return time.Time{}, errors.New("diagnostic key generation failed")
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	if err != nil {
		return time.Time{}, errors.New("diagnostic CSR creation failed")
	}
	der, err := r.fetch(ctx, csr)
	if err != nil || ctx.Err() != nil || len(der) == 0 || len(der) > 4096 {
		return time.Time{}, errors.New("diagnostic certificate renewal unavailable")
	}
	leaf, err := x509.ParseCertificate(der)
	now = time.Now()
	if err != nil || requireExactName(leaf, r.name) != nil || !exactLeafUsage(leaf, r.usage) ||
		!key.PublicKey.Equal(leaf.PublicKey) || leaf.NotAfter.Sub(now) < minRenewedLifetime ||
		leaf.NotAfter.Sub(leaf.NotBefore) > maxRenewedLifetime {
		return time.Time{}, errors.New("diagnostic renewal received an invalid leaf")
	}
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: r.name, CurrentTime: now, KeyUsages: []x509.ExtKeyUsage{r.usage}}); err != nil {
		return time.Time{}, errors.New("diagnostic renewal received an untrusted leaf")
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return time.Time{}, errors.New("diagnostic key encoding failed")
	}
	bundle := append(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	if ctx.Err() != nil || commitBundle(r.files.directory, bundle, r.sharedServerBundle) != nil {
		return time.Time{}, errors.New("diagnostic bundle was not updated")
	}
	return leaf.NotAfter, nil
}

func exactLeafUsage(leaf *x509.Certificate, usage x509.ExtKeyUsage) bool {
	return !leaf.IsCA && leaf.KeyUsage == x509.KeyUsageDigitalSignature &&
		len(leaf.ExtKeyUsage) == 1 && leaf.ExtKeyUsage[0] == usage && len(leaf.UnknownExtKeyUsage) == 0
}

func sharedBundleMode(directory string) bool {
	info, err := os.Lstat(filepath.Join(directory, credentialBundle))
	return err == nil && info.Mode().IsRegular() && info.Mode().Perm() == 0640 && sharedDirectoryMode(directory)
}

func sharedDirectoryMode(directory string) bool {
	info, err := os.Lstat(directory)
	return err == nil && info.IsDir() && info.Mode()&os.ModeSetgid != 0 && info.Mode().Perm() == 0750
}

func commitBundle(directory string, bundle []byte, shareGroup bool) error {
	if shareGroup {
		// Refuse to publish if the dedicated volume group's inheritance
		// or the private directory's exact permissions have changed.
		if !sharedDirectoryMode(directory) {
			return errors.New("diagnostic server bundle group is not isolated")
		}
	}
	f, err := os.CreateTemp(directory, ".new-diagnostic-credentials-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, writeErr := f.Write(bundle)
	if writeErr == nil && shareGroup {
		writeErr = f.Chmod(0640)
	}
	closeErr := f.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		return err
	}
	// Both halves of a verified keypair become visible in one rename.
	return os.Rename(f.Name(), filepath.Join(directory, credentialBundle))
}

// Run retries independently of serving readiness. A failed request neither
// shortens a certificate's lifetime nor stops the workload that uses it.
func (r *Renewal) Run(ctx context.Context, report func(error)) {
	retry := 5 * time.Second
	for ctx.Err() == nil {
		expires, err := r.Refresh(ctx)
		if ctx.Err() != nil {
			return
		}
		if report != nil {
			report(err)
		}
		wait := retry
		if err == nil {
			wait = max(time.Until(expires.Add(-renewBefore))+time.Second, time.Second)
			retry = 5 * time.Second
		} else {
			retry = min(2*retry, 30*time.Second)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
