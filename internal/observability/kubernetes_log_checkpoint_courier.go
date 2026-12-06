package observability

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/net/netutil"
	"k8s.io/apimachinery/pkg/util/validation"
)

type LogCheckpointCourierTLS struct {
	Directory string
	LocalName string
	PeerName  string
}

func (c LogCheckpointCourierTLS) config(server bool) (*tls.Config, error) {
	for _, name := range []string{c.LocalName, c.PeerName} {
		if name == "" || len(validation.IsDNS1123Subdomain(name)) != 0 || !strings.Contains(name, ".") {
			return nil, errors.New("log checkpoint courier requires explicit DNS SAN identities")
		}
	}
	if c.LocalName == c.PeerName || !filepath.IsAbs(c.Directory) || filepath.Clean(c.Directory) != c.Directory || filepath.Dir(c.Directory) == c.Directory {
		return nil, errors.New("log checkpoint courier requires separate identities and a dedicated TLS directory")
	}
	// The release mounts a per-transfer immutable Secret. Resolve the
	// projection once for cert, key and peer trust to avoid mixing them.
	dir := c.Directory
	if path, err := filepath.EvalSymlinks(filepath.Join(dir, "..data")); err == nil {
		dir = path
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, errors.New("log checkpoint courier TLS projection unavailable")
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"))
	if err != nil || !exactCourierIdentity(cert.Leaf, c.LocalName) {
		return nil, errors.New("log checkpoint courier local certificate identity mismatch")
	}
	ca, err := os.Open(filepath.Join(dir, "peer-ca.crt"))
	if err != nil {
		return nil, errors.New("log checkpoint courier trust unavailable")
	}
	defer ca.Close()
	info, err := ca.Stat()
	const maxCA = 32 << 10
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxCA {
		return nil, errors.New("log checkpoint courier trust file invalid")
	}
	pem, err := io.ReadAll(io.LimitReader(ca, maxCA+1))
	roots := x509.NewCertPool()
	if err != nil || len(pem) > maxCA || !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("log checkpoint courier trust material invalid")
	}
	t := &tls.Config{
		MinVersion: tls.VersionTLS13, NextProtos: []string{"http/1.1"},
		Certificates: []tls.Certificate{cert}, SessionTicketsDisabled: true,
		VerifyConnection: func(s tls.ConnectionState) error {
			if len(s.VerifiedChains) == 0 || len(s.PeerCertificates) == 0 || !exactCourierIdentity(s.PeerCertificates[0], c.PeerName) {
				return errors.New("log checkpoint courier peer is not authorized")
			}
			return nil
		},
	}
	if server {
		t.ClientAuth, t.ClientCAs = tls.RequireAndVerifyClientCert, roots
	} else {
		t.ServerName, t.RootCAs = c.PeerName, roots
	}
	return t, nil
}

func exactCourierIdentity(cert *x509.Certificate, name string) bool {
	return cert != nil && len(cert.DNSNames) == 1 && cert.DNSNames[0] == name &&
		len(cert.IPAddresses) == 0 && len(cert.URIs) == 0 && len(cert.EmailAddresses) == 0
}

func privateCourierAddress(addr string) error {
	ap, err := netip.ParseAddrPort(addr)
	if err != nil || ap.Port() < 1024 || ap.Addr().Zone() != "" || !ap.Addr().Unmap().IsPrivate() {
		return errors.New("log checkpoint courier requires an explicit private address and port")
	}
	return nil
}

const logCourierPath = "/v1/checkpoint/"

func courierServer(conf *tls.Config, binding logCheckpointSeedBinding, raw []byte) *http.Server {
	name := logCourierPath + cohortSeedFilename(binding)
	return &http.Server{
		TLSConfig: conf, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 4 * time.Second, WriteTimeout: 5 * time.Second,
		MaxHeaderBytes: 4096, ErrorLog: log.New(io.Discard, "", 0),
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.RequestURI != name || r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Connection", "close")
			_, _ = w.Write(raw)
		}),
	}
}

// ServeKubernetesLogCheckpointCapsule serves one immutable, pre-staged seed.
// It has no Kubernetes authority and cannot grant or restore ownership.
func ServeKubernetesLogCheckpointCapsule(ctx context.Context, directory, address string, credentials LogCheckpointCourierTLS, leaseUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b := handbackBinding(leaseUID, revision, pointer, nodeName, nodeUID)
	if err := b.setScope(scope); err != nil {
		return err
	}
	if err := b.validate(); err != nil {
		return err
	}
	if err := privateCourierAddress(address); err != nil {
		return err
	}
	if err := validateLogCheckpointDirectory(directory); err != nil {
		return err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer root.Close()
	raw, err := readPrivateCohortSeed(root, cohortSeedFilename(b))
	if err != nil {
		return err
	}
	if _, err := decodeCohortSeed(raw, b); err != nil {
		return err
	}
	t, err := credentials.config(true)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer ln.Close()
	server := courierServer(t, b, raw)
	server.SetKeepAlivesEnabled(false)
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	err = server.ServeTLS(netutil.LimitListener(ln, 4), "", "")
	if errors.Is(err, http.ErrServerClosed) && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil
	}
	return err
}

// FetchKubernetesLogCheckpointCapsule copies one exact capsule to a private
// import directory. The separate importer must still prove the live Lease.
func FetchKubernetesLogCheckpointCapsule(ctx context.Context, directory, address string, credentials LogCheckpointCourierTLS, leaseUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	b := handbackBinding(leaseUID, revision, pointer, nodeName, nodeUID)
	if err := b.setScope(scope); err != nil {
		return err
	}
	if err := b.validate(); err != nil {
		return err
	}
	if err := privateCourierAddress(address); err != nil {
		return err
	}
	if err := validateLogCheckpointDirectory(directory); err != nil {
		return err
	}
	t, err := credentials.config(false)
	if err != nil {
		return err
	}
	raw, err := fetchCourierCapsule(ctx, t, b, address)
	if err != nil {
		return err
	}
	return installCourierCapsule(ctx, directory, b, raw)
}

func fetchCourierCapsule(ctx context.Context, t *tls.Config, b logCheckpointSeedBinding, address string) ([]byte, error) {
	transport := &http.Transport{TLSClientConfig: t, DisableKeepAlives: true, DisableCompression: true, TLSHandshakeTimeout: 3 * time.Second}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 6 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+address+logCourierPath+cohortSeedFilename(b), nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New("log checkpoint courier transfer unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/json" ||
		resp.Header.Get("Content-Encoding") != "" || resp.ContentLength > logCheckpointSeedLimit {
		return nil, errors.New("log checkpoint courier response invalid")
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, logCheckpointSeedLimit+1))
	if err != nil || ctx.Err() != nil {
		return nil, errors.New("log checkpoint courier did not return a complete capsule")
	}
	if _, err := decodeCohortSeed(raw, b); err != nil {
		return nil, err
	}
	return raw, nil
}

func installCourierCapsule(ctx context.Context, directory string, b logCheckpointSeedBinding, raw []byte) error {
	if _, err := decodeCohortSeed(raw, b); err != nil {
		return err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	info, err := dir.Stat()
	if err != nil || info.Mode().Perm()&0077 != 0 {
		return errors.New("log checkpoint courier requires a private import directory")
	}
	name := cohortSeedFilename(b)
	unlock, err := (&logCheckpoint{directory: directory}).lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlock()
	if err := checkCohortSeedSlots(root, name); err != nil {
		return err
	}
	const scratch = ".courier.next"
	if err := root.Remove(scratch); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := root.OpenFile(scratch, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(scratch)
	_, err = f.Write(raw)
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close(), ctx.Err()); err != nil {
		return err
	}
	if err := root.Link(scratch, name); errors.Is(err, os.ErrExist) {
		got, err := readPrivateCohortSeed(root, name)
		if err != nil || !bytes.Equal(got, raw) {
			return errors.New("log checkpoint courier will not replace the existing capsule")
		}
	} else if err != nil {
		return err
	}
	if err := root.Remove(scratch); err != nil {
		return err
	}
	return dir.Sync()
}
