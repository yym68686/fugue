// Package observationdiagnostics provides mutual TLS transport for the two
// Passive ASN diagnostic endpoints. Kubernetes metadata selects the backend,
// but network addresses alone never authenticate it.
package observationdiagnostics

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"fugue/internal/frontnetwork"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	PortName         = "asn-observation"
	WorkerName       = "observation-worker.observation.fugue.internal"
	Front            = "front"
	DNS              = "dns"
	credentialBundle = "credentials.pem"
)

// Endpoint is obtained only after verifying the selected serving Pod and
// Service. The CA must issue the server certificate for this exact Pod UID,
// namespace and role, never a wildcard or a shared fleet identity.
type Endpoint struct {
	Namespace, PodUID, Role, Address string
	Port                             int32
}

// SelectEndpoint uses the dedicated diagnostic port on the selected serving
// container, never a port declared by a sidecar or a caller-provided URL.
func SelectEndpoint(pod corev1.Pod, containerName, role string) (Endpoint, error) {
	result := Endpoint{Namespace: pod.Namespace, PodUID: string(pod.UID), Role: role, Address: pod.Status.PodIP}
	if _, err := serverName(result.Namespace, result.PodUID, role); err != nil || containerName == "" || pod.DeletionTimestamp != nil {
		return Endpoint{}, errors.New("invalid diagnostic Pod identity")
	}
	for _, container := range pod.Spec.Containers {
		for _, port := range container.Ports {
			if port.Name != PortName {
				continue
			}
			if container.Name != containerName || port.Protocol != corev1.ProtocolTCP || port.ContainerPort <= 0 || port.ContainerPort > 65535 || result.Port != 0 {
				return Endpoint{}, errors.New("ambiguous diagnostic endpoint")
			}
			result.Port = port.ContainerPort
		}
	}
	if result.Port == 0 || result.Address == "" {
		return Endpoint{}, errors.New("diagnostic endpoint not declared")
	}
	return result, nil
}

func serverName(namespace, uid, role string) (string, error) {
	if len(validation.IsDNS1123Label(namespace)) != 0 || len(validation.IsDNS1123Label(uid)) != 0 || (role != Front && role != DNS) {
		return "", errors.New("invalid diagnostic backend identity")
	}
	return uid + "." + namespace + "." + role + ".observation.fugue.internal", nil
}

// ServerName is the exact diagnostic identity shared with the certificate issuer.
func ServerName(namespace, uid, role string) (string, error) {
	return serverName(namespace, uid, role)
}

func credentials(directory string) (*x509.CertPool, tls.Certificate, error) {
	return credentialFiles{directory: directory}.load()
}

// An explicit trust file takes precedence over any file in the bundle
// directory. Kubernetes workloads mount it read-only from a public
// ConfigMap; only the renewal helper can write the separate bundle volume.
type credentialFiles struct {
	directory, trustFile string
}

func canonicalAbsolute(path string) bool {
	return filepath.IsAbs(path) && filepath.Clean(path) == path && path != string(filepath.Separator)
}

func (files credentialFiles) validate() bool {
	if !canonicalAbsolute(files.directory) {
		return false
	}
	if files.trustFile == "" {
		return true
	}
	if !canonicalAbsolute(files.trustFile) {
		return false
	}
	relative, err := filepath.Rel(files.directory, files.trustFile)
	return err == nil && strings.HasPrefix(relative, ".."+string(filepath.Separator))
}

func (files credentialFiles) trustPath(directory string) string {
	if files.trustFile != "" {
		return files.trustFile
	}
	return filepath.Join(directory, "ca.crt")
}

func loadRoots(path string) (*x509.CertPool, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, errors.New("diagnostic CA unavailable")
	}
	defer file.Close()
	const maxCA = 32 << 10
	stat, err := file.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Size() > maxCA {
		return nil, errors.New("invalid diagnostic CA")
	}
	caPEM, err := io.ReadAll(io.LimitReader(file, maxCA+1))
	roots := x509.NewCertPool()
	if err != nil || len(caPEM) > maxCA || !roots.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("invalid diagnostic CA")
	}
	return roots, nil
}

func (files credentialFiles) load() (*x509.CertPool, tls.Certificate, error) {
	if !files.validate() {
		return nil, tls.Certificate{}, errors.New("diagnostic credentials not configured")
	}
	directory := files.directory
	// Projected volumes publish an entire generation via the ..data
	// symlink. Resolve it once to avoid mixing CA, cert and key generations.
	if projected, err := filepath.EvalSymlinks(filepath.Join(directory, "..data")); err == nil {
		directory = projected
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, tls.Certificate{}, errors.New("diagnostic credential generation unavailable")
	}
	roots, err := loadRoots(files.trustPath(directory))
	if err != nil {
		return nil, tls.Certificate{}, err
	}
	// The kubelet-style bundle publishes the key and chain in one file.
	// Parsing only that generation also works when the file is replaced
	// atomically outside a projected volume.
	bundle, err := os.ReadFile(filepath.Join(directory, credentialBundle))
	if err != nil {
		return nil, tls.Certificate{}, errors.New("diagnostic certificate unavailable")
	}
	key, chain := pem.Decode(bundle)
	if key == nil || key.Type != "PRIVATE KEY" {
		return nil, tls.Certificate{}, errors.New("invalid diagnostic certificate bundle")
	}
	pair, err := tls.X509KeyPair(chain, pem.EncodeToMemory(key))
	if err != nil {
		return nil, tls.Certificate{}, errors.New("invalid diagnostic certificate bundle")
	}
	return roots, pair, nil
}

// requireExactName disallows wildcard or multiple identity certificates even
// when regular DNS hostname verification would accept them.
func requireExactName(cert *x509.Certificate, name string) error {
	if cert == nil || len(cert.DNSNames) != 1 || cert.DNSNames[0] != name || len(cert.IPAddresses) != 0 || len(cert.URIs) != 0 || len(cert.EmailAddresses) != 0 {
		return errors.New("diagnostic certificate identity mismatch")
	}
	return nil
}

type Client struct {
	files credentialFiles
}

func NewClient(directory string) (*Client, error) {
	return NewClientWithTrust(directory, "")
}

func NewClientWithTrust(directory, trustFile string) (*Client, error) {
	c := &Client{files: credentialFiles{directory, trustFile}}
	if err := c.Ready(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Client) Ready() error {
	_, _, err := c.files.verified(WorkerName, x509.ExtKeyUsageClientAuth)
	return err
}

func verifiedCredentials(directory, name string, usage x509.ExtKeyUsage) (*x509.CertPool, tls.Certificate, error) {
	return credentialFiles{directory: directory}.verified(name, usage)
}

func (files credentialFiles) verified(name string, usage x509.ExtKeyUsage) (*x509.CertPool, tls.Certificate, error) {
	roots, pair, err := files.load()
	if err != nil {
		return nil, tls.Certificate{}, err
	}
	if requireExactName(pair.Leaf, name) != nil {
		return nil, tls.Certificate{}, errors.New("invalid local diagnostic identity")
	}
	intermediates := x509.NewCertPool()
	for _, raw := range pair.Certificate[1:] {
		cert, err := x509.ParseCertificate(raw)
		if err != nil {
			return nil, tls.Certificate{}, errors.New("invalid diagnostic certificate chain")
		}
		intermediates.AddCert(cert)
	}
	if _, err := pair.Leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates, DNSName: name, KeyUsages: []x509.ExtKeyUsage{usage}}); err != nil {
		return nil, tls.Certificate{}, errors.New("diagnostic credential verification failed")
	}
	return roots, pair, nil
}

func (c *Client) ReadFront(ctx context.Context, ep Endpoint, out any) error {
	if ep.Role != Front {
		return errors.New("invalid Front diagnostic target")
	}
	return c.read(ctx, ep, frontnetwork.PassivePath, frontnetwork.PassiveStatsQuery, out, frontnetwork.PassiveResponseLimit)
}

func (c *Client) ReadDNS(ctx context.Context, ep Endpoint, out any) error {
	if ep.Role != DNS {
		return errors.New("invalid DNS diagnostic target")
	}
	return c.read(ctx, ep, "/decisions", "limit=16", out, 8<<20)
}

func (c *Client) read(ctx context.Context, ep Endpoint, path, query string, out any, limit int64) error {
	name, err := serverName(ep.Namespace, ep.PodUID, ep.Role)
	addr, addrErr := netip.ParseAddr(ep.Address)
	if err != nil || addrErr != nil || addr.Zone() != "" || !addr.IsGlobalUnicast() || ep.Port <= 0 || ep.Port > 65535 {
		return errors.New("invalid diagnostic endpoint")
	}
	roots, pair, err := c.files.verified(WorkerName, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return err
	}
	transport := &http.Transport{
		DisableKeepAlives:   true,
		TLSHandshakeTimeout: 3 * time.Second,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{pair}, ServerName: name,
			VerifyConnection: func(cs tls.ConnectionState) error { return requireExactName(cs.PeerCertificates[0], name) }},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	u := url.URL{Scheme: "https", Host: net.JoinHostPort(addr.String(), strconv.Itoa(int(ep.Port))), Path: path, RawQuery: query}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return errors.New("invalid diagnostic request")
	}
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return errors.New("diagnostic transport unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New("diagnostic read rejected")
	}
	bounded := &io.LimitedReader{R: resp.Body, N: limit + 1}
	decoder := json.NewDecoder(bounded)
	decoder.DisallowUnknownFields()
	if decoder.Decode(out) != nil || decoder.Decode(&struct{}{}) != io.EOF || bounded.N == 0 {
		return errors.New("invalid or over-budget diagnostic response")
	}
	return nil
}

// Listen serves exactly one diagnostic method/path/query. The caller owns
// lifecycle; the legacy health listeners are not exposed on this transport.
func Listen(address, directory, namespace, uid, role string, handler http.Handler) (*http.Server, net.Listener, error) {
	return ListenWithTrust(address, directory, "", namespace, uid, role, handler)
}

func ListenWithTrust(address, directory, trustFile, namespace, uid, role string, handler http.Handler) (*http.Server, net.Listener, error) {
	files := credentialFiles{directory, trustFile}
	name, err := serverName(namespace, uid, role)
	if err != nil || handler == nil || address == "" {
		return nil, nil, errors.New("invalid diagnostic listener configuration")
	}
	if !files.validate() {
		return nil, nil, errors.New("diagnostic credentials not configured")
	}
	path, query := frontnetwork.PassivePath, frontnetwork.PassiveStatsQuery
	if role == DNS {
		path, query = "/decisions", "limit=16"
	}
	server := &http.Server{ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, MaxHeaderBytes: 8192,
		TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13, SessionTicketsDisabled: true, ClientAuth: tls.RequireAndVerifyClientCert,
			GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
				roots, pair, err := files.verified(name, x509.ExtKeyUsageServerAuth)
				if err != nil {
					return nil, err
				}
				return &tls.Config{MinVersion: tls.VersionTLS13, SessionTicketsDisabled: true, Certificates: []tls.Certificate{pair}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert,
					VerifyConnection: func(cs tls.ConnectionState) error { return requireExactName(cs.PeerCertificates[0], WorkerName) }}, nil
			}},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != path || r.URL.RawPath != "" || r.URL.RawQuery != query || r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
				http.NotFound(w, r)
				return
			}
			handler.ServeHTTP(w, r)
		}),
	}
	// A certificate may not exist when a replacement Pod starts. The narrow
	// listener refuses every handshake until a valid projection arrives.
	// The serving workload itself need not wait for observation credentials.
	server.SetKeepAlivesEnabled(false)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, nil, errors.New("diagnostic listener unavailable")
	}
	return server, tls.NewListener(listener, server.TLSConfig), nil
}
