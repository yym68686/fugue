package api

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/httpx"
)

// Only public, qualified host packages live in this repository. Neither the
// registry address nor a blob reference is accepted from the HTTP caller.
const hostPackageOrigin = "https://release-origin.fugue-release-origin.svc/v2/platform/edge-host/"
const hostPackageDomain = "fugue.edge-host-publication/v1\n"

var (
	hostPackageCommit     = regexp.MustCompile("^[a-f0-9]{40}$")
	hostPackageKey        = regexp.MustCompile("^sha256:[a-f0-9]{64}$")
	errHostAssetMissing   = errors.New("host release asset not found")
	errHostAssetUntrusted = errors.New("unverified host release")
	hostDownloadSlots     = make(chan struct{}, 2)
	productionHostReader  = sync.OnceValues(newHostReleaseReader)
)

type hostReleaseReader struct {
	client *http.Client
	public ed25519.PublicKey
}

type hostAsset struct {
	Digest string
	Size   int64
}

func newHostReleaseReader() (*hostReleaseReader, error) {
	ca, err := os.ReadFile("/etc/fugue-release/origin.pem")
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errHostAssetUntrusted
	}
	encoded, err := os.ReadFile("/etc/fugue-release/edge-host.der")
	if err != nil {
		return nil, err
	}
	key, err := x509.ParsePKIXPublicKey(encoded)
	if err != nil {
		return nil, err
	}
	public, ok := key.(ed25519.PublicKey)
	if !ok {
		return nil, errHostAssetUntrusted
	}
	tr := &http.Transport{
		TLSClientConfig:    &tls.Config{RootCAs: roots, ServerName: "release-registry.fugue.internal", MinVersion: tls.VersionTLS12},
		DisableCompression: true, MaxIdleConns: 4, IdleConnTimeout: 30 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: 10 * time.Second,
	}
	return &hostReleaseReader{client: &http.Client{Transport: tr, Timeout: 60 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, public: public}, nil
}

func hostAssetLimit(name string) int64 {
	switch name {
	case "edge-host-linux-amd64.tar.gz", "edge-host-linux-arm64.tar.gz":
		return 256 << 20
	case "manifest.json":
		return 1 << 20
	case "haproxy-source.tar.gz":
		return 32 << 20
	}
	return 0
}

func (reader *hostReleaseReader) fetch(ctx context.Context, path string, dst io.Writer, limit int64) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, hostPackageOrigin+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/vnd.oci.image.manifest.v1+json, application/octet-stream")
	resp, err := reader.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound && strings.HasPrefix(path, "manifests/") {
		return errHostAssetMissing
	}
	if resp.StatusCode != http.StatusOK || resp.ContentLength > limit {
		return errHostAssetUntrusted
	}
	n, err := io.Copy(dst, io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return err
	}
	if n < 1 || n > limit {
		return errHostAssetUntrusted
	}
	return nil
}

func (reader *hostReleaseReader) blob(ctx context.Context, d hostAsset, limit int64, dst io.Writer) error {
	if !hostPackageKey.MatchString(d.Digest) || d.Size < 1 || d.Size > limit {
		return errHostAssetUntrusted
	}
	hash := sha256.New()
	if err := reader.fetch(ctx, "blobs/"+d.Digest, io.MultiWriter(hash, dst), d.Size); err != nil {
		return err
	}
	if "sha256:"+hex.EncodeToString(hash.Sum(nil)) != d.Digest {
		return errHostAssetUntrusted
	}
	return nil
}

func (reader *hostReleaseReader) asset(ctx context.Context, revision, name string) (hostAsset, error) {
	var empty hostAsset
	if !hostPackageCommit.MatchString(revision) || hostAssetLimit(name) == 0 {
		return empty, errHostAssetMissing
	}
	var manifest struct {
		SchemaVersion int
		Config        hostAsset
		Layers        []hostAsset
	}
	var envelope struct {
		Statement []byte
		Signature string
	}
	var statement struct {
		Schema   string
		Revision string
		Assets   map[string]hostAsset
	}
	var body bytes.Buffer
	if err := reader.fetch(ctx, "manifests/"+revision, &body, 64<<10); err != nil {
		return empty, err
	}
	if json.Unmarshal(body.Bytes(), &manifest) != nil || manifest.SchemaVersion != 2 {
		return empty, errHostAssetUntrusted
	}
	body.Reset()
	if err := reader.blob(ctx, manifest.Config, 64<<10, &body); err != nil {
		return empty, err
	}
	if int64(body.Len()) != manifest.Config.Size || json.Unmarshal(body.Bytes(), &envelope) != nil {
		return empty, errHostAssetUntrusted
	}
	signature, err := hex.DecodeString(envelope.Signature)
	if err != nil || !ed25519.Verify(reader.public, append([]byte(hostPackageDomain), envelope.Statement...), signature) ||
		json.Unmarshal(envelope.Statement, &statement) != nil || statement.Revision != revision ||
		statement.Schema != "fugue.edge-host-publication/v1" {
		return empty, errHostAssetUntrusted
	}
	d, ok := statement.Assets[name]
	if !ok {
		return empty, errHostAssetMissing
	}
	if !slices.Contains(manifest.Layers, d) {
		return empty, errHostAssetUntrusted
	}
	return d, nil
}

func (s *Server) handleEdgeHostRelease(w http.ResponseWriter, r *http.Request) {
	rev, name := r.PathValue("revision"), r.PathValue("asset")
	if !hostPackageCommit.MatchString(rev) || hostAssetLimit(name) == 0 {
		httpx.WriteError(w, http.StatusNotFound, errHostAssetMissing.Error())
		return
	}
	reader, err := productionHostReader()
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "release reader unavailable")
		return
	}
	reader.serve(w, r, rev, name)
}

func (reader *hostReleaseReader) serve(w http.ResponseWriter, r *http.Request, revision, name string) {
	select {
	case hostDownloadSlots <- struct{}{}:
		defer func() { <-hostDownloadSlots }()
	default:
		httpx.WriteError(w, http.StatusServiceUnavailable, "release reader busy")
		return
	}
	d, err := reader.asset(r.Context(), revision, name)
	if errors.Is(err, errHostAssetMissing) {
		httpx.WriteError(w, http.StatusNotFound, errHostAssetMissing.Error())
		return
	}
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, errHostAssetUntrusted.Error())
		return
	}
	// Validate before committing a 200. Keep the public archive off the heap
	// and remove the directory entry before downloading any untrusted bytes.
	file, err := os.CreateTemp("", "edge-host-*")
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "release storage unavailable")
		return
	}
	defer file.Close()
	if os.Remove(file.Name()) != nil || reader.blob(r.Context(), d, hostAssetLimit(name), file) != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, errHostAssetUntrusted.Error())
		return
	}
	if size, err := file.Seek(0, io.SeekCurrent); err != nil || size != d.Size {
		httpx.WriteError(w, http.StatusServiceUnavailable, errHostAssetUntrusted.Error())
		return
	}
	w.Header().Set("ETag", strconv.Quote(d.Digest))
	w.Header().Set("Cache-Control", "public, max-age=3600, immutable")
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(d.Size, 10))
	w.Header().Set("Content-Disposition", "attachment; filename="+strconv.Quote(name))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = io.Copy(w, io.NewSectionReader(file, 0, d.Size))
}
