package api

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/nodefile"
	"fugue/internal/runtime"

	"k8s.io/apimachinery/pkg/util/validation"
)

const appFilesystemReadProjectionVersion = "fugue.app-filesystem-read/v1"

type appFilesystemReadEnrollment struct {
	Target   nodefile.Target `json:"target"`
	Project  string          `json:"project_id"`
	PodName  string          `json:"pod_name"`
	Root     string          `json:"root"`
	MountID  string          `json:"mount_id"`
	Address  string          `json:"address"`
	Audience string          `json:"audience"`
}

type appFilesystemReadEndpoint struct {
	appFilesystemReadEnrollment
	client interface {
		Execute(context.Context, nodefile.FileEnvelope) ([]byte, error)
	}
}

type appFilesystemReader struct {
	keyID       string
	key         ed25519.PrivateKey
	enrollments map[string]appFilesystemReadEndpoint
}

// LoadAppFilesystemReader loads an immutable operator-owned projection. Each
// endpoint also checks the current node-side enrollment and runtime identity.
// A disabled or invalid projection grants no file access.
func LoadAppFilesystemReader(directory string) (*appFilesystemReader, error) {
	if directory == "" {
		return nil, nil
	}
	invalid := errors.New("invalid app filesystem reader projection")
	if !filepath.IsAbs(directory) {
		return nil, invalid
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, invalid
	}
	defer root.Close()
	generation, err := root.Readlink("..data")
	if err != nil || filepath.Base(generation) != generation || !strings.HasPrefix(generation, "..") ||
		generation == ".." || generation == "..data" {
		return nil, invalid
	}
	snapshot, err := root.OpenRoot(generation)
	if err != nil {
		return nil, invalid
	}
	defer snapshot.Close()
	config, err := readFilesystemProjectionFile(snapshot, "enrollments.json", 64<<10)
	if err != nil {
		return nil, invalid
	}
	var projection struct {
		Schema      string                        `json:"schema"`
		KeyID       string                        `json:"key_id"`
		Enrollments []appFilesystemReadEnrollment `json:"enrollments"`
	}
	d := json.NewDecoder(bytes.NewReader(config))
	d.DisallowUnknownFields()
	if d.Decode(&projection) != nil || d.Decode(new(json.RawMessage)) != io.EOF ||
		projection.Schema != appFilesystemReadProjectionVersion || projection.KeyID == "" || len(projection.Enrollments) == 0 {
		return nil, invalid
	}
	key, err := readFilesystemProjectionFile(snapshot, "signing.seed", ed25519.SeedSize)
	if err != nil || len(key) != ed25519.SeedSize {
		return nil, invalid
	}
	ca, err := readFilesystemProjectionFile(snapshot, "ca.crt", 64<<10)
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return nil, invalid
	}
	pemCert, certErr := readFilesystemProjectionFile(snapshot, "tls.crt", 64<<10)
	pemKey, keyErr := readFilesystemProjectionFile(snapshot, "tls.key", 16<<10)
	cert, err := tls.X509KeyPair(pemCert, pemKey)
	if certErr != nil || keyErr != nil || err != nil {
		return nil, invalid
	}
	reader := &appFilesystemReader{
		key: ed25519.NewKeyFromSeed(key), keyID: projection.KeyID,
		enrollments: make(map[string]appFilesystemReadEndpoint, len(projection.Enrollments)),
	}
	for _, e := range projection.Enrollments {
		root, err := model.NormalizeAbsolutePath(e.Root)
		if err != nil || e.Root != root || root == "/" || !fs.ValidPath(strings.TrimPrefix(root, "/")) ||
			strings.ContainsRune(root, '\\') || e.Project == "" || len(validation.IsDNS1123Subdomain(e.PodName)) != 0 ||
			e.Target.Namespace != runtime.NamespaceForTenant(e.Target.TenantID) {
			return nil, invalid
		}
		if _, exists := reader.enrollments[e.Target.AppID]; exists {
			return nil, invalid
		}
		// Validate the binding with the same rules used at dispatch.
		if _, err := reader.sign(e, nodefile.Request{Operation: nodefile.List, Path: ".", Options: nodefile.Options{Depth: 1}}); err != nil {
			return nil, invalid
		}
		client, err := nodefile.NewFileClient(e.Address, e.Audience, &tls.Config{
			RootCAs: roots, Certificates: []tls.Certificate{cert},
		})
		if err != nil {
			return nil, invalid
		}
		reader.enrollments[e.Target.AppID] = appFilesystemReadEndpoint{appFilesystemReadEnrollment: e, client: client}
	}
	if current, err := root.Readlink("..data"); err != nil || current != generation {
		return nil, invalid
	}
	return reader, nil
}

func readFilesystemProjectionFile(snapshot *os.Root, name string, limit int64) ([]byte, error) {
	file, err := snapshot.Open(name)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err == nil && int64(len(raw)) > limit {
		err = errors.New("filesystem projection file exceeds limit")
	}
	return raw, err
}

func (r *appFilesystemReader) sign(e appFilesystemReadEnrollment, request nodefile.Request) ([]byte, error) {
	return nodefile.SignGrant(r.key, r.keyID, e.Audience, nodefile.Binding{
		Target: e.Target, MountID: e.MountID, MountPath: e.Root, PodName: e.PodName, Request: request,
	}, time.Now(), nodefile.MaxGrantLifetime)
}

func filesystemReadRootAllowed(app model.App, root string) bool {
	if filesystemProtectedPath(app, root, true) {
		return false
	}
	if spec := app.Spec.PersistentStorage; spec != nil {
		if _, err := model.NormalizeAppPersistentStorageMode(spec.Mode); err != nil || spec.SharedSubPath != "" {
			return false
		}
		mounts, err := normalizePersistentFilesystemMounts(spec)
		if err != nil {
			return false
		}
		for _, m := range mounts {
			if m.Path == root && !m.Secret && m.Kind == model.AppPersistentStorageMountKindDirectory {
				return true
			}
		}
		return false
	}
	if spec := app.Spec.Workspace; spec != nil {
		mount, err := model.NormalizeAppWorkspaceMountPath(spec.MountPath)
		return err == nil && mount == root
	}
	return false
}

func (s *Server) serveAppFilesystemRead(w http.ResponseWriter, r *http.Request, audit *filesystemAudit, app model.App, operation nodefile.Operation) {
	w.Header().Set("Cache-Control", "no-store")
	reader := s.appFilesystemReader
	p := audit.principal
	if !p.HasScope("app.read") || p.ActorType == model.ActorTypeWorkload &&
		(p.AppID != app.ID || p.TenantID != app.TenantID || p.ProjectID != app.ProjectID) {
		httpx.WriteError(w, http.StatusForbidden, "missing app file read authority")
		return
	}
	if reader == nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, filesystemIsolationUnavailableMessage)
		return
	}
	e, exists := reader.enrollments[app.ID]
	if !exists || e.Target.AppID != app.ID || e.Target.TenantID != app.TenantID || e.Project != app.ProjectID ||
		e.Target.Namespace != runtime.NamespaceForTenant(app.TenantID) ||
		e.Target.ContainerName != runtime.RuntimeResourceName(app.Name) || !filesystemReadRootAllowed(app, e.Root) {
		httpx.WriteError(w, http.StatusServiceUnavailable, filesystemIsolationUnavailableMessage)
		return
	}
	component, err := parseFilesystemComponent(r.URL.Query().Get("component"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if pod := r.URL.Query().Get("pod"); pod != "" && pod != e.PodName {
		httpx.WriteError(w, http.StatusNotFound, "no matching enrolled pod")
		return
	}
	rawPath := r.URL.Query().Get("path")
	if rawPath == "" && operation == nodefile.List {
		rawPath = e.Root
	}
	requestPath, err := model.NormalizeAbsolutePath(rawPath)
	if err != nil || requestPath != rawPath || strings.ContainsAny(rawPath, "\\\x00") {
		httpx.WriteError(w, http.StatusBadRequest, "path must be canonical and absolute")
		return
	}
	audit.setTarget(requestPath)
	if !model.PathWithinBase(e.Root, requestPath) || filesystemProtectedPath(app, requestPath, true) {
		httpx.WriteError(w, http.StatusForbidden, "path is outside enrolled business storage")
		return
	}
	request := nodefile.Request{
		Operation: operation, Path: strings.TrimPrefix(strings.TrimPrefix(requestPath, e.Root), "/"),
	}
	if request.Path == "" {
		request.Path = "."
	}
	switch operation {
	case nodefile.List:
		request.Options.Depth, err = parseFilesystemDepth(r.URL.Query().Get("depth"))
	case nodefile.Read:
		request.Options.ReadMaxBytes, err = parseFilesystemReadMaxBytes(r.URL.Query().Get("max_bytes"))
		if err == nil && (request.Options.ReadMaxBytes > nodefile.MaxWriteBytes || request.Path == ".") {
			err = errors.New("file path and max_bytes of at most 1048576 are required")
		}
	}
	if err != nil || !fs.ValidPath(request.Path) || len(request.Path) > nodefile.MaxPathBytes {
		httpx.WriteError(w, http.StatusBadRequest, "invalid file read parameters")
		return
	}

	if p.ActorType == model.ActorTypeWorkload {
		current, err := s.store.ReadWorkloadIdentity(r.Context(), app.ID)
		if err != nil || current.AppID != p.AppID || current.TenantID != p.TenantID || current.ProjectID != p.ProjectID ||
			current.Generation != p.WorkloadGeneration || current.Mode != p.WorkloadMode {
			httpx.WriteError(w, http.StatusForbidden, "workload identity is no longer active")
			return
		}
	}
	grant, err := reader.sign(e.appFilesystemReadEnrollment, request)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, filesystemIsolationUnavailableMessage)
		return
	}
	out, err := e.client.Execute(r.Context(), nodefile.FileEnvelope{Grant: grant, Request: request})
	if err != nil {
		switch {
		case errors.Is(err, nodefile.ErrUnauthorized):
			httpx.WriteError(w, http.StatusForbidden, "file request denied by the enrolled node")
		case errors.Is(err, nodefile.ErrReadPathNotFound):
			httpx.WriteError(w, http.StatusNotFound, "path not found")
		case errors.Is(err, nodefile.ErrReadPathWrongKind):
			httpx.WriteError(w, http.StatusBadRequest, "path has the wrong kind for this operation")
		default:
			httpx.WriteError(w, http.StatusServiceUnavailable, "enrolled file reader is unavailable")
		}
		return
	}

	result := map[string]any{"pod": e.PodName, "path": requestPath, "workspace_root": e.Root, "component": component}
	if operation == nodefile.List {
		entries, err := filesystemReadEntries(app, requestPath, request.Path, out)
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "invalid directory result from enrolled node")
			return
		}
		result["entries"], result["depth"] = entries, request.Options.Depth
	} else {
		receipt, err := nodefile.DecodeReadReceipt(out, request.Options.ReadMaxBytes)
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "invalid file result from enrolled node")
			return
		}
		result["encoding"], result["content"] = encodeFilesystemContent(receipt.Content)
		result["size"], result["mode"], result["modified_at"] = receipt.Size, receipt.Mode, receipt.ModifiedAt
		result["truncated"] = receipt.Truncated
	}
	httpx.WriteJSON(w, http.StatusOK, result)
}

func filesystemReadEntries(app model.App, absoluteDir, relativeDir string, raw []byte) ([]appFilesystemEntry, error) {
	var records []nodefile.DirectoryEntry
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&records) != nil || d.Decode(new(json.RawMessage)) != io.EOF || records == nil {
		return nil, nodefile.ErrNodeFileUnavailable
	}
	result := make([]appFilesystemEntry, 0, len(records))
	for _, entry := range records {
		if entry.Name == "" || entry.Name == "." || entry.Name == ".." || strings.ContainsAny(entry.Name, "/\\\x00") ||
			entry.Path != path.Join(relativeDir, entry.Name) || entry.Size < 0 || entry.Mode&^0777 != 0 || entry.ModifiedAt.IsZero() {
			return nil, nodefile.ErrNodeFileUnavailable
		}
		absolute := path.Join(absoluteDir, entry.Name)
		if entry.Kind == "symlink" || filesystemProtectedPath(app, absolute, true) {
			continue
		}
		if entry.Kind != "file" && entry.Kind != "dir" {
			return nil, nodefile.ErrNodeFileUnavailable
		}
		result = append(result, appFilesystemEntry{
			Name: entry.Name, Path: absolute, Kind: entry.Kind, Size: entry.Size, Mode: int32(entry.Mode),
			ModifiedAt: entry.ModifiedAt, HasChildren: entry.Kind == "dir",
		})
	}
	return result, nil
}
