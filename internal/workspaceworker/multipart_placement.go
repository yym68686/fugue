package workspaceworker

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"path"
	"strings"
	"unicode/utf8"

	"fugue/internal/model"
	"fugue/internal/objectstorage"
)

// multipartPlacementCommitment binds a logical multipart handle to the
// non-secret routing inputs used by objectstorage.OpenS3. The cleanup credential may be
// rotated or narrower than the upload credential; routing inputs may not.
// This is a location comparison, not a proof of the credential's scope.
func multipartPlacementCommitment(backend model.DataBackend, objectKey string) (string, error) {
	invalid := errors.New("multipart upload placement is not canonical")
	if backend.ID == "" || !objectstorage.SupportsDirectStorage(backend) ||
		backend.Bucket != strings.TrimSpace(backend.Bucket) || backend.Bucket == "" {
		return "", invalid
	}
	prefix := strings.Trim(strings.TrimSpace(backend.Prefix), "/")
	physical := objectstorage.PhysicalKey(prefix, objectKey)
	logical, ok := objectstorage.LogicalKey(prefix, physical)
	if !ok || (prefix != "" && path.Clean(prefix) != prefix) || prefix == "." || prefix == ".." || strings.HasPrefix(prefix, "../") ||
		logical != objectKey || objectKey == "." || objectKey == ".." ||
		strings.HasPrefix(objectKey, "../") || len(objectKey) > 1024 || len(physical) > 1024 || !utf8.ValidString(physical) {
		return "", invalid
	}
	// Use the exact OpenS3 normalization. A future routing change needs a
	// versioned commitment, not reinterpretation of existing records.
	endpoint := strings.TrimRight(strings.TrimSpace(backend.Endpoint), "/")
	region := strings.TrimSpace(backend.Region)
	if region == "" {
		region = "auto"
	}
	if endpoint == "" && strings.TrimSpace(backend.Endpoint) != "" {
		return "", invalid
	}
	if endpoint != "" {
		parsed, err := url.Parse(endpoint)
		if err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.Hostname() == "" ||
			parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || strings.Contains(endpoint, "#") {
			return "", invalid
		}
	}
	fields := [8]string{
		"fugue-multipart-placement-v1", backend.ID, model.NormalizeDataBackendProvider(backend.Provider),
		endpoint, region, backend.Bucket, prefix, physical,
	}
	for _, value := range fields {
		if !utf8.ValidString(value) {
			return "", invalid
		}
	}
	routing, err := json.Marshal(fields)
	if err != nil {
		return "", invalid
	}
	digest := sha256.Sum256(routing)
	return hex.EncodeToString(digest[:]), nil
}
