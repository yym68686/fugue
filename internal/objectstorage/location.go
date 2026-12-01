package objectstorage

import (
	"net/url"
	"strings"

	"fugue/internal/model"
)

// SupportsDirectStorage reports whether the backend addresses an S3-style
// bucket rather than the managed blob service.
func SupportsDirectStorage(backend model.DataBackend) bool {
	if strings.TrimSpace(backend.Bucket) == "" {
		return false
	}
	switch model.NormalizeDataBackendProvider(backend.Provider) {
	case model.DataBackendProviderCloudflareR2, model.DataBackendProviderBackblazeB2, model.DataBackendProviderS3, model.DataBackendProviderMinIO:
		return true
	default:
		return backend.Capabilities.S3Compatible
	}
}

// PhysicalBucket returns the identity used to group backends that address the
// same object-store bucket, without their independent object key prefixes.
func PhysicalBucket(backend model.DataBackend) string {
	endpoint := strings.TrimRight(strings.ToLower(backend.Endpoint), "/")
	if endpoint == "" {
		endpoint = "https://s3.amazonaws.com"
	}
	if u, err := url.Parse(endpoint); err == nil {
		endpoint = strings.ToLower(u.Scheme+"://"+u.Host) + strings.TrimRight(u.EscapedPath(), "/")
	}
	return endpoint + "/" + backend.Bucket
}
