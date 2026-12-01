package objectstorage

import (
	"net/url"
	"strings"

	"fugue/internal/model"
)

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
