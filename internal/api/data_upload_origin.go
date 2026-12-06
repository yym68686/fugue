package api

import (
	"strings"
	"unicode/utf8"

	"fugue/internal/model"
	"fugue/internal/objectstorage"
	"fugue/internal/store"
)

func dataMultipartUploadOrigin(backend model.DataBackend, key, uploadID string) (store.DataMultipartUploadOrigin, bool) {
	// Leave unsupported placements unproven: the foreground transfer keeps its
	// existing behavior, and the independent worker will not abort the handle.
	if uploadID == "" || len(uploadID) > 1024 || !utf8.ValidString(uploadID) || strings.ContainsRune(uploadID, 0) {
		return store.DataMultipartUploadOrigin{}, false
	}
	digest, err := objectstorage.MultipartPlacementCommitment(backend, key)
	if err != nil {
		return store.DataMultipartUploadOrigin{}, false
	}
	return store.DataMultipartUploadOrigin{ObjectKey: key, UploadID: uploadID, PlacementSHA256: digest}, true
}
