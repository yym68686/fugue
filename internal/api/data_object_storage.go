package api

import (
	"errors"
	"fmt"
	"strings"

	"fugue/internal/model"
	"fugue/internal/objectstorage"
)

var errDataBackendConfiguration = errors.New("data backend configuration error")

type dataObjectBackend = objectstorage.S3Backend
type dataObjectInfo = objectstorage.ObjectInfo

func newDataObjectBackend(backend model.DataBackend) (*dataObjectBackend, error) {
	return objectstorage.NewS3Backend(backend)
}

func dataBackendSupportsDirectObjectStorage(backend model.DataBackend) bool {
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

func dataBackendUsesManagedBlobAPI(backend model.DataBackend) bool {
	provider := model.NormalizeDataBackendProvider(backend.Provider)
	return provider == model.DataBackendProviderFugueManaged || backend.Capabilities.FugueManagedBlobAPI
}

func dataObjectBackendForTransfer(backend model.DataBackend) (*dataObjectBackend, error) {
	if dataBackendSupportsDirectObjectStorage(backend) {
		return newDataObjectBackend(backend)
	}
	if dataBackendUsesManagedBlobAPI(backend) {
		return nil, nil
	}
	if _, err := newDataObjectBackend(backend); err != nil {
		return nil, fmt.Errorf("%w: %v", errDataBackendConfiguration, err)
	}
	return nil, fmt.Errorf("%w: data backend %s is not configured for direct object storage", errDataBackendConfiguration, backend.Name)
}
