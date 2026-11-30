package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"fugue/internal/dataworkspacemigration"
	"fugue/internal/model"
	"fugue/internal/objectstorage"
)

var errDataBackendConfiguration = errors.New("data backend configuration error")

type dataObjectBackend = objectstorage.S3Backend
type dataObjectInfo = objectstorage.ObjectInfo

type dataMigrationObjects struct{ backend *dataObjectBackend }

func openDataMigrationObjects(backend model.DataBackend) (dataworkspacemigration.Objects, error) {
	objects, err := newDataObjectBackend(backend)
	if err != nil {
		return nil, err
	}
	return dataMigrationObjects{backend: objects}, nil
}

func (o dataMigrationObjects) Head(ctx context.Context, key string) (int64, bool, error) {
	info, exists, err := o.backend.HeadObjectInfo(ctx, key)
	return info.Size, exists, err
}

func (o dataMigrationObjects) Get(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	return o.backend.GetObject(ctx, key)
}

func (o dataMigrationObjects) Put(ctx context.Context, key string, body io.Reader, size int64) error {
	return o.backend.PutObject(ctx, key, body, size)
}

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
