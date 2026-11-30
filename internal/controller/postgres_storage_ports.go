package controller

import (
	"context"
	"fmt"
	"log"
	"strings"

	"fugue/internal/controller/internal/postgresstorage"
	"fugue/internal/runtime"
)

type postgresStorageReader struct{ client *kubeClient }

func (r postgresStorageReader) ClusterStorage(ctx context.Context, namespace, name string) (string, bool, error) {
	cluster, found, err := r.client.getCloudNativePGCluster(ctx, namespace, name)
	return cluster.Spec.Storage.Size, found, err
}

func (r postgresStorageReader) DataClaims(ctx context.Context, namespace, cluster string) ([]string, error) {
	return r.client.listPersistentVolumeClaimNamesByLabel(ctx, namespace, "cnpg.io/cluster="+cluster+",cnpg.io/pvcRole=PG_DATA")
}

func (r postgresStorageReader) ClaimStorage(ctx context.Context, namespace, name string) (postgresstorage.Claim, bool, error) {
	claim, found, err := r.client.getPersistentVolumeClaim(ctx, namespace, name)
	return postgresstorage.Claim{
		Capacity:     claim.Status.Capacity["storage"],
		Request:      claim.Spec.Resources.Requests["storage"],
		StorageClass: claim.Spec.StorageClassName,
	}, found, err
}

func (r postgresStorageReader) AllowsExpansion(ctx context.Context, class string) (bool, error) {
	storageClass, found, err := r.client.getStorageClass(ctx, class)
	if err != nil || !found || storageClass.AllowVolumeExpansion == nil {
		return false, err
	}
	return *storageClass.AllowVolumeExpansion, nil
}

func (s *Service) stabilizeManagedPostgresStorageSpecs(ctx context.Context, client *kubeClient, defaultNamespace string, desiredObjects []map[string]any) (bool, error) {
	var policy *postgresstorage.Stabilizer
	var logger *log.Logger
	if s != nil {
		policy, logger = &s.postgresStorage, s.Logger
	}
	stabilized := false
	for _, obj := range desiredObjects {
		if strings.TrimSpace(objectStringField(obj, "apiVersion")) != runtime.CloudNativePGAPIVersion ||
			strings.TrimSpace(objectStringField(obj, "kind")) != runtime.CloudNativePGClusterKind {
			continue
		}
		name, namespace := objectNameAndNamespace(defaultNamespace, obj)
		if strings.TrimSpace(name) == "" {
			continue
		}
		spec, _ := obj["spec"].(map[string]any)
		storage, _ := spec["storage"].(map[string]any)
		desiredSize, _ := storage["size"].(string)
		preserveSize, err := policy.PreserveSize(ctx, postgresStorageReader{client}, logger, namespace, name, desiredSize)
		if err != nil {
			return false, err
		}
		if preserveSize != "" {
			storage["size"] = preserveSize
			stabilized = true
		}
	}
	return stabilized, nil
}

func (s *Service) prepareManagedPostgresInPlaceStorageExpansionForDesiredObjects(
	ctx context.Context,
	client *kubeClient,
	defaultNamespace string,
	desiredObjects []map[string]any,
) error {
	for _, obj := range desiredObjects {
		if strings.TrimSpace(objectStringField(obj, "apiVersion")) != runtime.CloudNativePGAPIVersion ||
			strings.TrimSpace(objectStringField(obj, "kind")) != runtime.CloudNativePGClusterKind {
			continue
		}
		name, namespace := objectNameAndNamespace(defaultNamespace, obj)
		if strings.TrimSpace(name) == "" {
			continue
		}
		spec, _ := obj["spec"].(map[string]any)
		storage, _ := spec["storage"].(map[string]any)
		if spec == nil || storage == nil {
			continue
		}
		storageSize, _ := storage["size"].(string)
		storageClassName, _ := storage["storageClass"].(string)
		target := managedPostgresStorageTarget{
			StorageClassName: strings.TrimSpace(storageClassName),
			StorageSize:      strings.TrimSpace(storageSize),
		}
		if target.isZero() {
			continue
		}
		if err := s.prepareManagedPostgresInPlaceStorageExpansion(ctx, client, namespace, name, target); err != nil {
			return fmt.Errorf("prepare managed postgres in-place storage expansion for %s/%s: %w", namespace, name, err)
		}
	}
	return nil
}
