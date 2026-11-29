package backupinventory

import (
	"context"
	"crypto/sha256"
	"time"

	"fugue/internal/backupusage"
	"fugue/internal/backupusage/inventoryscan"
	"fugue/internal/model"
	"fugue/internal/objectstorage"
	"fugue/internal/store"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func New(db *store.Store, cfg inventoryscan.Config, grace time.Duration) *inventoryscan.Service {
	source := inventoryStore{inventoryReader: inventoryReader{db: db}, checkpoints: db.BackupInventoryCheckpointWriter()}
	return inventoryscan.New(source, openBackupInventory, cfg, grace)
}

func NewReader(db *store.Store, cfg inventoryscan.Config) *inventoryscan.Reader {
	return inventoryscan.NewReader(inventoryReader{db: db}, cfg)
}

func NewWorker(db *WorkerStore, cfg inventoryscan.Config, grace time.Duration) *inventoryscan.Service {
	return inventoryscan.New(db, openBackupInventory, cfg, grace)
}

// VerifyWorkerBackends observes one bounded page per backend during standby.
// It neither initializes nor advances any checkpoint.
func VerifyWorkerBackends(ctx context.Context, db *WorkerStore) (int, error) {
	backends, err := db.Backends()
	if err != nil {
		return 0, err
	}
	for _, backend := range backends {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		backend, err = db.BackendForInventory(backend.ID)
		if err != nil {
			return 0, err
		}
		config, client, err := objectstorage.OpenS3(model.BackupBackendAsDataBackend(backend))
		if err != nil {
			return 0, err
		}
		probe, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err = client.ListObjectsV2(probe, &s3.ListObjectsV2Input{
			Bucket: aws.String(config.Bucket), Prefix: aws.String(objectstorage.PhysicalKey(config.Prefix, "")), MaxKeys: aws.Int32(1),
		})
		cancel()
		if err != nil {
			return 0, err
		}
	}
	return len(backends), nil
}

type inventoryReader struct {
	db *store.Store
}

func (s inventoryReader) Backends() ([]model.BackupBackend, error) {
	return s.db.ListBackupBackends("", true)
}

func (s inventoryReader) BackendForInventory(id string) (model.BackupBackend, error) {
	return s.db.GetBackupBackendForUse(id, "", true)
}

func (s inventoryReader) ReadPages(ctx context.Context, key [sha256.Size]byte) (inventoryscan.Pages, []byte, error) {
	pages, raw, err := s.db.ReadBackupInventoryCheckpoint(ctx, key)
	return inventoryscan.Pages{Metadata: pages.Metadata, Pages: pages.Pages}, raw, err
}

type inventoryStore struct {
	inventoryReader
	checkpoints store.BackupInventoryCheckpoints
}

func (s inventoryStore) Artifacts() ([]model.BackupArtifact, error) {
	records, err := s.db.ListBackupUsageArtifacts("", true)
	if err != nil {
		return nil, err
	}
	artifacts := make([]model.BackupArtifact, len(records))
	for i, record := range records {
		artifacts[i] = record.Artifact
	}
	return artifacts, nil
}

func (s inventoryStore) UpdatePages(ctx context.Context, key [sha256.Size]byte, update func(inventoryscan.Pages, []byte) (inventoryscan.Pages, error), legacy func([]byte) ([]byte, error)) (bool, error) {
	return s.checkpoints.Update(ctx, key, func(pages store.ObservationPages, raw []byte) (store.ObservationPages, error) {
		result, err := update(inventoryscan.Pages{Metadata: pages.Metadata, Pages: pages.Pages}, raw)
		return store.ObservationPages{Metadata: result.Metadata, Pages: result.Pages}, err
	}, legacy)
}

func openBackupInventory(record model.BackupBackend) (inventoryscan.ObjectReader, error) {
	backend, client, err := objectstorage.OpenS3(model.BackupBackendAsDataBackend(record))
	if err != nil {
		return inventoryscan.ObjectReader{}, err
	}
	return inventoryscan.ObjectReader{
		Namespace: backupusage.NamespaceOf(backend),
		ListPage: func(ctx context.Context, cursor string) (inventoryscan.Page, error) {
			var token *string
			if cursor != "" {
				token = aws.String(cursor)
			}
			response, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
				Bucket: aws.String(backend.Bucket), Prefix: aws.String(objectstorage.PhysicalKey(backend.Prefix, "")),
				ContinuationToken: token, MaxKeys: aws.Int32(1000),
			})
			if err != nil {
				return inventoryscan.Page{}, err
			}
			page := inventoryscan.Page{Cursor: aws.ToString(response.NextContinuationToken), More: aws.ToBool(response.IsTruncated)}
			page.Objects = make([]backupusage.InventoryObject, 0, len(response.Contents))
			for _, o := range response.Contents {
				page.Objects = append(page.Objects, backupusage.InventoryObject{
					Key: aws.ToString(o.Key), Size: aws.ToInt64(o.Size), LastModified: aws.ToTime(o.LastModified),
				})
			}
			return page, nil
		},
	}, nil
}
