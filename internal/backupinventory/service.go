package backupinventory

import (
	"context"
	"time"

	"fugue/internal/backupusage"
	"fugue/internal/backupusage/inventoryscan"
	"fugue/internal/model"
	"fugue/internal/objectstorage"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func New(db inventoryscan.Store, cfg inventoryscan.Config, grace time.Duration) *inventoryscan.Service {
	return inventoryscan.New(db, openBackupInventory, cfg, grace)
}

func NewWorker(db *WorkerStore, cfg inventoryscan.Config, grace time.Duration) *inventoryscan.Service {
	return New(db, cfg, grace)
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
