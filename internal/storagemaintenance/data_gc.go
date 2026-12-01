package storagemaintenance

import (
	"context"
	"errors"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/objectstorage"
	"fugue/internal/store/contract"
)

type DataGCReferenceReader interface {
	ListDataGCReferences(context.Context) ([]contract.DataGCReference, error)
	ListDataBackends(string, bool) ([]model.DataBackend, error)
	DefaultDataBackendID() string
}

type DataGCStore interface {
	DataGCReferenceReader
	GetDataBackendForUse(string, string, bool) (model.DataBackend, error)
	ListDataMigrationSourceIDs(context.Context, string) ([]string, error)
	ListDataBlobDigests() ([]model.DataGCSweepCandidate, error)
	DeleteDataBlobDigest(string) error
	WithDataReferenceLock(context.Context, func() error) (bool, error)
}

// S3 LIST timestamps can include milliseconds while HEAD uses HTTP-date,
// whose precision is one second. Only relax that precision check when an
// unchanged ETag and size independently bind the object identity.
func DataGCObjectIdentityMatches(listed, current objectstorage.ObjectInfo) bool {
	if listed.Size != current.Size || listed.LastModified.IsZero() || current.LastModified.IsZero() ||
		(listed.ETag != "" && listed.ETag != current.ETag) {
		return false
	}
	if listed.LastModified.Equal(current.LastModified) {
		return true
	}
	return listed.ETag != "" && listed.ETag == current.ETag &&
		listed.LastModified.Truncate(time.Second).Equal(current.LastModified.Truncate(time.Second))
}

// The backend id and provider label are not physical namespace identities.
// Compare bucket locations and physical keys, including overlapping prefixes.
func DataNamespaceReferences(ctx context.Context, db DataGCReferenceReader, backend model.DataBackend, exceptWorkspace string) (map[string]bool, error) {
	refs, err := db.ListDataGCReferences(ctx)
	if err != nil {
		return nil, err
	}
	backends, err := db.ListDataBackends("", true)
	if err != nil {
		return nil, err
	}
	byID := map[string]model.DataBackend{}
	for _, b := range backends {
		byID[b.ID] = b
	}
	out := map[string]bool{}
	for _, ref := range refs {
		if exceptWorkspace != "" && ref.WorkspaceID == exceptWorkspace {
			continue
		}
		backendID := ref.BackendID
		if backendID == "" {
			backendID = db.DefaultDataBackendID()
		}
		b, ok := byID[backendID]
		if !ok {
			// Older workspace rows can retain a backend name/slug. Resolve the
			// public identity only when the global inventory is unambiguous.
			matches := 0
			for _, candidate := range backends {
				if candidate.Name == backendID || candidate.Slug == model.Slugify(backendID) {
					b = candidate
					matches++
				}
			}
			if matches != 1 {
				return nil, errors.New("reference backend is unavailable; refusing data GC")
			}
			byID[backendID] = b
		}
		digest := strings.ToLower(strings.TrimSpace(ref.SHA256))
		if !objectstorage.SupportsDirectStorage(backend) {
			if !objectstorage.SupportsDirectStorage(b) {
				out[digest] = true
			}
			continue
		}
		// Different endpoint aliases can expose the same S3/R2 bucket. A
		// same-named bucket on an unrelated provider can only over-protect here;
		// treating an alias as unrelated could destroy a live reference.
		if !objectstorage.SupportsDirectStorage(b) || b.Bucket != backend.Bucket {
			continue
		}
		key := ref.ObjectKey
		if key == "" {
			key = model.DataObjectKey(digest)
		}
		out[objectstorage.PhysicalKey(b.Prefix, key)] = true
	}
	return out, nil
}

func SweepDataNamespaceGC(ctx context.Context, db DataGCStore, workspace model.DataWorkspace, days int, dryRun bool) (model.DataGCSweepResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if days <= 0 {
		days = 7
	}
	cutoff := time.Now().UTC().Add(-time.Duration(days) * 24 * time.Hour)
	backend, err := db.GetDataBackendForUse(workspace.StorageBackendID, workspace.TenantID, true)
	if err != nil {
		return model.DataGCSweepResult{}, err
	}
	result := model.DataGCSweepResult{WorkspaceID: workspace.ID, BackendID: backend.ID, DryRun: dryRun, RetentionDays: days, Cutoff: cutoff, Candidates: []model.DataGCSweepCandidate{}}
	// Include completed migration sources; deduplicate physical namespaces.
	targets := []model.DataBackend{backend}
	sources, err := db.ListDataMigrationSourceIDs(ctx, workspace.ID)
	if err != nil {
		return result, err
	}
	for _, source := range sources {
		b, e := db.GetDataBackendForUse(source, workspace.TenantID, true)
		if e != nil {
			return result, e
		}
		targets = append(targets, b)
	}
	seen := map[string]bool{}
	for _, b := range targets {
		direct := objectstorage.SupportsDirectStorage(b)
		identity := "local"
		if direct {
			identity = objectstorage.PhysicalBucket(b) + "/" + strings.Trim(b.Prefix, "/")
		}
		if seen[identity] {
			continue
		}
		seen[identity] = true
		var objects *objectstorage.S3Backend
		inventory := []objectstorage.ObjectInfo{}
		if direct {
			objects, err = objectstorage.NewS3Backend(b)
			if err != nil {
				return result, err
			}
			inventory, err = objects.ListObjects(ctx, "blobs/sha256/")
		} else {
			var blobs []model.DataGCSweepCandidate
			blobs, err = db.ListDataBlobDigests()
			for _, v := range blobs {
				inventory = append(inventory, objectstorage.ObjectInfo{Key: v.Key, Size: v.Size, LastModified: v.LastModified})
			}
		}
		if err != nil {
			return result, err
		}
		result.Scanned += len(inventory)
		refs, e := DataNamespaceReferences(ctx, db, b, "")
		if e != nil {
			return result, e
		}
		candidates := inventory[:0]
		for _, v := range inventory {
			if !refs[v.Key] && !v.LastModified.IsZero() && !v.LastModified.After(cutoff) {
				candidates = append(candidates, v)
			}
		}
		inventory = candidates
		// Inventory may be slow. Fence reference mutations only during the final
		// reference query and deletion, with a bounded number of objects per lock.
		for start := 0; start < len(inventory); start += 100 {
			end := start + 100
			if end > len(inventory) {
				end = len(inventory)
			}
			acquired, e := db.WithDataReferenceLock(ctx, func() error {
				refs, e := DataNamespaceReferences(ctx, db, b, "")
				if e != nil {
					return e
				}
				for _, v := range inventory[start:end] {
					if refs[v.Key] || v.LastModified.IsZero() || v.LastModified.After(cutoff) {
						continue
					}
					reason := "unreferenced"
					if b.ID != backend.ID {
						reason = "old-backend-unreferenced"
					}
					candidate := model.DataGCSweepCandidate{Key: v.Key, Size: v.Size, LastModified: v.LastModified, Reason: reason}
					if !dryRun {
						if objects != nil {
							logical, ok := objects.LogicalObjectKey(v.Key)
							if !ok {
								return errors.New("GC object outside backend namespace")
							}
							current, exists, e := objects.HeadObjectInfo(ctx, logical)
							if e != nil {
								return e
							}
							if !exists || !DataGCObjectIdentityMatches(v, current) {
								continue
							}
							if e = objects.DeleteObjects(ctx, []string{v.Key}); e != nil {
								return e
							}
						} else if e := db.DeleteDataBlobDigest(v.Key); e != nil {
							return e
						}
						result.Deleted++
						result.DeletedBytes += v.Size
					}
					result.Candidates = append(result.Candidates, candidate)
				}
				return nil
			})
			if e != nil {
				return result, e
			}
			if !acquired {
				return result, contract.ErrConflict
			}
		}
	}
	return result, nil
}
