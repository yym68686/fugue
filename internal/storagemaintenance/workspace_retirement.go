package storagemaintenance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/objectstorage"
	"fugue/internal/store/contract"
)

type WorkspaceRetirementReader interface {
	DataGCReferenceReader
	ListDataRetirementObjects(context.Context, model.DataWorkspace) ([]contract.DataGCReference, error)
}

type WorkspaceRetirementStore interface {
	WorkspaceRetirementReader
	GetDataWorkspace(string, string, bool) (model.DataWorkspace, error)
	GetDataBackendForUse(string, string, bool) (model.DataBackend, error)
	InspectDataDeletion(model.DataWorkspace, *model.DataSnapshot) ([]contract.DataDeletionBlocker, error)
	ReleaseDataWorkspaceRetirement(model.StorageMaintenanceJob) (model.StorageMaintenanceJob, error)
	FinalizeDataWorkspaceRetirementLocked(model.StorageMaintenanceJob) error
	DataBlobExists(string) bool
	DeleteDataBlobDigest(string) error
	WithDataReferenceLock(context.Context, func() error) (bool, error)
}

// ValidateWorkspaceRetirement checks that every referenced object is eligible for
// safe reclamation before the API persists the retirement intent.
func ValidateWorkspaceRetirement(ctx context.Context, db WorkspaceRetirementReader, ws model.DataWorkspace) error {
	_, err := retirementObjects(ctx, db, ws)
	return err
}

// EstimateWorkspaceRetirement gives a read-only split of unique and shared bytes.
func EstimateWorkspaceRetirement(ctx context.Context, db WorkspaceRetirementReader, ws model.DataWorkspace) (unique, shared int64, err error) {
	objects, err := retirementObjects(ctx, db, ws)
	if err != nil {
		return 0, 0, err
	}
	refsByBackend := map[string]map[string]bool{}
	for _, v := range objects {
		refs, ok := refsByBackend[v.backend.ID]
		if !ok {
			refs, err = DataNamespaceReferences(ctx, db, v.backend, ws.ID)
			if err != nil {
				return 0, 0, err
			}
			refsByBackend[v.backend.ID] = refs
		}
		if refs[v.key] {
			shared += v.size
		} else {
			unique += v.size
		}
	}
	return unique, shared, nil
}

type retirementObject struct {
	backend               model.DataBackend
	key, digest, identity string
	size                  int64
}

func retirementObjects(ctx context.Context, db WorkspaceRetirementReader, ws model.DataWorkspace) ([]retirementObject, error) {
	refs, err := db.ListDataRetirementObjects(ctx, ws)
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
	out := []retirementObject{}
	seen := map[string]bool{}
	for _, ref := range refs {
		id := ref.BackendID
		if id == "" {
			id = db.DefaultDataBackendID()
		}
		b, ok := byID[id]
		if !ok {
			matches := 0
			for _, v := range backends {
				if v.Name == id || v.Slug == model.Slugify(id) {
					b = v
					matches++
				}
			}
			if matches != 1 {
				return nil, fmt.Errorf("retirement backend unavailable; refusing reclamation")
			}
			byID[id] = b
		}
		logical := ref.ObjectKey
		digest := strings.ToLower(strings.TrimSpace(ref.SHA256))
		if decoded, e := hex.DecodeString(digest); e != nil || len(decoded) != 32 {
			return nil, errors.New("invalid retirement content digest; refusing reclamation")
		}
		if logical == "" {
			logical = model.DataObjectKey(digest)
		}
		if logical != model.DataObjectKey(digest) {
			return nil, fmt.Errorf("retirement object outside content-addressed blob namespace")
		}
		key := ref.SHA256
		identity := "local/" + key
		if !objectstorage.SupportsDirectStorage(b) && b.Provider != model.DataBackendProviderFugueManaged {
			return nil, errors.New("backend does not support safe workspace reclamation")
		}
		if objectstorage.SupportsDirectStorage(b) {
			key = objectstorage.PhysicalKey(b.Prefix, logical)
			identity = objectstorage.PhysicalBucket(b) + "/" + key
		}
		if seen[identity] {
			continue
		}
		seen[identity] = true
		out = append(out, retirementObject{backend: b, key: key, digest: ref.SHA256, identity: identity, size: ref.Size})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].identity < out[j].identity })
	return out, nil
}

// One bounded pass. References are checked again under the same fence as
// writers. Shared objects survive; only manifest-derived identities are touched.
func RunWorkspaceRetirement(ctx context.Context, db WorkspaceRetirementStore, j *model.StorageMaintenanceJob) (map[string]any, error) {
	ret := j.WorkspaceRetirement
	if ret == nil {
		return nil, contract.ErrInvalidInput
	}
	result := map[string]any{"physical_reclamation": "confirmed delete acknowledgements only; pre-existing absent objects are not counted"}
	ws, err := db.GetDataWorkspace(j.ScopeID, "", true)
	if errors.Is(err, contract.ErrNotFound) && ret.ReclaimAfter != nil && !time.Now().Before(*ret.ReclaimAfter) {
		ret.Phase = "completed"
		ret.MetadataDeleted = true
		return result, nil
	}
	if err != nil {
		return result, err
	}
	objects, err := retirementObjects(ctx, db, ws)
	if err != nil {
		return result, err
	}
	h := sha256.New()
	for _, v := range objects {
		fmt.Fprintf(h, "%q:%d\n", v.identity, v.size)
	}
	inventoryDigest := fmt.Sprintf("%x", h.Sum(nil))
	if ret.InventoryDigest != "" && ret.InventoryDigest != inventoryDigest {
		return result, errors.New("retirement inventory or backend location changed; refusing reclamation")
	}
	ret.InventoryDigest = inventoryDigest
	if len(ret.BackendIDs) == 0 {
		seen := map[string]bool{}
		for _, v := range objects {
			if !seen[v.backend.ID] {
				ret.BackendIDs = append(ret.BackendIDs, v.backend.ID)
				seen[v.backend.ID] = true
			}
		}
		if !seen[ws.StorageBackendID] {
			ret.BackendIDs = append(ret.BackendIDs, ws.StorageBackendID)
		}
		sort.Strings(ret.BackendIDs)
	}
	if ret.Phase == "evicting" {
		updated, e := db.ReleaseDataWorkspaceRetirement(*j)
		if errors.Is(e, contract.ErrConflict) {
			return result, ErrWorkspaceRetirementPending
		}
		if e != nil {
			return result, e
		}
		*j = updated
		ret = j.WorkspaceRetirement
	}
	if ret.ReclaimAfter == nil {
		return result, contract.ErrInvalidInput
	}
	if time.Now().Before(*ret.ReclaimAfter) {
		return result, ErrWorkspaceRetirementPending
	}
	ret.Phase = "reclaiming"
	if ret.Cursor < 0 || ret.Cursor > len(objects) {
		return result, errors.New("invalid retirement checkpoint")
	}
	end := min(ret.Cursor+10, len(objects))
	clients := map[string]*objectstorage.S3Backend{}
	acquired, err := db.WithDataReferenceLock(ctx, func() error {
		// Detect unexpected state drift rather than excluding a new live target
		// reference just because this job owns the retirement freeze.
		blockers, e := db.InspectDataDeletion(ws, nil)
		if e != nil {
			return e
		}
		for _, b := range blockers {
			if b.Kind != "retirement" {
				return contract.ErrConflict
			}
		}
		refsByBackend := map[string]map[string]bool{}
		for ret.Cursor < end {
			if e := ctx.Err(); e != nil {
				return e
			}
			v := objects[ret.Cursor]
			refs, ok := refsByBackend[v.backend.ID]
			if !ok {
				refs, e = DataNamespaceReferences(ctx, db, v.backend, ws.ID)
				if e != nil {
					return e
				}
				refsByBackend[v.backend.ID] = refs
			}
			if refs[v.key] {
				ret.SharedIndices = append(ret.SharedIndices, ret.Cursor)
				ret.Cursor++
				continue
			}
			if objectstorage.SupportsDirectStorage(v.backend) {
				client := clients[v.backend.ID]
				if client == nil {
					b, e := db.GetDataBackendForUse(v.backend.ID, "", true)
					if e != nil {
						return e
					}
					client, e = objectstorage.NewS3Backend(b)
					if e != nil {
						return e
					}
					clients[b.ID] = client
				}
				logical, ok := client.LogicalObjectKey(v.key)
				if !ok {
					return errors.New("retirement object outside backend namespace")
				}
				before, exists, e := client.HeadObjectInfo(ctx, logical)
				if e != nil {
					return e
				}
				if !exists {
					ret.Cursor++
					continue
				}
				if before.LastModified.IsZero() {
					return errors.New("retirement object timestamp unavailable")
				}
				if after := before.LastModified.Add(contract.DataRetirementGrace); after.After(time.Now()) {
					ret.ReclaimAfter = &after
					ret.Phase = "grace"
					return ErrWorkspaceRetirementPending
				}
				if before.Size != v.size {
					return errors.New("retirement blob size differs from immutable manifest; refusing deletion")
				}
				current, stillExists, e := client.HeadObjectInfo(ctx, logical)
				if e != nil {
					return e
				}
				if !stillExists {
					ret.Cursor++
					continue
				}
				if before.ETag == "" || !DataGCObjectIdentityMatches(before, current) {
					return errors.New("retirement object identity changed before deletion; refusing reclamation")
				}
				if e = client.DeleteObjects(ctx, []string{v.key}); e != nil {
					return e
				}
				_, exists, e = client.HeadObjectInfo(ctx, logical)
				if e != nil {
					return e
				}
				if exists {
					return errors.New("retirement delete not yet confirmed absent")
				}
				ret.DeletedObjects++
				ret.DeletedBytes += before.Size
			} else {
				if db.DataBlobExists(v.digest) {
					if e = db.DeleteDataBlobDigest(v.digest); e != nil {
						return e
					}
					ret.DeletedObjects++
					ret.DeletedBytes += v.size
				}
			}
			ret.Cursor++
		}
		if ret.Cursor == len(objects) {
			// Another retiring workspace may have released its metadata since a
			// previous batch. Revisit formerly shared objects before the last
			// workspace can disappear and strand their namespace.
			for _, index := range ret.SharedIndices {
				if index < 0 || index >= len(objects) {
					return errors.New("invalid shared-object checkpoint")
				}
				v := objects[index]
				refs, ok := refsByBackend[v.backend.ID]
				if !ok {
					refs, e = DataNamespaceReferences(ctx, db, v.backend, ws.ID)
					if e != nil {
						return e
					}
					refsByBackend[v.backend.ID] = refs
				}
				if !refs[v.key] {
					ret.Cursor = min(ret.Cursor, index)
				}
			}
			if ret.Cursor < len(objects) {
				kept := ret.SharedIndices[:0]
				for _, i := range ret.SharedIndices {
					if i < ret.Cursor {
						kept = append(kept, i)
					}
				}
				ret.SharedIndices = kept
			} else {
				if err := db.FinalizeDataWorkspaceRetirementLocked(*j); err != nil {
					return err
				}
				ret.Phase = "completed"
				ret.MetadataDeleted = true
			}
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	if !acquired {
		return result, contract.ErrConflict
	}
	if ret.Cursor < len(objects) {
		return result, ErrWorkspaceRetirementPending
	}
	return result, nil
}
