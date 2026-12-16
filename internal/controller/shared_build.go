package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"fugue/internal/controller/internal/githubsync"
	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"fugue/internal/sourceimport"
	"fugue/internal/store"
)

// Scope reuse to one automatic release wave on the active controller. The
// database still owns each operation's artifact. Losing this index only costs
// another build. Never retain credentials, checkouts or deployment settings.
type sharedBuilds struct {
	mu      sync.Mutex
	entries map[sharedBuildKey]*sharedBuild
}
type sharedBuildKey struct {
	tenant, branch, inputs, recipe, repository, registry string
}
type sharedBuild struct {
	ready           chan struct{}
	receipt         model.BuildArtifact
	capacityPending bool
}

const sharedBuildLifetime = 15 * time.Minute

func (b *sharedBuilds) acquire(ctx context.Context, key sharedBuildKey) (*sharedBuild, bool, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		b.mu.Lock()
		if b.entries == nil {
			b.entries = make(map[sharedBuildKey]*sharedBuild)
		}
		for k, entry := range b.entries {
			if at := entry.receipt.VerifiedAt; at != nil && time.Since(*at) >= sharedBuildLifetime {
				delete(b.entries, k)
			}
		}
		entry := b.entries[key]
		if entry == nil {
			if len(b.entries) >= 256 {
				b.mu.Unlock()
				return nil, false, nil
			}
			entry = &sharedBuild{ready: make(chan struct{})}
			b.entries[key] = entry
			b.mu.Unlock()
			return entry, true, nil
		}
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-entry.ready:
			if entry.capacityPending {
				return nil, false, sourceimport.ErrBuilderCapacityPending
			}
			if entry.receipt.VerifiedAt != nil {
				return entry, false, nil
			}
			// The producer failed or was interrupted. Elect one waiting caller.
		}
	}
}

func (b *sharedBuilds) finish(key sharedBuildKey, entry *sharedBuild, a model.BuildArtifact, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err == nil && a.TenantID == key.tenant && a.VerifiedAt != nil && a.Digest != "" && a.CacheEndpoint != "" {
		entry.receipt = a
	} else {
		delete(b.entries, key)
		entry.capacityPending = errors.Is(err, sourceimport.ErrBuilderCapacityPending)
	}
	close(entry.ready)
}

func (b *sharedBuilds) invalidate(key sharedBuildKey, entry *sharedBuild) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.entries[key] == entry {
		delete(b.entries, key)
	}
}

func (s *Service) shareGitHubBuild(op model.Operation) bool {
	return s.imageStoreStrictDistributedMode() && s.verifyDestinationImageCache != nil && githubsync.Requested(op) &&
		op.DesiredSource != nil && model.IsGitHubAppSourceType(op.DesiredSource.Type) && op.DesiredSource.CommitSHA != "" && op.TenantID != "" && op.AppID != "" && op.ID != ""
}

type importArtifacts struct {
	destination importImageDestination
	receipt     model.BuildArtifact
	reusedRef   string
}

// Runtime dependency IDs identify deployed siblings, not image inputs. Retain
// the service, declared dependencies, all user environment values and files.
// Repository + full commit + service also bind the selected Compose declaration.
func sharedImageKey(op model.Operation, policy sourceimport.BuilderPodPolicy, recipe, ref, registry string) (sharedBuildKey, bool) {
	repo, tag, ok := managedImageRepoTarget(ref)
	if !ok || !strings.HasSuffix(tag, "-build-"+op.ID) || recipe == "" {
		return sharedBuildKey{}, false
	}
	spec := *op.DesiredSpec
	spec.ComposeRuntime = nil
	inputs := importBuildReuseFingerprint(*op.DesiredSource, spec, policy)
	return sharedBuildKey{tenant: op.TenantID, branch: op.DesiredSource.RepoBranch, inputs: inputs, recipe: recipe, repository: repo, registry: registry}, inputs != ""
}

func (s *Service) buildOrReuse(ctx context.Context, app model.App, op model.Operation, artifacts *importArtifacts, recipe, ref string, policy sourceimport.BuilderPodPolicy, build func() error) error {
	key, ok := sharedImageKey(op, policy, recipe, ref, artifacts.destination.RegistryPushBase)
	if !ok {
		return build()
	}
	for {
		entry, owner, err := s.sharedBuilds.acquire(ctx, key)
		if err != nil {
			return err
		}
		if entry == nil {
			return build()
		}
		if owner {
			err = build()
			s.sharedBuilds.finish(key, entry, artifacts.receipt, err)
			return err
		}
		target := artifacts.destination
		if target.CacheEndpoint == "" {
			runtimeObj, found := s.runtimeForClusterNode(ctx, entry.receipt.ClusterNodeName)
			if found {
				target = s.importImageDestinationForRuntime(runtimeObj)
			}
		}
		reused, err := s.reuseBuildManifest(ctx, app, op, entry.receipt, ref, target)
		if err != nil {
			return fmt.Errorf("reuse verified build: %w", err)
		}
		if reused {
			artifacts.destination = target
			artifacts.reusedRef = ref
			return nil
		}
		s.sharedBuilds.invalidate(key, entry)
	}
}

// Only a verified same-repository manifest can populate another operation's
// unique tag. Validate the source graph locally before writing, then independently
// verify the new tag before persisting the consumer's own immutable receipt.
func (s *Service) reuseBuildManifest(ctx context.Context, app model.App, op model.Operation, source model.BuildArtifact, ref string, destination importImageDestination) (bool, error) {
	if source.TenantID != app.TenantID || source.OperationID == op.ID || source.VerifiedAt == nil || source.CacheEndpoint != destination.CacheEndpoint || source.ClusterNodeName != destination.Target.ClusterNodeName || source.ImageRef == ref {
		return false, nil
	}
	repo, tag, ok := managedImageRepoTarget(ref)
	sourceRepo, _, sourceOK := managedImageRepoTarget(source.ImageRef)
	if !ok || !sourceOK || repo != sourceRepo || !strings.HasSuffix(tag, "-build-"+op.ID) {
		return false, nil
	}
	call, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	pinned := imageRefWithDigest(source.ImageRef, source.Digest)
	if digest, _, err := s.resolveImportedImageDigestFromDestinationCache(call, pinned, destination); err != nil || digest != source.Digest {
		return false, ctx.Err()
	}
	url := strings.TrimRight(destination.CacheEndpoint, "/") + "/v2/" + repo + "/manifests/"
	client, err := destinationImageCacheClient()
	if err != nil {
		return false, err
	}
	defer client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(call, http.MethodGet, url+source.Digest, nil)
	if err != nil {
		return false, nil
	}
	req.Header.Set("X-Fugue-Image-Cache-Local-Only", "1")
	resp, err := client.Do(req)
	if err != nil {
		return false, ctx.Err()
	}
	defer resp.Body.Close()
	contentType := resp.Header.Get("Content-Type")
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil || resp.StatusCode != http.StatusOK || contentType == "" || fmt.Sprintf("sha256:%x", sha256.Sum256(body)) != source.Digest {
		return false, ctx.Err()
	}
	req, err = http.NewRequestWithContext(call, http.MethodHead, url+tag, nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("X-Fugue-Image-Cache-Local-Only", "1")
	existing, err := client.Do(req)
	if err != nil {
		return false, err
	}
	existing.Body.Close()
	if existing.StatusCode != http.StatusNotFound && (existing.StatusCode != http.StatusOK || existing.Header.Get("Docker-Content-Digest") != source.Digest) {
		return false, fmt.Errorf("cannot establish ownership of build tag (status %d)", existing.StatusCode)
	}
	current, err := s.Store.GetOperation(op.ID)
	if err != nil {
		return false, err
	}
	if !operationexecution.OwnsAttempt(op, current) {
		return false, errOperationNoLongerActive
	}
	a := model.BuildArtifact{TenantID: app.TenantID, AppID: app.ID, OperationID: op.ID, JobName: "image-copy", ImageRef: ref, Digest: source.Digest, CacheEndpoint: destination.CacheEndpoint, ClusterNodeName: destination.Target.ClusterNodeName}
	if _, err := s.Store.SaveBuildArtifact(a); err != nil {
		return false, err
	}
	if existing.StatusCode == http.StatusNotFound {
		req, err = http.NewRequestWithContext(call, http.MethodPut, url+tag, bytes.NewReader(body))
		if err != nil {
			return false, err
		}
		req.Header.Set("Content-Type", contentType)
		put, err := client.Do(req)
		if err != nil {
			return false, err
		}
		put.Body.Close()
		if put.StatusCode != http.StatusCreated {
			return false, fmt.Errorf("publish shared manifest: status %d", put.StatusCode)
		}
	}
	verified, err := s.recordBuildArtifact(call, app, op, a.JobName, ref, true, destination)
	if err != nil {
		return false, err
	}
	if verified.VerifiedAt == nil || verified.Digest != source.Digest {
		return false, store.ErrConflict
	}
	s.recordOperationEvidenceBestEffort(model.OperationEvidence{TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID, OperationID: op.ID,
		Type: "build_image_reused", Source: model.OperationEvidenceSourceImportController, ObservedAt: *verified.VerifiedAt, Severity: model.OperationEvidenceSeverityInfo, Confidence: model.OperationEvidenceConfidenceConfirmed,
		Summary: "Verified image reused for identical build inputs", PayloadVersion: 1, RedactionStatus: model.OperationEvidenceRedactionRedacted,
		Payload: map[string]any{"canonical_digest": verified.Digest, "execution_started": false}})
	return true, nil
}
