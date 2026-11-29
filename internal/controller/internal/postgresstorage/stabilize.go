package postgresstorage

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/api/resource"
)

type Claim struct {
	Capacity, Request, StorageClass string
}

type Reader interface {
	ClusterStorage(context.Context, string, string) (size string, found bool, err error)
	DataClaims(context.Context, string, string) ([]string, error)
	ClaimStorage(context.Context, string, string) (Claim, bool, error)
	AllowsExpansion(context.Context, string) (bool, error)
}

type Stabilizer struct {
	mu      sync.Mutex
	notices map[migrationNotice]struct{}
}

type migrationNotice struct {
	namespace, cluster, claim, recordedSize, liveSize string
}

// PreserveSize returns the live capacity to keep in the desired manifest. An
// empty result leaves the desired manifest unchanged.
func (s *Stabilizer) PreserveSize(ctx context.Context, reader Reader, logger *log.Logger, namespace, cluster, desiredSize string) (string, error) {
	desiredSize = strings.TrimSpace(desiredSize)
	desired, err := resource.ParseQuantity(desiredSize)
	if err != nil {
		return "", nil
	}
	recorded, found, err := reader.ClusterStorage(ctx, namespace, cluster)
	if err != nil {
		return "", fmt.Errorf("read managed postgres cluster %s/%s before storage stabilization: %w", namespace, cluster, err)
	}
	claims, err := reader.DataClaims(ctx, namespace, cluster)
	if err != nil {
		return "", fmt.Errorf("list managed postgres PVCs for %s/%s: %w", namespace, cluster, err)
	}
	for _, claim := range claims {
		preserve, err := claimSizeToPreserve(ctx, reader, namespace, claim, desired)
		if err != nil {
			return "", fmt.Errorf("check managed postgres PVC resize for %s/%s: %w", namespace, claim, err)
		}
		if preserve == "" {
			continue
		}
		if found && storageExceeds(recorded, preserve) {
			s.logMigrationRequired(logger, migrationNotice{namespace, cluster, claim, recorded, preserve})
			return "", nil
		}
		if logger != nil {
			logger.Printf("preserving managed postgres storage size for %s/%s at %s because existing PVC %s cannot be resized in-place to %s",
				namespace, cluster, preserve, claim, desiredSize)
		}
		return preserve, nil
	}
	return "", nil
}

func (s *Stabilizer) logMigrationRequired(logger *log.Logger, notice migrationNotice) {
	if s == nil || logger == nil {
		return
	}
	notice.claim = strings.TrimSpace(notice.claim)
	notice.recordedSize = strings.TrimSpace(notice.recordedSize)
	notice.liveSize = strings.TrimSpace(notice.liveSize)
	s.mu.Lock()
	if s.notices == nil {
		s.notices = make(map[migrationNotice]struct{})
	}
	_, exists := s.notices[notice]
	s.notices[notice] = struct{}{}
	s.mu.Unlock()
	if !exists {
		logger.Printf("managed postgres storage expansion for %s/%s is already recorded at %s but existing PVC %s remains %s on non-expandable storage; explicit data migration is required",
			notice.namespace, notice.cluster, notice.recordedSize, notice.claim, notice.liveSize)
	}
}

func storageExceeds(recorded, desired string) bool {
	current, err := resource.ParseQuantity(strings.TrimSpace(recorded))
	if err != nil {
		return false
	}
	size, err := resource.ParseQuantity(strings.TrimSpace(desired))
	return err == nil && current.Cmp(size) > 0
}

func claimSizeToPreserve(ctx context.Context, reader Reader, namespace, name string, desired resource.Quantity) (string, error) {
	claim, found, err := reader.ClaimStorage(ctx, namespace, name)
	if err != nil || !found {
		return "", err
	}
	currentSize := strings.TrimSpace(claim.Capacity)
	if currentSize == "" {
		currentSize = strings.TrimSpace(claim.Request)
	}
	current, err := resource.ParseQuantity(currentSize)
	if err != nil {
		return "", nil
	}
	comparison := desired.Cmp(current)
	if comparison == 0 {
		return "", nil
	}
	if comparison < 0 {
		return currentSize, nil
	}
	if class := strings.TrimSpace(claim.StorageClass); class != "" {
		expandable, err := reader.AllowsExpansion(ctx, class)
		if err != nil || expandable {
			return "", err
		}
	}
	return currentSize, nil
}
