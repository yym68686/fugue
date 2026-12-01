// Package sharedlocation owns shared runtime inventory selection and reconciliation.
package sharedlocation

import (
	"crypto/sha256"
	"sort"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

type Node struct {
	Name        string
	RuntimeID   string
	SharedPool  bool
	CountryCode string
	Region      string
	StatusRank  int
	CreatedAt   time.Time
	HasPods     bool
}

func Candidate(sharedPool bool, runtimeID string) bool {
	return sharedPool || runtimeID == "" || strings.EqualFold(runtimeID, model.DefaultManagedRuntimeID)
}

func (node Node) labels() map[string]string {
	if node.CountryCode != "" {
		return map[string]string{runtime.LocationCountryCodeLabelKey: node.CountryCode}
	}
	if region := strings.TrimSpace(node.Region); region != "" {
		return map[string]string{runtime.RegionLabelKey: region}
	}
	return nil
}

func Default(nodes []Node) (map[string]string, string, bool) {
	var best Node
	found := false
	for _, node := range nodes {
		if !Candidate(node.SharedPool, node.RuntimeID) || (node.CountryCode == "" && strings.TrimSpace(node.Region) == "") {
			continue
		}
		if !found || prefer(node, best) {
			best, found = node, true
		}
	}
	if !found {
		return nil, "", false
	}
	return best.labels(), strings.TrimSpace(best.Region), true
}

func prefer(left, right Node) bool {
	if left.HasPods != right.HasPods {
		return left.HasPods
	}
	leftHasCountry, rightHasCountry := left.CountryCode != "", right.CountryCode != ""
	if leftHasCountry != rightHasCountry {
		return leftHasCountry
	}
	if left.StatusRank != right.StatusRank {
		return left.StatusRank > right.StatusRank
	}
	if !left.CreatedAt.Equal(right.CreatedAt) {
		return left.CreatedAt.Before(right.CreatedAt)
	}
	return left.Name < right.Name
}

type Writer interface {
	SyncManagedSharedLocationRuntimes([]map[string]string) error
}

// Sync serializes inventory writes and remembers only committed observations.
// Each Sync instance is scoped to one API server and its runtime repository.
type Sync struct {
	mu          sync.Mutex
	lastApplied [sha256.Size]byte
	applied     bool
}

func (syncer *Sync) Apply(nodes []Node, writer Writer) error {
	locations := make([]map[string]string, 0, len(nodes))
	for _, node := range nodes {
		if Candidate(node.SharedPool, node.RuntimeID) {
			if labels := node.labels(); len(labels) != 0 {
				locations = append(locations, labels)
			}
		}
	}
	digest := inventoryDigest(locations)

	syncer.mu.Lock()
	defer syncer.mu.Unlock()
	if syncer.applied && digest == syncer.lastApplied {
		return nil
	}
	if err := writer.SyncManagedSharedLocationRuntimes(locations); err != nil {
		return err
	}
	syncer.lastApplied, syncer.applied = digest, true
	return nil
}

func inventoryDigest(locations []map[string]string) [sha256.Size]byte {
	entries := make([]string, 0, len(locations))
	for _, labels := range locations {
		// Node.labels emits at most one of the two supported labels.
		for key, value := range labels {
			entries = append(entries, key+"="+strings.TrimSpace(value))
		}
	}
	sort.Strings(entries)
	return sha256.Sum256([]byte(strings.Join(entries, "\n")))
}
