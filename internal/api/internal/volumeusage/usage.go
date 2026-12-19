package volumeusage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/api/internal/responsecache"
	"fugue/internal/model"
)

const (
	persistentVolumeUsageCacheKey       = "shared"
	persistentVolumeUsageCacheTTL       = 5 * time.Minute
	persistentVolumeUsageCacheMaxStale  = 30 * time.Minute
	persistentVolumeUsageRefreshTimeout = 2 * time.Minute

	persistentVolumeDirectoryPathTimeoutSec = 20
	legacyLocalPathProvisioner              = "rancher.io/local-path"
	legacyLocalPathStorageClass             = "local-path"
	legacyLocalPathSelectedNodeAnnotation   = "local.path.provisioner/selected-node"
	persistentVolumeProvisionerAnnotation   = "pv.kubernetes.io/provisioned-by"
	persistentVolumeStorageAnnotation       = "volume.kubernetes.io/storage-provisioner"
	persistentVolumeBetaStorageAnnotation   = "volume.beta.kubernetes.io/storage-provisioner"
)

type persistentVolumeUsagePolicy struct {
	useKubelet bool
	usedBytes  *int64
	measuredAt time.Time
}

type Policies struct {
	fingerprint string
	strict      bool
	byClaim     map[string]persistentVolumeUsagePolicy
}

type observedPersistentVolumeClaim struct {
	nodes map[string]struct{}
}

type persistentVolumeDirectoryTarget struct {
	claimKey string
	hostPath string
}

type Volume struct {
	Metadata struct {
		Name        string            `json:"name"`
		Annotations map[string]string `json:"annotations"`
	} `json:"metadata"`
	Spec struct {
		ClaimRef *struct {
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
		} `json:"claimRef,omitempty"`
		StorageClassName string `json:"storageClassName,omitempty"`
		Local            *struct {
			Path string `json:"path,omitempty"`
		} `json:"local,omitempty"`
		HostPath *struct {
			Path string `json:"path,omitempty"`
		} `json:"hostPath,omitempty"`
		NFS *struct {
			Server string `json:"server,omitempty"`
			Path   string `json:"path,omitempty"`
		} `json:"nfs,omitempty"`
		CSI *struct {
			Driver           string            `json:"driver,omitempty"`
			VolumeAttributes map[string]string `json:"volumeAttributes,omitempty"`
		} `json:"csi,omitempty"`
	} `json:"spec"`
	Status struct {
		Phase string `json:"phase,omitempty"`
	} `json:"status"`
}

// ObservedClaims is a batch of claim/node observations from managed workloads.
// Once passed to Load, the batch must not be modified.
type ObservedClaims struct {
	byKey map[string]observedPersistentVolumeClaim
}

func (o *ObservedClaims) Add(namespace, name, node string) {
	key := claimKey(namespace, name)
	if key == "" {
		return
	}
	if o.byKey == nil {
		o.byKey = make(map[string]observedPersistentVolumeClaim)
	}
	claim := o.byKey[key]
	if claim.nodes == nil {
		claim.nodes = make(map[string]struct{})
	}
	if node = strings.TrimSpace(node); node != "" {
		claim.nodes[node] = struct{}{}
	}
	o.byKey[key] = claim
}

func claimKey(namespace, name string) string {
	namespace, name = strings.TrimSpace(namespace), strings.TrimSpace(name)
	if namespace == "" || name == "" {
		return ""
	}
	return namespace + "\x00" + name
}

// ForClaim returns either dedicated-filesystem permission or a detached measured
// value. Strict results suppress unknown claims as well as shared filesystems.
func (p Policies) ForClaim(key string) (useKubelet bool, usedBytes *int64) {
	if key == "" {
		return false, nil
	}
	policy, ok := p.byClaim[key]
	if !ok {
		return !p.strict, nil
	}
	return policy.useKubelet, cloneInt64Pointer(policy.usedBytes)
}

// Strict returns a policy that suppresses all unclassified claims.
func Strict() Policies { return Policies{strict: true} }

// Source is scoped to one collection. The adapter owns Kubernetes transport
// and access to the node janitor; the volume domain selects and parses probes.
type Source interface {
	ListVolumes(context.Context) ([]Volume, error)
	RunDirectoryProbe(ctx context.Context, node, script string) ([]byte, error)
	Close()
}

type OpenSource func() (Source, error)
type LogFunc func(string, ...any)

// Loader owns the only mutable policy snapshot and deduplicates refreshes of
// the same set of claims. Policies returned to consumers have no write methods.
type Loader struct{ cache responsecache.Cache[Policies] }

func NewLoader() Loader {
	return Loader{cache: responsecache.New[Policies](persistentVolumeUsageCacheTTL, nil)}
}

func cloneInt64Pointer(value *int64) *int64 {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'"
}

func (l *Loader) Load(ctx context.Context, observed ObservedClaims, open OpenSource, logf LogFunc) (Policies, error) {
	if len(observed.byKey) == 0 {
		return Strict(), nil
	}
	fingerprint := persistentVolumeClaimFingerprint(observed.byKey)

	now := time.Now()
	if entry, ok := l.cache.Entry(persistentVolumeUsageCacheKey); ok &&
		entry.Value.fingerprint == fingerprint {
		if now.Before(entry.ExpiresAt) {
			return entry.Value, nil
		}
		if now.Before(entry.ExpiresAt.Add(persistentVolumeUsageCacheMaxStale)) {
			go func() {
				if _, err := l.refresh(context.Background(), observed, fingerprint, open, logf); err != nil && logf != nil {
					logf("persistent volume usage background refresh error: %v", err)
				}
			}()
			return entry.Value, nil
		}
	}

	return l.refresh(ctx, observed, fingerprint, open, logf)
}

func (l *Loader) refresh(
	ctx context.Context,
	observed ObservedClaims,
	fingerprint string,
	open OpenSource,
	logf LogFunc,
) (Policies, error) {
	cacheGroupKey := persistentVolumeUsageCacheKey + "|" + fingerprint
	return l.cache.Refresh(cacheGroupKey, func() (Policies, error) {
		if entry, ok := l.cache.Entry(persistentVolumeUsageCacheKey); ok &&
			entry.Value.fingerprint == fingerprint && time.Now().Before(entry.ExpiresAt) {
			return entry.Value, nil
		}

		refreshCtx, cancel := context.WithTimeout(contextOrBackground(ctx), persistentVolumeUsageRefreshTimeout)
		defer cancel()
		value, fetchErr := fetch(refreshCtx, observed, fingerprint, open, logf)
		if fetchErr != nil {
			return Policies{}, fetchErr
		}
		if previous, ok := l.cache.Entry(persistentVolumeUsageCacheKey); ok {
			value = mergePersistentVolumeUsagePolicies(value, previous.Value, time.Now())
		}
		l.cache.Set(persistentVolumeUsageCacheKey, value)
		return value, nil
	})
}

func fetch(ctx context.Context, observed ObservedClaims, fingerprint string, open OpenSource, logf LogFunc) (Policies, error) {
	client, err := open()
	if err != nil {
		return Policies{}, err
	}
	defer client.Close()

	volumes, err := client.ListVolumes(ctx)
	if err != nil {
		return Policies{}, fmt.Errorf("list persistent volumes: %w", err)
	}

	policies, targetsByNode := planPersistentVolumeUsagePolicies(observed.byKey, volumes)
	if len(targetsByNode) > 0 {
		measurePersistentVolumeDirectories(ctx, client, targetsByNode, policies, logf)
	}

	return Policies{
		fingerprint: fingerprint,
		strict:      true,
		byClaim:     policies,
	}, nil
}

func persistentVolumeClaimFingerprint(observed map[string]observedPersistentVolumeClaim) string {
	parts := make([]string, 0, len(observed))
	for key, claim := range observed {
		nodes := make([]string, 0, len(claim.nodes))
		for node := range claim.nodes {
			nodes = append(nodes, node)
		}
		sort.Strings(nodes)
		parts = append(parts, key+"@"+strings.Join(nodes, ","))
	}
	sort.Strings(parts)
	sum := sha256.Sum256([]byte(strings.Join(parts, "\n")))
	return hex.EncodeToString(sum[:8])
}

func planPersistentVolumeUsagePolicies(
	observed map[string]observedPersistentVolumeClaim,
	volumes []Volume,
) (map[string]persistentVolumeUsagePolicy, map[string][]persistentVolumeDirectoryTarget) {
	volumesByClaim := make(map[string]Volume, len(volumes))
	for _, volume := range volumes {
		if volume.Spec.ClaimRef == nil || !strings.EqualFold(strings.TrimSpace(volume.Status.Phase), "Bound") {
			continue
		}
		claimKey := claimKey(volume.Spec.ClaimRef.Namespace, volume.Spec.ClaimRef.Name)
		if claimKey == "" {
			continue
		}
		volumesByClaim[claimKey] = volume
	}

	policies := make(map[string]persistentVolumeUsagePolicy, len(observed))
	targetsByNode := make(map[string][]persistentVolumeDirectoryTarget)
	for claimKey, claim := range observed {
		volume, ok := volumesByClaim[claimKey]
		if !ok {
			// Unknown claims are intentionally absent. Strict consumers must not
			// mistake an unclassified filesystem-wide kubelet value for PVC usage.
			continue
		}
		if volume.Spec.StorageClassName == model.AppStorageClassElasticExt4 || volume.Spec.StorageClassName == model.AppStorageClassNodeElastic || volume.Spec.StorageClassName == model.AppStorageClassAccount {
			// Only the project's enforced quota is specific to this claim.
			policies[claimKey] = persistentVolumeUsagePolicy{useKubelet: false}
			continue
		}
		if volume.Spec.NFS != nil {
			// A kubelet statfs call for an unquoted NFS subdirectory generally
			// describes the whole export. Until the backend exposes a per-directory
			// measurement, omit it instead of leaking a shared filesystem total.
			policies[claimKey] = persistentVolumeUsagePolicy{useKubelet: false}
			continue
		}
		if !isDirectoryBackedPersistentVolume(volume) {
			policies[claimKey] = persistentVolumeUsagePolicy{useKubelet: true}
			continue
		}

		// Directory-backed local volumes share a node filesystem and usually do
		// not enforce the PVC's declared capacity. Their kubelet volume stats
		// describe the backing filesystem, not this claim.
		policies[claimKey] = persistentVolumeUsagePolicy{useKubelet: false}
		hostPath, pathOK := persistentVolumeDirectoryPath(volume)
		nodeName := persistentVolumeDirectoryNode(volume, claim)
		if !pathOK || nodeName == "" {
			continue
		}
		targetsByNode[nodeName] = append(targetsByNode[nodeName], persistentVolumeDirectoryTarget{
			claimKey: claimKey,
			hostPath: hostPath,
		})
	}
	for nodeName := range targetsByNode {
		sort.Slice(targetsByNode[nodeName], func(i, j int) bool {
			return targetsByNode[nodeName][i].claimKey < targetsByNode[nodeName][j].claimKey
		})
	}
	return policies, targetsByNode
}

func isLegacyLocalPathPersistentVolume(volume Volume) bool {
	for _, annotation := range []string{
		persistentVolumeProvisionerAnnotation,
		persistentVolumeStorageAnnotation,
		persistentVolumeBetaStorageAnnotation,
	} {
		provisioner := strings.TrimSpace(volume.Metadata.Annotations[annotation])
		if strings.EqualFold(provisioner, legacyLocalPathProvisioner) {
			return true
		}
	}
	return strings.EqualFold(strings.TrimSpace(volume.Spec.StorageClassName), legacyLocalPathStorageClass) &&
		(volume.Spec.Local != nil || volume.Spec.HostPath != nil)
}

func isDirectoryBackedPersistentVolume(volume Volume) bool {
	return isLegacyLocalPathPersistentVolume(volume) || volume.Spec.Local != nil || volume.Spec.HostPath != nil
}

func persistentVolumeDirectoryPath(volume Volume) (string, bool) {
	raw := ""
	if volume.Spec.Local != nil {
		raw = volume.Spec.Local.Path
	} else if volume.Spec.HostPath != nil {
		raw = volume.Spec.HostPath.Path
	}
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.ContainsAny(raw, "\x00\r\n") || !strings.HasPrefix(raw, "/") {
		return "", false
	}
	cleaned := path.Clean(raw)
	if cleaned == "/" || cleaned == "." {
		return "", false
	}
	return cleaned, true
}

func persistentVolumeDirectoryNode(volume Volume, claim observedPersistentVolumeClaim) string {
	selected := strings.TrimSpace(volume.Metadata.Annotations[legacyLocalPathSelectedNodeAnnotation])
	if selected != "" {
		if len(claim.nodes) == 0 {
			return selected
		}
		if _, ok := claim.nodes[selected]; ok {
			return selected
		}
	}
	nodes := make([]string, 0, len(claim.nodes))
	for nodeName := range claim.nodes {
		if strings.TrimSpace(nodeName) != "" {
			nodes = append(nodes, strings.TrimSpace(nodeName))
		}
	}
	sort.Strings(nodes)
	if len(nodes) == 0 {
		return selected
	}
	return nodes[0]
}

func measurePersistentVolumeDirectories(
	ctx context.Context,
	client Source,
	targetsByNode map[string][]persistentVolumeDirectoryTarget,
	policies map[string]persistentVolumeUsagePolicy,
	logf LogFunc,
) {
	type nodeResult struct {
		usage map[string]int64
	}

	results := make(chan nodeResult, len(targetsByNode))
	sem := make(chan struct{}, 3)
	var wg sync.WaitGroup
	for nodeName, targets := range targetsByNode {
		nodeName := nodeName
		targets := append([]persistentVolumeDirectoryTarget(nil), targets...)
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}

			output, err := client.RunDirectoryProbe(ctx, nodeName, buildPersistentVolumeDirectoryUsageScript(targets))
			if err != nil {
				if logf != nil {
					logf("persistent volume directory usage unavailable for node=%s: %v", nodeName, err)
				}
				return
			}
			results <- nodeResult{usage: parsePersistentVolumeDirectoryUsage(output, targets)}
		}()
	}
	wg.Wait()
	close(results)

	for result := range results {
		for claimKey, usedBytes := range result.usage {
			policy, ok := policies[claimKey]
			if !ok || policy.useKubelet {
				continue
			}
			value := usedBytes
			policy.usedBytes = &value
			policy.measuredAt = time.Now().UTC()
			policies[claimKey] = policy
		}
	}
}

func mergePersistentVolumeUsagePolicies(
	current Policies,
	previous Policies,
	now time.Time,
) Policies {
	if current.fingerprint == "" || current.fingerprint != previous.fingerprint || len(previous.byClaim) == 0 {
		return current
	}
	if now.IsZero() {
		now = time.Now()
	}
	for claimKey, policy := range current.byClaim {
		if policy.useKubelet || policy.usedBytes != nil {
			continue
		}
		oldPolicy, ok := previous.byClaim[claimKey]
		if !ok || oldPolicy.useKubelet || oldPolicy.usedBytes == nil || oldPolicy.measuredAt.IsZero() {
			continue
		}
		age := now.Sub(oldPolicy.measuredAt)
		if age < 0 {
			age = 0
		}
		if age > persistentVolumeUsageCacheMaxStale {
			continue
		}
		policy.usedBytes = cloneInt64Pointer(oldPolicy.usedBytes)
		policy.measuredAt = oldPolicy.measuredAt
		current.byClaim[claimKey] = policy
	}
	return current
}

func buildPersistentVolumeDirectoryUsageScript(targets []persistentVolumeDirectoryTarget) string {
	if len(targets) == 0 {
		return ""
	}
	var inner strings.Builder
	inner.WriteString(`set -u
measure() {
  id="$1"
  target="$2"
  raw=""
  if command -v timeout >/dev/null 2>&1; then
    raw="$(timeout --kill-after=5s `)
	inner.WriteString(strconv.Itoa(persistentVolumeDirectoryPathTimeoutSec))
	inner.WriteString(`s du -x -s -B1 -- "$target" 2>/dev/null || true)"
  else
    raw="$(du -x -s -B1 -- "$target" 2>/dev/null || true)"
  fi
  bytes="$(printf '%s\n' "$raw" | awk 'NR == 1 {print $1}')"
  case "$bytes" in
    ''|*[!0-9]*) return 0 ;;
  esac
  printf '%s\t%s\n' "$id" "$bytes"
}
`)
	for index, target := range targets {
		inner.WriteString("measure ")
		inner.WriteString(strconv.Itoa(index))
		inner.WriteByte(' ')
		inner.WriteString(shellQuote(target.hostPath))
		inner.WriteByte('\n')
	}
	return "set -euo pipefail\nchroot /host /bin/sh -lc " + shellQuote(inner.String())
}

func parsePersistentVolumeDirectoryUsage(output []byte, targets []persistentVolumeDirectoryTarget) map[string]int64 {
	usage := make(map[string]int64)
	for _, rawLine := range strings.Split(string(output), "\n") {
		parts := strings.Split(strings.TrimSpace(rawLine), "\t")
		if len(parts) != 2 {
			continue
		}
		index, err := strconv.Atoi(strings.TrimSpace(parts[0]))
		if err != nil || index < 0 || index >= len(targets) {
			continue
		}
		bytes, err := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
		if err != nil || bytes < 0 {
			continue
		}
		claimKey := targets[index].claimKey
		if current, ok := usage[claimKey]; !ok || bytes > current {
			usage[claimKey] = bytes
		}
	}
	return usage
}

func contextOrBackground(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}
