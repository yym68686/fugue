package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/runtime"

	"k8s.io/apimachinery/pkg/api/resource"
)

type kubeObjectList struct {
	Items    []map[string]any `json:"items"`
	Metadata struct {
		Continue string `json:"continue"`
	} `json:"metadata"`
}

type kubeDeployment struct {
	Metadata struct {
		UID               string                   `json:"uid,omitempty"`
		Name              string                   `json:"name"`
		Namespace         string                   `json:"namespace,omitempty"`
		ResourceVersion   string                   `json:"resourceVersion,omitempty"`
		Generation        int64                    `json:"generation,omitempty"`
		DeletionTimestamp string                   `json:"deletionTimestamp,omitempty"`
		Annotations       map[string]string        `json:"annotations,omitempty"`
		OwnerReferences   []runtime.OwnerReference `json:"ownerReferences,omitempty"`
	} `json:"metadata"`
	Spec struct {
		Replicas *int `json:"replicas,omitempty"`
		Strategy struct {
			Type          string `json:"type,omitempty"`
			RollingUpdate struct {
				MaxUnavailable any `json:"maxUnavailable,omitempty"`
				MaxSurge       any `json:"maxSurge,omitempty"`
			} `json:"rollingUpdate,omitempty"`
		} `json:"strategy,omitempty"`
		Template struct {
			Metadata struct {
				Labels      map[string]string `json:"labels,omitempty"`
				Annotations map[string]string `json:"annotations,omitempty"`
			} `json:"metadata,omitempty"`
			Spec struct {
				Containers                    []kubeContainerSpec  `json:"containers,omitempty"`
				InitContainers                []kubeContainerSpec  `json:"initContainers,omitempty"`
				NodeSelector                  map[string]string    `json:"nodeSelector,omitempty"`
				TerminationGracePeriodSeconds *int64               `json:"terminationGracePeriodSeconds,omitempty"`
				ShareProcessNamespace         *bool                `json:"shareProcessNamespace,omitempty"`
				Tolerations                   []runtime.Toleration `json:"tolerations,omitempty"`
			} `json:"spec,omitempty"`
		} `json:"template,omitempty"`
	} `json:"spec"`
	Status struct {
		ObservedGeneration  int64                         `json:"observedGeneration,omitempty"`
		Replicas            int                           `json:"replicas,omitempty"`
		UpdatedReplicas     int                           `json:"updatedReplicas,omitempty"`
		ReadyReplicas       int                           `json:"readyReplicas,omitempty"`
		AvailableReplicas   int                           `json:"availableReplicas,omitempty"`
		UnavailableReplicas int                           `json:"unavailableReplicas,omitempty"`
		Conditions          []runtime.ManagedAppCondition `json:"conditions,omitempty"`
	} `json:"status"`
}

type kubeReplicaSetList struct {
	Items []kubeReplicaSet `json:"items"`
}

type kubeReplicaSet struct {
	Metadata struct {
		Name              string            `json:"name"`
		Namespace         string            `json:"namespace,omitempty"`
		CreationTimestamp time.Time         `json:"creationTimestamp,omitempty"`
		Annotations       map[string]string `json:"annotations,omitempty"`
		Labels            map[string]string `json:"labels,omitempty"`
	} `json:"metadata"`
	Status struct {
		Replicas          int `json:"replicas,omitempty"`
		ReadyReplicas     int `json:"readyReplicas,omitempty"`
		AvailableReplicas int `json:"availableReplicas,omitempty"`
	} `json:"status,omitempty"`
}

type kubeEndpointSliceList struct {
	Items []kubeEndpointSlice `json:"items"`
}

type kubeEndpointSlice struct {
	Metadata struct {
		Name   string            `json:"name"`
		Labels map[string]string `json:"labels,omitempty"`
	} `json:"metadata"`
	Endpoints []kubeEndpoint `json:"endpoints,omitempty"`
}

type kubeEndpoint struct {
	Addresses  []string `json:"addresses,omitempty"`
	Conditions struct {
		Ready       *bool `json:"ready,omitempty"`
		Serving     *bool `json:"serving,omitempty"`
		Terminating *bool `json:"terminating,omitempty"`
	} `json:"conditions,omitempty"`
}

type kubeEndpoints struct {
	Subsets []struct {
		Addresses []struct {
			IP string `json:"ip,omitempty"`
		} `json:"addresses,omitempty"`
		NotReadyAddresses []struct {
			IP string `json:"ip,omitempty"`
		} `json:"notReadyAddresses,omitempty"`
	} `json:"subsets,omitempty"`
}

type kubeCloudNativePGCluster struct {
	Metadata struct {
		Namespace         string            `json:"namespace,omitempty"`
		Name              string            `json:"name"`
		UID               string            `json:"uid,omitempty"`
		ResourceVersion   string            `json:"resourceVersion,omitempty"`
		Generation        int64             `json:"generation,omitempty"`
		Annotations       map[string]string `json:"annotations,omitempty"`
		Labels            map[string]string `json:"labels,omitempty"`
		CreationTimestamp string            `json:"creationTimestamp,omitempty"`
		DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
		OwnerReferences   []struct {
			APIVersion string `json:"apiVersion,omitempty"`
			Kind       string `json:"kind,omitempty"`
			Name       string `json:"name,omitempty"`
			UID        string `json:"uid,omitempty"`
		} `json:"ownerReferences,omitempty"`
	} `json:"metadata"`
	Spec struct {
		Instances int                      `json:"instances,omitempty"`
		Affinity  map[string]any           `json:"affinity,omitempty"`
		Resources kubeResourceRequirements `json:"resources,omitempty"`
		Managed   struct {
			Roles []struct {
				Name           string `json:"name"`
				PasswordSecret struct {
					Name string `json:"name"`
				} `json:"passwordSecret"`
			} `json:"roles"`
		} `json:"managed"`
		Storage struct {
			Size         string `json:"size,omitempty"`
			StorageClass string `json:"storageClass,omitempty"`
		} `json:"storage,omitempty"`
	} `json:"spec"`
	Status struct {
		Phase                  string   `json:"phase,omitempty"`
		PhaseReason            string   `json:"phaseReason,omitempty"`
		Instances              int      `json:"instances,omitempty"`
		ReadyInstances         int      `json:"readyInstances,omitempty"`
		DanglingPVC            []string `json:"danglingPVC,omitempty"`
		CurrentPrimary         string   `json:"currentPrimary,omitempty"`
		TargetPrimary          string   `json:"targetPrimary,omitempty"`
		TargetPrimaryTimestamp string   `json:"targetPrimaryTimestamp,omitempty"`
		SystemID               string   `json:"systemID,omitempty"`
		ManagedRolesStatus     struct {
			PasswordStatus map[string]struct {
				ResourceVersion string `json:"resourceVersion"`
			} `json:"passwordStatus"`
		} `json:"managedRolesStatus"`
		SecretsResourceVersion struct {
			ManagedRoleSecretVersion map[string]string `json:"managedRoleSecretVersion"`
		} `json:"secretsResourceVersion"`
		Conditions []runtime.ManagedAppCondition `json:"conditions,omitempty"`
	} `json:"status"`
}

type kubeWatchTarget struct {
	apiPath         string
	fieldSelector   string
	resourceVersion string
}

type kubeWatchEvent struct {
	Type   string          `json:"type"`
	Object json.RawMessage `json:"object,omitempty"`
}

const (
	kubernetesApplyMaxAttempts = 4
	kubernetesApplyBaseDelay   = 250 * time.Millisecond
)

var retryableKubernetesApplySignals = []string{
	"status=429",
	"status=500",
	"status=502",
	"status=503",
	"status=504",
	"failed calling webhook",
	"internal error occurred",
	"eof",
	"i/o timeout",
	"timeout awaiting response headers",
	"tls handshake timeout",
	"connection reset by peer",
	"connection refused",
	"server closed idle connection",
	"http2: client connection lost",
	"transport is closing",
	"too many requests",
	"service unavailable",
	"gateway timeout",
}

type kubeWriteStats struct {
	mu     sync.Mutex
	counts map[string]int
}

type skipExistingCloudNativePGWritesContextKey struct{}
type forceExistingCloudNativePGWritesContextKey struct{}

func withSkipExistingCloudNativePGWrites(ctx context.Context) context.Context {
	return context.WithValue(ctx, skipExistingCloudNativePGWritesContextKey{}, true)
}

func withoutSkipExistingCloudNativePGWrites(ctx context.Context) context.Context {
	return context.WithValue(ctx, skipExistingCloudNativePGWritesContextKey{}, false)
}

func skipExistingCloudNativePGWrites(ctx context.Context) bool {
	value, _ := ctx.Value(skipExistingCloudNativePGWritesContextKey{}).(bool)
	return value
}

func withForceExistingCloudNativePGWrites(ctx context.Context) context.Context {
	ctx = withoutSkipExistingCloudNativePGWrites(ctx)
	return context.WithValue(ctx, forceExistingCloudNativePGWritesContextKey{}, true)
}

func forceExistingCloudNativePGWrites(ctx context.Context) bool {
	value, _ := ctx.Value(forceExistingCloudNativePGWritesContextKey{}).(bool)
	return value
}

func (s *kubeWriteStats) record(action string, obj map[string]any) {
	if s == nil {
		return
	}
	action = strings.TrimSpace(action)
	if action == "" {
		return
	}
	key := action + ":" + kubeObjectKindKey(obj)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.counts == nil {
		s.counts = make(map[string]int)
	}
	s.counts[key]++
}

func (s *kubeWriteStats) reset() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counts = nil
}

func (s *kubeWriteStats) summary() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.counts) == 0 {
		return ""
	}
	keys := make([]string, 0, len(s.counts))
	for key := range s.counts {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		action, kind, _ := strings.Cut(key, ":")
		parts = append(parts, fmt.Sprintf("%s[%s]=%d", action, kind, s.counts[key]))
	}
	return strings.Join(parts, " ")
}

func kubeObjectKindKey(obj map[string]any) string {
	apiVersion := strings.TrimSpace(objectStringField(obj, "apiVersion"))
	kind := strings.TrimSpace(objectStringField(obj, "kind"))
	if apiVersion == "" {
		apiVersion = "unknown"
	}
	if kind == "" {
		kind = "unknown"
	}
	return apiVersion + "/" + kind
}

func (c *kubeClient) applyObject(ctx context.Context, obj map[string]any, out any) error {
	if postgresCredentialSecret(obj) {
		return c.applyPostgresCredentialSecret(ctx, obj, out)
	}
	normalizeDeploymentStrategyForApply(obj)
	apiPath, err := runtime.ObjectAPIPath(c.namespace, obj)
	if err != nil {
		return err
	}
	if action, skip, err := c.shouldSkipApply(ctx, apiPath, obj); err != nil {
		return err
	} else if skip {
		c.recordWrite(ctx, action, obj)
		return nil
	}
	c.recordWrite(ctx, "apply_attempted", obj)
	if err := c.applyObjectAtPathWithRetry(ctx, apiPath, obj, out); err == nil {
		return nil
	} else if shouldRetryDeploymentAfterStaleAppFilesVolumeMounts(obj, err) {
		if deploymentRequiresZeroDowntimeForApply(ctx, obj) {
			return fmt.Errorf("refusing destructive deployment volume repair because zero downtime is required: %w", err)
		}
		name, namespace := objectNameAndNamespace(c.namespace, obj)
		if cleanupErr := c.removeDeploymentVolumeReferencesByName(ctx, namespace, name, runtime.AppFilesVolumeName); cleanupErr != nil {
			return fmt.Errorf("remove stale app file volume references after deployment apply failure: %w (original apply error: %v)", cleanupErr, err)
		}
		if retryErr := c.applyObjectAtPathWithRetry(ctx, apiPath, obj, out); retryErr != nil {
			return fmt.Errorf("%w (after removing stale app file volume references)", retryErr)
		}
		return nil
	} else if !shouldRecreateDeploymentAfterImmutableSelector(obj, err) {
		return err
	} else {
		if preserved, preserveErr := c.preserveMovedProjectDeploymentSelector(ctx, apiPath, obj); preserveErr != nil {
			return fmt.Errorf("read live deployment after immutable selector apply failure: %w (original apply error: %v)", preserveErr, err)
		} else if preserved {
			return c.applyObjectAtPathWithRetry(ctx, apiPath, obj, out)
		}
		if deploymentRequiresZeroDowntimeForApply(ctx, obj) {
			return fmt.Errorf("refusing deployment delete/recreate after immutable selector failure because zero downtime is required: %w", err)
		}
		name, namespace := objectNameAndNamespace(c.namespace, obj)
		if err := c.deleteDeployment(ctx, namespace, name); err != nil {
			return fmt.Errorf("delete deployment %s/%s after immutable selector apply failure: %w", namespace, name, err)
		}
		if err := c.waitForDeploymentDeleted(ctx, namespace, name); err != nil {
			return fmt.Errorf("wait for deployment %s/%s deletion after immutable selector apply failure: %w", namespace, name, err)
		}
		return c.applyObjectAtPathWithRetry(ctx, apiPath, obj, out)
	}
}

func (c *kubeClient) shouldSkipApply(ctx context.Context, apiPath string, obj map[string]any) (string, bool, error) {
	if canObserveManagedAppChild(ctx, obj) {
		scope := managedAppWriteObservation(ctx)
		var current map[string]any
		var found bool
		var err error
		if observed, ok := scope.preflightDeployments.LoadAndDelete(apiPath); ok {
			current, found = observed.(map[string]any), true
		} else {
			current, found, err = c.getRawObject(ctx, apiPath)
		}
		if err != nil || !found {
			return "", false, err
		}
		preserveMovedProjectDeploymentSelectorFromLive(current, obj)
		if managedAppChildApplyAlreadyDone(current, obj) {
			scope.unchanged.Store(apiPath, current)
			return "apply_skipped_noop", true, nil
		}
		scope.unchanged.Delete(apiPath)
		return "", false, nil
	}
	if !guardKubernetesNoopObject(obj) {
		return "", false, nil
	}
	current, found, err := c.getRawObject(ctx, apiPath)
	if err != nil || !found {
		return "", false, err
	}
	if cloudNativePGObject(obj) && coldFencedSource(current) {
		return "apply_skipped_cold_fenced_source", true, nil
	}
	if cloudNativePGObject(obj) && objectStringField(objectMapField(objectMapField(current, "metadata"), "annotations"), postgresStageWitnessAnnotation) != "" {
		// Ordinary applies must not undo the staged placement while a
		// join still owns (or could provision) storage on its destination.
		return "apply_skipped_postgres_placement_unsettled", true, nil
	}
	if cloudNativePGObject(obj) {
		preserveColdMigrationAnnotation(current, obj)
		preserveRetiredPostgresReplicaAffinity(current, obj)
	}
	preservePostgresBootstrap(current, obj)
	if cloudNativePGObject(obj) && skipExistingCloudNativePGWrites(ctx) {
		return "apply_skipped_existing", true, nil
	}
	preserveCloudNativePGResizePolicy(current, obj)
	preserveCloudNativePGDefaultedImage(current, obj)
	if desiredObjectAlreadyApplied(current, obj) {
		return "apply_skipped_noop", true, nil
	}
	return "", false, nil
}

func (c *kubeClient) applyObjectAtPathWithRetry(ctx context.Context, apiPath string, obj map[string]any, out any) error {
	var lastErr error
	for attempt := 1; attempt <= kubernetesApplyMaxAttempts; attempt++ {
		if ctx.Err() != nil {
			if lastErr != nil {
				return lastErr
			}
			return ctx.Err()
		}
		err := c.applyObjectAtPath(ctx, apiPath, obj, out)
		if err == nil {
			return nil
		}
		lastErr = err
		if attempt >= kubernetesApplyMaxAttempts || !shouldRetryKubernetesApplyError(err) {
			break
		}
		timer := time.NewTimer(kubernetesApplyRetryDelay(attempt))
		select {
		case <-ctx.Done():
			timer.Stop()
			return lastErr
		case <-timer.C:
		}
	}
	return lastErr
}

func (c *kubeClient) getRawObject(ctx context.Context, apiPath string) (map[string]any, bool, error) {
	var raw map[string]any
	status, err := c.doJSON(ctx, http.MethodGet, apiPath, nil, &raw)
	if err != nil {
		if status == http.StatusNotFound {
			return nil, false, nil
		}
		return nil, false, err
	}
	return raw, true, nil
}

func guardKubernetesNoopObject(obj map[string]any) bool {
	if _, ok := obj["spec"]; !ok {
		return false
	}
	apiVersion := strings.TrimSpace(objectStringField(obj, "apiVersion"))
	kind := strings.TrimSpace(objectStringField(obj, "kind"))
	return (apiVersion == runtime.CloudNativePGAPIVersion && kind == runtime.CloudNativePGClusterKind) ||
		(apiVersion == runtime.ManagedAppAPIVersion && kind == runtime.ManagedAppKind)
}

func cloudNativePGObject(obj map[string]any) bool {
	return strings.TrimSpace(objectStringField(obj, "apiVersion")) == runtime.CloudNativePGAPIVersion &&
		strings.TrimSpace(objectStringField(obj, "kind")) == runtime.CloudNativePGClusterKind
}

// The renderer does not own CNPG's in-use resize policy. Replacing the whole
// spec without carrying this observed field resets it to the webhook default
// and can unexpectedly expand a migration source volume.
func preserveCloudNativePGResizePolicy(current, desired map[string]any) {
	if !cloudNativePGObject(desired) {
		return
	}
	currentSpec, _ := current["spec"].(map[string]any)
	desiredSpec, _ := desired["spec"].(map[string]any)
	currentStorage, _ := currentSpec["storage"].(map[string]any)
	desiredStorage, _ := desiredSpec["storage"].(map[string]any)
	if desiredStorage == nil {
		return
	}
	if _, explicit := desiredStorage["resizeInUseVolumes"]; explicit {
		return
	}
	if value, present := currentStorage["resizeInUseVolumes"]; present {
		desiredStorage["resizeInUseVolumes"] = value
	}
}

// An omitted image means "use the platform default when creating a database",
// not "upgrade this existing database whenever that default changes". CNPG's
// admission webhook persists its choice in imageName. Preserve that persisted
// choice on later SSA and full-spec updates unless the user supplies an image.
func preserveCloudNativePGDefaultedImage(current, desired map[string]any) {
	if !cloudNativePGObject(desired) {
		return
	}
	desiredSpec := objectMapField(desired, "spec")
	if desiredSpec == nil || desiredSpec["imageCatalogRef"] != nil {
		return
	}
	if strings.TrimSpace(objectStringField(desiredSpec, "imageName")) != "" {
		return
	}
	if image := strings.TrimSpace(objectStringField(objectMapField(current, "spec"), "imageName")); image != "" {
		desiredSpec["imageName"] = image
	} else if catalog := objectMapField(objectMapField(current, "spec"), "imageCatalogRef"); catalog != nil {
		// An operator-managed catalog is also a persisted image selection,
		// not an invitation to switch the database to the new image default.
		desiredSpec["imageCatalogRef"] = cloneKubeMap(catalog)
	}
}

func desiredObjectAlreadyApplied(current, desired map[string]any) bool {
	if current == nil || desired == nil {
		return false
	}
	if !desiredSpecAlreadyApplied(current, desired) {
		return false
	}
	if !desiredMetadataAlreadyApplied(current, desired) {
		return false
	}
	return true
}

func desiredSpecAlreadyApplied(current, desired map[string]any) bool {
	desiredSpec, ok := desired["spec"]
	if !ok {
		return true
	}
	currentSpec, ok := current["spec"]
	if !ok {
		return false
	}
	if cloudNativePGObject(desired) {
		return desiredCloudNativePGSpecAlreadyApplied(currentSpec, desiredSpec)
	}
	return normalizedKubeValueEqual(currentSpec, desiredSpec)
}

func desiredCloudNativePGSpecAlreadyApplied(current, desired any) bool {
	currentMap := normalizeKubeMap(current)
	desiredMap := normalizeKubeMap(desired)
	if desiredMap == nil || currentMap == nil {
		return normalizedKubeValueEqual(current, desired)
	}
	for key, desiredValue := range desiredMap {
		currentValue, ok := currentMap[key]
		if !ok || !desiredKubeValueSubset(key, currentValue, desiredValue) {
			return false
		}
	}
	for _, key := range []string{"affinity", "imageName", "resources"} {
		if _, desiredKeepsKey := desiredMap[key]; !desiredKeepsKey {
			if _, currentHasKey := currentMap[key]; currentHasKey {
				return false
			}
		}
	}
	currentStorage := normalizeKubeMap(currentMap["storage"])
	desiredStorage := normalizeKubeMap(desiredMap["storage"])
	if desiredStorage != nil {
		if _, desiredKeepsStorageClass := desiredStorage["storageClass"]; !desiredKeepsStorageClass {
			if _, currentHasStorageClass := currentStorage["storageClass"]; currentHasStorageClass {
				return false
			}
		}
	}
	return true
}

func desiredKubeValueSubset(path string, current, desired any) bool {
	normalizedDesired := normalizeKubeValue(desired)
	normalizedCurrent := normalizeKubeValue(current)
	desiredMap, desiredIsMap := normalizedDesired.(map[string]any)
	if !desiredIsMap {
		if kubeQuantityPath(path) && kubeQuantityValueEqual(normalizedCurrent, normalizedDesired) {
			return true
		}
		return reflect.DeepEqual(normalizedCurrent, normalizedDesired)
	}
	currentMap, currentIsMap := normalizedCurrent.(map[string]any)
	if !currentIsMap {
		return false
	}
	for key, desiredValue := range desiredMap {
		currentValue, ok := currentMap[key]
		if !ok || !desiredKubeValueSubset(joinKubePath(path, key), currentValue, desiredValue) {
			return false
		}
	}
	return true
}

func joinKubePath(parent, key string) string {
	key = strings.TrimSpace(key)
	if parent == "" {
		return key
	}
	if key == "" {
		return parent
	}
	return parent + "." + key
}

func kubeQuantityPath(path string) bool {
	switch path {
	case "resources.requests.cpu",
		"resources.requests.memory",
		"resources.limits.cpu",
		"resources.limits.memory",
		"storage.size":
		return true
	default:
		return false
	}
}

func kubeQuantityValueEqual(current, desired any) bool {
	currentValue, currentOK := current.(string)
	desiredValue, desiredOK := desired.(string)
	if !currentOK || !desiredOK {
		return false
	}
	currentQuantity, err := resource.ParseQuantity(strings.TrimSpace(currentValue))
	if err != nil {
		return false
	}
	desiredQuantity, err := resource.ParseQuantity(strings.TrimSpace(desiredValue))
	if err != nil {
		return false
	}
	return currentQuantity.Cmp(desiredQuantity) == 0
}

func canonicalKubeQuantity(value string) (string, bool) {
	quantity, err := resource.ParseQuantity(value)
	if err != nil {
		return "", false
	}
	canonical := quantity.AsDec().String()
	if strings.Contains(canonical, ".") {
		canonical = strings.TrimRight(strings.TrimRight(canonical, "0"), ".")
	}
	return canonical, true
}

func desiredMetadataAlreadyApplied(current, desired map[string]any) bool {
	desiredMetadata := objectMapField(desired, "metadata")
	if len(desiredMetadata) == 0 {
		return true
	}
	currentMetadata := objectMapField(current, "metadata")
	if len(currentMetadata) == 0 {
		return false
	}
	if !desiredStringMapSubset(currentMetadata["labels"], desiredMetadata["labels"]) {
		return false
	}
	if !desiredStringMapSubset(currentMetadata["annotations"], desiredMetadata["annotations"]) {
		return false
	}
	if cloudNativePGReconcileAnnotationNeedsRemoval(currentMetadata["annotations"], desiredMetadata["annotations"]) {
		return false
	}
	if desiredOwnerRefs, ok := desiredMetadata["ownerReferences"]; ok {
		currentOwnerRefs, ok := currentMetadata["ownerReferences"]
		if !ok || !normalizedKubeValueEqual(currentOwnerRefs, desiredOwnerRefs) {
			return false
		}
	}
	return true
}

func cloudNativePGReconcileAnnotationNeedsRemoval(current, desired any) bool {
	currentAnnotations := normalizeKubeStringMap(current)
	if _, ok := currentAnnotations[runtime.CloudNativePGReconcilePodSpecAnno]; !ok {
		return false
	}
	desiredAnnotations := normalizeKubeStringMap(desired)
	_, desiredKeepsHold := desiredAnnotations[runtime.CloudNativePGReconcilePodSpecAnno]
	return !desiredKeepsHold
}

func desiredStringMapSubset(current, desired any) bool {
	desiredMap := normalizeKubeStringMap(desired)
	if len(desiredMap) == 0 {
		return true
	}
	currentMap := normalizeKubeStringMap(current)
	for key, desiredValue := range desiredMap {
		if currentMap[key] != desiredValue {
			return false
		}
	}
	return true
}

func normalizeKubeStringMap(value any) map[string]string {
	if value == nil {
		return nil
	}
	switch typed := value.(type) {
	case map[string]string:
		out := make(map[string]string, len(typed))
		for key, val := range typed {
			out[key] = val
		}
		return out
	case map[string]any:
		out := make(map[string]string, len(typed))
		for key, val := range typed {
			out[key] = fmt.Sprint(val)
		}
		return out
	default:
		return nil
	}
}

func normalizeKubeMap(value any) map[string]any {
	if value == nil {
		return nil
	}
	normalized, ok := normalizeKubeValue(value).(map[string]any)
	if !ok {
		return nil
	}
	return normalized
}

func normalizedKubeValueEqual(left, right any) bool {
	return reflect.DeepEqual(normalizeKubeValue(left), normalizeKubeValue(right))
}

func normalizeKubeValue(value any) any {
	data, err := json.Marshal(value)
	if err != nil {
		return value
	}
	var out any
	if err := json.Unmarshal(data, &out); err != nil {
		return value
	}
	return out
}

func (c *kubeClient) applyObjectAtPath(ctx context.Context, apiPath string, obj map[string]any, out any) error {
	query := url.Values{}
	query.Set("fieldManager", runtime.FugueLabelManagedByValue)
	query.Set("force", "true")
	if encoded := query.Encode(); encoded != "" {
		apiPath += "?" + encoded
	}
	_, err := c.doRequest(ctx, http.MethodPatch, apiPath, "application/apply-patch+yaml", obj, out)
	return err
}

func shouldRetryKubernetesApplyError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(strings.TrimSpace(err.Error()))
	if message == "" {
		return false
	}
	for _, signal := range retryableKubernetesApplySignals {
		if strings.Contains(message, signal) {
			return true
		}
	}
	return false
}

func kubernetesApplyRetryDelay(attempt int) time.Duration {
	if attempt <= 1 {
		return kubernetesApplyBaseDelay
	}
	return time.Duration(attempt) * kubernetesApplyBaseDelay
}

func (c *kubeClient) waitForDeploymentDeleted(ctx context.Context, namespace, name string) error {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	for {
		_, found, err := c.getDeployment(ctx, namespace, name)
		if err != nil {
			return err
		}
		if !found {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (c *kubeClient) applyObjects(ctx context.Context, objects []map[string]any) error {
	if len(objects) == 0 {
		return nil
	}
	if err := c.preflightPostgresCredentialSecrets(ctx, objects); err != nil {
		return err
	}
	if err := c.prepareAppServiceWorkloads(ctx, objects); err != nil {
		return err
	}

	objectsByPhase := make(map[int][]map[string]any)
	phases := make([]int, 0)
	for _, obj := range objects {
		phase := kubeApplyPhase(obj)
		if _, ok := objectsByPhase[phase]; !ok {
			phases = append(phases, phase)
		}
		objectsByPhase[phase] = append(objectsByPhase[phase], obj)
	}
	sort.Ints(phases)

	for _, phase := range phases {
		if err := c.applyObjectBatch(ctx, objectsByPhase[phase]); err != nil {
			return err
		}
	}
	return nil
}

func (c *kubeClient) applyObjectBatch(ctx context.Context, objects []map[string]any) error {
	if len(objects) == 0 {
		return nil
	}
	limit := c.applyConcurrency
	if limit <= 0 {
		limit = 1
	}
	if limit > len(objects) {
		limit = len(objects)
	}
	if limit <= 1 {
		for _, obj := range objects {
			if err := c.applyObject(ctx, obj, nil); err != nil {
				return err
			}
		}
		return nil
	}

	batchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	var firstErr error
	var once sync.Once
launch:
	for _, obj := range objects {
		select {
		case <-batchCtx.Done():
			break launch
		case sem <- struct{}{}:
		}
		wg.Add(1)
		obj := obj
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if err := c.applyObject(batchCtx, obj, nil); err != nil {
				once.Do(func() {
					firstErr = err
					cancel()
				})
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func kubeApplyPhase(obj map[string]any) int {
	apiVersion, _ := obj["apiVersion"].(string)
	kind, _ := obj["kind"].(string)
	switch {
	case apiVersion == "v1" && kind == "Namespace":
		return 0
	case apiVersion == runtime.ManagedAppAPIVersion && kind == runtime.ManagedAppKind:
		return 1
	case apiVersion == "v1" && (kind == "Secret" || kind == "PersistentVolumeClaim" || kind == "Service"):
		return 1
	case apiVersion == runtime.KubernetesRBACAPIVersion && kind == "Role":
		return 1
	case apiVersion == runtime.VolSyncAPIVersion && kind == runtime.VolSyncReplicationDestinationKind:
		return 1
	case apiVersion == runtime.CloudNativePGAPIVersion && kind == runtime.CloudNativePGClusterKind:
		return 2
	case apiVersion == runtime.KubernetesRBACAPIVersion && kind == "RoleBinding":
		return 2
	case apiVersion == runtime.VolSyncAPIVersion && kind == runtime.VolSyncReplicationSourceKind:
		return 2
	case apiVersion == "apps/v1" && kind == "Deployment":
		return 3
	default:
		return 2
	}
}

func (c *kubeClient) getManagedApp(ctx context.Context, namespace, name string) (runtime.ManagedAppObject, bool, error) {
	var raw map[string]any
	status, err := c.doJSON(ctx, http.MethodGet, managedAppAPIPath(namespace, name), nil, &raw)
	if err != nil {
		if status == http.StatusNotFound {
			return runtime.ManagedAppObject{}, false, nil
		}
		return runtime.ManagedAppObject{}, false, err
	}
	managed, err := runtime.ManagedAppObjectFromMap(raw)
	if err != nil {
		return runtime.ManagedAppObject{}, false, err
	}
	return managed, true, nil
}

func (c *kubeClient) deleteManagedApp(ctx context.Context, namespace, name string) error {
	_, err := c.doRequest(ctx, http.MethodDelete, managedAppAPIPath(namespace, name), "", nil, nil)
	if err != nil {
		if strings.Contains(err.Error(), "status=404") {
			return nil
		}
		return err
	}
	return nil
}

func (c *kubeClient) replaceObjectSpec(ctx context.Context, obj map[string]any) error {
	if obj == nil {
		return nil
	}
	spec, ok := obj["spec"]
	if !ok {
		return nil
	}
	normalizeDeploymentStrategyForApply(obj)
	spec = obj["spec"]
	apiPath, err := runtime.ObjectAPIPath(c.namespace, obj)
	if err != nil {
		return err
	}
	if canObserveManagedAppChild(ctx, obj) && isDeploymentObject(obj) {
		if live, ok := managedAppWriteObservation(ctx).unchanged.LoadAndDelete(apiPath); ok &&
			managedAppChildSpecEqual(live.(map[string]any), obj) {
			c.recordWrite(ctx, "replace_spec_skipped_noop", obj)
			return nil
		}
		current, found, err := c.getRawObject(ctx, apiPath)
		if err != nil {
			return err
		}
		if found {
			preserveMovedProjectDeploymentSelectorFromLive(current, obj)
			if managedAppChildSpecEqual(current, obj) {
				c.recordWrite(ctx, "replace_spec_skipped_noop", obj)
				return nil
			}
		}
	} else if guardKubernetesNoopObject(obj) {
		current, found, err := c.getRawObject(ctx, apiPath)
		if err != nil {
			return err
		}
		if found {
			if cloudNativePGObject(obj) && coldFencedSource(current) {
				return nil
			}
			if cloudNativePGObject(obj) && skipExistingCloudNativePGWrites(ctx) {
				c.recordWrite(ctx, "replace_spec_skipped_existing", obj)
				return nil
			}
			preserveCloudNativePGResizePolicy(current, obj)
			preserveCloudNativePGDefaultedImage(current, obj)
			preservePostgresBootstrap(current, obj)
			preserveRetiredPostgresReplicaAffinity(current, obj)
			if desiredSpecAlreadyApplied(current, obj) {
				c.recordWrite(ctx, "replace_spec_skipped_noop", obj)
				return nil
			}
		}
	}
	spec = obj["spec"]
	ops := []map[string]any{{
		"op":    "replace",
		"path":  "/spec",
		"value": spec,
	}}
	c.recordWrite(ctx, "replace_spec_attempted", obj)
	_, err = c.doRequest(ctx, http.MethodPatch, apiPath, "application/json-patch+json", ops, nil)
	if err != nil && shouldRecreateDeploymentAfterImmutableSelector(obj, err) {
		if preserved, preserveErr := c.preserveMovedProjectDeploymentSelector(ctx, apiPath, obj); preserveErr != nil {
			return fmt.Errorf("read live deployment after immutable selector replace failure: %w (original replace error: %v)", preserveErr, err)
		} else if preserved {
			ops[0]["value"] = obj["spec"]
			_, err = c.doRequest(ctx, http.MethodPatch, apiPath, "application/json-patch+json", ops, nil)
		}
	}
	return err
}

// normalizeDeploymentStrategyForApply makes a Recreate strategy a complete
// Kubernetes strategy object. Server-side apply merges omitted fields with the
// live object, so leaving out rollingUpdate can otherwise produce the invalid
// combination {type: Recreate, rollingUpdate: {...}} and a 422 response.
func normalizeDeploymentStrategyForApply(obj map[string]any) {
	if strings.TrimSpace(objectStringField(obj, "apiVersion")) != "apps/v1" ||
		strings.TrimSpace(objectStringField(obj, "kind")) != "Deployment" {
		return
	}
	spec := objectMapField(obj, "spec")
	strategy := objectMapField(spec, "strategy")
	if strings.EqualFold(strings.TrimSpace(objectStringField(strategy, "type")), "Recreate") {
		strategy["rollingUpdate"] = nil
	}
}

func (c *kubeClient) replaceObjectSpecsByKind(ctx context.Context, objects []map[string]any, apiVersion, kind string) error {
	for _, obj := range objects {
		if strings.TrimSpace(objectStringField(obj, "apiVersion")) != apiVersion ||
			strings.TrimSpace(objectStringField(obj, "kind")) != kind {
			continue
		}
		if err := c.replaceObjectSpec(ctx, obj); err != nil {
			name, namespace := objectNameAndNamespace(c.namespace, obj)
			return fmt.Errorf("replace %s spec %s/%s: %w", kind, namespace, name, err)
		}
	}
	return nil
}

func (c *kubeClient) patchManagedAppStatus(ctx context.Context, namespace, name string, status runtime.ManagedAppStatus) error {
	body := map[string]any{
		"status": status,
	}
	_, err := c.doRequest(
		ctx,
		http.MethodPatch,
		managedAppAPIPath(namespace, name)+"/status",
		"application/merge-patch+json",
		body,
		nil,
	)
	return err
}

func (c *kubeClient) patchCloudNativePGClusterStatus(
	ctx context.Context,
	namespace, name, targetPrimary, phase, phaseReason string,
) error {
	body := map[string]any{
		"status": map[string]any{
			"targetPrimary":          strings.TrimSpace(targetPrimary),
			"targetPrimaryTimestamp": time.Now().UTC().Format(time.RFC3339),
			"phase":                  strings.TrimSpace(phase),
			"phaseReason":            strings.TrimSpace(phaseReason),
		},
	}
	_, err := c.doRequest(
		ctx,
		http.MethodPatch,
		cloudNativePGClusterAPIPath(c.effectiveNamespace(namespace), name)+"/status",
		"application/merge-patch+json",
		body,
		nil,
	)
	return err
}

func (c *kubeClient) patchCloudNativePGManagedRoles(
	ctx context.Context,
	namespace, name string,
	roles []map[string]any,
	observed ...map[string]any,
) error {
	body := map[string]any{
		"spec": map[string]any{
			"managed": map[string]any{
				"roles": roles,
			},
		},
	}
	if len(observed) > 0 {
		metadata := normalizeKubeMap(observed[0]["metadata"])
		if metadata["resourceVersion"] != nil {
			body["metadata"] = map[string]any{"resourceVersion": metadata["resourceVersion"], "uid": metadata["uid"]}
		}
	}
	if len(observed) > 1 && observed[1] != nil {
		body["spec"].(map[string]any)["bootstrap"] = observed[1]
	}
	obj := map[string]any{
		"apiVersion": runtime.CloudNativePGAPIVersion,
		"kind":       runtime.CloudNativePGClusterKind,
		"metadata": map[string]any{
			"name":      strings.TrimSpace(name),
			"namespace": strings.TrimSpace(namespace),
		},
	}
	c.recordWrite(ctx, "patch_managed_roles_attempted", obj)
	_, err := c.doRequest(
		ctx,
		http.MethodPatch,
		cloudNativePGClusterAPIPath(c.effectiveNamespace(namespace), name),
		"application/merge-patch+json",
		body,
		nil,
	)
	return err
}

func (c *kubeClient) patchCloudNativePGHibernation(ctx context.Context, namespace, name, value, expectedUID, expectedResourceVersion string) error {
	value = strings.TrimSpace(value)
	if value != runtime.CloudNativePGHibernationOn && value != runtime.CloudNativePGHibernationOff {
		return fmt.Errorf("invalid CNPG hibernation value %q", value)
	}
	expectedUID = strings.TrimSpace(expectedUID)
	expectedResourceVersion = strings.TrimSpace(expectedResourceVersion)
	if expectedUID == "" || expectedResourceVersion == "" {
		return errors.New("CNPG hibernation patch requires exact UID and resource version")
	}
	body := map[string]any{
		"metadata": map[string]any{
			"uid":             expectedUID,
			"resourceVersion": expectedResourceVersion,
			"annotations":     map[string]string{runtime.CloudNativePGHibernationAnno: value},
		},
	}
	obj := map[string]any{
		"apiVersion": runtime.CloudNativePGAPIVersion,
		"kind":       runtime.CloudNativePGClusterKind,
		"metadata": map[string]any{
			"name":      strings.TrimSpace(name),
			"namespace": strings.TrimSpace(namespace),
		},
	}
	c.recordWrite(ctx, "patch_managed_orphan_hibernation_attempted", obj)
	_, err := c.doRequest(ctx, http.MethodPatch, cloudNativePGClusterAPIPath(c.effectiveNamespace(namespace), name), "application/merge-patch+json", body, nil)
	return err
}

func (c *kubeClient) getDeployment(ctx context.Context, namespace, name string) (kubeDeployment, bool, error) {
	var deployment kubeDeployment
	status, err := c.doJSON(ctx, http.MethodGet, deploymentAPIPath(c.effectiveNamespace(namespace), name), nil, &deployment)
	if err != nil {
		if status == http.StatusNotFound {
			return kubeDeployment{}, false, nil
		}
		return kubeDeployment{}, false, err
	}
	return deployment, true, nil
}

// getDeploymentObserved serves steady-state observation and preflight reads
// from the in-cluster Deployment informer cache when synced, avoiding repeated
// per-app GET /deployments calls on every audit pass while keeping rollout and
// write-then-read guards on direct getDeployment.
func (c *kubeClient) getDeploymentObserved(ctx context.Context, namespace, name string) (kubeDeployment, bool, error) {
	if c != nil && c.shared {
		if cached, found, ready := sharedControllerKubeReadInformer.getDeployment(c.effectiveNamespace(namespace), name); ready {
			return cached, found, nil
		}
	}
	return c.getDeployment(ctx, namespace, name)
}

func (c *kubeClient) listReplicaSetsBySelector(ctx context.Context, namespace, labelSelector string) ([]kubeReplicaSet, error) {
	return c.listReplicaSets(ctx, namespace, labelSelector, false)
}

// Revision selection uses only metadata; evidence collection still requests
// full status through listReplicaSetsBySelector.
func (c *kubeClient) listReplicaSetMetadataBySelector(ctx context.Context, namespace, labelSelector string) ([]kubeReplicaSet, error) {
	return c.listReplicaSets(ctx, namespace, labelSelector, true)
}

func (c *kubeClient) listReplicaSets(ctx context.Context, namespace, labelSelector string, metadataOnly bool) ([]kubeReplicaSet, error) {
	if c != nil && c.shared {
		if items, ok, err := sharedControllerKubeReadInformer.listReplicaSetsBySelector(c.effectiveNamespace(namespace), labelSelector); err == nil && ok {
			return items, nil
		}
	}
	query := url.Values{}
	if strings.TrimSpace(labelSelector) != "" {
		query.Set("labelSelector", labelSelector)
	}
	apiPath := "/apis/apps/v1/namespaces/" + c.effectiveNamespace(namespace) + "/replicasets"
	if encoded := query.Encode(); encoded != "" {
		apiPath += "?" + encoded
	}

	var list kubeReplicaSetList
	var status int
	var err error
	if metadataOnly {
		status, err = c.doMetadataList(ctx, apiPath, &list)
	} else {
		status, err = c.doJSON(ctx, http.MethodGet, apiPath, nil, &list)
	}
	if err != nil {
		if status == http.StatusForbidden || status == http.StatusNotFound {
			return nil, nil
		}
		return nil, err
	}
	sort.Slice(list.Items, func(i, j int) bool {
		left := list.Items[i]
		right := list.Items[j]
		leftRevision := kubeReplicaSetRevision(left)
		rightRevision := kubeReplicaSetRevision(right)
		if leftRevision != rightRevision {
			return leftRevision > rightRevision
		}
		if !left.Metadata.CreationTimestamp.Equal(right.Metadata.CreationTimestamp) {
			return left.Metadata.CreationTimestamp.After(right.Metadata.CreationTimestamp)
		}
		return left.Metadata.Name < right.Metadata.Name
	})
	return list.Items, nil
}

func kubeReplicaSetRevision(replicaSet kubeReplicaSet) int {
	raw := strings.TrimSpace(replicaSet.Metadata.Annotations["deployment.kubernetes.io/revision"])
	if raw == "" {
		return 0
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0
	}
	return value
}

func (c *kubeClient) listEndpointSlicesForService(ctx context.Context, namespace, serviceName string) ([]kubeEndpointSlice, error) {
	items, _, err := c.listEndpointSlicesForServiceWithAvailability(ctx, namespace, serviceName)
	return items, err
}

func (c *kubeClient) listEndpointSlicesForServiceObserved(ctx context.Context, namespace, serviceName string) ([]kubeEndpointSlice, error) {
	if c.shared {
		if items, ok, err := sharedControllerKubeReadInformer.listEndpointSlicesForService(c.effectiveNamespace(namespace), serviceName); ok && err == nil {
			return items, nil
		}
	}
	return c.listEndpointSlicesForService(ctx, namespace, serviceName)
}

// listEndpointSlicesForServiceWithAvailability distinguishes an unavailable
// API group (404) from a failed/forbidden query. Callers that make a safety
// decision must not treat RBAC, transport, or decode failures as an empty
// endpoint inventory.
func (c *kubeClient) listEndpointSlicesForServiceWithAvailability(ctx context.Context, namespace, serviceName string) ([]kubeEndpointSlice, bool, error) {
	serviceName = strings.TrimSpace(serviceName)
	if serviceName == "" {
		return nil, false, nil
	}
	query := url.Values{}
	query.Set("labelSelector", "kubernetes.io/service-name="+serviceName)
	apiPath := "/apis/discovery.k8s.io/v1/namespaces/" + c.effectiveNamespace(namespace) + "/endpointslices?" + query.Encode()

	var list kubeEndpointSliceList
	status, err := c.doJSON(ctx, http.MethodGet, apiPath, nil, &list)
	if err != nil {
		if status == http.StatusNotFound || status == http.StatusMethodNotAllowed {
			return nil, false, nil
		}
		return nil, true, err
	}
	return list.Items, true, nil
}

func (c *kubeClient) getEndpointsForService(ctx context.Context, namespace, serviceName string) (kubeEndpoints, bool, error) {
	endpoints, found, _, err := c.getEndpointsForServiceWithAvailability(ctx, namespace, serviceName)
	return endpoints, found, err
}

func (c *kubeClient) getEndpointsForServiceWithAvailability(ctx context.Context, namespace, serviceName string) (kubeEndpoints, bool, bool, error) {
	serviceName = strings.TrimSpace(serviceName)
	if serviceName == "" {
		return kubeEndpoints{}, false, false, nil
	}
	apiPath := "/api/v1/namespaces/" + c.effectiveNamespace(namespace) + "/endpoints/" + url.PathEscape(serviceName)

	var endpoints kubeEndpoints
	status, err := c.doJSON(ctx, http.MethodGet, apiPath, nil, &endpoints)
	if err != nil {
		if status == http.StatusNotFound || status == http.StatusMethodNotAllowed {
			return kubeEndpoints{}, false, false, nil
		}
		return kubeEndpoints{}, false, true, err
	}
	return endpoints, true, true, nil
}

func (c *kubeClient) getRawDeployment(ctx context.Context, namespace, name string) (map[string]any, bool, error) {
	return c.getRawNamespacedObject(ctx, deploymentAPIPath(c.effectiveNamespace(namespace), name))
}

func (c *kubeClient) getCloudNativePGCluster(ctx context.Context, namespace, name string) (kubeCloudNativePGCluster, bool, error) {
	var cluster kubeCloudNativePGCluster
	status, err := c.doJSON(ctx, http.MethodGet, cloudNativePGClusterAPIPath(c.effectiveNamespace(namespace), name), nil, &cluster)
	if err != nil {
		if status == http.StatusNotFound {
			return kubeCloudNativePGCluster{}, false, nil
		}
		return kubeCloudNativePGCluster{}, false, err
	}
	return cluster, true, nil
}

func (c *kubeClient) waitForAnyObjectEvent(ctx context.Context, targets []kubeWatchTarget, fallback time.Duration) error {
	if fallback <= 0 {
		fallback = time.Second
	}
	targets = uniqueKubeWatchTargets(targets)
	if len(targets) == 0 {
		timer := time.NewTimer(fallback)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}

	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	type watchResult struct {
		event bool
	}
	results := make(chan watchResult, len(targets))
	for _, target := range targets {
		target := target
		go func() {
			err := c.waitForObjectWatchEvent(watchCtx, target, fallback)
			select {
			case results <- watchResult{event: err == nil}:
			case <-watchCtx.Done():
			}
		}()
	}

	timer := time.NewTimer(fallback)
	defer timer.Stop()
	active := len(targets)
	for {
		var resultCh <-chan watchResult
		if active > 0 {
			resultCh = results
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case result := <-resultCh:
			active--
			if result.event {
				return nil
			}
		case <-timer.C:
			return nil
		}
	}
}

func uniqueKubeWatchTargets(targets []kubeWatchTarget) []kubeWatchTarget {
	if len(targets) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(targets))
	out := make([]kubeWatchTarget, 0, len(targets))
	for _, target := range targets {
		target.apiPath = strings.TrimSpace(target.apiPath)
		target.fieldSelector = strings.TrimSpace(target.fieldSelector)
		target.resourceVersion = strings.TrimSpace(target.resourceVersion)
		// An unbound watch replays existing objects as ADDED. Fall back to
		// the bounded polling timer when no complete LIST cursor exists.
		if target.apiPath == "" || target.resourceVersion == "" || target.resourceVersion == "0" {
			continue
		}
		key := target.apiPath + "\x00" + target.fieldSelector + "\x00" + target.resourceVersion
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, target)
	}
	return out
}

func (c *kubeClient) waitForObjectWatchEvent(ctx context.Context, target kubeWatchTarget, fallback time.Duration) error {
	apiPath := watchObjectAPIPath(target.apiPath, target.fieldSelector, target.resourceVersion, fallback)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+apiPath, nil)
	if err != nil {
		return fmt.Errorf("create kubernetes watch request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	req.Header.Set("Accept", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("kubernetes watch %s: %w", target.apiPath, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		responseBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("kubernetes watch %s failed: status=%d body=%s", target.apiPath, resp.StatusCode, strings.TrimSpace(string(responseBody)))
	}

	decoder := json.NewDecoder(resp.Body)
	for {
		var event kubeWatchEvent
		if err := decoder.Decode(&event); err != nil {
			return err
		}
		switch strings.ToUpper(strings.TrimSpace(event.Type)) {
		case "", "BOOKMARK":
			continue
		case "ERROR":
			return fmt.Errorf("kubernetes watch %s reported an error", target.apiPath)
		default:
			return nil
		}
	}
}

func watchObjectAPIPath(apiPath, fieldSelector, resourceVersion string, timeout time.Duration) string {
	parsed, err := url.Parse(apiPath)
	if err != nil {
		return apiPath
	}
	query := parsed.Query()
	query.Set("watch", "true")
	query.Set("allowWatchBookmarks", "true")
	if fieldSelector = strings.TrimSpace(fieldSelector); fieldSelector != "" {
		query.Set("fieldSelector", fieldSelector)
	}
	if resourceVersion = strings.TrimSpace(resourceVersion); resourceVersion != "" {
		query.Set("resourceVersion", resourceVersion)
	}
	timeoutSeconds := int((timeout + time.Second - 1) / time.Second)
	if timeoutSeconds < 1 {
		timeoutSeconds = 1
	}
	query.Set("timeoutSeconds", strconv.Itoa(timeoutSeconds))
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

func (c *kubeClient) getVolSyncReplicationDestination(ctx context.Context, namespace, name string) (map[string]any, bool, error) {
	return c.getRawNamespacedObject(ctx, volSyncReplicationDestinationAPIPath(c.effectiveNamespace(namespace), name))
}

func (c *kubeClient) getVolSyncReplicationSource(ctx context.Context, namespace, name string) (map[string]any, bool, error) {
	return c.getRawNamespacedObject(ctx, volSyncReplicationSourceAPIPath(c.effectiveNamespace(namespace), name))
}

func (c *kubeClient) listDeploymentNamesByLabel(ctx context.Context, namespace, labelSelector string) ([]string, error) {
	if c != nil && c.shared {
		if names, ok, err := sharedControllerKubeReadInformer.listDeploymentNamesByLabel(c.effectiveNamespace(namespace), labelSelector); err == nil && ok {
			return names, nil
		}
	}
	return c.listNamespacedResourceNames(ctx, "/apis/apps/v1/namespaces/"+c.effectiveNamespace(namespace)+"/deployments", labelSelector)
}

func (c *kubeClient) listCloudNativePGClusterNamesByLabel(ctx context.Context, namespace, labelSelector string) ([]string, error) {
	if c != nil && c.shared {
		if names, ok, err := sharedControllerKubeReadInformer.listCloudNativePGClusterNamesByLabel(c.effectiveNamespace(namespace), labelSelector); err == nil && ok {
			return names, nil
		}
	}
	names, err := c.listNamespacedResourceNames(ctx, "/apis/postgresql.cnpg.io/v1/namespaces/"+c.effectiveNamespace(namespace)+"/clusters", labelSelector)
	if isKubernetesResourceNotFound(err) {
		return nil, nil
	}
	return names, err
}

func (c *kubeClient) listServiceNamesByLabel(ctx context.Context, namespace, labelSelector string) ([]string, error) {
	if c != nil && c.shared {
		if names, ok, err := sharedControllerKubeReadInformer.listServiceNamesByLabel(c.effectiveNamespace(namespace), labelSelector); err == nil && ok {
			return names, nil
		}
	}
	return c.listNamespacedResourceNames(ctx, "/api/v1/namespaces/"+c.effectiveNamespace(namespace)+"/services", labelSelector)
}

func (c *kubeClient) listNetworkPolicyNamesByLabel(ctx context.Context, namespace, labelSelector string) ([]string, error) {
	if c != nil && c.shared {
		if names, ok, err := sharedControllerKubeReadInformer.listNetworkPolicyNamesByLabel(c.effectiveNamespace(namespace), labelSelector); err == nil && ok {
			return names, nil
		}
	}
	return c.listNamespacedResourceNames(ctx, "/apis/networking.k8s.io/v1/namespaces/"+c.effectiveNamespace(namespace)+"/networkpolicies", labelSelector)
}

func (c *kubeClient) listPersistentVolumeClaimNamesByLabel(ctx context.Context, namespace, labelSelector string) ([]string, error) {
	return c.listNamespacedResourceNames(ctx, "/api/v1/namespaces/"+c.effectiveNamespace(namespace)+"/persistentvolumeclaims", labelSelector)
}

func (c *kubeClient) listVolSyncReplicationDestinationNamesByLabel(ctx context.Context, namespace, labelSelector string) ([]string, error) {
	if c != nil && c.shared && sharedVolSyncCRDNotFoundCache.isAbsent("volsync.backube/v1alpha1/replicationdestinations") {
		return nil, nil
	}
	names, err := c.listNamespacedResourceNames(ctx, "/apis/volsync.backube/v1alpha1/namespaces/"+c.effectiveNamespace(namespace)+"/replicationdestinations", labelSelector)
	if isKubernetesResourceNotFound(err) {
		if c != nil && c.shared {
			sharedVolSyncCRDNotFoundCache.markAbsent("volsync.backube/v1alpha1/replicationdestinations")
		}
		return nil, nil
	}
	return names, err
}

func (c *kubeClient) listVolSyncReplicationSourceNamesByLabel(ctx context.Context, namespace, labelSelector string) ([]string, error) {
	if c != nil && c.shared && sharedVolSyncCRDNotFoundCache.isAbsent("volsync.backube/v1alpha1/replicationsources") {
		return nil, nil
	}
	names, err := c.listNamespacedResourceNames(ctx, "/apis/volsync.backube/v1alpha1/namespaces/"+c.effectiveNamespace(namespace)+"/replicationsources", labelSelector)
	if isKubernetesResourceNotFound(err) {
		if c != nil && c.shared {
			sharedVolSyncCRDNotFoundCache.markAbsent("volsync.backube/v1alpha1/replicationsources")
		}
		return nil, nil
	}
	return names, err
}

func (c *kubeClient) listSecretNamesByLabel(ctx context.Context, namespace, labelSelector string) ([]string, error) {
	if c != nil && c.shared {
		if names, ok, err := sharedControllerKubeReadInformer.listSecretNamesByLabel(c.effectiveNamespace(namespace), labelSelector); err == nil && ok {
			return names, nil
		}
	}
	return c.listNamespacedResourceNames(ctx, "/api/v1/namespaces/"+c.effectiveNamespace(namespace)+"/secrets", labelSelector)
}

func (c *kubeClient) deleteDeployment(ctx context.Context, namespace, name string) error {
	_, err := c.doRequest(ctx, http.MethodDelete, deploymentAPIPath(c.effectiveNamespace(namespace), name), "", nil, nil)
	return normalizeDeleteNotFound(err)
}

func (c *kubeClient) scaleDeployment(ctx context.Context, namespace, name string, replicas int) error {
	body := map[string]any{
		"spec": map[string]any{
			"replicas": replicas,
		},
	}
	_, err := c.doRequest(ctx, http.MethodPatch, deploymentAPIPath(c.effectiveNamespace(namespace), name), "application/merge-patch+json", body, nil)
	return err
}

func (c *kubeClient) patchDeploymentJSONPatch(ctx context.Context, namespace, name string, ops []map[string]string) error {
	if len(ops) == 0 {
		return nil
	}
	_, err := c.doRequest(ctx, http.MethodPatch, deploymentAPIPath(c.effectiveNamespace(namespace), name), "application/json-patch+json", ops, nil)
	return err
}

func (c *kubeClient) patchPersistentVolumeClaimStorageRequest(ctx context.Context, namespace, name, storageSize string) error {
	body := map[string]any{
		"spec": map[string]any{
			"resources": map[string]any{
				"requests": map[string]string{
					"storage": strings.TrimSpace(storageSize),
				},
			},
		},
	}
	_, err := c.doRequest(ctx, http.MethodPatch, "/api/v1/namespaces/"+c.effectiveNamespace(namespace)+"/persistentvolumeclaims/"+url.PathEscape(strings.TrimSpace(name)), "application/merge-patch+json", body, nil)
	return err
}

func (c *kubeClient) patchStorageClassAllowVolumeExpansion(ctx context.Context, name string, value bool) error {
	body := map[string]any{
		"allowVolumeExpansion": value,
	}
	_, err := c.doRequest(ctx, http.MethodPatch, "/apis/storage.k8s.io/v1/storageclasses/"+url.PathEscape(strings.TrimSpace(name)), "application/merge-patch+json", body, nil)
	return err
}

func (c *kubeClient) removeStorageClassAllowVolumeExpansion(ctx context.Context, name string) error {
	ops := []map[string]string{{
		"op":   "remove",
		"path": "/allowVolumeExpansion",
	}}
	_, err := c.doRequest(ctx, http.MethodPatch, "/apis/storage.k8s.io/v1/storageclasses/"+url.PathEscape(strings.TrimSpace(name)), "application/json-patch+json", ops, nil)
	return err
}

func (c *kubeClient) bindPodToNode(ctx context.Context, namespace, podName, nodeName string) error {
	body := map[string]any{
		"apiVersion": "v1",
		"kind":       "Binding",
		"metadata": map[string]string{
			"name":      strings.TrimSpace(podName),
			"namespace": c.effectiveNamespace(namespace),
		},
		"target": map[string]string{
			"apiVersion": "v1",
			"kind":       "Node",
			"name":       strings.TrimSpace(nodeName),
		},
	}
	status, err := c.doRequest(ctx, http.MethodPost, "/api/v1/namespaces/"+c.effectiveNamespace(namespace)+"/pods/"+url.PathEscape(strings.TrimSpace(podName))+"/binding", "application/json", body, nil)
	if err != nil && status == http.StatusConflict {
		return nil
	}
	return err
}

func (c *kubeClient) deleteCloudNativePGCluster(ctx context.Context, namespace, name string) error {
	_, err := c.doRequest(ctx, http.MethodDelete, cloudNativePGClusterAPIPath(c.effectiveNamespace(namespace), name), "", nil, nil)
	return normalizeDeleteNotFound(err)
}

func (c *kubeClient) deleteService(ctx context.Context, namespace, name string) error {
	_, err := c.doRequest(ctx, http.MethodDelete, "/api/v1/namespaces/"+c.effectiveNamespace(namespace)+"/services/"+url.PathEscape(name), "", nil, nil)
	return normalizeDeleteNotFound(err)
}

func (c *kubeClient) deleteObjectWithUID(ctx context.Context, apiPath, uid string, versions ...string) error {
	uid = strings.TrimSpace(uid)
	if uid == "" {
		return fmt.Errorf("UID precondition is required for release cleanup")
	}
	preconditions := map[string]any{"uid": uid}
	if len(versions) > 0 {
		preconditions["resourceVersion"] = versions[0]
	}
	body := map[string]any{
		"apiVersion":        "v1",
		"kind":              "DeleteOptions",
		"propagationPolicy": "Background",
		"preconditions":     preconditions,
	}
	status, err := c.doRequest(ctx, http.MethodDelete, apiPath, "application/json", body, nil)
	if status == http.StatusConflict {
		return errKubeConflict
	}
	return normalizeDeleteNotFound(err)
}

func (c *kubeClient) deleteNetworkPolicy(ctx context.Context, namespace, name string) error {
	_, err := c.doRequest(ctx, http.MethodDelete, "/apis/networking.k8s.io/v1/namespaces/"+c.effectiveNamespace(namespace)+"/networkpolicies/"+url.PathEscape(name), "", nil, nil)
	return normalizeDeleteNotFound(err)
}

func (c *kubeClient) deletePod(ctx context.Context, namespace, name string) error {
	_, err := c.doRequest(ctx, http.MethodDelete, "/api/v1/namespaces/"+c.effectiveNamespace(namespace)+"/pods/"+url.PathEscape(strings.TrimSpace(name)), "", nil, nil)
	return normalizeDeleteNotFound(err)
}

func (c *kubeClient) deletePersistentVolumeClaim(ctx context.Context, namespace, name string) error {
	_, err := c.doRequest(ctx, http.MethodDelete, "/api/v1/namespaces/"+c.effectiveNamespace(namespace)+"/persistentvolumeclaims/"+url.PathEscape(name), "", nil, nil)
	return normalizeDeleteNotFound(err)
}

func (c *kubeClient) deleteVolSyncReplicationDestination(ctx context.Context, namespace, name string) error {
	_, err := c.doRequest(ctx, http.MethodDelete, volSyncReplicationDestinationAPIPath(c.effectiveNamespace(namespace), name), "", nil, nil)
	return normalizeDeleteNotFound(err)
}

func (c *kubeClient) deleteVolSyncReplicationSource(ctx context.Context, namespace, name string) error {
	_, err := c.doRequest(ctx, http.MethodDelete, volSyncReplicationSourceAPIPath(c.effectiveNamespace(namespace), name), "", nil, nil)
	return normalizeDeleteNotFound(err)
}

func (c *kubeClient) deleteSecret(ctx context.Context, namespace, name string) error {
	current, found, err := c.getRawObject(ctx, "/api/v1/namespaces/"+c.effectiveNamespace(namespace)+"/secrets/"+url.PathEscape(name))
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	if postgresCredentialSecret(current) {
		return c.deletePostgresCredentialSecret(ctx, namespace, name, current)
	}
	_, err = c.doRequest(ctx, http.MethodDelete, "/api/v1/namespaces/"+c.effectiveNamespace(namespace)+"/secrets/"+url.PathEscape(name), "", nil, nil)
	return normalizeDeleteNotFound(err)
}

// deletePodWithUID removes a terminal pod only if the object still has the
// identity observed by the caller. This prevents a stale list result from
// deleting a newly-created pod that reused the old name.
func (c *kubeClient) deletePodWithUID(ctx context.Context, namespace, name, uid string) error {
	name = strings.TrimSpace(name)
	uid = strings.TrimSpace(uid)
	if name == "" || uid == "" {
		return fmt.Errorf("delete pod requires name and UID")
	}
	body := map[string]any{
		"apiVersion":         "v1",
		"kind":               "DeleteOptions",
		"gracePeriodSeconds": 0,
		"propagationPolicy":  "Background",
		"preconditions": map[string]any{
			"uid": uid,
		},
	}
	apiPath := "/api/v1/namespaces/" + c.effectiveNamespace(namespace) + "/pods/" + url.PathEscape(name)
	status, err := c.doRequest(ctx, http.MethodDelete, apiPath, "application/json", body, nil)
	if status == http.StatusConflict {
		return errKubeConflict
	}
	return normalizeDeleteNotFound(err)
}

func (c *kubeClient) patchVolSyncReplicationSourceTrigger(ctx context.Context, namespace, name, manual string) error {
	body := map[string]any{
		"spec": map[string]any{
			"trigger": map[string]any{
				"manual": strings.TrimSpace(manual),
			},
		},
	}
	_, err := c.doRequest(ctx, http.MethodPatch, volSyncReplicationSourceAPIPath(c.effectiveNamespace(namespace), name), "application/merge-patch+json", body, nil)
	return err
}

func (c *kubeClient) listNamespacedResourceNames(ctx context.Context, apiPath, labelSelector string) ([]string, error) {
	query := url.Values{}
	if strings.TrimSpace(labelSelector) != "" {
		query.Set("labelSelector", labelSelector)
	}
	if encoded := query.Encode(); encoded != "" {
		apiPath += "?" + encoded
	}

	var list kubeObjectList
	// Only names are consumed below. Preserve selectors and latest-read
	// semantics while asking Kubernetes to omit unused spec/status/data.
	_, err := c.doMetadataList(ctx, apiPath, &list)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(list.Items))
	for _, item := range list.Items {
		metadata, _ := item["metadata"].(map[string]any)
		name, _ := metadata["name"].(string)
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		names = append(names, name)
	}
	return names, nil
}

func (c *kubeClient) doRequest(ctx context.Context, method, apiPath, contentType string, body any, out any) (int, error) {
	return c.doRequestWithAccept(ctx, method, apiPath, contentType, "application/json", body, out)
}

const metadataListAccept = "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1,application/json;q=0.9"

func (c *kubeClient) doMetadataList(ctx context.Context, apiPath string, out any) (int, error) {
	status, err := c.doRequestWithAccept(ctx, http.MethodGet, apiPath, "", metadataListAccept, nil, out)
	if status == http.StatusNotAcceptable {
		// Retry the exact read with the original representation when a server
		// rejects the transformation before considering Accept fallbacks.
		return c.doJSON(ctx, http.MethodGet, apiPath, nil, out)
	}
	return status, err
}

func (c *kubeClient) doRequestWithAccept(ctx context.Context, method, apiPath, contentType, accept string, body any, out any) (int, error) {
	var payload io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return 0, fmt.Errorf("marshal kubernetes request: %w", err)
		}
		payload = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+apiPath, payload)
	if err != nil {
		return 0, fmt.Errorf("create kubernetes request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	req.Header.Set("Accept", accept)
	if body != nil {
		if strings.TrimSpace(contentType) == "" {
			contentType = "application/json"
		}
		req.Header.Set("Content-Type", contentType)
	}

	if method != http.MethodGet && method != http.MethodHead {
		if scope := managedAppWriteObservation(ctx); scope != nil {
			path, _, _ := strings.Cut(apiPath, "?")
			scope.preflightDeployments.Delete(path)
			scope.unchanged.Delete(path)
		}
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("kubernetes request %s %s: %w", method, apiPath, err)
	}
	defer resp.Body.Close()

	responseBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("kubernetes request %s %s failed: status=%d body=%s", method, apiPath, resp.StatusCode, strings.TrimSpace(string(responseBody)))
	}
	if out != nil && len(responseBody) > 0 {
		if err := json.Unmarshal(responseBody, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode kubernetes response: %w", err)
		}
	}
	return resp.StatusCode, nil
}

func managedAppAPIPath(namespace, name string) string {
	return managedAppCollectionAPIPath(namespace) + "/" + url.PathEscape(strings.TrimSpace(name))
}

func managedAppCollectionAPIPath(namespace string) string {
	return "/apis/" + runtime.ManagedAppAPIGroup + "/v1alpha1/namespaces/" + url.PathEscape(strings.TrimSpace(namespace)) + "/" + runtime.ManagedAppPlural
}

func cloudNativePGClusterAPIPath(namespace, name string) string {
	return cloudNativePGClusterCollectionAPIPath(namespace) + "/" + url.PathEscape(strings.TrimSpace(name))
}

func cloudNativePGClusterCollectionAPIPath(namespace string) string {
	return "/apis/postgresql.cnpg.io/v1/namespaces/" + url.PathEscape(strings.TrimSpace(namespace)) + "/clusters"
}

func volSyncReplicationDestinationAPIPath(namespace, name string) string {
	return "/apis/volsync.backube/v1alpha1/namespaces/" + url.PathEscape(strings.TrimSpace(namespace)) + "/replicationdestinations/" + url.PathEscape(strings.TrimSpace(name))
}

func volSyncReplicationSourceAPIPath(namespace, name string) string {
	return "/apis/volsync.backube/v1alpha1/namespaces/" + url.PathEscape(strings.TrimSpace(namespace)) + "/replicationsources/" + url.PathEscape(strings.TrimSpace(name))
}

func (c *kubeClient) getRawNamespacedObject(ctx context.Context, apiPath string) (map[string]any, bool, error) {
	var out map[string]any
	status, err := c.doJSON(ctx, http.MethodGet, apiPath, nil, &out)
	if err != nil {
		if status == http.StatusNotFound {
			return nil, false, nil
		}
		return nil, false, err
	}
	return out, true, nil
}

func normalizeDeleteNotFound(err error) error {
	if err == nil {
		return nil
	}
	if isKubernetesResourceNotFound(err) {
		return nil
	}
	return err
}

func isKubernetesResourceNotFound(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "status=404") ||
		strings.Contains(message, "could not find the requested resource")
}

func shouldRecreateDeploymentAfterImmutableSelector(obj map[string]any, err error) bool {
	if err == nil {
		return false
	}
	apiVersion, _ := obj["apiVersion"].(string)
	kind, _ := obj["kind"].(string)
	if apiVersion != "apps/v1" || kind != "Deployment" {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "spec.selector") && strings.Contains(message, "immutable")
}

func deploymentRequiresZeroDowntime(obj map[string]any) bool {
	annotations := objectStringMapValue(nestedObjectValue(obj, "metadata", "annotations"))
	return strings.EqualFold(strings.TrimSpace(annotations[runtime.FugueAnnotationZeroDowntimeRequired]), "true")
}

func shouldRetryDeploymentAfterStaleAppFilesVolumeMounts(obj map[string]any, err error) bool {
	if err == nil {
		return false
	}
	apiVersion, _ := obj["apiVersion"].(string)
	kind, _ := obj["kind"].(string)
	if apiVersion != "apps/v1" || kind != "Deployment" {
		return false
	}
	if podSpecVolumeNamed(obj, runtime.AppFilesVolumeName) {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "volumemounts") &&
		strings.Contains(message, "not found") &&
		strings.Contains(message, strings.ToLower(runtime.AppFilesVolumeName))
}

func (c *kubeClient) removeDeploymentVolumeReferencesByName(ctx context.Context, namespace, name, volumeName string) error {
	var deployment map[string]any
	apiPath := deploymentAPIPath(c.effectiveNamespace(namespace), name)
	status, err := c.doJSON(ctx, http.MethodGet, apiPath, nil, &deployment)
	if err != nil {
		if status == http.StatusNotFound {
			return nil
		}
		return err
	}
	ops := deploymentVolumeReferenceRemoveOps(deployment, volumeName)
	if len(ops) == 0 {
		return nil
	}
	return c.patchDeploymentJSONPatch(ctx, namespace, name, ops)
}

func deploymentVolumeReferenceRemoveOps(deployment map[string]any, volumeName string) []map[string]string {
	var ops []map[string]string
	podSpec, ok := nestedMap(deployment, "spec", "template", "spec")
	if !ok {
		return nil
	}
	ops = append(ops, volumeMountRemoveOps(podSpec, volumeName, "containers")...)
	ops = append(ops, volumeMountRemoveOps(podSpec, volumeName, "initContainers")...)
	ops = append(ops, volumeRemoveOps(podSpec, volumeName)...)
	return ops
}

func volumeMountRemoveOps(podSpec map[string]any, volumeName, containerField string) []map[string]string {
	containers := mapSlice(podSpec[containerField])
	if len(containers) == 0 {
		return nil
	}
	var ops []map[string]string
	for containerIndex, container := range containers {
		mounts := mapSlice(container["volumeMounts"])
		if len(mounts) == 0 {
			continue
		}
		for mountIndex := len(mounts) - 1; mountIndex >= 0; mountIndex-- {
			mount := mounts[mountIndex]
			if strings.TrimSpace(fmt.Sprint(mount["name"])) != volumeName {
				continue
			}
			ops = append(ops, map[string]string{
				"op":   "remove",
				"path": fmt.Sprintf("/spec/template/spec/%s/%d/volumeMounts/%d", containerField, containerIndex, mountIndex),
			})
		}
	}
	return ops
}

func volumeRemoveOps(podSpec map[string]any, volumeName string) []map[string]string {
	volumes := mapSlice(podSpec["volumes"])
	if len(volumes) == 0 {
		return nil
	}
	var ops []map[string]string
	for index := len(volumes) - 1; index >= 0; index-- {
		volume := volumes[index]
		if strings.TrimSpace(fmt.Sprint(volume["name"])) != volumeName {
			continue
		}
		ops = append(ops, map[string]string{
			"op":   "remove",
			"path": fmt.Sprintf("/spec/template/spec/volumes/%d", index),
		})
	}
	return ops
}

func podSpecVolumeNamed(obj map[string]any, volumeName string) bool {
	podSpec, ok := nestedMap(obj, "spec", "template", "spec")
	if !ok {
		return false
	}
	volumes := mapSlice(podSpec["volumes"])
	if len(volumes) == 0 {
		return false
	}
	for _, volume := range volumes {
		if strings.TrimSpace(fmt.Sprint(volume["name"])) == volumeName {
			return true
		}
	}
	return false
}

func mapSlice(value any) []map[string]any {
	switch typed := value.(type) {
	case []map[string]any:
		return typed
	case []any:
		out := make([]map[string]any, 0, len(typed))
		for _, item := range typed {
			mapped, ok := item.(map[string]any)
			if !ok {
				continue
			}
			out = append(out, mapped)
		}
		return out
	default:
		return nil
	}
}

func nestedMap(obj map[string]any, keys ...string) (map[string]any, bool) {
	current := obj
	for _, key := range keys {
		next, ok := current[key].(map[string]any)
		if !ok {
			return nil, false
		}
		current = next
	}
	return current, true
}

func objectStringField(obj map[string]any, key string) string {
	if obj == nil {
		return ""
	}
	value, _ := obj[key].(string)
	return strings.TrimSpace(value)
}

func objectMapField(obj map[string]any, key string) map[string]any {
	if obj == nil {
		return nil
	}
	if value, ok := obj[key].(map[string]any); ok {
		return value
	}
	return nil
}

func objectNameAndNamespace(defaultNamespace string, obj map[string]any) (string, string) {
	metadata, _ := obj["metadata"].(map[string]any)
	name, _ := metadata["name"].(string)
	namespace, _ := metadata["namespace"].(string)
	namespace = strings.TrimSpace(namespace)
	if namespace == "" {
		namespace = strings.TrimSpace(defaultNamespace)
	}
	return strings.TrimSpace(name), namespace
}

func deploymentAPIPath(namespace, name string) string {
	return deploymentCollectionAPIPath(namespace) + "/" + url.PathEscape(strings.TrimSpace(name))
}

func deploymentCollectionAPIPath(namespace string) string {
	return "/apis/apps/v1/namespaces/" + url.PathEscape(strings.TrimSpace(namespace)) + "/deployments"
}

func coldFencedSource(obj map[string]any) bool {
	a := normalizeKubeMap(normalizeKubeMap(obj["metadata"])["annotations"])
	return objectStringField(a, coldMigrationAnnotation) != "" && objectStringField(a, "cnpg.io/fencedInstances") == `["*"]`
}

func preserveColdMigrationAnnotation(current, desired map[string]any) {
	identity := objectStringField(normalizeKubeMap(normalizeKubeMap(current["metadata"])["annotations"]), coldMigrationAnnotation)
	if identity == "" {
		return
	}
	m := normalizeKubeMap(desired["metadata"])
	a := normalizeKubeMap(m["annotations"])
	a[coldMigrationAnnotation] = identity
	m["annotations"] = a
	desired["metadata"] = m
}
