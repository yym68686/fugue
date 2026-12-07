package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
)

type cachedWorkloadMemoryPolicy struct {
	fetchedAt            time.Time
	found                bool
	namespacePrefixes    []string
	defaultMemoryRequest string
}

const (
	workloadMemoryPolicyCacheTTL       = 60 * time.Second
	workloadMemoryLimitRangeCacheTTL   = 5 * time.Minute
	workloadMemoryLimitRangeCacheLimit = 256
)

var sharedWorkloadMemoryPolicyCache struct {
	mu          sync.RWMutex
	byControlNS map[string]cachedWorkloadMemoryPolicy
	confirmedNS map[string]time.Time
}

func loadCachedWorkloadMemoryPolicy(controlNS string, now time.Time) (cachedWorkloadMemoryPolicy, bool) {
	sharedWorkloadMemoryPolicyCache.mu.RLock()
	defer sharedWorkloadMemoryPolicyCache.mu.RUnlock()
	entry, ok := sharedWorkloadMemoryPolicyCache.byControlNS[controlNS]
	if !ok || now.Sub(entry.fetchedAt) >= workloadMemoryPolicyCacheTTL {
		return cachedWorkloadMemoryPolicy{}, false
	}
	return entry, true
}

func storeCachedWorkloadMemoryPolicy(controlNS string, entry cachedWorkloadMemoryPolicy) {
	sharedWorkloadMemoryPolicyCache.mu.Lock()
	defer sharedWorkloadMemoryPolicyCache.mu.Unlock()
	if sharedWorkloadMemoryPolicyCache.byControlNS == nil {
		sharedWorkloadMemoryPolicyCache.byControlNS = make(map[string]cachedWorkloadMemoryPolicy, 2)
	}
	sharedWorkloadMemoryPolicyCache.byControlNS[controlNS] = entry
}

func isWorkloadMemoryLimitRangeConfirmed(key string, now time.Time) bool {
	sharedWorkloadMemoryPolicyCache.mu.RLock()
	defer sharedWorkloadMemoryPolicyCache.mu.RUnlock()
	at, ok := sharedWorkloadMemoryPolicyCache.confirmedNS[key]
	return ok && now.Sub(at) < workloadMemoryLimitRangeCacheTTL
}

func markWorkloadMemoryLimitRangeConfirmed(key string, now time.Time) {
	sharedWorkloadMemoryPolicyCache.mu.Lock()
	defer sharedWorkloadMemoryPolicyCache.mu.Unlock()
	if sharedWorkloadMemoryPolicyCache.confirmedNS == nil {
		sharedWorkloadMemoryPolicyCache.confirmedNS = make(map[string]time.Time, 64)
	}
	if len(sharedWorkloadMemoryPolicyCache.confirmedNS) >= workloadMemoryLimitRangeCacheLimit {
		for k, v := range sharedWorkloadMemoryPolicyCache.confirmedNS {
			if now.Sub(v) >= workloadMemoryLimitRangeCacheTTL {
				delete(sharedWorkloadMemoryPolicyCache.confirmedNS, k)
			}
		}
		if len(sharedWorkloadMemoryPolicyCache.confirmedNS) >= workloadMemoryLimitRangeCacheLimit {
			clear(sharedWorkloadMemoryPolicyCache.confirmedNS)
		}
	}
	sharedWorkloadMemoryPolicyCache.confirmedNS[key] = now
}

// The ConfigMap is written by the independent configuration lane. A code
// rollback does not remove namespace admission policy or change serving specs.
func (s *Service) ensureNamespaceMemoryPolicy(ctx context.Context, client *kubeClient, namespace string) error {
	controlNamespace := strings.TrimSpace(s.Config.ControlPlaneNamespace)
	if controlNamespace == "" {
		return nil
	}
	now := time.Now()
	var policyPrefixes []string
	var defaultMemoryRequest string
	useCache := client != nil && client.shared
	if useCache {
		if cached, ok := loadCachedWorkloadMemoryPolicy(controlNamespace, now); ok {
			if !cached.found {
				return nil
			}
			policyPrefixes = cached.namespacePrefixes
			defaultMemoryRequest = cached.defaultMemoryRequest
		}
	}
	if defaultMemoryRequest == "" {
		var config struct {
			Data map[string]string `json:"data"`
		}
		status, err := client.doJSON(ctx, http.MethodGet, "/api/v1/namespaces/"+url.PathEscape(controlNamespace)+"/configmaps/fugue-workload-memory-policy", nil, &config)
		if status == http.StatusNotFound {
			if useCache {
				storeCachedWorkloadMemoryPolicy(controlNamespace, cachedWorkloadMemoryPolicy{fetchedAt: now, found: false})
			}
			return nil
		}
		if err != nil {
			return err
		}
		var policy struct {
			APIVersion           string   `json:"apiVersion"`
			Kind                 string   `json:"kind"`
			NamespacePrefixes    []string `json:"namespacePrefixes"`
			DefaultMemoryRequest string   `json:"defaultMemoryRequest"`
		}
		if err := json.Unmarshal([]byte(config.Data["policy.json"]), &policy); err != nil {
			return err
		}
		if policy.APIVersion != "constraints.fugue.dev/v1" || policy.Kind != "WorkloadMemoryPolicy" {
			return fmt.Errorf("unsupported workload memory policy")
		}
		quantity, err := resource.ParseQuantity(policy.DefaultMemoryRequest)
		if err != nil || quantity.Sign() <= 0 {
			return fmt.Errorf("invalid default memory request")
		}
		policyPrefixes = policy.NamespacePrefixes
		defaultMemoryRequest = policy.DefaultMemoryRequest
		if useCache {
			storeCachedWorkloadMemoryPolicy(controlNamespace, cachedWorkloadMemoryPolicy{
				fetchedAt:            now,
				found:                true,
				namespacePrefixes:    append([]string(nil), policyPrefixes...),
				defaultMemoryRequest: defaultMemoryRequest,
			})
		}
	}
	selected := false
	for _, prefix := range policyPrefixes {
		if prefix != "" && strings.HasPrefix(namespace, prefix) {
			selected = true
		}
	}
	if !selected {
		return nil
	}
	confirmKey := controlNamespace + "\x00" + namespace + "\x00" + defaultMemoryRequest
	if useCache && isWorkloadMemoryLimitRangeConfirmed(confirmKey, now) {
		return nil
	}
	path := "/api/v1/namespaces/" + url.PathEscape(namespace) + "/limitranges"
	var existing struct {
		Items []struct {
			Spec struct {
				Limits []struct {
					DefaultRequest map[string]string `json:"defaultRequest"`
					Default        map[string]string `json:"default"`
				} `json:"limits"`
			} `json:"spec"`
		} `json:"items"`
	}
	if _, err := client.doJSON(ctx, http.MethodGet, path, nil, &existing); err != nil {
		return err
	}
	for _, item := range existing.Items {
		for _, rule := range item.Spec.Limits {
			if rule.DefaultRequest["memory"] != "" || rule.Default["memory"] != "" {
				if useCache {
					markWorkloadMemoryLimitRangeConfirmed(confirmKey, now)
				}
				return nil
			}
		}
	}
	object := map[string]any{"apiVersion": "v1", "kind": "LimitRange", "metadata": map[string]any{"name": "fugue-default-memory-request", "namespace": namespace, "labels": map[string]string{"app.kubernetes.io/managed-by": "fugue-workload-memory-policy"}}, "spec": map[string]any{"limits": []map[string]any{{"type": "Container", "defaultRequest": map[string]string{"memory": defaultMemoryRequest}}}}}
	status, err := client.doJSON(ctx, http.MethodPost, path, object, nil)
	if status == http.StatusConflict {
		if useCache {
			markWorkloadMemoryLimitRangeConfirmed(confirmKey, now)
		}
		return nil
	}
	if err == nil && useCache {
		markWorkloadMemoryLimitRangeConfirmed(confirmKey, now)
	}
	return err
}
