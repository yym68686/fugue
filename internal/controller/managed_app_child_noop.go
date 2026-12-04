package controller

import (
	"context"
	"reflect"
	"strings"
	"sync"

	"fugue/internal/runtime"
)

type managedAppWriteObservationKey struct{}

type managedAppWriteScope struct {
	stats *kubeWriteStats
	// Holds only exact spec proofs observed by a no-op apply during this
	// reconciliation. A real apply never populates this map.
	unchanged sync.Map
	// Written only during synchronous Service preflight, before apply
	// workers start. It never survives a reconciliation.
	preflightDeployments sync.Map
}

func withManagedAppWriteObservation(ctx context.Context, stats *kubeWriteStats) context.Context {
	return context.WithValue(ctx, managedAppWriteObservationKey{}, &managedAppWriteScope{stats: stats})
}

func managedAppWriteObservation(ctx context.Context) *managedAppWriteScope {
	scope, _ := ctx.Value(managedAppWriteObservationKey{}).(*managedAppWriteScope)
	return scope
}

func (c *kubeClient) recordWrite(ctx context.Context, action string, object map[string]any) {
	if scope := managedAppWriteObservation(ctx); scope != nil {
		scope.stats.record(action, object)
		return
	}
	c.writeStats.record(action, object)
}

func canObserveManagedAppChild(ctx context.Context, object map[string]any) bool {
	if managedAppWriteObservation(ctx) == nil || object["spec"] == nil {
		return false
	}
	labels := objectLabels(object)
	return labels[runtime.FugueLabelManagedBy] == runtime.FugueLabelManagedByValue &&
		(isDeploymentObject(object) || object["apiVersion"] == "v1" && object["kind"] == "Service")
}

// SSA also removes omitted fields it owns. A simple "desired is a subset"
// comparison would leave old selectors and annotations behind. Compare the
// full normalized spec, require Fugue's apply ownership, and check its old
// top-level label/annotation keys for omissions. Unrelated metadata is left
// alone. Unknown admission defaults are deliberately not ignored.
func managedAppChildApplyAlreadyDone(live, desired map[string]any) bool {
	meta := objectMapField(live, "metadata")
	if meta == nil || meta["deletionTimestamp"] != nil || objectStringField(meta, "uid") == "" ||
		objectStringField(meta, "resourceVersion") == "" ||
		!desiredMetadataAlreadyApplied(live, desired) || !managedAppChildSpecEqual(live, desired) {
		return false
	}
	wantedMeta := objectMapField(desired, "metadata")
	ownsSpec := false
	for _, field := range mapSlice(meta["managedFields"]) {
		if field["manager"] != runtime.FugueLabelManagedByValue || field["operation"] != "Apply" ||
			objectStringField(field, "subresource") != "" {
			continue
		}
		fields := objectMapField(field, "fieldsV1")
		ownsSpec = ownsSpec || fields["f:spec"] != nil
		ownedMeta := objectMapField(fields, "f:metadata")
		if ownedMeta["f:ownerReferences"] != nil && !normalizedKubeValueEqual(meta["ownerReferences"], wantedMeta["ownerReferences"]) {
			return false
		}
		for _, k := range []string{"labels", "annotations"} {
			current := normalizeKubeStringMap(meta[k])
			wanted := normalizeKubeStringMap(wantedMeta[k])
			for field := range objectMapField(ownedMeta, "f:"+k) {
				if key, ok := strings.CutPrefix(field, "f:"); ok {
					if _, present := current[key]; present {
						if _, keep := wanted[key]; !keep {
							return false
						}
					}
				}
			}
		}
	}
	return ownsSpec
}

func managedAppChildSpecEqual(live, desired map[string]any) bool {
	// The live value is fresh JSON, but clone it: callers may use it for
	// ownership checks, and desired will still be needed if a write is required.
	current, wanted := normalizeKubeMap(live["spec"]), normalizeKubeMap(desired["spec"])
	if current == nil || wanted == nil {
		return false
	}
	switch {
	case isDeploymentObject(desired):
		normalizeManagedDeploymentSpec(current)
		normalizeManagedDeploymentSpec(wanted)
	case desired["apiVersion"] == "v1" && desired["kind"] == "Service":
		allocated := wanted["clusterIP"] == nil && wanted["clusterIPs"] == nil &&
			wanted["ipFamilies"] == nil && wanted["ipFamilyPolicy"] == nil
		normalizeManagedServiceSpec(current)
		normalizeManagedServiceSpec(wanted)
		// In the default ClusterIP mode these are allocation results, not
		// desired changes. A headless, dual-stack or explicitly addressed
		// Service is never normalized as an ordinary allocated ClusterIP.
		if allocated && current["type"] == nil && wanted["type"] == nil &&
			current["ipFamilyPolicy"] == nil &&
			objectStringField(current, "clusterIP") != "None" {
			delete(current, "clusterIP")
			delete(current, "clusterIPs")
			delete(current, "ipFamilies")
		}
	default:
		return false
	}
	return reflect.DeepEqual(current, wanted)
}

func normalizeManagedServiceSpec(spec map[string]any) {
	dropKubeDefault(spec, "type", "ClusterIP")
	dropKubeDefault(spec, "sessionAffinity", "None")
	dropKubeDefault(spec, "internalTrafficPolicy", "Cluster")
	dropKubeDefault(spec, "ipFamilyPolicy", "SingleStack")
	for _, port := range mapSlice(spec["ports"]) {
		dropKubeDefault(port, "protocol", "TCP")
		if port["port"] != nil {
			dropKubeDefault(port, "targetPort", port["port"])
		}
	}
}

func normalizeManagedDeploymentSpec(spec map[string]any) {
	dropKubeDefault(spec, "revisionHistoryLimit", float64(10))
	dropKubeDefault(spec, "progressDeadlineSeconds", float64(600))
	dropKubeDefault(spec, "replicas", float64(1))
	dropKubeDefault(spec, "minReadySeconds", float64(0))
	dropKubeDefault(spec, "paused", false)
	strategy := objectMapField(spec, "strategy")
	dropKubeDefault(strategy, "type", "RollingUpdate")
	if strategy["type"] == nil {
		rolling := objectMapField(strategy, "rollingUpdate")
		dropKubeDefault(rolling, "maxSurge", "25%")
		dropKubeDefault(rolling, "maxUnavailable", "25%")
		dropKubeDefault(strategy, "rollingUpdate", map[string]any{})
	}
	dropKubeDefault(strategy, "rollingUpdate", nil)
	dropKubeDefault(spec, "strategy", map[string]any{})
	template := objectMapField(spec, "template")
	dropKubeDefault(objectMapField(template, "metadata"), "creationTimestamp", nil)
	pod := objectMapField(template, "spec")
	dropKubeDefault(pod, "dnsPolicy", "ClusterFirst")
	dropKubeDefault(pod, "restartPolicy", "Always")
	dropKubeDefault(pod, "schedulerName", "default-scheduler")
	dropKubeDefault(pod, "securityContext", map[string]any{})
	dropKubeDefault(pod, "terminationGracePeriodSeconds", float64(30))
	for _, key := range []string{"volumes", "initContainers", "imagePullSecrets", "tolerations", "readinessGates"} {
		dropKubeDefault(pod, key, []any{})
	}
	dropKubeDefault(pod, "nodeSelector", map[string]any{})
	for _, volume := range mapSlice(pod["volumes"]) {
		for _, source := range []string{"secret", "configMap", "projected", "downwardAPI"} {
			dropKubeDefault(objectMapField(volume, source), "defaultMode", float64(0644))
		}
	}
	for _, key := range []string{"containers", "initContainers"} {
		for _, container := range mapSlice(pod[key]) {
			normalizeManagedContainer(container)
		}
	}
}

func normalizeManagedContainer(container map[string]any) {
	image := objectStringField(container, "image")
	name := image[strings.LastIndex(image, "/")+1:]
	policy := "IfNotPresent"
	if !strings.Contains(image, "@") && (!strings.Contains(name, ":") || strings.HasSuffix(name, ":latest")) {
		policy = "Always"
	}
	dropKubeDefault(container, "imagePullPolicy", policy)
	dropKubeDefault(container, "terminationMessagePath", "/dev/termination-log")
	dropKubeDefault(container, "terminationMessagePolicy", "File")
	for _, key := range []string{"command", "args", "ports", "env", "volumeMounts"} {
		dropKubeDefault(container, key, []any{})
	}
	resources := objectMapField(container, "resources")
	for _, key := range []string{"requests", "limits"} {
		values := objectMapField(resources, key)
		for name, value := range values {
			if quantity, ok := value.(string); ok {
				if canonical, ok := canonicalKubeQuantity(quantity); ok {
					values[name] = canonical
				}
			}
		}
		dropKubeDefault(resources, key, map[string]any{})
	}
	dropKubeDefault(container, "resources", map[string]any{})
	for _, port := range mapSlice(container["ports"]) {
		dropKubeDefault(port, "protocol", "TCP")
	}
	for _, env := range mapSlice(container["env"]) {
		dropKubeDefault(env, "value", "")
		dropKubeDefault(objectMapField(objectMapField(env, "valueFrom"), "fieldRef"), "apiVersion", "v1")
	}
	for _, name := range []string{"readinessProbe", "livenessProbe", "startupProbe"} {
		probe := objectMapField(container, name)
		dropKubeDefault(probe, "timeoutSeconds", float64(1))
		dropKubeDefault(probe, "periodSeconds", float64(10))
		dropKubeDefault(probe, "successThreshold", float64(1))
		dropKubeDefault(probe, "failureThreshold", float64(3))
		dropKubeDefault(objectMapField(probe, "httpGet"), "scheme", "HTTP")
	}
}

func dropKubeDefault(fields map[string]any, key string, fallback any) {
	if v, ok := fields[key]; ok && reflect.DeepEqual(v, fallback) {
		delete(fields, key)
	}
}
