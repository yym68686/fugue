package releaseguardian

import (
	"cmp"
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	kubejson "sigs.k8s.io/json"
)

const (
	workloadMemoryManager   = "fugue-workload-memory-policy"
	workloadMemoryLimitName = "fugue-default-memory-request"
	workloadMemoryManagedBy = "app.kubernetes.io/managed-by"
	workloadMemoryListLimit = 1000
)

var (
	workloadMemoryQuantity = regexp.MustCompile("^[1-9][0-9]*(Mi|Gi)$")
	workloadMemoryPrefix   = regexp.MustCompile("^[a-z][a-z0-9-]+-$")
)

type workloadMemoryPolicy struct {
	APIVersion               string   `json:"apiVersion"`
	Kind                     string   `json:"kind"`
	ControlPlaneNamespace    string   `json:"controlPlaneNamespace"`
	ControllerServiceAccount string   `json:"controllerServiceAccount"`
	DefaultMemoryRequest     string   `json:"defaultMemoryRequest"`
	NamespacePrefixes        []string `json:"namespacePrefixes"`
	ResizeExisting           *bool    `json:"resizeExisting"`
}

type workloadMemoryObject struct {
	Name            string `json:"name"`
	UID             string `json:"uid,omitempty"`
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

type workloadMemoryRBAC struct {
	Kind   string               `json:"kind"`
	Object workloadMemoryObject `json:"object"`
	State  string               `json:"state"`
}

type workloadMemoryLimitPlan struct {
	Object  workloadMemoryObject   `json:"object"`
	Action  string                 `json:"action"`
	Before  *corev1.LimitRangeSpec `json:"before,omitempty"`
	Desired corev1.LimitRangeSpec  `json:"desired"`
}

type workloadMemoryRequest struct {
	Container string            `json:"container"`
	Memory    resource.Quantity `json:"memory"`
}

type workloadMemoryPodPlan struct {
	Object   workloadMemoryObject    `json:"object"`
	Action   string                  `json:"action"`
	Requests []workloadMemoryRequest `json:"requests"`
	Rollback string                  `json:"rollback"`
}

type workloadMemoryNamespacePlan struct {
	Object        workloadMemoryObject     `json:"object"`
	Disposition   string                   `json:"disposition"`
	OtherDefaults []string                 `json:"otherDefaults,omitempty"`
	LimitRange    *workloadMemoryLimitPlan `json:"limitRange,omitempty"`
	Pods          []workloadMemoryPodPlan  `json:"pods,omitempty"`
}

// WorkloadMemoryShadow records the legacy policy's intended result and observed
// preconditions. Kubernetes lists are separate snapshots. The report grants no
// authority and carries no proof of admission or of an applied rollback.
type WorkloadMemoryShadow struct {
	Kind              string                        `json:"kind"`
	ExecutionEvidence bool                          `json:"executionEvidence"`
	ControlNamespace  string                        `json:"controlNamespace"`
	ConfigMap         workloadMemoryObject          `json:"configMap"`
	PolicyChanged     bool                          `json:"policyChanged"`
	Before            workloadMemoryPolicy          `json:"before"`
	Candidate         workloadMemoryPolicy          `json:"candidate"`
	ControllerRBAC    []workloadMemoryRBAC          `json:"controllerRBAC"`
	Namespaces        []workloadMemoryNamespacePlan `json:"namespaces"`
}

func ObserveWorkloadMemoryShadow(ctx context.Context, kube kubernetes.Interface, controlNamespace string, candidateJSON []byte) (WorkloadMemoryShadow, error) {
	var out WorkloadMemoryShadow
	policy, err := parseWorkloadMemoryPolicy(candidateJSON)
	if err != nil {
		return out, fmt.Errorf("candidate policy: %w", err)
	}
	if policy.ControlPlaneNamespace != controlNamespace {
		return out, fmt.Errorf("candidate policy is outside the selected control namespace")
	}
	core := kube.CoreV1()
	configs := core.ConfigMaps(controlNamespace)
	config, err := configs.Get(ctx, workloadMemoryManager, metav1.GetOptions{})
	if err != nil {
		return out, fmt.Errorf("observe live workload memory policy: %w", err)
	}
	if config.Labels[workloadMemoryManagedBy] != workloadMemoryManager || config.UID == "" || config.ResourceVersion == "" {
		return out, fmt.Errorf("live workload memory policy ownership or identity is unverified")
	}
	current, err := parseWorkloadMemoryPolicy([]byte(config.Data["policy.json"]))
	if err != nil {
		return out, fmt.Errorf("live workload memory policy: %w", err)
	}
	if current.ControlPlaneNamespace != controlNamespace || current.ControllerServiceAccount != policy.ControllerServiceAccount {
		return out, fmt.Errorf("controller identity change requires a separate migration")
	}
	out = WorkloadMemoryShadow{
		Kind:             "WorkloadMemoryShadow",
		ControlNamespace: controlNamespace,
		ConfigMap:        observeWorkloadMemoryObject(config),
		PolicyChanged:    !apiequality.Semantic.DeepEqual(current, policy),
		Before:           current,
		Candidate:        policy,
		Namespaces:       []workloadMemoryNamespacePlan{},
	}
	out.ControllerRBAC, err = observeWorkloadMemoryRBAC(ctx, kube, policy)
	if err != nil {
		return WorkloadMemoryShadow{}, err
	}

	options := metav1.ListOptions{Limit: workloadMemoryListLimit}
	namespaces, err := core.Namespaces().List(ctx, options)
	if err != nil {
		return WorkloadMemoryShadow{}, fmt.Errorf("list namespaces: %w", err)
	}
	if !completeWorkloadMemoryList(namespaces.ListMeta, len(namespaces.Items)) {
		return WorkloadMemoryShadow{}, fmt.Errorf("namespace inventory is incomplete or exceeds %d objects", workloadMemoryListLimit)
	}
	slices.SortFunc(namespaces.Items, func(a, b corev1.Namespace) int { return cmp.Compare(a.Name, b.Name) })
	for i := range namespaces.Items {
		ns := &namespaces.Items[i]
		if ns.DeletionTimestamp != nil || !slices.ContainsFunc(policy.NamespacePrefixes, func(prefix string) bool {
			return strings.HasPrefix(ns.Name, prefix)
		}) {
			continue
		}
		ranges, err := core.LimitRanges(ns.Name).List(ctx, options)
		if err != nil {
			return WorkloadMemoryShadow{}, fmt.Errorf("list LimitRanges for %s: %w", ns.Name, err)
		}
		if !completeWorkloadMemoryList(ranges.ListMeta, len(ranges.Items)) {
			return WorkloadMemoryShadow{}, fmt.Errorf("LimitRange inventory for %s is incomplete or exceeds %d objects", ns.Name, workloadMemoryListLimit)
		}
		plan := planWorkloadMemoryNamespace(ns, ranges.Items, policy)
		if plan.Disposition == "managed" && *policy.ResizeExisting {
			pods, err := core.Pods(ns.Name).List(ctx, options)
			if err != nil {
				return WorkloadMemoryShadow{}, fmt.Errorf("list Pods for %s: %w", ns.Name, err)
			}
			if !completeWorkloadMemoryList(pods.ListMeta, len(pods.Items)) {
				return WorkloadMemoryShadow{}, fmt.Errorf("Pod inventory for %s is incomplete or exceeds %d objects", ns.Name, workloadMemoryListLimit)
			}
			plan.Pods = planWorkloadMemoryPods(pods.Items, resource.MustParse(policy.DefaultMemoryRequest))
		}
		out.Namespaces = append(out.Namespaces, plan)
	}
	latest, err := configs.Get(ctx, workloadMemoryManager, metav1.GetOptions{})
	if err != nil {
		return WorkloadMemoryShadow{}, fmt.Errorf("confirm live workload memory policy: %w", err)
	}
	if observeWorkloadMemoryObject(latest) != out.ConfigMap {
		return WorkloadMemoryShadow{}, fmt.Errorf("live workload memory policy changed during observation")
	}
	return out, nil
}

func parseWorkloadMemoryPolicy(raw []byte) (workloadMemoryPolicy, error) {
	var policy workloadMemoryPolicy
	strict, err := kubejson.UnmarshalStrict(raw, &policy)
	if err != nil || len(strict) != 0 || policy.APIVersion != "constraints.fugue.dev/v1" || policy.Kind != "WorkloadMemoryPolicy" {
		return policy, fmt.Errorf("invalid WorkloadMemoryPolicy JSON or version")
	}
	memory, err := resource.ParseQuantity(policy.DefaultMemoryRequest)
	if err != nil || memory.Sign() <= 0 || !workloadMemoryQuantity.MatchString(policy.DefaultMemoryRequest) {
		return policy, fmt.Errorf("defaultMemoryRequest must be a positive Mi/Gi quantity")
	}
	if len(validation.IsDNS1123Label(policy.ControlPlaneNamespace)) != 0 ||
		len(validation.IsDNS1123Label(policy.ControllerServiceAccount)) != 0 {
		return policy, fmt.Errorf("invalid control plane namespace or controller service account")
	}
	if len(policy.NamespacePrefixes) == 0 || slices.ContainsFunc(policy.NamespacePrefixes, func(prefix string) bool {
		return len(prefix) >= validation.DNS1123LabelMaxLength || !workloadMemoryPrefix.MatchString(prefix)
	}) || policy.ResizeExisting == nil {
		return policy, fmt.Errorf("explicit namespace prefixes and resizeExisting are required")
	}
	return policy, nil
}

func observeWorkloadMemoryObject(o metav1.Object) workloadMemoryObject {
	return workloadMemoryObject{o.GetName(), string(o.GetUID()), o.GetResourceVersion()}
}

func completeWorkloadMemoryList(meta metav1.ListMeta, count int) bool {
	return meta.Continue == "" && meta.ResourceVersion != "" && count <= workloadMemoryListLimit
}

func planWorkloadMemoryNamespace(ns *corev1.Namespace, ranges []corev1.LimitRange, policy workloadMemoryPolicy) workloadMemoryNamespacePlan {
	plan := workloadMemoryNamespacePlan{Object: observeWorkloadMemoryObject(ns), Disposition: "managed"}
	var own *corev1.LimitRange
	for i := range ranges {
		item := &ranges[i]
		if item.Name == workloadMemoryLimitName {
			own = item
			continue
		}
		for _, rule := range item.Spec.Limits {
			_, request := rule.DefaultRequest[corev1.ResourceMemory]
			_, limit := rule.Default[corev1.ResourceMemory]
			if request || limit {
				plan.OtherDefaults = append(plan.OtherDefaults, item.Name)
				break
			}
		}
	}
	slices.Sort(plan.OtherDefaults)
	switch {
	case own != nil && own.Labels[workloadMemoryManagedBy] != workloadMemoryManager:
		plan.Disposition = "ownership-conflict"
	case len(plan.OtherDefaults) > 0:
		plan.Disposition = "existing-memory-admission-retained"
	default:
		desired := corev1.LimitRangeSpec{Limits: []corev1.LimitRangeItem{{
			Type:           corev1.LimitTypeContainer,
			DefaultRequest: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(policy.DefaultMemoryRequest)},
		}}}
		limit := workloadMemoryLimitPlan{
			Object:  workloadMemoryObject{Name: workloadMemoryLimitName},
			Action:  "create",
			Desired: desired,
		}
		if own != nil {
			limit.Object = observeWorkloadMemoryObject(own)
			limit.Before = own.Spec.DeepCopy()
			limit.Action = "apply"
			if apiequality.Semantic.DeepEqual(own.Spec, desired) {
				limit.Action = "retain"
			}
		}
		plan.LimitRange = &limit
	}
	return plan
}

func planWorkloadMemoryPods(pods []corev1.Pod, fallback resource.Quantity) []workloadMemoryPodPlan {
	var plans []workloadMemoryPodPlan
	for i := range pods {
		pod := &pods[i]
		if pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil {
			continue
		}
		plan := workloadMemoryPodPlan{
			Object: observeWorkloadMemoryObject(pod), Action: "resize-candidate",
			Rollback: "removing-an-added-request-in-place-is-unverified",
		}
		for _, container := range pod.Spec.Containers {
			if _, set := container.Resources.Requests[corev1.ResourceMemory]; set {
				continue
			}
			memory, limited := container.Resources.Limits[corev1.ResourceMemory]
			if !limited {
				memory = fallback
			}
			plan.Requests = append(plan.Requests, workloadMemoryRequest{Container: container.Name, Memory: memory})
		}
		if len(plan.Requests) == 0 {
			continue
		}
		if pod.Status.QOSClass == corev1.PodQOSBestEffort {
			plan.Action = "requires-rollout"
			plan.Rollback = "no-in-place-resize-planned"
		}
		plans = append(plans, plan)
	}
	slices.SortFunc(plans, func(a, b workloadMemoryPodPlan) int { return cmp.Compare(a.Object.Name, b.Object.Name) })
	return plans
}

func observeWorkloadMemoryRBAC(ctx context.Context, kube kubernetes.Interface, policy workloadMemoryPolicy) ([]workloadMemoryRBAC, error) {
	rbac := kube.RbacV1()
	ns := policy.ControlPlaneNamespace
	opts := metav1.GetOptions{}
	clusterRole, clusterRoleErr := rbac.ClusterRoles().Get(ctx, workloadMemoryManager, opts)
	clusterBinding, clusterBindingErr := rbac.ClusterRoleBindings().Get(ctx, workloadMemoryManager, opts)
	role, roleErr := rbac.Roles(ns).Get(ctx, workloadMemoryManager, opts)
	binding, bindingErr := rbac.RoleBindings(ns).Get(ctx, workloadMemoryManager, opts)

	subjects := []rbacv1.Subject{{Kind: "ServiceAccount", Name: policy.ControllerServiceAccount, Namespace: ns}}
	clusterRef := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: workloadMemoryManager}
	roleRef := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: workloadMemoryManager}
	clusterRule := rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"limitranges"}, Verbs: []string{"create", "get", "list"}}
	configRule := rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{workloadMemoryManager}, Verbs: []string{"get"}}

	checks := []struct {
		kind    string
		object  metav1.Object
		err     error
		matches bool
	}{
		{"ClusterRole", clusterRole, clusterRoleErr, clusterRole != nil && clusterRole.AggregationRule == nil && matchesWorkloadMemoryRule(clusterRole.Rules, clusterRule)},
		{"ClusterRoleBinding", clusterBinding, clusterBindingErr, clusterBinding != nil && clusterBinding.RoleRef == clusterRef && slices.Equal(clusterBinding.Subjects, subjects)},
		{"Role", role, roleErr, role != nil && matchesWorkloadMemoryRule(role.Rules, configRule)},
		{"RoleBinding", binding, bindingErr, binding != nil && binding.RoleRef == roleRef && slices.Equal(binding.Subjects, subjects)},
	}
	out := make([]workloadMemoryRBAC, 0, len(checks))
	for _, check := range checks {
		item := workloadMemoryRBAC{Kind: check.kind, Object: workloadMemoryObject{Name: workloadMemoryManager}}
		switch {
		case apierrors.IsNotFound(check.err):
			item.State = "missing"
		case check.err != nil:
			return nil, fmt.Errorf("observe controller %s: %w", check.kind, check.err)
		default:
			item.Object = observeWorkloadMemoryObject(check.object)
			item.State = "different"
			if check.matches && item.Object.UID != "" && item.Object.ResourceVersion != "" {
				item.State = "matches-legacy"
			}
		}
		out = append(out, item)
	}
	return out, nil
}

func matchesWorkloadMemoryRule(actual []rbacv1.PolicyRule, expected rbacv1.PolicyRule) bool {
	if len(actual) != 1 {
		return false
	}
	rule := actual[0]
	return slices.Equal(rule.APIGroups, expected.APIGroups) &&
		slices.Equal(rule.Resources, expected.Resources) &&
		slices.Equal(rule.ResourceNames, expected.ResourceNames) &&
		slices.Equal(slices.Sorted(slices.Values(rule.Verbs)), expected.Verbs) &&
		len(rule.NonResourceURLs) == 0
}
