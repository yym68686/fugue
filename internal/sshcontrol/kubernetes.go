package sshcontrol

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"time"

	"fugue/internal/managedssh"
	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/sshdeployment"
	"fugue/internal/sshidentity"
	"fugue/internal/sshkube"

	"golang.org/x/crypto/ssh"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type KubernetesOptions struct {
	Schema                   string                               `json:"schema"`
	Namespace                string                               `json:"namespace"`
	RuntimeIDs               []string                             `json:"runtime_ids"`
	Releases                 map[string]managedssh.RuntimeRelease `json:"releases"`
	StateStorageClass        string                               `json:"state_storage_class"`
	APIServers               []sshdeployment.APIServerPeer        `json:"api_servers"`
	IngressNamespace         string                               `json:"ingress_namespace"`
	IngressPodLabels         map[string]string                    `json:"ingress_pod_labels"`
	IngressCIDRs             []string                             `json:"ingress_cidrs,omitempty"`
	ControllerNamespace      string                               `json:"controller_namespace"`
	ControllerPodLabels      map[string]string                    `json:"controller_pod_labels"`
	RequiredEdges            []EdgeConsumer                       `json:"required_edges,omitempty"`
	RollbackRetentionSeconds int                                  `json:"rollback_retention_seconds,omitempty"`
	NodeExecutors            []NodeExecutorEnrollment             `json:"node_executors,omitempty"`
	LocalNodeReleases        map[string]managedssh.RuntimeRelease `json:"local_node_releases,omitempty"`
}

type NodeExecutorEnrollment struct {
	Target       managedssh.Target `json:"target"`
	Node         string            `json:"node"`
	Address      string            `json:"address"`
	TLSIdentity  string            `json:"tls_identity"`
	TLSSecret    string            `json:"tls_secret,omitempty"`
	ActivateSlot string            `json:"activate_slot,omitempty"`
}

var nodeActivationSlot = regexp.MustCompile(`^ssh-[a-f0-9]{32}$`)

type EdgeConsumer struct {
	EdgeID        string                    `json:"edge_id"`
	EdgeGroupID   string                    `json:"edge_group_id"`
	Namespace     string                    `json:"namespace"`
	PodLabels     map[string]string         `json:"pod_labels"`
	PublicAddress string                    `json:"public_address"`
	PublicService string                    `json:"public_service,omitempty"`
	ServiceUID    string                    `json:"service_uid,omitempty"`
	Image         string                    `json:"image,omitempty"`
	Publication   *BindingPublicationPolicy `json:"binding_publication,omitempty"`
	// Suspension stops new port publication, but never waives the positive
	// connection/drain evidence required before retiring an old backend.
	PublicationSuspended bool `json:"publication_suspended,omitempty"`
}

type BindingPublicationPolicy struct {
	PortStart    int    `json:"port_start"`
	PortEnd      int    `json:"port_end"`
	IntentDigest string `json:"intent_digest"`
}

type KubernetesRuntime struct {
	ConfigurationFile string
	client            kubernetes.Interface
	dynamic           dynamic.Interface
	httpClient        *http.Client
	probeSSH          func(context.Context, string, ssh.PublicKey, time.Duration) (sshidentity.Observation, error)
	selectionMu       sync.Mutex
	selectionFailures map[string]*edgeSelectionFailure
}

func NewKubernetesRuntime(configuration *rest.Config, configurationFile string) (*KubernetesRuntime, error) {
	if configuration == nil || configuration.Insecure || !strings.HasPrefix(configuration.Host, "https://") || configurationFile == "" {
		return nil, managedssh.ErrConfiguration
	}
	client, err := kubernetes.NewForConfig(configuration)
	if err != nil {
		return nil, err
	}
	dynamicClient, err := dynamic.NewForConfig(configuration)
	if err != nil {
		return nil, err
	}
	return &KubernetesRuntime{ConfigurationFile: configurationFile, client: client, dynamic: dynamicClient, httpClient: &http.Client{Timeout: 12 * time.Second, Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true}, CheckRedirect: func(request *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (runtime *KubernetesRuntime) options() (KubernetesOptions, error) {
	file, err := os.Open(runtime.ConfigurationFile)
	if err != nil {
		return KubernetesOptions{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 65536 {
		return KubernetesOptions{}, managedssh.ErrConfiguration
	}
	decoder := json.NewDecoder(io.LimitReader(file, 65537))
	decoder.DisallowUnknownFields()
	var options KubernetesOptions
	if err := decoder.Decode(&options); err != nil {
		return options, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return options, managedssh.ErrConfiguration
	}
	if options.Schema != "fugue.managed-ssh-runtime/v1" || len(options.RuntimeIDs) == 0 || len(options.APIServers) == 0 || len(options.APIServers) > 16 || len(options.Releases) == 0 || len(options.Releases) > 2 || len(options.IngressCIDRs) > 64 || len(options.ControllerPodLabels) == 0 {
		return options, managedssh.ErrConfiguration
	}
	for _, name := range []string{options.Namespace, options.StateStorageClass, options.IngressNamespace, options.ControllerNamespace} {
		if len(validation.IsDNS1123Subdomain(name)) != 0 {
			return options, managedssh.ErrConfiguration
		}
	}
	for _, releases := range []map[string]managedssh.RuntimeRelease{options.Releases, options.LocalNodeReleases} {
		if len(releases) > 2 {
			return options, managedssh.ErrConfiguration
		}
		for architecture, release := range releases {
			if release.Architecture != architecture || release.NodeAddress != "" || managedssh.ValidateRuntimeRelease(release) != nil {
				return options, managedssh.ErrConfiguration
			}
		}
	}
	seen := map[[2]string]bool{}
	secrets := map[string]bool{}
	activations := map[string]bool{}
	if len(options.NodeExecutors) > 64 {
		return options, managedssh.ErrConfiguration
	}
	for _, enrollment := range options.NodeExecutors {
		key := [2]string{enrollment.Target.TenantID, enrollment.Target.AppID}
		if key[0] == "" || key[1] == "" || seen[key] ||
			enrollment.Target.PodUID == "" || enrollment.Target.ContainerID == "" || enrollment.Address == "" ||
			len(validation.IsDNS1123Subdomain(enrollment.Node)) != 0 ||
			len(validation.IsDNS1123Subdomain(enrollment.TLSIdentity)) != 0 {
			return options, managedssh.ErrConfiguration
		}
		seen[key] = true
		if enrollment.Address == managedssh.LocalNodeAddress {
			if len(options.LocalNodeReleases) == 0 || enrollment.TLSSecret != "" ||
				(enrollment.ActivateSlot != "" && (!nodeActivationSlot.MatchString(enrollment.ActivateSlot) || activations[enrollment.ActivateSlot])) {
				return options, managedssh.ErrConfiguration
			}
			if enrollment.ActivateSlot != "" {
				activations[enrollment.ActivateSlot] = true
			}
		} else {
			if enrollment.ActivateSlot != "" || secrets[enrollment.TLSSecret] || len(validation.IsDNS1123Subdomain(enrollment.TLSSecret)) != 0 {
				return options, managedssh.ErrConfiguration
			}
			secrets[enrollment.TLSSecret] = true
		}
	}
	return options, nil
}

func (runtime *KubernetesRuntime) Resolve(ctx context.Context, app model.App, intent model.ManagedSSHIntent, previous managedssh.Target) (managedssh.Target, managedssh.RuntimeRelease, error) {
	options, err := runtime.options()
	if err != nil {
		return managedssh.Target{}, managedssh.RuntimeRelease{}, err
	}
	allowed := false
	for _, identifier := range options.RuntimeIDs {
		if identifier == app.Spec.RuntimeID {
			allowed = true
		}
	}
	if !allowed || app.ID != intent.AppID || app.TenantID != intent.TenantID {
		return managedssh.Target{}, managedssh.RuntimeRelease{}, managedssh.ErrUnauthorized
	}
	target, err := sshkube.ResolveTarget(ctx, runtime.client, app.TenantID, app.ID, runtimepkg.NamespaceForTenant(app.TenantID), runtimepkg.RuntimeAppServiceName(app), intent.Spec, previous)
	if err != nil {
		return target, managedssh.RuntimeRelease{}, err
	}
	pod, err := runtime.client.CoreV1().Pods(target.Namespace).Get(ctx, target.PodName, metav1.GetOptions{})
	if err != nil {
		return target, managedssh.RuntimeRelease{}, err
	}
	if string(pod.UID) != target.PodUID || pod.Spec.NodeName == "" {
		return target, managedssh.RuntimeRelease{}, managedssh.ErrUnavailable
	}
	node, err := runtime.client.CoreV1().Nodes().Get(ctx, pod.Spec.NodeName, metav1.GetOptions{})
	if err != nil {
		return target, managedssh.RuntimeRelease{}, err
	}
	release, exists := options.Releases[node.Status.NodeInfo.Architecture]
	if !exists || node.Status.NodeInfo.OperatingSystem != "linux" {
		return target, release, managedssh.ErrCapabilities
	}
	for _, enrollment := range options.NodeExecutors {
		if enrollment.Target.TenantID != target.TenantID || enrollment.Target.AppID != target.AppID {
			continue
		}
		if enrollment.Target != target || enrollment.Node != pod.Spec.NodeName {
			return target, managedssh.RuntimeRelease{}, managedssh.ErrUnauthorized
		}
		if enrollment.Address == managedssh.LocalNodeAddress {
			release, exists = options.LocalNodeReleases[node.Status.NodeInfo.Architecture]
			if !exists {
				return target, release, managedssh.ErrCapabilities
			}
			release.NodeName = pod.Spec.NodeName
		}
		release.NodeAddress, release.NodeIdentity, release.NodeTLSSecret = enrollment.Address, enrollment.TLSIdentity, enrollment.TLSSecret
		if err := managedssh.ValidateRuntimeRelease(release); err != nil {
			return target, managedssh.RuntimeRelease{}, err
		}
		break
	}
	return target, release, nil
}

func (runtime *KubernetesRuntime) candidateMayServe(slot managedssh.ServingSlot) bool {
	options, err := runtime.options()
	if err != nil {
		return false
	}
	for _, enrollment := range options.NodeExecutors {
		if enrollment.Address == managedssh.LocalNodeAddress && enrollment.ActivateSlot == slot.ID &&
			enrollment.Target == slot.Artifact.Configuration.Target && enrollment.Node == slot.Release.NodeName &&
			enrollment.TLSIdentity == slot.Release.NodeIdentity {
			return true
		}
	}
	return false
}

func (runtime *KubernetesRuntime) Apply(ctx context.Context, slot managedssh.ServingSlot, privateKey []byte, trust map[string]ed25519.PublicKey) error {
	options, err := runtime.options()
	if err != nil {
		return err
	}
	configuration, err := managedssh.VerifyArtifact(slot.Artifact, trust)
	if err != nil {
		return err
	}
	signer, err := ssh.ParsePrivateKey(privateKey)
	if err != nil || signer.PublicKey() == nil || ssh.FingerprintSHA256(signer.PublicKey()) != configuration.Identity.Fingerprint {
		return managedssh.ErrIdentityChange
	}
	if slot.Namespace != options.Namespace || slot.Namespace == configuration.Target.Namespace || slot.ID != managedssh.SlotID(configuration.Identity.ID, configuration.Target, slot.Release) {
		return managedssh.ErrConfiguration
	}
	namespace, err := runtime.client.CoreV1().Namespaces().Get(ctx, options.Namespace, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if namespace.Labels["fugue.pro/managed-ssh-control"] != "true" || namespace.DeletionTimestamp != nil {
		return managedssh.ErrUnauthorized
	}
	plan := sshdeployment.DeploymentPlan{Name: slot.ID, Namespace: slot.Namespace, Image: slot.Release.Image, HelperDigest: slot.Release.HelperDigest, Architecture: slot.Release.Architecture, ArtifactSecret: slot.ID + "-artifact", TrustSecret: slot.ID + "-trust", HostKeySecret: slot.ID + "-identity", StateClaim: slot.ID + "-state", APIServerCIDR: options.APIServers[0].CIDR, APIServerPort: options.APIServers[0].Port, AdditionalAPIServers: options.APIServers[1:], IngressNamespace: options.IngressNamespace, IngressPodLabels: options.IngressPodLabels, IngressCIDRs: options.IngressCIDRs, ControllerNamespace: options.ControllerNamespace, ControllerPodLabels: options.ControllerPodLabels, Target: configuration.Target}
	plan.NodeAddress, plan.NodeIdentity, plan.NodeTLSSecret = slot.Release.NodeAddress, slot.Release.NodeIdentity, slot.Release.NodeTLSSecret
	plan.NodeName = slot.Release.NodeName
	objects, err := sshdeployment.DeploymentObjects(plan)
	if err != nil {
		return err
	}
	artifact, err := json.Marshal(slot.Artifact)
	if err != nil {
		return err
	}
	publicKeys := map[string]string{}
	for identifier, key := range trust {
		publicKeys[identifier] = base64.StdEncoding.EncodeToString(key)
	}
	publicTrust, err := json.Marshal(map[string]any{"schema": "fugue.managed-ssh-trust/v1", "keys": publicKeys})
	if err != nil {
		return err
	}
	immutable := true
	for _, secret := range []corev1.Secret{
		{ObjectMeta: metav1.ObjectMeta{Name: plan.HostKeySecret, Namespace: slot.Namespace}, Immutable: &immutable, Data: map[string][]byte{"host-key": privateKey}},
		{ObjectMeta: metav1.ObjectMeta{Name: plan.TrustSecret, Namespace: slot.Namespace}, Data: map[string][]byte{"trust.json": publicTrust}},
		{ObjectMeta: metav1.ObjectMeta{Name: plan.ArtifactSecret, Namespace: slot.Namespace}, Data: map[string][]byte{"artifact.json": artifact}},
	} {
		secret.Labels = slotLabels(slot)
		if err := runtime.applySecret(ctx, slot, secret); err != nil {
			return err
		}
	}
	if slot.Release.NodeAddress == managedssh.LocalNodeAddress {
		if err := runtime.provisionNodeCredentials(ctx, slot); err != nil {
			return err
		}
		agent, err := sshdeployment.NodeExecutorObjects(plan)
		if err != nil {
			return err
		}
		for _, object := range agent {
			if err := runtime.applyObject(ctx, slot, object); err != nil {
				return err
			}
		}
	}
	claim := corev1.PersistentVolumeClaim{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"}, ObjectMeta: metav1.ObjectMeta{Name: plan.StateClaim, Namespace: slot.Namespace, Labels: slotLabels(slot)}, Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, StorageClassName: &options.StateStorageClass, Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}}}}
	if err := runtime.applyObject(ctx, slot, claim); err != nil {
		return err
	}
	for _, object := range objects {
		if err := runtime.applyObject(ctx, slot, object); err != nil {
			return err
		}
	}
	return nil
}

func (runtime *KubernetesRuntime) PublishAuthorization(ctx context.Context, slot managedssh.ServingSlot, trust map[string]ed25519.PublicKey) error {
	options, err := runtime.options()
	if err != nil {
		return err
	}
	configuration, err := managedssh.VerifyArtifact(slot.Artifact, trust)
	if err != nil {
		return err
	}
	if slot.Namespace != options.Namespace || slot.Namespace == configuration.Target.Namespace || slot.ID != managedssh.SlotID(configuration.Identity.ID, configuration.Target, slot.Release) {
		return managedssh.ErrConfiguration
	}
	namespace, err := runtime.client.CoreV1().Namespaces().Get(ctx, slot.Namespace, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if namespace.Labels["fugue.pro/managed-ssh-control"] != "true" || namespace.DeletionTimestamp != nil {
		return managedssh.ErrUnauthorized
	}
	// Keep the agent on the same authorization clock as the gateway. Deliver
	// the signed gateway artifact even if updating its node binding fails:
	// delaying a revocation to preserve availability would be unsafe.
	var nodeAuthorizationError error
	if slot.Release.NodeAddress == managedssh.LocalNodeAddress && slot.PendingApply != nil {
		nodeAuthorizationError = runtime.publishNodeAuthorization(ctx, slot)
	}
	artifact, err := json.Marshal(slot.Artifact)
	if err != nil {
		return err
	}
	publicKeys := map[string]string{}
	for identifier, key := range trust {
		publicKeys[identifier] = base64.StdEncoding.EncodeToString(key)
	}
	publicTrust, err := json.Marshal(map[string]any{"schema": "fugue.managed-ssh-trust/v1", "keys": publicKeys})
	if err != nil {
		return err
	}
	for _, secret := range []corev1.Secret{
		{ObjectMeta: metav1.ObjectMeta{Name: slot.ID + "-trust", Namespace: slot.Namespace, Labels: slotLabels(slot)}, Data: map[string][]byte{"trust.json": publicTrust}},
		{ObjectMeta: metav1.ObjectMeta{Name: slot.ID + "-artifact", Namespace: slot.Namespace, Labels: slotLabels(slot)}, Data: map[string][]byte{"artifact.json": artifact}},
	} {
		if err := runtime.updateSecret(ctx, slot, secret, false); err != nil {
			return errors.Join(nodeAuthorizationError, err)
		}
	}
	return nodeAuthorizationError
}

func slotLabels(slot managedssh.ServingSlot) map[string]string {
	identity := slot.Artifact.Configuration.Identity
	return map[string]string{"app.kubernetes.io/component": "managed-ssh", "fugue.pro/ssh-instance": slot.ID, "fugue.pro/ssh-app-id": identity.AppID, "fugue.pro/ssh-tenant-id": identity.TenantID}
}

func ownedSlotLabels(actual map[string]string, slot managedssh.ServingSlot) bool {
	for key, value := range slotLabels(slot) {
		if actual[key] != value {
			return false
		}
	}
	return true
}

func (runtime *KubernetesRuntime) applySecret(ctx context.Context, slot managedssh.ServingSlot, desired corev1.Secret) error {
	return runtime.updateSecret(ctx, slot, desired, true)
}

func (runtime *KubernetesRuntime) updateSecret(ctx context.Context, slot managedssh.ServingSlot, desired corev1.Secret, create bool) error {
	client := runtime.client.CoreV1().Secrets(slot.Namespace)
	current, err := client.Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if !create {
			return nil
		}
		_, err = client.Create(ctx, &desired, metav1.CreateOptions{FieldManager: "fugue-managed-ssh"})
		return safeResourceError("Secret", desired.Name, err)
	}
	if err != nil {
		return safeResourceError("Secret", desired.Name, err)
	}
	if !ownedSlotLabels(current.Labels, slot) || current.DeletionTimestamp != nil {
		return managedssh.ErrUnauthorized
	}
	if desired.Immutable != nil && *desired.Immutable && (current.Immutable == nil || !*current.Immutable) {
		return managedssh.ErrIdentityChange
	}
	if reflect.DeepEqual(current.Data, desired.Data) {
		return nil
	}
	if desired.Immutable != nil && *desired.Immutable {
		if desired.Name == slot.ID+"-identity" && len(current.Data) == 1 && len(desired.Data) == 1 && equivalentHostKeys(current.Data["host-key"], desired.Data["host-key"]) {
			return nil
		}
		return managedssh.ErrIdentityChange
	}
	if encoded, exists := current.Data["artifact.json"]; exists {
		var previous managedssh.Artifact
		if json.Unmarshal(encoded, &previous) != nil || previous.Configuration.Identity.ID != slot.Artifact.Configuration.Identity.ID || previous.Configuration.Generation >= slot.Artifact.Configuration.Generation {
			return managedssh.ErrGeneration
		}
	}
	updated := current.DeepCopy()
	updated.Data = desired.Data
	_, err = client.Update(ctx, updated, metav1.UpdateOptions{FieldManager: "fugue-managed-ssh"})
	return safeResourceError("Secret", desired.Name, err)
}

func equivalentHostKeys(current, desired []byte) bool {
	decode := func(encoded []byte) ed25519.PrivateKey {
		key, err := ssh.ParseRawPrivateKey(encoded)
		if err != nil {
			return nil
		}
		switch decoded := key.(type) {
		case ed25519.PrivateKey:
			return decoded
		case *ed25519.PrivateKey:
			return *decoded
		default:
			return nil
		}
	}
	currentKey, desiredKey := decode(current), decode(desired)
	defer clear(currentKey)
	defer clear(desiredKey)
	return len(currentKey) == ed25519.PrivateKeySize && len(desiredKey) == ed25519.PrivateKeySize && subtle.ConstantTimeCompare(currentKey, desiredKey) == 1
}

var managedSSHResources = map[string]schema.GroupVersionResource{
	"v1/ServiceAccount": {Version: "v1", Resource: "serviceaccounts"}, "v1/Service": {Version: "v1", Resource: "services"}, "v1/PersistentVolumeClaim": {Version: "v1", Resource: "persistentvolumeclaims"},
	"rbac.authorization.k8s.io/v1/Role": {Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "rbac.authorization.k8s.io/v1/RoleBinding": {Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"},
	"apps/v1/Deployment": {Group: "apps", Version: "v1", Resource: "deployments"}, "networking.k8s.io/v1/NetworkPolicy": {Group: "networking.k8s.io", Version: "v1", Resource: "networkpolicies"},
}

func (runtime *KubernetesRuntime) applyObject(ctx context.Context, slot managedssh.ServingSlot, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	var object unstructured.Unstructured
	if err := object.UnmarshalJSON(raw); err != nil {
		return err
	}
	resource, allowed := managedSSHResources[object.GetAPIVersion()+"/"+object.GetKind()]
	if !allowed {
		return managedssh.ErrConfiguration
	}
	if object.GetNamespace() != slot.Namespace && (object.GetNamespace() != slot.Artifact.Configuration.Target.Namespace || (object.GetKind() != "Role" && object.GetKind() != "RoleBinding")) {
		return managedssh.ErrUnauthorized
	}
	object.SetLabels(slotLabels(slot))
	client := runtime.dynamic.Resource(resource).Namespace(object.GetNamespace())
	current, err := client.Get(ctx, object.GetName(), metav1.GetOptions{})
	missing := apierrors.IsNotFound(err)
	if err != nil && !missing {
		return safeResourceError(object.GetKind(), object.GetName(), err)
	}
	retiringDeployment := slot.RetiringAt != nil && object.GetKind() == "Deployment"
	if missing && retiringDeployment {
		// A quiescing slot may be observed after withdrawal. Publishing it
		// again would start processes from a superseded serving artifact.
		return managedssh.ErrUnavailable
	}
	if err == nil {
		if !ownedSlotLabels(current.GetLabels(), slot) || current.GetDeletionTimestamp() != nil {
			return managedssh.ErrUnauthorized
		}
		if retiringDeployment {
			if replicas, found, err := unstructured.NestedInt64(current.Object, "spec", "replicas"); err != nil {
				return err
			} else if !found || replicas < 0 || replicas > 1 {
				return managedssh.ErrUnavailable
			} else if replicas == 0 {
				// StopDrainedSlot owns the final zero. Do not write a template
				// or intent annotation to the already-stopped workload while
				// the Deployment controller is still converging its status.
				return nil
			}
		}
		desired, err := object.MarshalJSON()
		if err != nil {
			return err
		}
		digest := fmt.Sprintf("sha256:%x", sha256.Sum256(desired))
		annotations := object.GetAnnotations()
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations["ssh.fugue.dev/resource-intent-digest"] = digest
		object.SetAnnotations(annotations)
		if containsDesiredObject(current.Object, object.Object) {
			return nil
		}
		object.SetResourceVersion(current.GetResourceVersion())
	}
	raw, err = object.MarshalJSON()
	if err != nil {
		return err
	}
	_, err = client.Patch(ctx, object.GetName(), types.ApplyPatchType, raw, metav1.PatchOptions{FieldManager: "fugue-managed-ssh"})
	return safeResourceError(object.GetKind(), object.GetName(), err)
}

func containsDesiredObject(current, desired any) bool {
	if desired == nil {
		return true
	}
	switch expected := desired.(type) {
	case map[string]any:
		actual, ok := current.(map[string]any)
		if !ok {
			return false
		}
		for key, value := range expected {
			if !containsDesiredObject(actual[key], value) {
				return false
			}
		}
		return true
	case []any:
		if len(expected) == 0 && current == nil {
			return true
		}
		actual, ok := current.([]any)
		if !ok || len(actual) != len(expected) {
			return false
		}
		for index, value := range expected {
			if !containsDesiredObject(actual[index], value) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(current, desired)
	}
}

func safeResourceError(kind, name string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("managed SSH %s %s operation failed: %s", kind, name, apierrors.ReasonForError(err))
}

func (runtime *KubernetesRuntime) Observe(ctx context.Context, slot managedssh.ServingSlot) (managedssh.CandidateEvidence, error) {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	pods, err := runtime.client.CoreV1().Pods(slot.Namespace).List(ctx, metav1.ListOptions{LabelSelector: labels.Set{"fugue.pro/ssh-instance": slot.ID}.String(), FieldSelector: livePodFields, Limit: 2})
	if err != nil {
		return managedssh.CandidateEvidence{}, err
	}
	if len(pods.Items) != 1 || pods.Continue != "" {
		return managedssh.CandidateEvidence{}, managedssh.ErrUnavailable
	}
	pod := pods.Items[0]
	if !ownedSlotLabels(pod.Labels, slot) || pod.DeletionTimestamp != nil || pod.Spec.HostNetwork || len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Image != slot.Release.Image || pod.Status.Phase != corev1.PodRunning || net.ParseIP(pod.Status.PodIP) == nil || net.ParseIP(pod.Status.PodIP).IsLoopback() || net.ParseIP(pod.Status.PodIP).IsUnspecified() {
		return managedssh.CandidateEvidence{}, managedssh.ErrUnavailable
	}
	if len(pod.Status.ContainerStatuses) != 1 || pod.Status.ContainerStatuses[0].ContainerID == "" || !pod.Status.ContainerStatuses[0].Ready {
		return managedssh.CandidateEvidence{}, managedssh.ErrUnavailable
	}
	evidence, err := runtime.runtimeEvidence(ctx, "http://"+net.JoinHostPort(pod.Status.PodIP, "7837")+"/readyz")
	if err != nil {
		return evidence, err
	}
	if evidence.ServerPodUID != string(pod.UID) {
		return evidence, managedssh.ErrCandidateUnverified
	}
	publicKey, _, _, _, err := ssh.ParseAuthorizedKey([]byte(slot.Artifact.Configuration.Identity.PublicKey))
	if err != nil {
		return evidence, managedssh.ErrIdentityChange
	}
	probeSSH := runtime.probeSSH
	if probeSSH == nil {
		probeSSH = sshidentity.Probe
	}
	probe, err := probeSSH(ctx, net.JoinHostPort(pod.Status.PodIP, "2222"), publicKey, 5*time.Second)
	if err != nil || !probe.KeyExchangeVerified || !probe.IdentityMatched {
		return evidence, errors.Join(managedssh.ErrCandidateUnverified, err)
	}
	service, err := runtime.client.CoreV1().Services(slot.Namespace).Get(ctx, slot.ID, metav1.GetOptions{})
	if err != nil || !ownedSlotLabels(service.Labels, slot) || service.DeletionTimestamp != nil || service.Spec.Type != corev1.ServiceTypeClusterIP || net.ParseIP(service.Spec.ClusterIP) == nil || service.Spec.Selector["fugue.pro/ssh-instance"] != slot.ID {
		return evidence, managedssh.ErrCandidateUnverified
	}
	endpoints, err := runtime.client.DiscoveryV1().EndpointSlices(slot.Namespace).List(ctx, metav1.ListOptions{LabelSelector: labels.Set{"kubernetes.io/service-name": service.Name}.String(), Limit: 4})
	if err != nil || endpoints.Continue != "" {
		return evidence, managedssh.ErrCandidateUnverified
	}
	servingEndpoint := false
	for _, slice := range endpoints.Items {
		owned := false
		for _, owner := range slice.OwnerReferences {
			if owner.Kind == "Service" && owner.UID == service.UID {
				owned = true
			}
		}
		if !owned {
			return evidence, managedssh.ErrCandidateUnverified
		}
		for _, endpoint := range slice.Endpoints {
			if endpoint.Conditions.Ready == nil || !*endpoint.Conditions.Ready {
				continue
			}
			if endpoint.TargetRef == nil || endpoint.TargetRef.Kind != "Pod" || endpoint.TargetRef.UID != pod.UID || endpoint.TargetRef.Namespace != slot.Namespace || (endpoint.Conditions.Terminating != nil && *endpoint.Conditions.Terminating) {
				return evidence, managedssh.ErrCandidateUnverified
			}
			servingEndpoint = true
		}
	}
	if !servingEndpoint {
		return evidence, managedssh.ErrCandidateUnverified
	}
	serviceProbe, err := probeSSH(ctx, net.JoinHostPort(service.Spec.ClusterIP, "2222"), publicKey, 5*time.Second)
	if err != nil || !serviceProbe.KeyExchangeVerified || !serviceProbe.IdentityMatched {
		return evidence, errors.Join(managedssh.ErrCandidateUnverified, err)
	}
	evidence.KeyExchangeVerified = true
	current, err := runtime.client.CoreV1().Pods(slot.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil || current.UID != pod.UID || current.DeletionTimestamp != nil || current.Status.PodIP != pod.Status.PodIP || len(current.Status.ContainerStatuses) != 1 || current.Status.ContainerStatuses[0].ContainerID != pod.Status.ContainerStatuses[0].ContainerID {
		return evidence, managedssh.ErrCandidateUnverified
	}
	observed := slot
	observed.Evidence = &evidence
	if failure := observed.ServingFailure(time.Now().UTC()); failure != "" {
		return evidence, fmt.Errorf("runtime bound evidence: %s: %w", failure, managedssh.ErrCandidateUnverified)
	}
	return evidence, nil
}

func (runtime *KubernetesRuntime) runtimeEvidence(ctx context.Context, address string) (managedssh.CandidateEvidence, error) {
	return runtime.runtimeEvidenceWithBackoff(ctx, address, waitForEvidenceRecapture)
}

func waitForEvidenceRecapture(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

func (runtime *KubernetesRuntime) runtimeEvidenceWithBackoff(ctx context.Context, address string, wait func(context.Context, time.Duration) error) (managedssh.CandidateEvidence, error) {
	for attempt := 0; attempt < 2; attempt++ {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
		if err != nil {
			return managedssh.CandidateEvidence{}, err
		}
		response, err := runtime.httpClient.Do(request)
		if err != nil {
			return managedssh.CandidateEvidence{}, fmt.Errorf("runtime readiness request: %w", errors.Join(managedssh.ErrUnavailable, err))
		}
		if response.StatusCode == http.StatusOK {
			var evidence managedssh.CandidateEvidence
			err := json.NewDecoder(io.LimitReader(response.Body, 65536)).Decode(&evidence)
			response.Body.Close()
			if err != nil {
				return evidence, managedssh.ErrCandidateUnverified
			}
			return evidence, nil
		}
		response.Body.Close()
		if attempt != 0 || (response.StatusCode != http.StatusServiceUnavailable && response.StatusCode != http.StatusTooManyRequests) {
			return managedssh.CandidateEvidence{}, fmt.Errorf("runtime readiness HTTP %d: %w", response.StatusCode, managedssh.ErrUnavailable)
		}
		// GET /readyz is a bounded observation, not a user command. A 503
		// from a failed runtime verification starts a two-second cooldown.
		// Recapturing inside that window only repeats the failure. A 429
		// denotes a concurrent verifier and can be revisited sooner.
		// All binding checks still apply to the recaptured receipt.
		delay := 250 * time.Millisecond
		if response.StatusCode == http.StatusServiceUnavailable {
			delay = 2100 * time.Millisecond
		}
		if err := wait(ctx, delay); err != nil {
			return managedssh.CandidateEvidence{}, err
		}
	}
	return managedssh.CandidateEvidence{}, managedssh.ErrUnavailable
}
