package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/releaseguardian"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	guardianKubeClientQPS   = 20
	guardianKubeClientBurst = 40
)

func main() {
	if err := run(); err != nil {
		log.Printf("release-guardian: %v", err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) > 1 && os.Args[1] == "route-recovery-preview" {
		if len(os.Args) != 2 {
			return errors.New("route-recovery-preview does not take arguments")
		}
		return runRecoveryPreview(os.Getenv, os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "worker-front-preflight" {
		return runWorkerFrontPreflight(os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "node-worker-claim" {
		return runNodeWorkerClaim(os.Args[2:], os.Stdin, os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "node-worker-seal" {
		return runNodeWorkerSeal(os.Args[2:], os.Stdin, os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "node-worker-progress" {
		return runNodeWorkerProgress(os.Args[2:], os.Stdin, os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "node-worker-status" {
		return runNodeWorkerStatus(os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "node-worker-probe-readonly" {
		return runNodeWorkerProbeReadOnly(os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "node-worker-retirement-version" {
		if len(os.Args) != 2 && !(len(os.Args) == 3 && os.Args[2] == "overlap") {
			return errors.New("usage: node-worker-retirement-version [overlap]")
		}
		_, err := fmt.Fprintln(os.Stdout, workerRetirementSchema)
		return err
	}
	role := strings.TrimSpace(os.Getenv("FUGUE_RELEASE_GUARDIAN_ROLE"))
	if role != "guardian" && role != "canary-prober" {
		return errors.New("FUGUE_RELEASE_GUARDIAN_ROLE must be guardian or canary-prober")
	}
	targets, err := parseTargets(os.Getenv("FUGUE_RELEASE_GUARDIAN_TARGETS"))
	if err != nil {
		return err
	}
	config, err := loadKubeConfig()
	if err != nil {
		return err
	}
	// The guardian reconciles a fixed set of Fugue control objects in parallel.
	// Keep the client bounded, but above client-go's 5 QPS default so normal
	// reconciliation does not self-throttle on its own status traffic.
	config.QPS = guardianKubeClientQPS
	config.Burst = guardianKubeClientBurst
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("create Kubernetes client: %w", err)
	}
	store, err := releaseguardian.NewKubeStore(client, targets)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if role == "canary-prober" {
		probes, err := parseProbes(os.Getenv("FUGUE_RELEASE_GUARDIAN_CANARY"))
		if err != nil {
			return err
		}
		candidateProbes, err := parseCandidateCanaryProbes(os.Getenv("FUGUE_RELEASE_GUARDIAN_CANDIDATE_CANARY"))
		if err != nil {
			return err
		}
		if len(candidateProbes) > 0 {
			authorityStore, err := releaseguardian.NewAuthorityStore(client, targets[0].Namespace)
			if err != nil {
				return err
			}
			startCandidateCanaryProbers(ctx, authorityStore, client, targets[0].Namespace, candidateProbes)
			startNodeWorkerCanaries(ctx, authorityStore, client, targets[0].Namespace, candidateProbes)
		}
		return runCanaryProbers(ctx, store, probes)
	}
	return runGuardian(ctx, config, client, store, targets)
}

func runGuardian(ctx context.Context, kubeConfig *rest.Config, client kubernetes.Interface, store *releaseguardian.KubeStore, targets []releaseguardian.TargetConfig) error {
	mode := releaseguardian.Mode(strings.TrimSpace(os.Getenv("FUGUE_RELEASE_GUARDIAN_MODE")))
	if mode == "" {
		mode = releaseguardian.ModeShadow
	}
	var executor releaseguardian.Executor
	if mode == releaseguardian.ModeWrite {
		value, err := releaseguardian.NewProcessExecutor("/usr/local/bin/fugue-declarative-release", os.Getenv("FUGUE_RELEASE_GUARDIAN_POD_UID"))
		if err != nil {
			return err
		}
		executor = value
	} else if mode != releaseguardian.ModeShadow {
		return errors.New("release Guardian mode is invalid")
	}
	controller, err := releaseguardian.NewController(mode, store, executor)
	if err != nil {
		return err
	}
	authorityStore, err := releaseguardian.NewAuthorityStore(client, targets[0].Namespace)
	if err != nil {
		return err
	}
	retention, err := parseArtifactRetentionConfig()
	if err != nil {
		return err
	}
	retentionKubeConfig := rest.CopyConfig(kubeConfig)
	retentionKubeConfig.QPS = 5
	retentionKubeConfig.Burst = 10
	retentionClient, err := kubernetes.NewForConfig(retentionKubeConfig)
	if err != nil {
		return fmt.Errorf("create release artifact retention Kubernetes client: %w", err)
	}
	artifactPruner, err := releaseguardian.NewArtifactPruner(retentionClient, targets[0].Namespace, retention.Policy)
	if err != nil {
		return err
	}
	if value := strings.TrimSpace(os.Getenv("FUGUE_RELEASE_GUARDIAN_AUTHORITY_PUBLIC_KEY_SOURCE")); value != "" {
		if err := materializeAuthorityPublicKeys(value); err != nil {
			return err
		}
	}
	imports, err := parseCandidateImports(os.Getenv("FUGUE_RELEASE_GUARDIAN_CANDIDATE_IMPORTS"))
	if err != nil {
		return err
	}
	startCandidateImporters(ctx, authorityStore, client, imports)
	authority, err := newAuthorityRuntimeWithActivators(authorityStore, client, kubeConfig, targets[0].Namespace,
		os.Getenv("FUGUE_RELEASE_GUARDIAN_AUTHORITY_GROUPS"), os.Getenv("FUGUE_RELEASE_GUARDIAN_AUTHORITY_ACTIVATORS"))
	if err != nil {
		return err
	}
	if authority != nil {
		authority.nodeWrite = mode == releaseguardian.ModeWrite
	}
	authority.Start(ctx)
	namespace := targets[0].Namespace
	for _, target := range targets[1:] {
		if target.Namespace != namespace {
			return errors.New("one Guardian process cannot span namespaces")
		}
	}
	filter := buildGuardianEventFilter(ctx, store, targets, authority)
	factory := informers.NewSharedInformerFactoryWithOptions(client, 0, informers.WithNamespace(namespace))
	handler := cache.ResourceEventHandlerDetailedFuncs{
		AddFunc: func(value any, initial bool) {
			authority.enqueueCanary(value, initial)
			filter.enqueue(controller, authority, nil, value)
		},
		UpdateFunc: func(oldValue, value any) { filter.enqueue(controller, authority, oldValue, value) },
		DeleteFunc: func(value any) { filter.enqueue(controller, authority, nil, value) },
	}
	informersToWatch := []cache.SharedIndexInformer{
		factory.Core().V1().ConfigMaps().Informer(),
		factory.Core().V1().Pods().Informer(),
		factory.Core().V1().Events().Informer(),
		factory.Apps().V1().Deployments().Informer(),
		factory.Apps().V1().DaemonSets().Informer(),
		factory.Discovery().V1().EndpointSlices().Informer(),
		factory.Coordination().V1().Leases().Informer(),
	}
	for _, informer := range informersToWatch {
		if _, err := informer.AddEventHandler(handler); err != nil {
			return err
		}
	}
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), func() bool {
		for _, informer := range informersToWatch {
			if !informer.HasSynced() {
				return false
			}
		}
		return true
	}) {
		return errors.New("release Guardian informer cache did not synchronize")
	}
	for _, key := range store.Keys() {
		if err := controller.Enqueue(key); err != nil {
			return err
		}
	}
	go runArtifactPruner(ctx, artifactPruner, retention.Interval)
	go enqueueFreshness(ctx, controller, store.Keys(), 60*time.Second)
	return controller.Run(ctx, len(store.Keys()))
}

type artifactRetentionConfig struct {
	Policy   releaseguardian.ArtifactRetentionPolicy
	Interval time.Duration
}

func parseArtifactRetentionConfig() (artifactRetentionConfig, error) {
	minimumAge, err := parseRetentionDuration("FUGUE_RELEASE_GUARDIAN_ARTIFACT_MINIMUM_AGE", 24*time.Hour, time.Hour, 7*24*time.Hour)
	if err != nil {
		return artifactRetentionConfig{}, err
	}
	interval, err := parseRetentionDuration("FUGUE_RELEASE_GUARDIAN_ARTIFACT_PRUNE_INTERVAL", time.Minute, 30*time.Second, time.Hour)
	if err != nil {
		return artifactRetentionConfig{}, err
	}
	minimumHistory, err := parseRetentionInteger("FUGUE_RELEASE_GUARDIAN_ARTIFACT_MINIMUM_HISTORY", 32, 8, 256)
	if err != nil {
		return artifactRetentionConfig{}, err
	}
	maximumDeletes, err := parseRetentionInteger("FUGUE_RELEASE_GUARDIAN_ARTIFACT_MAXIMUM_DELETES", 512, 1, 1_024)
	if err != nil {
		return artifactRetentionConfig{}, err
	}
	config := artifactRetentionConfig{
		Policy:   releaseguardian.ArtifactRetentionPolicy{MinimumAge: minimumAge, MinimumHistory: minimumHistory, MaximumDeletes: maximumDeletes},
		Interval: interval,
	}
	if config.Policy.Validate() != nil {
		return artifactRetentionConfig{}, errors.New("release artifact retention policy is invalid")
	}
	return config, nil
}

func parseRetentionDuration(name string, fallback, minimum, maximum time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback, nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value < minimum || value > maximum {
		return 0, fmt.Errorf("%s is invalid", name)
	}
	return value, nil
}

func parseRetentionInteger(name string, fallback, minimum, maximum int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < minimum || value > maximum {
		return 0, fmt.Errorf("%s is invalid", name)
	}
	return value, nil
}

func runArtifactPruner(ctx context.Context, pruner *releaseguardian.ArtifactPruner, interval time.Duration) {
	prune := func() {
		result, err := pruner.Prune(ctx, time.Now().UTC())
		if err != nil {
			log.Printf("release artifact retention: %v", err)
			return
		}
		if result.Candidates > 0 {
			log.Printf("release artifact retention: inventory=%d protected=%d deleted=%d remaining=%d candidates=%d deferred=%t", result.Inventory, result.Protected, result.Deleted, result.Remaining, result.Candidates, result.Deferred)
		}
	}
	prune()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			prune()
		}
	}
}

type guardianEventFilter struct {
	keys             []releaseguardian.Key
	monitorToKeys    map[string][]releaseguardian.Key
	depServiceToKeys map[string][]releaseguardian.Key
	workloadToKeys   map[string][]releaseguardian.Key
	workloadKnown    bool
	authorityGroups  map[string]struct{}
}

func buildGuardianEventFilter(ctx context.Context, store *releaseguardian.KubeStore, targets []releaseguardian.TargetConfig, authority *authorityRuntime) *guardianEventFilter {
	f := &guardianEventFilter{
		monitorToKeys:    map[string][]releaseguardian.Key{},
		depServiceToKeys: map[string][]releaseguardian.Key{},
		workloadToKeys:   map[string][]releaseguardian.Key{},
		authorityGroups:  map[string]struct{}{},
	}
	if store != nil {
		f.keys = store.Keys()
	}
	if authority != nil {
		for _, group := range authority.groups {
			f.authorityGroups[group] = struct{}{}
		}
	}
	for _, target := range targets {
		if len(f.keys) == 0 {
			f.keys = append(f.keys, target.Key)
		}
		monitorName := "fugue-release-monitor-" + target.MonitorComponent
		f.monitorToKeys[monitorName] = appendUniqueGuardianKey(f.monitorToKeys[monitorName], target.Key)
		if target.DependencyService != "" {
			f.depServiceToKeys[target.DependencyService] = appendUniqueGuardianKey(f.depServiceToKeys[target.DependencyService], target.Key)
		}
		if store == nil {
			continue
		}
		loadCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		snap, err := store.Load(loadCtx, target.Key)
		cancel()
		if err != nil {
			continue
		}
		rel := snap.Bundle.Release
		if rel.Workload.Name != "" {
			f.workloadToKeys[rel.Workload.Name] = appendUniqueGuardianKey(f.workloadToKeys[rel.Workload.Name], target.Key)
			f.workloadKnown = true
		}
		for _, probe := range rel.Health {
			if (probe.Type == "deployment" || probe.Type == "daemonset") && probe.Name != "" {
				f.workloadToKeys[probe.Name] = appendUniqueGuardianKey(f.workloadToKeys[probe.Name], target.Key)
				f.workloadKnown = true
			}
		}
		if rel.Transition != nil && rel.Transition.EdgeGroupAB != nil {
			ab := rel.Transition.EdgeGroupAB
			for _, name := range []string{ab.FrontName, ab.WorkerAName, ab.WorkerBName} {
				if name != "" {
					f.workloadToKeys[name] = appendUniqueGuardianKey(f.workloadToKeys[name], target.Key)
					f.workloadKnown = true
				}
			}
		}
	}
	return f
}

func appendUniqueGuardianKey(list []releaseguardian.Key, key releaseguardian.Key) []releaseguardian.Key {
	for _, existing := range list {
		if existing == key {
			return list
		}
	}
	return append(list, key)
}

func unwrapDeletedObject(value any) any {
	if tombstone, ok := value.(cache.DeletedFinalStateUnknown); ok {
		return tombstone.Obj
	}
	return value
}

func (f *guardianEventFilter) matchWorkloadName(name string) []releaseguardian.Key {
	if name == "" || f == nil {
		return nil
	}
	if keys, ok := f.workloadToKeys[name]; ok {
		return keys
	}
	return nil
}

func (f *guardianEventFilter) matchPodOrEventObject(name string, labels map[string]string) ([]releaseguardian.Key, bool) {
	if f == nil {
		return nil, false
	}
	var matched []releaseguardian.Key
	for workloadName, keys := range f.workloadToKeys {
		if name == workloadName || strings.HasPrefix(name, workloadName+"-") {
			for _, k := range keys {
				matched = appendUniqueGuardianKey(matched, k)
			}
		}
	}
	authorityRelevant := false
	if group := labels["fugue.io/edge-group-id"]; group != "" {
		if _, ok := f.authorityGroups[group]; ok {
			authorityRelevant = true
		}
	}
	return matched, authorityRelevant
}

func deploymentMateriallyChanged(oldObj, newObj *appsv1.Deployment) bool {
	if oldObj == nil || newObj == nil {
		return true
	}
	return oldObj.Generation != newObj.Generation ||
		oldObj.Status.ObservedGeneration != newObj.Status.ObservedGeneration ||
		oldObj.Status.Replicas != newObj.Status.Replicas ||
		oldObj.Status.UpdatedReplicas != newObj.Status.UpdatedReplicas ||
		oldObj.Status.ReadyReplicas != newObj.Status.ReadyReplicas ||
		oldObj.Status.AvailableReplicas != newObj.Status.AvailableReplicas ||
		(oldObj.DeletionTimestamp == nil) != (newObj.DeletionTimestamp == nil) ||
		oldObj.Annotations["fugue.pro/production-config-sha"] != newObj.Annotations["fugue.pro/production-config-sha"]
}

func daemonSetMateriallyChanged(oldObj, newObj *appsv1.DaemonSet) bool {
	if oldObj == nil || newObj == nil {
		return true
	}
	return oldObj.Generation != newObj.Generation ||
		oldObj.Status.ObservedGeneration != newObj.Status.ObservedGeneration ||
		oldObj.Status.DesiredNumberScheduled != newObj.Status.DesiredNumberScheduled ||
		oldObj.Status.UpdatedNumberScheduled != newObj.Status.UpdatedNumberScheduled ||
		oldObj.Status.NumberReady != newObj.Status.NumberReady ||
		oldObj.Status.NumberAvailable != newObj.Status.NumberAvailable ||
		(oldObj.DeletionTimestamp == nil) != (newObj.DeletionTimestamp == nil) ||
		oldObj.Annotations["fugue.pro/production-config-sha"] != newObj.Annotations["fugue.pro/production-config-sha"]
}

func podReadyCondition(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

func podMateriallyChanged(oldPod, newPod *corev1.Pod) bool {
	if oldPod == nil || newPod == nil {
		return true
	}
	if oldPod.Status.Phase != newPod.Status.Phase ||
		podReadyCondition(oldPod) != podReadyCondition(newPod) ||
		(oldPod.DeletionTimestamp == nil) != (newPod.DeletionTimestamp == nil) ||
		oldPod.Spec.NodeName != newPod.Spec.NodeName ||
		oldPod.Status.PodIP != newPod.Status.PodIP ||
		len(oldPod.Status.ContainerStatuses) != len(newPod.Status.ContainerStatuses) {
		return true
	}
	for i := range newPod.Status.ContainerStatuses {
		a, b := oldPod.Status.ContainerStatuses[i], newPod.Status.ContainerStatuses[i]
		if a.Name != b.Name || a.Ready != b.Ready || a.ImageID != b.ImageID || a.RestartCount != b.RestartCount {
			return true
		}
	}
	return false
}

func endpointSliceReadyCount(slice *discoveryv1.EndpointSlice) int {
	ready := 0
	for _, ep := range slice.Endpoints {
		if ep.Conditions.Ready != nil && *ep.Conditions.Ready {
			ready++
		}
	}
	return ready
}

func leaseOwnershipChanged(oldLease, newLease *coordinationv1.Lease) bool {
	if oldLease == nil || newLease == nil {
		return true
	}
	oldHolder, newHolder := "", ""
	if oldLease.Spec.HolderIdentity != nil {
		oldHolder = *oldLease.Spec.HolderIdentity
	}
	if newLease.Spec.HolderIdentity != nil {
		newHolder = *newLease.Spec.HolderIdentity
	}
	oldTrans, newTrans := int32(0), int32(0)
	if oldLease.Spec.LeaseTransitions != nil {
		oldTrans = *oldLease.Spec.LeaseTransitions
	}
	if newLease.Spec.LeaseTransitions != nil {
		newTrans = *newLease.Spec.LeaseTransitions
	}
	return oldHolder != newHolder || oldTrans != newTrans
}

func (f *guardianEventFilter) enqueue(controller *releaseguardian.Controller, authority *authorityRuntime, oldValue, value any) {
	keys := f.keys
	enqueueKeys := func(targetKeys []releaseguardian.Key) {
		if controller == nil {
			return
		}
		for _, key := range targetKeys {
			_ = controller.Enqueue(key)
		}
	}
	value = unwrapDeletedObject(value)
	oldValue = unwrapDeletedObject(oldValue)

	switch obj := value.(type) {
	case *coordinationv1.Lease:
		name := obj.GetName()
		if !strings.HasPrefix(name, "fugue-release-guardian-") &&
			!strings.HasPrefix(name, "fugue-authority-") &&
			!strings.HasPrefix(name, "fugue-front-") &&
			!strings.HasPrefix(name, "fugue-edge-") {
			return
		}
		if oldLease, ok := oldValue.(*coordinationv1.Lease); ok && !leaseOwnershipChanged(oldLease, obj) {
			return
		}
		if strings.HasPrefix(name, "fugue-authority-") || strings.HasPrefix(name, "fugue-front-") {
			authority.EnqueueAll()
			return
		}
		enqueueKeys(keys)
		authority.EnqueueAll()
		return

	case *corev1.ConfigMap:
		name := obj.GetName()
		if strings.HasPrefix(name, "fugue-release-status-") || isHistoricalArtifactEvent(obj) {
			return
		}
		if targetKeys, ok := f.monitorToKeys[name]; ok {
			enqueueKeys(targetKeys)
			return
		}
		if strings.HasPrefix(name, "fugue-desired-release-") || strings.HasPrefix(name, "fugue-canary-result-") {
			matched := false
			for _, key := range keys {
				suffix := key.Component + "-" + key.Group
				if strings.HasSuffix(name, suffix) {
					enqueueKeys([]releaseguardian.Key{key})
					matched = true
				}
			}
			if matched {
				return
			}
		}
		if strings.HasPrefix(name, "fugue-candidate-authority-") ||
			strings.HasPrefix(name, "fugue-current-authority-") ||
			strings.HasPrefix(name, "fugue-authority-") ||
			strings.HasPrefix(name, "fugue-node-worker-") ||
			strings.HasPrefix(name, "fugue-candidate-canary-") {
			authority.EnqueueAll()
			return
		}
		return

	case *discoveryv1.EndpointSlice:
		svcName := obj.Labels[discoveryv1.LabelServiceName]
		targetKeys := f.depServiceToKeys[svcName]
		if len(targetKeys) == 0 {
			return
		}
		if oldSlice, ok := oldValue.(*discoveryv1.EndpointSlice); ok &&
			endpointSliceReadyCount(oldSlice) == endpointSliceReadyCount(obj) &&
			len(oldSlice.Endpoints) == len(obj.Endpoints) {
			return
		}
		enqueueKeys(targetKeys)
		return

	case *appsv1.Deployment:
		if f.workloadKnown {
			targetKeys := f.matchWorkloadName(obj.Name)
			if len(targetKeys) == 0 {
				return
			}
			if oldDep, ok := oldValue.(*appsv1.Deployment); ok && !deploymentMateriallyChanged(oldDep, obj) {
				return
			}
			enqueueKeys(targetKeys)
			return
		}

	case *appsv1.DaemonSet:
		if f.workloadKnown {
			targetKeys := f.matchWorkloadName(obj.Name)
			_, authRelevant := f.authorityGroups[obj.Labels["fugue.io/edge-group-id"]]
			if len(targetKeys) == 0 && !authRelevant {
				return
			}
			if oldDS, ok := oldValue.(*appsv1.DaemonSet); ok && !daemonSetMateriallyChanged(oldDS, obj) {
				return
			}
			enqueueKeys(targetKeys)
			if authRelevant {
				authority.EnqueueAll()
			}
			return
		}

	case *corev1.Pod:
		if f.workloadKnown {
			targetKeys, authRelevant := f.matchPodOrEventObject(obj.Name, obj.Labels)
			if len(targetKeys) == 0 && !authRelevant {
				return
			}
			if oldPod, ok := oldValue.(*corev1.Pod); ok && !podMateriallyChanged(oldPod, obj) {
				return
			}
			enqueueKeys(targetKeys)
			if authRelevant {
				authority.EnqueueAll()
			}
			return
		}

	case *corev1.Event:
		if obj.Type == corev1.EventTypeNormal {
			return
		}
		if f.workloadKnown {
			targetKeys, _ := f.matchPodOrEventObject(obj.InvolvedObject.Name, nil)
			if len(targetKeys) == 0 {
				return
			}
			if oldEv, ok := oldValue.(*corev1.Event); ok && oldEv.Reason == obj.Reason && oldEv.Message == obj.Message {
				return
			}
			enqueueKeys(targetKeys)
			return
		}
	}

	if metadata, ok := value.(metav1.Object); ok {
		if strings.HasPrefix(metadata.GetName(), "fugue-release-status-") || isHistoricalArtifactEvent(metadata) {
			return
		}
	}
	enqueueKeys(keys)
	authority.EnqueueAll()
}

func enqueueEvent(controller *releaseguardian.Controller, authority *authorityRuntime, keys []releaseguardian.Key, value any) {
	f := &guardianEventFilter{keys: keys}
	f.enqueue(controller, authority, nil, value)
}

func isHistoricalArtifactEvent(metadata metav1.Object) bool {
	manager := metadata.GetLabels()["app.kubernetes.io/managed-by"]
	name := metadata.GetName()
	if manager == "fugue-declarative-release" {
		return strings.HasPrefix(name, "fugue-release-record-")
	}
	if manager != "fugue-release-guardian" {
		return false
	}
	return strings.HasPrefix(name, "fugue-guardian-record-") ||
		strings.HasPrefix(name, "fugue-guardian-execution-") ||
		strings.HasPrefix(name, "fugue-route-bundle-record-")
}

func enqueueFreshness(ctx context.Context, controller *releaseguardian.Controller, keys []releaseguardian.Key, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, key := range keys {
				_ = controller.Enqueue(key)
			}
		}
	}
}

type canaryProbe struct {
	Key      releaseguardian.Key
	Address  string
	Host     string
	Path     string
	Expected string
	Interval time.Duration
}

func runCanaryProber(ctx context.Context, store *releaseguardian.KubeStore, probe canaryProbe) error {
	ticker := time.NewTicker(probe.Interval)
	defer ticker.Stop()
	for {
		if err := probeOnce(ctx, store, probe); err != nil {
			log.Printf("canary %s: %v", probe.Key.String(), err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func runCanaryProbers(ctx context.Context, store *releaseguardian.KubeStore, probes []canaryProbe) error {
	if len(probes) == 0 {
		return errors.New("release Guardian has no canary probe")
	}
	done := make(chan struct{}, len(probes))
	for _, probe := range probes {
		probe := probe
		go func() {
			_ = runCanaryProber(ctx, store, probe)
			done <- struct{}{}
		}()
	}
	<-ctx.Done()
	for range probes {
		<-done
	}
	return nil
}

func probeOnce(ctx context.Context, store *releaseguardian.KubeStore, probe canaryProbe) error {
	record, err := store.LoadRecord(ctx, probe.Key)
	if err != nil {
		return err
	}
	observedAt := time.Now().UTC()
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	status, body, probeErr := requestPublicRoute(probeCtx, probe)
	state := releaseguardian.HealthHealthy
	if probeErr != nil || status < 200 || status >= 300 || (probe.Expected != "" && !strings.Contains(string(body), probe.Expected)) {
		state = releaseguardian.HealthDegraded
	}
	evidenceRaw, err := declarativerelease.CanonicalJSON(map[string]any{
		"address": probe.Address, "host": probe.Host, "path": probe.Path,
		"status": status, "bodyDigest": shaDigest(body), "transportError": errorClass(probeErr),
	})
	if err != nil {
		return err
	}
	result, err := releaseguardian.NewCanaryResult(record, state, shaDigest(evidenceRaw), observedAt, observedAt.Add(3*probe.Interval))
	if err != nil {
		return err
	}
	return store.PutCanaryResult(ctx, result)
}

func requestPublicRoute(ctx context.Context, probe canaryProbe) (int, []byte, error) {
	status, body, _, err := requestPublicRouteWithHeaders(ctx, probe)
	return status, body, err
}

func requestPublicRouteWithHeaders(ctx context.Context, probe canaryProbe) (int, []byte, http.Header, error) {
	dialer := &net.Dialer{Timeout: 3 * time.Second}
	transport := &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, probe.Address)
		},
		TLSClientConfig:   &tls.Config{MinVersion: tls.VersionTLS12, ServerName: probe.Host},
		DisableKeepAlives: true,
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+probe.Host+probe.Path, nil)
	if err != nil {
		return 0, nil, nil, err
	}
	request.Host = probe.Host
	request.Header.Set("X-Fugue-Health-Probe", "1")
	request.Header.Set("X-Fugue-Health-Probe-Source", "release-guardian")
	request.Header.Set("X-Fugue-Health-Probe-Target-IP", probe.Address)
	request.Header.Set("User-Agent", "fugue-release-guardian/health-probe")
	response, err := client.Do(request)
	if err != nil {
		return 0, nil, nil, err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 64<<10))
	return response.StatusCode, body, response.Header.Clone(), err
}

func parseTargets(value string) ([]releaseguardian.TargetConfig, error) {
	var targets []releaseguardian.TargetConfig
	for _, raw := range strings.Split(strings.TrimSpace(value), ";") {
		fields := strings.Split(raw, ",")
		if len(fields) != 5 {
			return nil, errors.New("guardian target must be component,group,namespace,monitor-component,dependency-service")
		}
		target := releaseguardian.TargetConfig{Key: releaseguardian.Key{Component: strings.TrimSpace(fields[0]), Group: strings.TrimSpace(fields[1])}, Namespace: strings.TrimSpace(fields[2]), MonitorComponent: strings.TrimSpace(fields[3]), DependencyService: strings.TrimSpace(fields[4])}
		if err := target.Validate(); err != nil {
			return nil, err
		}
		targets = append(targets, target)
	}
	if len(targets) == 0 {
		return nil, errors.New("release Guardian has no target")
	}
	return targets, nil
}

func parseProbe(value string) (canaryProbe, error) {
	fields := strings.Split(strings.TrimSpace(value), ",")
	if len(fields) != 7 {
		return canaryProbe{}, errors.New("canary must be component,group,address,host,path,expected,interval-seconds")
	}
	intervalSeconds, err := strconv.Atoi(strings.TrimSpace(fields[6]))
	probe := canaryProbe{
		Key:     releaseguardian.Key{Component: strings.TrimSpace(fields[0]), Group: strings.TrimSpace(fields[1])},
		Address: strings.TrimSpace(fields[2]), Host: strings.TrimSpace(fields[3]), Path: strings.TrimSpace(fields[4]), Expected: strings.TrimSpace(fields[5]),
		Interval: time.Duration(intervalSeconds) * time.Second,
	}
	if err != nil || probe.Key.Validate() != nil || probe.Interval < 5*time.Second || probe.Interval > time.Minute ||
		probe.Address == "" || probe.Host == "" || !strings.HasPrefix(probe.Path, "/") || strings.ContainsAny(probe.Address+probe.Host+probe.Path+probe.Expected, "\r\n\x00") {
		return canaryProbe{}, errors.New("canary configuration is invalid")
	}
	return probe, nil
}

func parseProbes(value string) ([]canaryProbe, error) {
	var probes []canaryProbe
	seen := map[releaseguardian.Key]bool{}
	for _, raw := range strings.Split(strings.TrimSpace(value), ";") {
		probe, err := parseProbe(raw)
		if err != nil {
			return nil, err
		}
		if seen[probe.Key] {
			return nil, errors.New("canary target is duplicated")
		}
		seen[probe.Key] = true
		probes = append(probes, probe)
	}
	if len(probes) == 0 {
		return nil, errors.New("release Guardian has no canary probe")
	}
	return probes, nil
}

func loadKubeConfig() (*rest.Config, error) {
	if config, err := rest.InClusterConfig(); err == nil {
		return config, nil
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
	if err != nil || config == nil || strings.TrimSpace(config.Host) == "" {
		return nil, errors.New("Kubernetes client configuration is unavailable")
	}
	return config, nil
}

func shaDigest(value []byte) string {
	sum := sha256.Sum256(value)
	return fmt.Sprintf("sha256:%x", sum)
}

func errorClass(err error) string {
	if err == nil {
		return ""
	}
	value := strings.TrimSpace(err.Error())
	if len(value) > 256 {
		value = value[:256]
	}
	return value
}

// Marshal-only compile guard: the executable never accepts arbitrary JSON
// command payloads, and its emitted records remain strict canonical objects.
var _ = json.Valid
