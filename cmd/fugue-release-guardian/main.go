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
	corev1 "k8s.io/api/core/v1"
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
	if len(os.Args) > 1 {
		var registryRehome func(context.Context, []string, io.Writer) error
		switch os.Args[1] {
		case "registry-rehome-render-fence":
			registryRehome = runRegistryRehomeRenderFence
		case "registry-rehome-dispatch":
			registryRehome = runRegistryRehomeDispatch
		case "registry-rehome-admission":
			registryRehome = runRegistryRehomeAdmission
		case "registry-rehome-admission-standby":
			registryRehome = runRegistryRehomeAdmissionStandby
		}
		if registryRehome != nil {
			ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			return registryRehome(ctx, os.Args[2:], os.Stdout)
		}
	}
	if len(os.Args) > 1 && (os.Args[1] == "node-worker-baseline-checkpoint" || os.Args[1] == "node-worker-baseline-import") {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runNodeWorkerBaseline(ctx, os.Args[1] == "node-worker-baseline-import", os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && (os.Args[1] == "node-worker-checkpoint" || os.Args[1] == "node-worker-settle") {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runNodeWorkerSettlement(ctx, os.Args[1] == "node-worker-settle", os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "node-worker-dispatch" {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runNodeWorkerDispatch(ctx, os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "dns-policy-dispatch" {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runDNSPolicyDispatch(ctx, os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "storage-audit-policy-dispatch" {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runStorageAuditPolicyDispatch(ctx, os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && (os.Args[1] == "storage-audit-policy-checkpoint" || os.Args[1] == "storage-audit-policy-settle") {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runStorageAuditPolicySettlement(ctx, os.Args[1] == "storage-audit-policy-settle", os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && (os.Args[1] == "storage-audit-policy-baseline-checkpoint" || os.Args[1] == "storage-audit-policy-baseline-import") {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runStorageAuditPolicyBaseline(ctx, os.Args[1] == "storage-audit-policy-baseline-import", os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "participation-offline-dispatch" {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runOfflineHoldDispatch(ctx, os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "worker-front-preflight" {
		return runWorkerFrontPreflight(os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "node-worker-claim" {
		return runNodeWorkerClaim(os.Args[2:], os.Stdin, os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "node-worker-shadow" {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runNodeWorkerShadow(ctx, os.Args[2:], os.Stdin, os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "node-worker-approved-shadow" {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runApprovedNodeWorkerShadow(ctx, os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "node-worker-watch" {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runNodeWorkerWatch(ctx, os.Args[2:], os.Stdin, os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "node-worker-seal" {
		return runNodeWorkerSeal(os.Args[2:], os.Stdin, os.Stdout)
	}
	if len(os.Args) == 2 && os.Args[1] == "node-worker-retirement-version" {
		_, err := fmt.Fprintln(os.Stdout, workerRetirementSchema)
		return err
	}
	role := strings.TrimSpace(os.Getenv("FUGUE_RELEASE_GUARDIAN_ROLE"))
	if role != "guardian" && role != "canary-prober" {
		return errors.New("FUGUE_RELEASE_GUARDIAN_ROLE must be guardian or canary-prober")
	}
	if nativeGuardianImage && role == "canary-prober" {
		return errors.New("native Guardian image cannot run the legacy canary prober")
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
	native, err := nativeGuardianConfigured(mode, len(targets))
	if err != nil {
		return err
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
	var controller *releaseguardian.Controller
	if native {
		gate, closeJournal, openErr := openNativeLaunchGate(ctx, store)
		if openErr != nil {
			return openErr
		}
		defer closeJournal()
		controller, err = releaseguardian.NewNativeController(store, executor, gate)
	} else {
		controller, err = releaseguardian.NewController(mode, store, executor)
	}
	if err != nil {
		return err
	}
	namespace := targets[0].Namespace
	for _, target := range targets[1:] {
		if target.Namespace != namespace {
			return errors.New("one Guardian process cannot span namespaces")
		}
	}
	var authority *authorityRuntime
	var prune func()
	if !native {
		authority, prune, err = startLegacyGuardianRuntime(ctx, kubeConfig, client, namespace, mode)
		if err != nil {
			return err
		}
	}
	factory := informers.NewSharedInformerFactoryWithOptions(client, 0, informers.WithNamespace(namespace))
	keys := store.Keys()
	handler := cache.ResourceEventHandlerFuncs{
		AddFunc:    func(value any) { enqueueEvent(controller, authority, keys, value) },
		UpdateFunc: func(_, value any) { enqueueEvent(controller, authority, keys, value) },
		DeleteFunc: func(value any) { enqueueEvent(controller, authority, keys, value) },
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
	for _, key := range keys {
		if err := controller.Enqueue(key); err != nil {
			return err
		}
	}
	if prune != nil {
		go prune()
	}
	go enqueueFreshness(ctx, controller, keys, 20*time.Second)
	return controller.Run(ctx, len(keys))
}

func nativeGuardianConfigured(mode releaseguardian.Mode, targets int) (bool, error) {
	host := os.Getenv(releaseguardian.NativeRuntimeRegistryEnv)
	if os.Getenv(releaseguardian.NativeRuntimeBindingEnv) != "" {
		return false, errors.New("native runtime binding is per-execution and must not be set on Guardian startup")
	}
	if host == "" {
		if nativeGuardianImage {
			return false, errors.New("native Guardian image requires an independent registry")
		}
		if os.Getenv(releaseguardian.NativeRuntimeAuthFileEnv) != "" || os.Getenv(releaseguardian.NativeJournalFileEnv) != "" {
			return false, errors.New("native registry credential or journal configuration requires dedicated native Guardian")
		}
		return false, nil
	}
	if mode != releaseguardian.ModeWrite || targets != 1 {
		return false, errors.New("dedicated native Guardian requires write mode and exactly one enrolled target")
	}
	if _, err := releaseguardian.NewIndependentRegistry(host, nil, nil); err != nil {
		return false, err
	}
	for _, setting := range []string{
		"FUGUE_RELEASE_GUARDIAN_AUTHORITY_PUBLIC_KEY_SOURCE", "FUGUE_RELEASE_GUARDIAN_CANDIDATE_IMPORTS",
		"FUGUE_RELEASE_GUARDIAN_AUTHORITY_GROUPS", "FUGUE_RELEASE_GUARDIAN_AUTHORITY_ACTIVATORS",
	} {
		if strings.TrimSpace(os.Getenv(setting)) != "" {
			return false, fmt.Errorf("dedicated native Guardian cannot run the legacy %s runtime", setting)
		}
	}
	return true, nil
}

func startLegacyGuardianRuntime(ctx context.Context, kubeConfig *rest.Config, client kubernetes.Interface, namespace string, mode releaseguardian.Mode) (*authorityRuntime, func(), error) {
	authorityStore, err := releaseguardian.NewAuthorityStore(client, namespace)
	if err != nil {
		return nil, nil, err
	}
	retention, err := parseArtifactRetentionConfig()
	if err != nil {
		return nil, nil, err
	}
	retentionKubeConfig := rest.CopyConfig(kubeConfig)
	retentionKubeConfig.QPS = 5
	retentionKubeConfig.Burst = 10
	retentionClient, err := kubernetes.NewForConfig(retentionKubeConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("create release artifact retention Kubernetes client: %w", err)
	}
	artifactPruner, err := releaseguardian.NewArtifactPruner(retentionClient, namespace, retention.Policy)
	if err != nil {
		return nil, nil, err
	}
	if value := strings.TrimSpace(os.Getenv("FUGUE_RELEASE_GUARDIAN_AUTHORITY_PUBLIC_KEY_SOURCE")); value != "" {
		if err := materializeAuthorityPublicKeys(value); err != nil {
			return nil, nil, err
		}
	}
	imports, err := parseCandidateImports(os.Getenv("FUGUE_RELEASE_GUARDIAN_CANDIDATE_IMPORTS"))
	if err != nil {
		return nil, nil, err
	}
	startCandidateImporters(ctx, authorityStore, client, imports)
	authority, err := newAuthorityRuntimeWithActivators(authorityStore, client, kubeConfig, namespace,
		os.Getenv("FUGUE_RELEASE_GUARDIAN_AUTHORITY_GROUPS"), os.Getenv("FUGUE_RELEASE_GUARDIAN_AUTHORITY_ACTIVATORS"))
	if err != nil {
		return nil, nil, err
	}
	if authority != nil {
		authority.nodeWrite = mode == releaseguardian.ModeWrite
	}
	authority.Start(ctx)
	return authority, func() { runArtifactPruner(ctx, artifactPruner, retention.Interval) }, nil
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

func enqueueEvent(controller *releaseguardian.Controller, authority *authorityRuntime, keys []releaseguardian.Key, value any) {
	targets, reconcileAuthority := eventTargets(keys, value)
	for _, key := range targets {
		_ = controller.Enqueue(key)
	}
	if reconcileAuthority {
		authority.EnqueueAll()
	}
}

func eventTargets(keys []releaseguardian.Key, value any) ([]releaseguardian.Key, bool) {
	if deleted, ok := value.(cache.DeletedFinalStateUnknown); ok {
		value = deleted.Obj
	}
	if metadata, ok := value.(metav1.Object); ok {
		if strings.HasPrefix(metadata.GetName(), "fugue-release-status-") || isHistoricalArtifactEvent(metadata) {
			return nil, false
		}
	}
	if configMap, ok := value.(*corev1.ConfigMap); ok && strings.HasPrefix(configMap.Name, releaseguardian.CanaryResultObjectPrefix+"-") {
		// Only the owning release reads this result. Front and Worker
		// authority watches use separate CandidateCanaryResult objects.
		var targets []releaseguardian.Key
		for _, key := range keys {
			if configMap.Name == releaseguardian.CanaryResultObjectName(key) {
				targets = append(targets, key)
			}
		}
		return targets, false
	}
	return keys, true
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
