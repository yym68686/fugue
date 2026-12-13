package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/releaseguardian"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type authorityRuntime struct {
	controller *releaseguardian.AuthorityController
	store      *releaseguardian.AuthorityStore
	fronts     map[string]*frontAuthorityActivator
	groups     []string
	queues     map[string]chan struct{}
	once       sync.Once
	nodeWrite  bool
}

func newAuthorityRuntime(store *releaseguardian.AuthorityStore, value string) (*authorityRuntime, error) {
	return newAuthorityRuntimeWithActivators(store, nil, nil, "", value, "")
}

func newAuthorityRuntimeWithActivators(store *releaseguardian.AuthorityStore, client kubernetes.Interface, kubeConfig *rest.Config, namespace, value, activatorValue string) (*authorityRuntime, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, nil
	}
	verifiers := map[string]releaseguardian.CandidateCanaryVerifier{}
	var groups []string
	for _, raw := range strings.Split(value, ";") {
		fields := strings.Split(raw, ",")
		if len(fields) != 3 {
			return nil, errors.New("authority group must be group,key-id,verification-key-file")
		}
		group, keyID, keyFile := strings.TrimSpace(fields[0]), strings.TrimSpace(fields[1]), strings.TrimSpace(fields[2])
		if _, exists := verifiers[group]; exists || !filepath.IsAbs(keyFile) || filepath.Clean(keyFile) != keyFile {
			return nil, errors.New("authority group configuration is invalid")
		}
		key, err := os.ReadFile(keyFile)
		if err != nil || len(key) != 32 {
			return nil, errors.New("authority canary verification key is unavailable")
		}
		verifiers[group] = releaseguardian.CandidateCanaryVerifier{KeyID: keyID, Key: key}
		groups = append(groups, group)
	}
	activators := map[string]releaseguardian.FrontAuthorityActivator{}
	activatorValue = strings.TrimSpace(activatorValue)
	if activatorValue != "" && (client == nil || kubeConfig == nil || namespace == "") {
		return nil, errors.New("authority activator runtime dependency is unavailable")
	}
	var activatorEntries []string
	if activatorValue != "" {
		activatorEntries = strings.Split(activatorValue, ";")
	}
	for _, raw := range activatorEntries {
		fields := strings.Split(raw, ",")
		if len(fields) != 10 {
			return nil, errors.New("authority activator must be group,endpoint,keyring-file,nodes,address,host,path,body-digest,slot-a,slot-b")
		}
		group := strings.TrimSpace(fields[0])
		nodes, nodesErr := strconv.Atoi(strings.TrimSpace(fields[3]))
		if nodesErr != nil || nodes < 1 || nodes > 100 || activators[group] != nil || verifiers[group].Key == nil {
			return nil, errors.New("authority activator configuration is invalid")
		}
		front, err := newFrontAuthorityActivator(client, &kubePodExecutor{config: kubeConfig, client: client}, frontAuthorityConfig{
			GroupID: group, Namespace: namespace, ExpectedNodes: nodes, RouteAddress: strings.TrimSpace(fields[4]),
			RouteHost: strings.TrimSpace(fields[5]), RoutePath: strings.TrimSpace(fields[6]), RouteBodyDigest: strings.TrimSpace(fields[7]),
		}, os.Getenv("FUGUE_RELEASE_GUARDIAN_POD_UID")+":"+group)
		if err != nil {
			return nil, err
		}
		groupActivator, err := newGroupAuthorityActivator(front, groupAuthorityConfig{GroupID: group,
			Endpoint: strings.TrimSpace(fields[1]), KeyringFile: strings.TrimSpace(fields[2]),
			SlotA: strings.TrimSpace(fields[8]), SlotB: strings.TrimSpace(fields[9])})
		if err != nil {
			return nil, err
		}
		activators[group] = groupActivator
	}
	var controller *releaseguardian.AuthorityController
	var err error
	if len(activators) == 0 {
		controller, err = releaseguardian.NewAuthorityController(store, verifiers)
	} else if len(activators) != len(verifiers) {
		return nil, errors.New("each authority verifier requires one production activator")
	} else {
		controller, err = releaseguardian.NewAuthorityControllerWithActivators(store, verifiers, activators)
	}
	if err != nil {
		return nil, err
	}
	observers := make(map[string]releaseguardian.AuthorityHealthObserver, len(activators))
	for group, activator := range activators {
		observers[group] = activator.(*groupAuthorityActivator)
	}
	if err := controller.SetHealthObservers(observers); err != nil {
		return nil, err
	}
	runtime := &authorityRuntime{controller: controller, store: store, fronts: map[string]*frontAuthorityActivator{}, groups: groups, queues: map[string]chan struct{}{}}
	for group, activator := range activators {
		runtime.fronts[group] = activator.(*groupAuthorityActivator).front
		runtime.fronts[group].nodeWorkerCanary = verifiers[group]
	}
	for _, group := range groups {
		runtime.queues[group] = make(chan struct{}, 1)
	}
	return runtime, nil
}

const nodeWorkerReconcileInterval = 30 * time.Second

func (runtime *authorityRuntime) Start(ctx context.Context) {
	if runtime == nil {
		return
	}
	runtime.once.Do(func() {
		for _, group := range runtime.groups {
			group := group
			go func() {
				ticker := time.NewTicker(nodeWorkerReconcileInterval)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						if runtime.reconcileNodeWorker(ctx, group) {
							continue
						}
						receipt, changed, err := runtime.controller.ObserveAndRevert(ctx, group)
						if err != nil {
							fmt.Fprintf(os.Stderr, "authority health %s: %v\n", group, err)
						} else if changed {
							fmt.Fprintf(os.Stderr, "authority health %s: action=%s receipt=%s\n", group, receipt.Action, receipt.ReceiptDigest)
						}
					case <-runtime.queues[group]:
						if runtime.nodeWorkerOwnsGroup(ctx, group) {
							continue
						}
						receipt, changed, err := runtime.controller.Reconcile(ctx, group)
						if err != nil {
							fmt.Fprintf(os.Stderr, "authority reconcile %s: %v\n", group, err)
						} else if changed {
							fmt.Fprintf(os.Stderr, "authority reconcile %s: action=%s receipt=%s\n", group, receipt.Action, receipt.ReceiptDigest)
						}
					}
				}
			}()
		}
		runtime.EnqueueAll()
	})
}

func (runtime *authorityRuntime) nodeWorkerOwnsGroup(ctx context.Context, group string) bool {
	if !runtime.nodeWrite || runtime.fronts[group] == nil {
		return false
	}
	// Lease acquisition and release themselves generate informer events.
	// Only the bounded ticker may advance an armed node transaction; the
	// event queue must not turn a persistent gate into a write retry loop.
	_, found, err := runtime.store.LoadNodeWorker(ctx, group)
	if found || err != nil {
		return true
	}
	mode, err := runtime.store.NodeWorkerMode(ctx, group)
	return mode || err != nil
}

func (runtime *authorityRuntime) reconcileNodeWorker(ctx context.Context, group string) bool {
	front := runtime.fronts[group]
	if !runtime.nodeWrite || front == nil {
		return false
	}
	handled, change, err := front.reconcileNodeWorker(ctx, runtime.store)
	if err != nil {
		fmt.Fprintf(os.Stderr, "node Worker reconcile %s: %v\n", group, err)
	} else if change != "" {
		fmt.Fprintf(os.Stderr, "node Worker reconcile %s: %s\n", group, change)
	}
	if handled {
		return true
	}
	mode, err := runtime.store.NodeWorkerMode(ctx, group)
	if err != nil {
		fmt.Fprintf(os.Stderr, "node Worker mode %s: %v\n", group, err)
	} else if mode {
		if err := front.ensureNodeWorkerIndex(ctx, runtime.store); err != nil {
			fmt.Fprintf(os.Stderr, "node Worker index %s: %v\n", group, err)
		}
	}
	return mode || err != nil
}

func (runtime *authorityRuntime) EnqueueAll() {
	if runtime == nil {
		return
	}
	for _, group := range runtime.groups {
		select {
		case runtime.queues[group] <- struct{}{}:
		default:
		}
	}
}
