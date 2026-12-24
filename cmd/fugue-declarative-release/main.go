package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/releaseguardian"
	"k8s.io/client-go/kubernetes"
)

const maxChangedPathsBytes = 1 << 20

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runContext(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "declarative-release:", err)
		os.Exit(releaseFailureExitCode(os.Args[1:], err))
	}
}

// This status routes only a failed *prepare* to the read-only observation
// step. In particular, no executor failure can select a second writer.
func releaseFailureExitCode(args []string, err error) int {
	if (len(args) == 5 || len(args) == 6) && args[0] == "prepare" && errors.Is(err, errEdgeMixedActivation) {
		return 78
	}
	return 1
}

func run(args []string, output io.Writer) error {
	return runContext(context.Background(), args, output)
}

func runContext(ctx context.Context, args []string, output io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: fugue-declarative-release <plan|preflight|emit-github-output|emit-delivery|candidate|build|receipt|prepare|execute|guardian-submit|explain|repair-monitor|restore-monitor|reconcile|install-monitor-record|adopt-committed-monitor> ...")
	}
	switch args[0] {
	case "fleet-lane":
		return runFleetLane(args, output)
	case "fleet-plan":
		return runFleetPlan(args, output)
	case "plan":
		return runPlan(args, output)
	case "emit-github-output":
		return runEmitGitHubOutput(args)
	case "verify-worker-inputs":
		return verifyWorkerInputs(args)
	case "emit-delivery":
		return runEmitDelivery(args, output)
	case "candidate", "build":
		return runBuild(args, output)
	case "receipt":
		return runReceipt(args, output)
	case "prepare":
		return runPrepare(args, output)
	case "verify-idle-installation":
		return verifyIdleInstallation(os.Stdin)
	case "verify-retired-worker":
		return verifyRetiredWorker(args, os.Stdin, time.Now().UTC())
	case "execute", "resume-worker-drain":
		return runExecuteContext(ctx, args, output)
	case "guardian-submit":
		return runGuardianSubmit(ctx, args, output)
	case "explain":
		return runExplain(ctx, args, output)
	case "preflight":
		return runPreflight(ctx, args, output)
	case "repair-monitor":
		return runRepairMonitorContext(ctx, args, output)
	case "restore-monitor":
		return runRestoreMonitorContext(ctx, args, output)
	case "reconcile":
		return runReconcile(args, output)
	case "install-monitor-record":
		return runInstallMonitorRecord(args, output)
	case "adopt-committed-monitor":
		return runAdoptCommittedMonitorContext(ctx, args, output)
	default:
		return errors.New("usage: fugue-declarative-release <plan|preflight|emit-github-output|emit-delivery|candidate|build|receipt|prepare|execute|guardian-submit|explain|repair-monitor|restore-monitor|reconcile|install-monitor-record|adopt-committed-monitor> ...")
	}
}

func usesFixedWorker(release declarativerelease.PlanRelease) bool {
	return release.WorkerTarget != nil && release.WorkerTarget.IdleSlotDigest != ""
}

func runEmitDelivery(args []string, output io.Writer) error {
	if len(args) != 3 {
		return errors.New("usage: fugue-declarative-release emit-delivery PLAN COMPONENT")
	}
	plan, err := readPlan(args[1])
	if err != nil {
		return err
	}
	release, err := selectedRelease(plan, args[2])
	if err != nil {
		return err
	}
	value := "direct\n"
	if usesFixedWorker(release) {
		value = "fixed-worker\n"
	}
	if release.Delivery != nil {
		if release.Delivery.Writer != "guardian" {
			return errors.New("production delivery writer is unsupported")
		}
		value = "guardian\n"
	}
	_, err = io.WriteString(output, value)
	return err
}

func newGuardianStore(key releaseguardian.Key, namespace, dependency string) (*releaseguardian.KubeStore, error) {
	config, err := loadComponentLeaseClientConfig()
	if err != nil {
		return nil, err
	}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("create Guardian client: %w", err)
	}
	return releaseguardian.NewKubeStore(client, []releaseguardian.TargetConfig{{
		Key: key, Namespace: namespace, MonitorComponent: key.Component, DependencyService: dependency,
	}})
}

func runGuardianSubmit(parent context.Context, args []string, output io.Writer) error {
	if len(args) != 2 && len(args) != 3 {
		return errors.New("usage: fugue-declarative-release guardian-submit PLAN_DIR [REPORT_FILE]")
	}
	files, err := readPlanDirectory(args[1])
	if err != nil {
		return err
	}
	plan, err := declarativerelease.DecodePlan(bytes.NewReader(files["release-plan.json"]))
	if err != nil {
		return err
	}
	artifact, err := declarativerelease.DecodeArtifactReceipt(bytes.NewReader(files["artifact-receipt.json"]))
	if err != nil {
		return err
	}
	release, err := selectedRelease(plan, artifact.Component)
	if err != nil {
		return err
	}
	if release.Delivery == nil || release.Delivery.Writer != "guardian" {
		return errors.New("component is not enrolled in Guardian delivery")
	}
	key := releaseguardian.Key{Component: release.ComponentID, Group: release.Delivery.Group}
	bundle, err := releaseguardian.DecodeExecutionBundle(files, key)
	if err != nil {
		return err
	}
	store, err := newGuardianStore(key, release.Workload.Namespace, release.Delivery.DependencyService)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 15*time.Minute)
	defer cancel()
	_, desired, submitErr := store.PublishDesired(ctx, key, files)
	var status releaseguardian.ReleaseStatus
	if submitErr == nil {
		status, submitErr = store.WaitForTerminal(ctx, key, desired, 3*time.Second)
	}
	view := releaseguardian.Explanation{Attempt: releaseguardian.DescribeAttempt(bundle, desired, status, submitErr)}
	var receipt []byte
	if status.StatusDigest != "" {
		view.Status = &status
		receipt, err = declarativerelease.CanonicalJSON(status)
		if err != nil {
			return errors.Join(submitErr, err)
		}
	}
	if submitErr != nil && canCheckCommittedEdge(bundle, desired, status) {
		var adopted bytes.Buffer
		if err := recoverVerifiedEdge(parent, store, bundle, desired, args[1], &adopted); err != nil {
			submitErr = errors.Join(submitErr, err)
		} else {
			receipt, submitErr = bytes.TrimSpace(adopted.Bytes()), nil
			view.Attempt.Outcome, view.Attempt.CommitState, view.Attempt.Next = "monitor_recovered", "committed", ""
		}
	}
	if len(receipt) != 0 {
		_, err = output.Write(append(receipt, '\n'))
	}
	if len(args) == 3 {
		readCtx, stop := context.WithTimeout(parent, 15*time.Second)
		defer stop()
		if monitor, readErr := store.LoadRecord(readCtx, key); readErr == nil {
			view.Monitor = &monitor
		} else {
			view.MonitorError = readErr.Error()
		}
		err = errors.Join(err, writeReport(args[2], view))
	}
	return errors.Join(submitErr, err)
}

func runPlan(args []string, output io.Writer) error {
	if len(args) != 5 {
		return errors.New("usage: fugue-declarative-release plan REGISTRY BASE_SHA HEAD_SHA CHANGED_PATHS_FILE")
	}
	registryPath, baseSHA, headSHA, changedPath := args[1], args[2], args[3], args[4]
	for _, revision := range []string{baseSHA, headSHA} {
		if err := exec.Command("git", "cat-file", "-e", revision+"^{commit}").Run(); err != nil {
			return fmt.Errorf("Git commit %s is unavailable: %w", revision, err)
		}
	}
	registry, err := loadProductionRegistry(registryPath)
	if err != nil {
		return err
	}
	registry, err = expandComponentDependencyRoots(registry)
	if err != nil {
		return err
	}
	changed, err := readChangedPaths(changedPath)
	if err != nil {
		return err
	}
	changed, err = addProductionRuntimeChanges(registry, headSHA, changed)
	if err != nil {
		return err
	}
	plan, err := productionPlan(registry, baseSHA, headSHA, changed)
	if err != nil {
		return err
	}
	if registry.EdgeGroupRegistryPath != "" && containsPath(changed, registry.EdgeGroupRegistryPath) {
		currentEdge, edgeErr := loadEdgeGroupRegistryFile(registry.EdgeGroupRegistryPath)
		if edgeErr != nil {
			return edgeErr
		}
		previousEdge, edgeErr := loadGitEdgeGroupRegistry(baseSHA, registryPath)
		if edgeErr != nil {
			return edgeErr
		}
		if edgeErr := declarativerelease.ValidateEdgeGroupRegistryUpdate(previousEdge, currentEdge, plan, changed); edgeErr != nil {
			return edgeErr
		}
	}
	if len(plan.Releases) > 0 || plan.Host != nil {
		parentRaw, parentErr := exec.Command("git", "rev-parse", headSHA+"^").Output()
		if parentErr != nil || strings.TrimSpace(string(parentRaw)) != baseSHA {
			return errors.New("runtime production atom must be one direct-child commit")
		}
		if err := bindWorkerTargets(registry, plan.Releases); err != nil {
			return err
		}
	}
	current := make(map[string]declarativerelease.Intent, len(plan.Releases))
	previous := make(map[string]declarativerelease.Intent, len(plan.Releases))
	superseded := make(declarativerelease.SupersededIntents, len(plan.Releases))
	previousConfigSHA := make(map[string]string, len(plan.Releases))
	for _, release := range plan.Releases {
		intent, intentErr := loadIntent(release.IntentPath)
		if intentErr != nil {
			return fmt.Errorf("load component %q intent: %w", release.ComponentID, intentErr)
		}
		if repo := intent.ExpectedPreviousRepository; repo != "" {
			// Only accept a move from the actual repository recorded at the prior Git revision.
			if !intent.ExpectedPreviousPresent || exec.Command("git", "merge-base", "--is-ancestor", intent.ExpectedPreviousConfigSHA, baseSHA).Run() != nil {
				return errors.New("registry migration requires a trusted predecessor")
			}
			raw, err := exec.Command("git", "show", intent.ExpectedPreviousConfigSHA+":"+registryPath).Output()
			if err != nil {
				return err
			}
			historical, err := declarativerelease.DecodeRegistry(bytes.NewReader(raw))
			if err != nil {
				return err
			}
			found := false
			for _, previous := range historical.Components {
				if previous.ID == release.ComponentID && previous.Artifact.Repository == repo {
					found = true
				}
			}
			if !found {
				return fmt.Errorf("component %q predecessor repository differs from Git", release.ComponentID)
			}
		}
		current[release.ComponentID] = intent
		prior, priorSHA, found, priorErr := loadGitIntent(baseSHA, release.IntentPath)
		if priorErr != nil {
			return fmt.Errorf("load component %q previous intent: %w", release.ComponentID, priorErr)
		}
		if found {
			previous[release.ComponentID] = prior
			previousConfigSHA[release.ComponentID] = resolvePreviousConfigSHA(baseSHA, release.IntentPath, intent, prior, priorSHA)
		}
		if intent.SupersedesFailedConfigSHA != "" {
			if !found {
				return fmt.Errorf("component %q superseded failed atom has no prior component intent", release.ComponentID)
			}
			if err := exec.Command("git", "merge-base", "--is-ancestor", intent.SupersedesFailedConfigSHA, baseSHA).Run(); err != nil {
				return fmt.Errorf("component %q superseded failed atom is not in the trusted base ancestry", release.ComponentID)
			}
			failedIntent, failedErr := loadGitIntentAt(intent.SupersedesFailedConfigSHA, release.IntentPath)
			if failedErr != nil {
				return fmt.Errorf("load component %q superseded failed atom: %w", release.ComponentID, failedErr)
			}
			if !isExactIntentAtomOrMerge(intent.SupersedesFailedConfigSHA, release.IntentPath) {
				return fmt.Errorf("component %q superseded failed atom is not an exact production intent atom", release.ComponentID)
			}
			if superseded[release.ComponentID] == nil {
				superseded[release.ComponentID] = make(map[string]declarativerelease.Intent, 1)
			}
			superseded[release.ComponentID][intent.SupersedesFailedConfigSHA] = failedIntent
			if err := exec.Command("git", "merge-base", "--is-ancestor", intent.ExpectedPreviousConfigSHA, baseSHA).Run(); err != nil {
				return fmt.Errorf("component %q recovered predecessor is not in the trusted base ancestry", release.ComponentID)
			}
			if !isExactIntentAtomOrMerge(intent.ExpectedPreviousConfigSHA, release.IntentPath) {
				return fmt.Errorf("component %q recovered predecessor is not an exact production intent atom", release.ComponentID)
			}
		}
	}
	bound, err := declarativerelease.BindIntents(registry, plan, current, previous, previousConfigSHA, superseded)
	if err != nil {
		return err
	}
	for _, release := range bound.Releases {
		if err := checkFrontGuard(release); err != nil {
			return err
		}
	}
	encoded, err := declarativerelease.CanonicalJSON(bound)
	if err != nil {
		return err
	}
	_, err = output.Write(append(encoded, '\n'))
	return err
}

func isExactIntentAtomOrMerge(revision, intentPath string) bool {
	raw, err := exec.Command("git", "rev-list", "-1", revision, "--", intentPath).CombinedOutput()
	if err == nil && strings.TrimSpace(string(raw)) == revision {
		return true
	}
	parents, err := exec.Command("git", "rev-list", "--parents", "-n", "1", revision).Output()
	return err == nil && len(strings.Fields(string(parents))) >= 3
}

func resolvePreviousConfigSHA(baseSHA, intentPath string, current, previous declarativerelease.Intent, previousIntentSHA string) string {
	declared := current.ExpectedPreviousConfigSHA
	if !current.ExpectedPreviousPresent || declared == "" || declared == previousIntentSHA {
		return previousIntentSHA
	}
	if err := exec.Command("git", "merge-base", "--is-ancestor", declared, baseSHA).Run(); err != nil {
		return previousIntentSHA
	}
	declaredIntent, err := loadGitIntentAt(declared, intentPath)
	declaredBytes, declaredErr := declarativerelease.CanonicalJSON(declaredIntent)
	previousBytes, previousErr := declarativerelease.CanonicalJSON(previous)
	if err != nil || declaredErr != nil || previousErr != nil || !bytes.Equal(declaredBytes, previousBytes) {
		return previousIntentSHA
	}
	return declared
}

func addProductionRuntimeChanges(registry declarativerelease.Registry, headSHA string, changed []string) ([]string, error) {
	componentsByIntent := make(map[string]declarativerelease.Component, len(registry.Components))
	for _, component := range registry.Components {
		componentsByIntent[component.IntentPath] = component
	}
	seenChanged := make(map[string]struct{}, len(changed))
	selected := make([]declarativerelease.Component, 0, 1)
	for _, changedPath := range changed {
		if _, exists := seenChanged[changedPath]; exists {
			return nil, fmt.Errorf("duplicate changed path %q", changedPath)
		}
		seenChanged[changedPath] = struct{}{}
		component, exists := componentsByIntent[changedPath]
		if !exists {
			continue
		}
		selected = append(selected, component)
	}
	if len(selected) == 0 {
		return changed, nil
	}
	merged := make(map[string]struct{}, len(changed)+32)
	for _, path := range changed {
		merged[path] = struct{}{}
	}
	selectedIDs := make(map[string]struct{}, len(selected))
	for _, component := range selected {
		selectedIDs[component.ID] = struct{}{}
		intent, err := loadIntent(component.IntentPath)
		if err != nil {
			return nil, fmt.Errorf("load component %q intent for production runtime diff: %w", component.ID, err)
		}
		if err := intent.Validate(); err != nil {
			return nil, fmt.Errorf("component %q intent for production runtime diff: %w", component.ID, err)
		}
		if intent.Component != component.ID {
			return nil, fmt.Errorf("component %q production runtime intent identity mismatch", component.ID)
		}
		if !intent.ExpectedPreviousPresent {
			continue
		}
		baseline := intent.ExpectedPreviousOCIRevision
		if err := exec.Command("git", "merge-base", "--is-ancestor", baseline, headSHA).Run(); err != nil {
			return nil, fmt.Errorf("component %q production OCI revision is not in target ancestry", component.ID)
		}
		raw, err := exec.Command("git", "diff", "--no-renames", "--name-only", baseline, headSHA, "--").Output()
		if err != nil {
			return nil, fmt.Errorf("compute component %q production runtime diff: %w", component.ID, err)
		}
		for _, path := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
			if path == "" || strings.HasSuffix(path, "_test.go") {
				continue
			}
			if path == component.ManifestPath {
				merged[path] = struct{}{}
				continue
			}
			for _, root := range component.SourceRoots {
				if pathMatchesComponentRoot(path, root) {
					merged[path] = struct{}{}
					break
				}
			}
		}
	}
	// Runtime-diff expansion is intentionally scoped to the selected component
	// lanes. Each release is built, receipted, prepared, and deployed by its own
	// component ID, so a commit may select several independently built artifacts
	// without importing an unselected component's intent or manifest.
	for _, component := range registry.Components {
		if _, ok := selectedIDs[component.ID]; ok {
			continue
		}
		delete(merged, component.ManifestPath)
		delete(merged, component.IntentPath)
	}
	result := make([]string, 0, len(merged))
	for path := range merged {
		result = append(result, path)
	}
	sort.Strings(result)
	return result, nil
}

func pathMatchesComponentRoot(filename, root string) bool {
	return filename == root || strings.HasPrefix(filename, strings.TrimSuffix(root, "/")+"/")
}

func containsPath(paths []string, want string) bool {
	for _, path := range paths {
		if path == want {
			return true
		}
	}
	return false
}

func loadEdgeGroupRegistryFile(path string) (declarativerelease.EdgeGroupRegistry, error) {
	file, err := os.Open(path)
	if err != nil {
		return declarativerelease.EdgeGroupRegistry{}, fmt.Errorf("open edge group registry: %w", err)
	}
	registry, decodeErr := declarativerelease.DecodeEdgeGroupRegistry(file)
	closeErr := file.Close()
	if decodeErr != nil {
		return declarativerelease.EdgeGroupRegistry{}, decodeErr
	}
	if closeErr != nil {
		return declarativerelease.EdgeGroupRegistry{}, closeErr
	}
	return registry, nil
}

func loadGitEdgeGroupRegistry(revision, registryPath string) (*declarativerelease.EdgeGroupRegistry, error) {
	raw, err := exec.Command("git", "show", revision+":"+registryPath).Output()
	if err != nil {
		return nil, fmt.Errorf("read previous production registry: %w", err)
	}
	base, err := declarativerelease.DecodeRegistry(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("decode previous production registry: %w", err)
	}
	if base.EdgeGroupRegistryPath == "" {
		return nil, nil
	}
	raw, err = exec.Command("git", "show", revision+":"+base.EdgeGroupRegistryPath).Output()
	if err != nil {
		return nil, fmt.Errorf("read previous edge group registry: %w", err)
	}
	edge, err := declarativerelease.DecodeEdgeGroupRegistry(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("decode previous edge group registry: %w", err)
	}
	return &edge, nil
}

func loadProductionRegistry(registryPath string) (declarativerelease.Registry, error) {
	registryFile, err := os.Open(registryPath)
	if err != nil {
		return declarativerelease.Registry{}, fmt.Errorf("open registry: %w", err)
	}
	registry, decodeErr := declarativerelease.DecodeRegistry(registryFile)
	closeErr := registryFile.Close()
	if decodeErr != nil {
		return declarativerelease.Registry{}, decodeErr
	}
	if closeErr != nil {
		return declarativerelease.Registry{}, closeErr
	}
	if registry.EdgeGroupRegistryPath == "" {
		return registry, nil
	}
	edgeFile, err := os.Open(registry.EdgeGroupRegistryPath)
	if err != nil {
		return declarativerelease.Registry{}, fmt.Errorf("open edge group registry: %w", err)
	}
	edgeRegistry, decodeEdgeErr := declarativerelease.DecodeEdgeGroupRegistry(edgeFile)
	closeEdgeErr := edgeFile.Close()
	if decodeEdgeErr != nil {
		return declarativerelease.Registry{}, decodeEdgeErr
	}
	if closeEdgeErr != nil {
		return declarativerelease.Registry{}, closeEdgeErr
	}
	return declarativerelease.MergeEdgeGroupRegistry(registry, edgeRegistry)
}

func expandComponentDependencyRoots(registry declarativerelease.Registry) (declarativerelease.Registry, error) {
	rootRaw, err := boundedExternal(context.Background(), nil, 32<<10, "git", "rev-parse", "--show-toplevel")
	if err != nil {
		return declarativerelease.Registry{}, fmt.Errorf("resolve repository root: %w", err)
	}
	root, err := filepath.Abs(strings.TrimSpace(string(rootRaw)))
	if err != nil || root == "" {
		return declarativerelease.Registry{}, errors.New("repository root is invalid")
	}
	// All components use the same checkout and build environment for this
	// invocation. Only the Go graph is shared, never component-specific roots.
	graphs := make(map[string][]string)
	for index := range registry.Components {
		component := &registry.Components[index]
		pkg := component.Artifact.BuildPackage
		deps, ok := graphs[pkg]
		if !ok {
			deps, err = repositoryDependencies(root, pkg)
			if err != nil {
				return declarativerelease.Registry{}, fmt.Errorf("resolve %s dependency graph: %w", component.ID, err)
			}
			graphs[pkg] = deps
		}
		roots := make(map[string]struct{}, len(component.SourceRoots)+len(deps))
		for _, value := range component.SourceRoots {
			roots[value] = struct{}{}
		}
		for _, value := range deps {
			roots[value] = struct{}{}
		}
		component.SourceRoots = make([]string, 0, len(roots))
		for value := range roots {
			component.SourceRoots = append(component.SourceRoots, value)
		}
		sort.Strings(component.SourceRoots)
	}
	if err := registry.Validate(); err != nil {
		return declarativerelease.Registry{}, fmt.Errorf("validate expanded component dependency graph: %w", err)
	}
	return registry, nil
}

func repositoryDependencies(root, pkg string) ([]string, error) {
	raw, err := boundedExternalInDirectory(context.Background(), root, nil, 4<<20, "go", "list", "-deps", "-f", "{{if and .Module .Dir}}{{.Dir}}{{end}}", pkg)
	if err != nil {
		return nil, err
	}
	deps := []string{".dockerignore", "go.mod", "go.sum"}
	for _, line := range strings.Split(string(raw), "\n") {
		directory := strings.TrimSpace(line)
		if directory == "" {
			continue
		}
		absolute, err := filepath.Abs(directory)
		if err != nil {
			return nil, err
		}
		relative, err := filepath.Rel(root, absolute)
		if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
			continue
		}
		deps = append(deps, filepath.ToSlash(relative))
	}
	return deps, nil
}

func runReceipt(args []string, output io.Writer) error {
	if len(args) != 4 {
		return errors.New("usage: fugue-declarative-release receipt PLAN COMPONENT REGISTRY_VERIFICATION")
	}
	planFile, err := os.Open(args[1])
	if err != nil {
		return fmt.Errorf("open release plan: %w", err)
	}
	plan, decodePlanErr := declarativerelease.DecodePlan(planFile)
	closePlanErr := planFile.Close()
	if decodePlanErr != nil {
		return decodePlanErr
	}
	if closePlanErr != nil {
		return closePlanErr
	}
	verificationFile, err := os.Open(args[3])
	if err != nil {
		return fmt.Errorf("open registry verification: %w", err)
	}
	verification, decodeVerificationErr := declarativerelease.DecodeRegistryVerification(verificationFile)
	closeVerificationErr := verificationFile.Close()
	if decodeVerificationErr != nil {
		return decodeVerificationErr
	}
	if closeVerificationErr != nil {
		return closeVerificationErr
	}
	receipt, err := declarativerelease.MaterializeArtifactReceipt(plan, args[2], verification)
	if err != nil {
		return err
	}
	encoded, err := declarativerelease.CanonicalJSON(receipt)
	if err != nil {
		return err
	}
	_, err = output.Write(append(encoded, '\n'))
	return err
}

func runEmitGitHubOutput(args []string) error {
	if len(args) != 3 {
		return errors.New("usage: fugue-declarative-release emit-github-output PLAN GITHUB_OUTPUT")
	}
	plan, err := readPlan(args[1])
	if err != nil {
		return err
	}
	type matrixEntry struct {
		Component   string `json:"component"`
		BuildLane   string `json:"build_lane,omitempty"`
		Concurrency string `json:"concurrency,omitempty"`
	}
	type matrix struct {
		Include []matrixEntry `json:"include"`
	}
	value := matrix{Include: make([]matrixEntry, 0, len(plan.Releases))}
	candidates := matrix{Include: make([]matrixEntry, 0, len(plan.Releases))}
	inputs := make(map[string]declarativerelease.Artifact)
	edgeControl := matrix{Include: make([]matrixEntry, 0, 1)}
	edgeClient := matrix{Include: make([]matrixEntry, 0, 1)}
	edgeWorker := matrix{Include: make([]matrixEntry, 0, 1)}
	components := make([]string, 0, len(plan.Releases))
	for _, release := range plan.Releases {
		// Never submit a second writer for a native target, including during
		// the transition from the previous container repository.
		if release.ComponentID == "telemetry" || usesFixedWorker(release) ||
			strings.HasPrefix(release.Artifact.Repository, "release-registry.fugue.internal/platform/") {
			continue
		}
		repositoryDigest := sha256.Sum256([]byte(release.Artifact.Repository))
		build := matrixEntry{Component: release.ComponentID, BuildLane: fmt.Sprintf("%x", repositoryDigest[:8])}
		value.Include = append(value.Include, build)
		// One tag has one producer. Each component still gets its own receipt.
		artifact := release.Artifact
		if prior, found := inputs[build.BuildLane]; found {
			if prior.Repository != artifact.Repository || prior.Dockerfile != artifact.Dockerfile || prior.Context != artifact.Context {
				return fmt.Errorf("conflicting image inputs for build lane %s", build.BuildLane)
			}
		} else {
			inputs[build.BuildLane] = artifact
			candidates.Include = append(candidates.Include, build)
		}
		entry := matrixEntry{Component: release.ComponentID, Concurrency: release.Concurrency}
		switch {
		case strings.HasPrefix(release.ComponentID, "edge-client-"):
			edgeClient.Include = append(edgeClient.Include, entry)
		case strings.HasPrefix(release.ComponentID, "edge-control-"):
			edgeControl.Include = append(edgeControl.Include, entry)
		case strings.HasPrefix(release.ComponentID, "edge-worker-"):
			edgeWorker.Include = append(edgeWorker.Include, entry)
		}
		components = append(components, release.ComponentID)
	}
	encoded, err := declarativerelease.CanonicalJSON(value)
	if err != nil {
		return err
	}
	candidateJSON, err := declarativerelease.CanonicalJSON(candidates)
	if err != nil {
		return err
	}
	componentJSON, err := declarativerelease.CanonicalJSON(components)
	if err != nil {
		return err
	}
	edgeControlJSON, err := declarativerelease.CanonicalJSON(edgeControl)
	if err != nil {
		return err
	}
	edgeClientJSON, err := declarativerelease.CanonicalJSON(edgeClient)
	if err != nil {
		return err
	}
	edgeWorkerJSON, err := declarativerelease.CanonicalJSON(edgeWorker)
	if err != nil {
		return err
	}
	info, err := os.Lstat(args[2])
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() > 1<<20 {
		return errors.New("GITHUB_OUTPUT file is invalid")
	}
	file, err := os.OpenFile(args[2], os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	_, writeErr := fmt.Fprintf(
		file,
		"release_count=%d\nrelease_matrix=%s\ncandidate_matrix=%s\nrelease_components=%s\nedge_client_count=%d\nedge_client_matrix=%s\nedge_control_count=%d\nedge_control_matrix=%s\nedge_worker_count=%d\nedge_worker_matrix=%s\n",
		len(value.Include), encoded, candidateJSON, componentJSON, len(edgeClient.Include), edgeClientJSON, len(edgeControl.Include), edgeControlJSON, len(edgeWorker.Include), edgeWorkerJSON,
	)
	if writeErr == nil && plan.Host != nil {
		_, writeErr = fmt.Fprintln(file, "host_publication=true")
	}
	closeErr := file.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func runPrepare(args []string, output io.Writer) (resultErr error) {
	if len(args) != 5 && len(args) != 6 {
		return errors.New("usage: fugue-declarative-release prepare PLAN COMPONENT ARTIFACT_RECEIPT PLAN_DIR [REPORT_FILE]")
	}
	plan, err := readPlan(args[1])
	if err != nil {
		return err
	}
	release, err := selectedRelease(plan, args[2])
	if err != nil {
		return err
	}
	if len(args) == 6 {
		defer func() {
			if resultErr != nil {
				a := releaseguardian.PreflightAttempt(plan.HeadSHA, release, resultErr)
				a.Outcome = "prepare_blocked"
				resultErr = errors.Join(resultErr, writeReport(args[5], releaseguardian.Explanation{Attempt: a}))
			}
		}()
	}
	receiptFile, err := os.Open(args[3])
	if err != nil {
		return err
	}
	receipt, decodeReceiptErr := declarativerelease.DecodeArtifactReceipt(receiptFile)
	closeReceiptErr := receiptFile.Close()
	if decodeReceiptErr != nil {
		return decodeReceiptErr
	}
	if closeReceiptErr != nil {
		return closeReceiptErr
	}
	if err := verifyPlanCheckout(plan, receipt.ImmutableRef); err != nil {
		return err
	}
	manifestRaw, err := checkedManifest(release)
	if err != nil {
		return err
	}
	var exactGuardianLKG []byte
	var lkgManifest []byte
	if release.Delivery != nil && release.Delivery.Writer == "guardian" {
		key := releaseguardian.Key{Component: release.ComponentID, Group: release.Delivery.Group}
		store, storeErr := newGuardianStore(key, release.Workload.Namespace, release.Delivery.DependencyService)
		if storeErr != nil {
			return storeErr
		}
		exactGuardianLKG, err = store.LoadStableLKG(context.Background(), key, release)
		if err != nil {
			return err
		}
		lkgManifest = exactGuardianLKG
	} else {
		var lkgErr error
		lkgManifest, lkgErr = loadLKGManifest(release)
		if lkgErr != nil {
			return lkgErr
		}
		if lkgManifest != nil {
			lkgManifest, err = declarativerelease.MaterializePredecessorManifestTemplate(lkgManifest, release.ManifestVariables)
			if err != nil {
				return err
			}
		}
	}
	var lkgReader io.Reader
	if lkgManifest != nil {
		lkgReader = bytes.NewReader(lkgManifest)
	}
	rendered, renderErr := declarativerelease.RenderManifests(plan, args[2], receipt, bytes.NewReader(manifestRaw), lkgReader)
	if renderErr != nil {
		return renderErr
	}
	if exactGuardianLKG != nil {
		rendered, err = declarativerelease.BindGuardianLKG(plan, args[2], rendered, exactGuardianLKG)
		if err != nil {
			return err
		}
	}
	rendered, err = bindPostgresCPUPolicy(release, rendered)
	if err != nil {
		return err
	}
	cluster, err := newKubectlCluster()
	if err != nil {
		return err
	}
	prepareTimeout := 3 * time.Minute
	if release.Transition != nil && release.Transition.EdgeGroupAB != nil {
		prepareTimeout = 5 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), prepareTimeout)
	defer cancel()
	if release.Transition != nil && release.Transition.EdgeGroupAB != nil && release.Delivery != nil && release.Delivery.Writer == "guardian" {
		state, stateErr := cluster.readEdgeReleasePredecessor(ctx, release, *release.Transition.EdgeGroupAB)
		if stateErr != nil {
			return fmt.Errorf("read edge candidate active slot: %w", stateErr)
		}
		rendered, err = cluster.bindServingEdgeDeclaration(plan, release, state, rendered)
		if err != nil {
			return err
		}
	}
	prepared, err := declarativerelease.PrepareExecution(ctx, cluster, plan, args[2], receipt, rendered, time.Now())
	if err != nil {
		return err
	}
	if err := writePlanDirectory(args[4], plan, receipt, rendered, prepared); err != nil {
		return err
	}
	encoded, err := declarativerelease.CanonicalJSON(prepared)
	if err != nil {
		return err
	}
	_, err = output.Write(append(encoded, '\n'))
	return err
}

func loadLKGManifest(release declarativerelease.PlanRelease) ([]byte, error) {
	if !release.ExpectedPreviousPresent {
		return nil, nil
	}
	if strings.HasPrefix(release.IntentPath, fleetRoot) {
		previous, err := fleetPredecessor(release)
		if err != nil {
			return nil, err
		}
		return fleetFrontRollback(release, previous.Forward)
	}
	manifestPath, err := historicalComponentManifestPath(release.ExpectedPreviousConfigSHA, release.ComponentID)
	if err != nil {
		return nil, err
	}
	object := release.ExpectedPreviousConfigSHA + ":" + manifestPath
	content, err := exec.Command("git", "show", object).CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("read previous component manifest: %w", err)
	}
	return content, nil
}

func historicalComponentManifestPath(revision, componentID string) (string, error) {
	registry, err := loadProductionRegistry("deploy/releases/components.json")
	if err != nil {
		return "", err
	}
	for _, component := range registry.Components {
		if component.ID != componentID {
			continue
		}
		if err := exec.Command("git", "cat-file", "-e", revision+":"+component.ManifestPath).Run(); err != nil {
			return "", fmt.Errorf("previous component manifest %q is absent: %w", component.ManifestPath, err)
		}
		return component.ManifestPath, nil
	}
	return "", fmt.Errorf("previous production registry does not contain component %q", componentID)
}
func runExecute(args []string, output io.Writer) error {
	return runExecuteContext(context.Background(), args, output)
}

func runExecuteContext(parent context.Context, args []string, output io.Writer) error {
	if len(args) != 2 {
		return errors.New("usage: fugue-declarative-release execute PLAN_DIR")
	}
	files, err := readPlanDirectory(args[1])
	if err != nil {
		return err
	}
	plan, err := declarativerelease.DecodePlan(bytes.NewReader(files["release-plan.json"]))
	if err != nil {
		return err
	}
	prepared, err := declarativerelease.DecodeRecordedExecutionPlan(bytes.NewReader(files["execution-plan.json"]), plan, files["forward.json"], files["lkg.json"])
	if err != nil {
		return err
	}
	receipt, err := declarativerelease.DecodeArtifactReceipt(bytes.NewReader(files["artifact-receipt.json"]))
	if err != nil {
		return err
	}
	if prepared.ArtifactDigest != receipt.ReceiptDigest || prepared.Component != receipt.Component ||
		prepared.ConfigSHA != receipt.ConfigSHA || prepared.Forward.ImageRef != receipt.ImmutableRef {
		return errors.New("execution plan is not bound to its immutable artifact receipt")
	}
	// Validate the complete immutable identity before reporting a time-window
	// rejection. No client or mutation Lease exists at this point.
	resuming := args[0] == "resume-worker-drain"
	originalPrepared := prepared
	if _, freshnessErr := declarativerelease.DecodeExecutionPlan(bytes.NewReader(files["execution-plan.json"]), plan, files["forward.json"], files["lkg.json"]); freshnessErr != nil && !resuming {
		result := declarativerelease.ExecutionResult{
			APIVersion: declarativerelease.ExecutionPlanAPIVersion, Kind: declarativerelease.ExecutionResultKind,
			Component: prepared.Component, ConfigSHA: prepared.ConfigSHA, ExecutionPlanDigest: prepared.PlanDigest,
			Status: "failed-no-write", Reason: "execution-plan-time-window-rejected", FailureDetail: freshnessErr.Error(),
		}
		unsigned, encodeErr := declarativerelease.CanonicalJSON(result)
		if encodeErr != nil {
			return encodeErr
		}
		result.ReceiptDigest = fmt.Sprintf("sha256:%x", sha256.Sum256(unsigned))
		encoded, encodeErr := declarativerelease.CanonicalJSON(result)
		if encodeErr != nil {
			return encodeErr
		}
		if _, writeErr := output.Write(append(encoded, '\n')); writeErr != nil {
			return writeErr
		}
		return freshnessErr
	}
	cluster, err := newKubectlCluster()
	if err != nil {
		return err
	}
	release, err := selectedRelease(plan, prepared.Component)
	if err != nil {
		return err
	}
	if err := checkFrontGuard(release); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, releaseExecutionTimeout(release, cluster.timeout))
	defer cancel()
	guardianWorker := release.Transition != nil && release.Transition.Type == "edge-group-ab" && release.Transition.EdgeGroupAB != nil &&
		release.Delivery != nil && release.Delivery.Writer == "guardian" && os.Getenv("FUGUE_COMPONENT_LEASE_OWNER") == "guardian"
	if resuming && !guardianWorker {
		return errors.New("only an enrolled Guardian Worker can resume a drain")
	}
	if guardianWorker && !prepared.AlreadyConverged {
		if resuming {
			if err := requireCurrentWorkerWait(ctx, release, prepared); err != nil {
				return err
			}
		}
		drainErr := cluster.inspectInactiveWorkers(ctx, release, prepared.Forward, files["forward.json"])
		if errors.Is(drainErr, declarativerelease.ErrInactiveWorkerDraining) {
			return writeWorkerDrainWait(output, prepared, drainErr)
		}
		if resuming {
			if drainErr != nil {
				return fmt.Errorf("observe inactive Worker before resuming: %w", drainErr)
			}
			fresh, err := prepareAfterWorkerDrain(ctx, cluster, plan, receipt, prepared, files)
			if err != nil {
				return err
			}
			files["execution-plan.json"], err = declarativerelease.CanonicalJSON(fresh)
			if err != nil {
				return err
			}
			prepared = fresh
		}
	} else if resuming {
		return errors.New("converged executions cannot resume a Worker drain")
	}
	leaseCoordinator, err := newComponentLeaseCoordinator()
	if err != nil {
		return err
	}
	heldLease, err := leaseCoordinator.acquire(ctx, release, prepared.ConfigSHA)
	if err != nil {
		return fmt.Errorf("acquire component mutation lease: %w", err)
	}
	// A newer DesiredRelease might have been published during read-only
	// preparation. Rebind the original wait while holding the mutation lease.
	if resuming {
		err := requireCurrentWorkerWait(ctx, release, originalPrepared)
		if err == nil {
			err = cluster.inspectInactiveWorkers(ctx, release, prepared.Forward, files["forward.json"])
		}
		if err != nil {
			releaseCtx, releaseCancel := componentLeaseFinalizationContext(ctx)
			defer releaseCancel()
			if releaseErr := leaseCoordinator.release(releaseCtx, heldLease); releaseErr != nil {
				return errors.Join(err, releaseErr)
			}
			if errors.Is(err, declarativerelease.ErrInactiveWorkerDraining) {
				return writeWorkerDrainWait(output, originalPrepared, err)
			}
			return err
		}
	}
	result := declarativerelease.Execute(ctx, cluster, plan, prepared, files["forward.json"], files["lkg.json"])
	// Every executor result is a canonical terminal result, including a
	// compensated or terminal failure result. Finalize the component lease with
	// the held UID/RV/holder CAS on every path; an unknown CAS result remains an
	// explicit error and never becomes an unconditional cleanup.
	if !finalizeComponentLeaseStatus(result.Status) {
		return errors.New("component release produced a non-terminal status")
	}
	var monitorRecordErr error
	if result.Status == "verified" {
		monitor, monitorErr := newMonitorStore()
		if monitorErr != nil {
			monitorRecordErr = monitorErr
		} else {
			finalizeCtx, finalizeCancel := componentLeaseFinalizationContext(ctx)
			_, monitorRecordErr = monitor.persistVerified(finalizeCtx, release, files, result)
			finalizeCancel()
		}
	}
	leaseCtx, leaseCancel := componentLeaseFinalizationContext(ctx)
	leaseReleaseErr := leaseCoordinator.release(leaseCtx, heldLease)
	leaseCancel()
	encoded, err := declarativerelease.CanonicalJSON(result)
	if err != nil {
		return err
	}
	if _, err := output.Write(append(encoded, '\n')); err != nil {
		return err
	}
	return executeTerminalError(result, heldLease.Holder, leaseReleaseErr, monitorRecordErr)
}

func executeTerminalError(result declarativerelease.ExecutionResult, holder string, leaseReleaseErr, monitorRecordErr error) error {
	if leaseReleaseErr != nil {
		return fmt.Errorf("component release terminal state is recorded but lease release is unproven: %w", leaseReleaseErr)
	}
	if monitorRecordErr != nil {
		return fmt.Errorf("component release is verified but its continuous rollback record is unproven: %w", monitorRecordErr)
	}
	// For the Guardian subprocess, exit zero acknowledges delivery of a known
	// outcome, not a successful rollout. A verified no-write refusal (for
	// example, a Front still draining) must reach Guardian's safe terminal
	// branch instead of masquerading as a lost result. Direct CI callers
	// still use the process exit status to fail an unsuccessful deploy.
	if _, guardian := guardianLeasePodUID(holder, result.Component); guardian && result.Status == "failed-no-write" {
		return nil
	}
	if result.Status != "verified" {
		return fmt.Errorf("component release ended with status=%s reason=%s", result.Status, result.Reason)
	}
	return nil
}

func finalizeComponentLeaseStatus(status string) bool {
	switch status {
	case "verified", "compensated", "failed-no-write", "recovery-required":
		return true
	default:
		return false
	}
}

func runReconcile(args []string, output io.Writer) error {
	if len(args) != 2 && len(args) != 3 {
		return errors.New("usage: fugue-declarative-release reconcile PLAN_DIR [EXISTING_RESULT]")
	}
	if len(args) == 3 {
		if file, openErr := os.Open(args[2]); openErr == nil {
			_, decodeErr := declarativerelease.DecodeExecutionResult(file)
			closeErr := file.Close()
			if decodeErr == nil && closeErr == nil {
				return errors.New("executor already emitted a canonical terminal receipt; read-only replacement is forbidden")
			}
		} else if !errors.Is(openErr, os.ErrNotExist) {
			return fmt.Errorf("inspect existing executor result: %w", openErr)
		}
	}
	files, err := readPlanDirectory(args[1])
	if err != nil {
		return err
	}
	plan, err := declarativerelease.DecodePlan(bytes.NewReader(files["release-plan.json"]))
	if err != nil {
		return err
	}
	prepared, err := declarativerelease.DecodeExecutionPlan(bytes.NewReader(files["execution-plan.json"]), plan, files["forward.json"], files["lkg.json"])
	if err != nil {
		return err
	}
	receipt, err := declarativerelease.DecodeArtifactReceipt(bytes.NewReader(files["artifact-receipt.json"]))
	if err != nil || prepared.ArtifactDigest != receipt.ReceiptDigest || prepared.Component != receipt.Component || prepared.ConfigSHA != receipt.ConfigSHA || prepared.Forward.ImageRef != receipt.ImmutableRef {
		return errors.New("execution reconcile is not bound to its immutable artifact receipt")
	}
	release, err := selectedRelease(plan, prepared.Component)
	if err != nil {
		return err
	}
	reconcileTimeout := 3 * time.Minute
	if release.Transition != nil && release.Transition.EdgeGroupAB != nil {
		reconcileTimeout = 6 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), reconcileTimeout)
	defer cancel()
	cluster, err := newKubectlCluster()
	if err != nil {
		return err
	}
	result := declarativerelease.ReconcileExecution(ctx, cluster, plan, prepared, files["forward.json"], files["lkg.json"])
	encoded, err := declarativerelease.CanonicalJSON(result)
	if err != nil {
		return err
	}
	if _, err := output.Write(append(encoded, '\n')); err != nil {
		return err
	}
	if result.Status != "verified" {
		return fmt.Errorf("component release reconciliation ended with status=%s reason=%s", result.Status, result.Reason)
	}
	return nil
}

func readPlan(filename string) (declarativerelease.Plan, error) {
	file, err := os.Open(filename)
	if err != nil {
		return declarativerelease.Plan{}, err
	}
	defer file.Close()
	return declarativerelease.DecodePlan(file)
}

func writePlanDirectory(directory string, plan declarativerelease.Plan, receipt declarativerelease.ArtifactReceipt, rendered declarativerelease.RenderedManifests, prepared declarativerelease.ExecutionPlan) error {
	if _, err := os.Lstat(directory); !errors.Is(err, os.ErrNotExist) {
		return errors.New("execution plan directory already exists or cannot be inspected")
	}
	if err := os.Mkdir(directory, 0o700); err != nil {
		return err
	}
	values := map[string][]byte{
		"forward.json": rendered.Forward,
		"lkg.json":     rendered.LKG,
	}
	for name, value := range map[string]any{
		"release-plan.json":     plan,
		"artifact-receipt.json": receipt,
		"execution-plan.json":   prepared,
	} {
		encoded, err := declarativerelease.CanonicalJSON(value)
		if err != nil {
			return err
		}
		values[name] = encoded
	}
	for name, value := range values {
		if err := writeExclusive(filepath.Join(directory, name), append(value, '\n')); err != nil {
			return err
		}
	}
	return nil
}

func writeExclusive(filename string, value []byte) error {
	file, err := os.OpenFile(filename, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := file.Write(value); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func readPlanDirectory(directory string) (map[string][]byte, error) {
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 {
		return nil, errors.New("execution plan directory type or mode is invalid")
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		return nil, err
	}
	want := []string{"artifact-receipt.json", "execution-plan.json", "forward.json", "lkg.json", "release-plan.json"}
	got := make([]string, 0, len(entries))
	result := make(map[string][]byte, len(entries))
	for _, entry := range entries {
		got = append(got, entry.Name())
		fileInfo, err := entry.Info()
		if err != nil || !fileInfo.Mode().IsRegular() || fileInfo.Mode().Perm() != 0o600 || fileInfo.Size() < 1 || fileInfo.Size() > 4<<20 {
			return nil, fmt.Errorf("execution plan file %q is invalid", entry.Name())
		}
		content, err := os.ReadFile(filepath.Join(directory, entry.Name()))
		if err != nil {
			return nil, err
		}
		result[entry.Name()] = bytes.TrimSpace(content)
	}
	sort.Strings(got)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		return nil, errors.New("execution plan file set is invalid")
	}
	if _, err := declarativerelease.DecodeArtifactReceipt(bytes.NewReader(result["artifact-receipt.json"])); err != nil {
		return nil, err
	}
	return result, nil
}

func readChangedPaths(filename string) ([]string, error) {
	info, err := os.Lstat(filename)
	if err != nil {
		return nil, fmt.Errorf("stat changed path file: %w", err)
	}
	if !info.Mode().IsRegular() || info.Size() < 1 || info.Size() > maxChangedPathsBytes {
		return nil, errors.New("changed path file type/size is invalid")
	}
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	paths := make([]string, 0)
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 4096), maxChangedPathsBytes)
	for scanner.Scan() {
		value := scanner.Text()
		if value == "" || strings.TrimSpace(value) != value {
			return nil, errors.New("changed path line is empty or non-canonical")
		}
		paths = append(paths, value)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return paths, nil
}

func loadIntent(filename string) (declarativerelease.Intent, error) {
	file, err := os.Open(filename)
	if err != nil {
		return declarativerelease.Intent{}, err
	}
	defer file.Close()
	return declarativerelease.DecodeIntent(file)
}

func loadGitIntent(baseSHA, filename string) (declarativerelease.Intent, string, bool, error) {
	clean := filepath.ToSlash(filepath.Clean(filename))
	if clean != filename || strings.HasPrefix(clean, "../") || filepath.IsAbs(clean) {
		return declarativerelease.Intent{}, "", false, errors.New("intent path is invalid")
	}
	object := baseSHA + ":" + clean
	if err := exec.Command("git", "cat-file", "-e", object).Run(); err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return declarativerelease.Intent{}, "", false, nil
		}
		return declarativerelease.Intent{}, "", false, err
	}
	command := exec.Command("git", "show", object)
	content, err := command.CombinedOutput()
	if err != nil {
		return declarativerelease.Intent{}, "", false, err
	}
	intent, err := declarativerelease.DecodeIntent(bytes.NewReader(content))
	if err != nil {
		return declarativerelease.Intent{}, "", false, err
	}
	commitRaw, err := exec.Command("git", "rev-list", "--first-parent", "-1", baseSHA, "--", clean).CombinedOutput()
	if err != nil {
		return declarativerelease.Intent{}, "", false, err
	}
	commit := strings.TrimSpace(string(commitRaw))
	if len(commit) != 40 || strings.Trim(commit, "0123456789abcdef") != "" {
		return declarativerelease.Intent{}, "", false, errors.New("previous component intent commit is invalid")
	}
	return intent, commit, true, nil
}

func loadGitIntentAt(commitSHA, filename string) (declarativerelease.Intent, error) {
	clean := filepath.ToSlash(filepath.Clean(filename))
	if clean != filename || strings.HasPrefix(clean, "../") || filepath.IsAbs(clean) {
		return declarativerelease.Intent{}, errors.New("intent path is invalid")
	}
	if len(commitSHA) != 40 || strings.Trim(commitSHA, "0123456789abcdef") != "" {
		return declarativerelease.Intent{}, errors.New("intent commit is invalid")
	}
	content, err := exec.Command("git", "show", commitSHA+":"+clean).CombinedOutput()
	if err != nil {
		return declarativerelease.Intent{}, err
	}
	return declarativerelease.DecodeIntent(bytes.NewReader(content))
}
