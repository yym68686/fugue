// Package declarativerelease defines the single production release contract.
//
// The package is intentionally side-effect free. It validates the component
// registry and immutable production intents, then computes the exact set of
// independently deployable lanes selected by a Git change. Build and cluster
// mutation code consume this plan; they do not reimplement component impact
// rules.
package declarativerelease

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/edgetopology"
	"io"
	"net/netip"
	"path"
	"regexp"
	"sort"
	"strings"
)

const (
	RegistryAPIVersion = "release.fugue.dev/v2"
	RegistryKind       = "ProductionComponentRegistry"
	IntentAPIVersion   = "release.fugue.dev/v2"
	IntentKind         = "ProductionComponentIntent"
)

var (
	componentIDPattern           = regexp.MustCompile(`^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$`)
	edgeGroupIDPattern           = regexp.MustCompile(edgetopology.AuthorityIDPattern)
	shaPattern                   = regexp.MustCompile(`^[0-9a-f]{40}$`)
	digestPattern                = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	repositoryPattern            = regexp.MustCompile(`^[a-z0-9.-]+(?::[0-9]+)?/[a-z0-9._/-]+$`)
	manifestVariableNamePattern  = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)
	manifestVariableValuePattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?$`)
	publicCanaryHostPattern      = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?$`)
	fieldManagerPattern          = regexp.MustCompile(
		`^[a-z0-9](?:[a-z0-9.-]{0,126}[a-z0-9])?$`,
	)
)

// Registry is the reviewed, repository-local inventory of all independently
// releasable production components. Components are ordered by ID so that the
// registry has one canonical representation.
type Registry struct {
	APIVersion            string      `json:"apiVersion"`
	Kind                  string      `json:"kind"`
	EdgeGroupRegistryPath string      `json:"edgeGroupRegistryPath,omitempty"`
	Components            []Component `json:"components"`
}

// Component contains only static release mechanics. Runtime version choices
// belong to Intent and immutable build receipts.
type Component struct {
	ID                string            `json:"id"`
	Family            string            `json:"family"`
	IntentPath        string            `json:"intentPath"`
	ManifestPath      string            `json:"manifestPath"`
	ManifestVariables map[string]string `json:"manifestVariables,omitempty"`
	SourceRoots       []string          `json:"sourceRoots"`
	Artifact          Artifact          `json:"artifact"`
	ArtifactTargets   []ArtifactTarget  `json:"artifactTargets,omitempty"`
	Workload          Workload          `json:"workload"`
	Transition        *Transition       `json:"transition,omitempty"`
	Health            []HealthProbe     `json:"health"`
	Concurrency       string            `json:"concurrency"`
	Delivery          *Delivery         `json:"delivery,omitempty"`
}

// Delivery selects the production writer for one component. The default is
// the existing direct GitHub executor. Guardian delivery is explicitly
// enrolled per component/group so migration cannot silently change another
// component's writer.
type Delivery struct {
	Writer            string `json:"writer"`
	Group             string `json:"group,omitempty"`
	DependencyService string `json:"dependencyService,omitempty"`
}

// ArtifactTarget identifies every container in the component resource set
// that must run the component's one immutable OCI artifact. This keeps image
// materialization declarative for multi-workload components without allowing
// arbitrary JSON patches or executable hooks.
type ArtifactTarget struct {
	APIVersion    string `json:"apiVersion"`
	Kind          string `json:"kind"`
	Namespace     string `json:"namespace"`
	Name          string `json:"name"`
	Container     string `json:"container"`
	ContainerType string `json:"containerType"`
}

// RuntimeResourceTarget identifies the one reviewed, non-code portion of a
// workload that must survive a code rollback. Only the Kubernetes container
// resources object is copied from the forward manifest; image, provenance,
// command, environment, selectors and all other fields remain the immutable
// predecessor values.
type RuntimeResourceTarget struct {
	APIVersion    string `json:"apiVersion"`
	Kind          string `json:"kind"`
	Namespace     string `json:"namespace"`
	Name          string `json:"name"`
	Container     string `json:"container"`
	ContainerType string `json:"containerType"`
}

type Artifact struct {
	Repository   string `json:"repository"`
	Dockerfile   string `json:"dockerfile"`
	Context      string `json:"context"`
	BuildPackage string `json:"buildPackage"`
}

type Workload struct {
	APIVersion           string `json:"apiVersion"`
	Kind                 string `json:"kind"`
	Namespace            string `json:"namespace"`
	Name                 string `json:"name"`
	Container            string `json:"container"`
	FieldManager         string `json:"fieldManager"`
	Replicas             int    `json:"replicas"`
	PreservedUnavailable int    `json:"preservedUnavailable,omitempty"`
	NodeParticipation    string `json:"nodeParticipation,omitempty"`
	RolloutMode          string `json:"rolloutMode"`
	HealthTimeoutSeconds int    `json:"healthTimeoutSeconds,omitempty"`
}

// Transition declares the one non-standard rollout primitive that cannot be
// delegated to a Kubernetes workload controller. It is data, not an
// executable hook: the production entrypoint implements this exact allowlist
// and rejects arbitrary commands or component-name based behavior.
type Transition struct {
	Type        string                 `json:"type"`
	EdgeGroupAB *EdgeGroupABTransition `json:"edgeGroupAB,omitempty"`
}

// EdgeGroupABTransition binds one edge group to its front and worker slots.
// Each node owns its activation file locally, so the transition is performed
// and verified independently on every declared group node.
type EdgeGroupABTransition struct {
	GroupID             string `json:"groupId"`
	CandidateStageURL   string `json:"candidateStageUrl,omitempty"`
	CandidateKeyring    string `json:"candidateKeyring,omitempty"`
	FrontName           string `json:"frontName"`
	WorkerAName         string `json:"workerAName"`
	WorkerBName         string `json:"workerBName"`
	WorkerContainer     string `json:"workerContainer"`
	ActivationStatePath string `json:"activationStatePath"`
	CASBinary           string `json:"casBinary"`
	ExpectedNodes       int    `json:"expectedNodes"`
	SoakSeconds         int    `json:"soakSeconds"`
}

// HealthProbe is data, not an executable hook. The production entrypoint
// supports this fixed allowlist and rejects arbitrary commands.
type HealthProbe struct {
	Type            string `json:"type"`
	Name            string `json:"name"`
	Port            string `json:"port,omitempty"`
	Path            string `json:"path,omitempty"`
	Expected        string `json:"expected,omitempty"`
	Address         string `json:"address,omitempty"`
	Host            string `json:"host,omitempty"`
	SourceWorkload  string `json:"sourceWorkload,omitempty"`
	SourceContainer string `json:"sourceContainer,omitempty"`
}

// Intent is changed in the same final commit as runtime code. Desired source
// identity is therefore the immutable push SHA and is deliberately absent
// from this document; self-referential Git commits are forbidden.
type Intent struct {
	APIVersion                  string                  `json:"apiVersion"`
	Kind                        string                  `json:"kind"`
	Component                   string                  `json:"component"`
	Generation                  int                     `json:"generation"`
	ExpectedPreviousPresent     bool                    `json:"expectedPreviousPresent"`
	ExpectedPreviousConfigSHA   string                  `json:"expectedPreviousConfigSha"`
	ExpectedPreviousManifestSHA string                  `json:"expectedPreviousManifestSha"`
	ExpectedPreviousOCIRevision string                  `json:"expectedPreviousOciRevision"`
	ExpectedPreviousRepository  string                  `json:"expectedPreviousRepository,omitempty"`
	ExpectedPreviousImageDigest string                  `json:"expectedPreviousImageDigest"`
	SupersedesFailedConfigSHA   string                  `json:"supersedesFailedConfigSha,omitempty"`
	UnreadyFrontGuardDigest     string                  `json:"unreadyFrontGuardDigest,omitempty"`
	RuntimeResourcesFromForward []RuntimeResourceTarget `json:"runtimeResourcesFromForward,omitempty"`
	Rollback                    string                  `json:"rollback"`
}

const HostIntentPath = "deploy/edge-host/package.json"

// A published package can be installed by a later host handoff. It never
// authorizes a change to a cluster component, a host or a traffic selector.
type HostPublication struct {
	Schema     string `json:"schema"`
	Arch       string `json:"arch"`
	Generation int64  `json:"generation"`
}

func (intent HostPublication) valid() bool {
	return intent.Schema == "fugue.edge-host-publication/v1" && intent.Generation > 0 && (intent.Arch == "amd64" || intent.Arch == "arm64")
}

func DecodeHostPublication(data []byte) (HostPublication, error) {
	var intent HostPublication
	if len(data) > 4096 || decodeStrict(bytes.NewReader(data), &intent) != nil ||
		!intent.valid() {
		return HostPublication{}, errors.New("invalid host package intent")
	}
	return intent, nil
}

type HostPackagePlan struct {
	HostPublication
	ChangedPaths []string `json:"changedPaths"`
}

type Plan struct {
	Host       *HostPackagePlan `json:"hostPublication,omitempty"`
	APIVersion string           `json:"apiVersion"`
	Kind       string           `json:"kind"`
	BaseSHA    string           `json:"baseSha"`
	HeadSHA    string           `json:"headSha"`
	Releases   []PlanRelease    `json:"releases"`
	PlanDigest string           `json:"planDigest"`
}

type PlanRelease struct {
	ComponentID                 string                  `json:"component"`
	ChangedPaths                []string                `json:"changedPaths"`
	IntentPath                  string                  `json:"intentPath"`
	IntentDigest                string                  `json:"intentDigest"`
	IntentGeneration            int                     `json:"intentGeneration"`
	ExpectedPreviousPresent     bool                    `json:"expectedPreviousPresent"`
	ExpectedPreviousConfigSHA   string                  `json:"expectedPreviousConfigSha"`
	ExpectedPreviousManifestSHA string                  `json:"expectedPreviousManifestSha"`
	ExpectedPreviousOCIRevision string                  `json:"expectedPreviousOciRevision"`
	ExpectedPreviousRepository  string                  `json:"expectedPreviousRepository,omitempty"`
	ExpectedPreviousImageDigest string                  `json:"expectedPreviousImageDigest"`
	SupersedesFailedConfigSHA   string                  `json:"supersedesFailedConfigSha,omitempty"`
	UnreadyFrontGuardDigest     string                  `json:"unreadyFrontGuardDigest,omitempty"`
	RuntimeResourcesFromForward []RuntimeResourceTarget `json:"runtimeResourcesFromForward,omitempty"`
	ManifestPath                string                  `json:"manifestPath"`
	ManifestVariables           map[string]string       `json:"manifestVariables,omitempty"`
	RetrySameLKG                bool                    `json:"retrySameLkg,omitempty"`
	Artifact                    Artifact                `json:"artifact"`
	ArtifactTargets             []ArtifactTarget        `json:"artifactTargets,omitempty"`
	Workload                    Workload                `json:"workload"`
	Transition                  *Transition             `json:"transition,omitempty"`
	WorkerTarget                *WorkerTarget           `json:"workerTarget,omitempty"`
	Health                      []HealthProbe           `json:"health"`
	Concurrency                 string                  `json:"concurrency"`
	Delivery                    *Delivery               `json:"delivery,omitempty"`
}

// WorkerTarget is included in the plan digest. Node releases only prepare a
// candidate. Changing a listener still requires its own exact handoff journal.
type WorkerTarget struct {
	Scope          string `json:"scope"`
	Group          string `json:"group"`
	Node           string `json:"node,omitempty"`
	Slot           string `json:"slot,omitempty"`
	NodeUID        string `json:"nodeUID,omitempty"`
	IdleSlotDigest string `json:"idleSlotDigest,omitempty"`
}

// PredecessorRepository keeps the Git-bound rollback identity intact when the
// forward artifact moves to a different registry.
func (r PlanRelease) PredecessorRepository() string {
	if r.ExpectedPreviousRepository != "" {
		return r.ExpectedPreviousRepository
	}
	return r.Artifact.Repository
}

func (r PlanRelease) ValidateWorkerTarget() error {
	t := r.WorkerTarget
	if t == nil { // Stored plans predate explicit scope. New plans bind it before signing.
		return nil
	}
	if !edgeGroupIDPattern.MatchString(t.Group) {
		return errors.New("Worker target group is invalid")
	}
	if r.Transition != nil && r.Transition.EdgeGroupAB != nil {
		if *t != (WorkerTarget{Scope: "group", Group: r.Transition.EdgeGroupAB.GroupID}) || r.Delivery == nil || r.Delivery.Writer != "guardian" {
			return errors.New("group release does not match its Guardian transition")
		}
		return nil
	}
	if t.Scope != "node" || r.Delivery != nil || r.Transition != nil || r.Workload.Container != "edge" || !manifestVariableValuePattern.MatchString(t.Node) {
		return errors.New("node Worker preparation requires one explicit node and a direct workload")
	}
	if r.Workload.Kind == "Job" {
		if t.Slot != "" {
			return errors.New("Worker prewarm cannot change a slot")
		}
	} else if t.Slot != "a" && t.Slot != "b" {
		return errors.New("Worker candidate has no exact slot")
	}
	if r.Workload.Kind == "DaemonSet" {
		if !digestPattern.MatchString(t.IdleSlotDigest) || t.NodeUID == "" {
			return errors.New("fixed Worker preparation requires an exact idle slot declaration")
		}
	} else if t.IdleSlotDigest != "" || t.NodeUID != "" {
		return errors.New("idle slot replacement requires a fixed Worker")
	}
	return nil
}

// DecodeRegistry accepts exactly one strict JSON document.
func DecodeRegistry(reader io.Reader) (Registry, error) {
	var registry Registry
	if err := decodeStrict(reader, &registry); err != nil {
		return Registry{}, fmt.Errorf("decode production component registry: %w", err)
	}
	if err := registry.Validate(); err != nil {
		return Registry{}, err
	}
	return registry, nil
}

func DecodeIntent(reader io.Reader) (Intent, error) {
	if reader == nil {
		return Intent{}, errors.New("production intent reader is nil")
	}
	raw, err := io.ReadAll(io.LimitReader(reader, 1<<20))
	if err != nil {
		return Intent{}, fmt.Errorf("read production intent: %w", err)
	}
	var intent Intent
	if err := decodeStrict(bytes.NewReader(raw), &intent); err != nil {
		return Intent{}, fmt.Errorf("decode production component intent: %w", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return Intent{}, fmt.Errorf("decode production intent fields: %w", err)
	}
	if _, exists := fields["expectedPreviousPresent"]; !exists {
		return Intent{}, errors.New("production intent must explicitly declare expectedPreviousPresent")
	}
	if err := intent.Validate(); err != nil {
		return Intent{}, err
	}
	return intent, nil
}

func decodeStrict(reader io.Reader, target any) error {
	if reader == nil {
		return errors.New("reader is nil")
	}
	decoder := json.NewDecoder(io.LimitReader(reader, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("multiple JSON documents")
		}
		return err
	}
	return nil
}

func (registry Registry) Validate() error {
	if registry.APIVersion != RegistryAPIVersion || registry.Kind != RegistryKind {
		return fmt.Errorf("unsupported registry identity %q/%q", registry.APIVersion, registry.Kind)
	}
	if len(registry.Components) == 0 {
		return errors.New("production component registry is empty")
	}
	if registry.EdgeGroupRegistryPath != "" {
		if normalized, err := normalizeRepositoryPath(registry.EdgeGroupRegistryPath); err != nil || normalized != registry.EdgeGroupRegistryPath {
			return errors.New("edge group registry path is invalid")
		}
	}
	seenIDs := make(map[string]struct{}, len(registry.Components))
	seenIntents := make(map[string]string, len(registry.Components))
	seenWorkloads := make(map[string]string, len(registry.Components))
	for index, component := range registry.Components {
		if err := component.Validate(); err != nil {
			return fmt.Errorf("component %d: %w", index, err)
		}
		if index > 0 && registry.Components[index-1].ID >= component.ID {
			return errors.New("production components must be strictly ordered by id")
		}
		if _, exists := seenIDs[component.ID]; exists {
			return fmt.Errorf("duplicate component %q", component.ID)
		}
		seenIDs[component.ID] = struct{}{}
		if previous, exists := seenIntents[component.IntentPath]; exists {
			return fmt.Errorf("components %q and %q share intent path %q", previous, component.ID, component.IntentPath)
		}
		seenIntents[component.IntentPath] = component.ID
		workloadKey := component.Workload.Namespace + "/" + component.Workload.Kind + "/" + component.Workload.Name
		if previous, exists := seenWorkloads[workloadKey]; exists {
			return fmt.Errorf("components %q and %q share workload %q", previous, component.ID, workloadKey)
		}
		seenWorkloads[workloadKey] = component.ID
	}
	return nil
}

func (component Component) Validate() error {
	if !componentIDPattern.MatchString(component.ID) || !componentIDPattern.MatchString(component.Family) {
		return fmt.Errorf("component id/family is invalid: %q/%q", component.ID, component.Family)
	}
	for label, value := range map[string]string{
		"intentPath":   component.IntentPath,
		"manifestPath": component.ManifestPath,
		"dockerfile":   component.Artifact.Dockerfile,
	} {
		if _, err := normalizeRepositoryPath(value); err != nil {
			return fmt.Errorf("component %q %s: %w", component.ID, label, err)
		}
	}
	for key, value := range component.ManifestVariables {
		if !manifestVariableNamePattern.MatchString(key) || !manifestVariableValuePattern.MatchString(value) {
			return fmt.Errorf("component %q manifest variable %q is invalid", component.ID, key)
		}
	}
	if component.Artifact.Context != "." {
		if _, err := normalizeRepositoryPath(component.Artifact.Context); err != nil {
			return fmt.Errorf("component %q context: %w", component.ID, err)
		}
	}
	if !repositoryPattern.MatchString(component.Artifact.Repository) {
		return fmt.Errorf("component %q repository is invalid", component.ID)
	}
	if !strings.HasPrefix(component.Artifact.BuildPackage, "./cmd/") {
		return fmt.Errorf("component %q buildPackage must be a repository command package", component.ID)
	}
	if len(component.SourceRoots) == 0 {
		return fmt.Errorf("component %q has no source roots", component.ID)
	}
	for index, root := range component.SourceRoots {
		normalized, err := normalizeRepositoryPath(root)
		if err != nil || normalized != root {
			return fmt.Errorf("component %q source root %q is invalid", component.ID, root)
		}
		if index > 0 && component.SourceRoots[index-1] >= root {
			return fmt.Errorf("component %q source roots must be strictly ordered", component.ID)
		}
	}
	if component.Concurrency != "fugue-production-"+component.ID {
		return fmt.Errorf("component %q concurrency must be component-scoped", component.ID)
	}
	if component.Delivery != nil {
		if component.Delivery.Writer != "guardian" || !componentIDPattern.MatchString(component.Delivery.Group) ||
			!componentIDPattern.MatchString(component.Delivery.DependencyService) {
			return fmt.Errorf("component %q Guardian delivery identity is invalid", component.ID)
		}
	}
	if err := component.Workload.validate(component.ID); err != nil {
		return err
	}
	if err := validateArtifactTargets(component); err != nil {
		return err
	}
	if err := component.Transition.validate(component); err != nil {
		return err
	}
	if len(component.Health) == 0 {
		return fmt.Errorf("component %q has no health probes", component.ID)
	}
	for index, probe := range component.Health {
		if err := probe.validate(); err != nil {
			return fmt.Errorf("component %q health probe %d: %w", component.ID, index, err)
		}
	}
	return nil
}

func (transition *Transition) validate(component Component) error {
	if transition == nil {
		return nil
	}
	if transition.Type != "edge-group-ab" || transition.EdgeGroupAB == nil {
		return fmt.Errorf("component %q transition is unsupported", component.ID)
	}
	edge := transition.EdgeGroupAB
	if !strings.HasPrefix(component.ID, "edge-worker-") || component.Workload.Kind != "DaemonSet" || component.Workload.RolloutMode != "on-delete" {
		return fmt.Errorf("component %q edge-group-ab transition requires an on-delete edge worker", component.ID)
	}
	stageConfigured := edge.CandidateStageURL != "" || edge.CandidateKeyring != ""
	if !edgeGroupIDPattern.MatchString(edge.GroupID) ||
		(stageConfigured && (!validEdgeCandidateStageURL(edge.CandidateStageURL) || !validEdgeCandidateKeyring(edge.CandidateKeyring))) ||
		!componentIDPattern.MatchString(edge.FrontName) || !componentIDPattern.MatchString(edge.WorkerAName) ||
		!componentIDPattern.MatchString(edge.WorkerBName) || !componentIDPattern.MatchString(edge.WorkerContainer) ||
		edge.ExpectedNodes < 1 || edge.ExpectedNodes > 100 || edge.CASBinary != "/usr/local/bin/fugue-edge-front-cas" ||
		edge.ActivationStatePath != "/var/lib/fugue-edge-front/activation.json" || edge.SoakSeconds != 180 {
		return fmt.Errorf("component %q edge-group-ab transition identity is invalid", component.ID)
	}
	if component.Workload.Name != edge.FrontName || component.Workload.Container != "edge-front" || edge.WorkerAName == edge.WorkerBName {
		return fmt.Errorf("component %q edge-group-ab workload binding is invalid", component.ID)
	}
	wanted := map[string]bool{edge.FrontName + "\x00edge-front": false, edge.WorkerAName + "\x00" + edge.WorkerContainer: false, edge.WorkerBName + "\x00" + edge.WorkerContainer: false}
	for _, target := range component.ArtifactTargets {
		key := target.Name + "\x00" + target.Container
		if _, exists := wanted[key]; exists && target.ContainerType == "container" {
			wanted[key] = true
		}
	}
	for key, found := range wanted {
		if !found {
			return fmt.Errorf("component %q edge-group-ab target %q is not artifact-bound", component.ID, key)
		}
	}
	return nil
}

func validEdgeCandidateStageURL(value string) bool {
	const prefix = "http://"
	if !strings.HasPrefix(value, prefix) || !strings.HasSuffix(value, "/v1/authority/group-worker-candidates") || strings.ContainsAny(value, "\r\n?#") {
		return false
	}
	host := strings.TrimSuffix(strings.TrimPrefix(value, prefix), "/v1/authority/group-worker-candidates")
	return strings.HasSuffix(host, ":8092") && len(host) > len(":8092")
}

func validEdgeCandidateKeyring(value string) bool {
	return strings.HasPrefix(value, "/var/run/secrets/") && strings.HasSuffix(value, "/keyring.json") && !strings.Contains(value, "..")
}

func validateArtifactTargets(component Component) error {
	if len(component.ArtifactTargets) == 0 {
		return nil
	}
	primaryFound := false
	previous := ""
	for index, target := range component.ArtifactTargets {
		if err := target.validate(); err != nil {
			return fmt.Errorf("component %q artifact target %d: %w", component.ID, index, err)
		}
		key := target.key()
		if previous != "" && previous >= key {
			return fmt.Errorf("component %q artifact targets must be strictly identity ordered", component.ID)
		}
		if target.APIVersion == component.Workload.APIVersion && target.Kind == component.Workload.Kind &&
			target.Namespace == component.Workload.Namespace && target.Name == component.Workload.Name &&
			target.Container == component.Workload.Container && target.ContainerType == "container" {
			primaryFound = true
		}
		previous = key
	}
	if !primaryFound {
		return fmt.Errorf("component %q artifact targets omit the primary workload container", component.ID)
	}
	return nil
}

func (target ArtifactTarget) validate() error {
	if target.Kind != "Deployment" && target.Kind != "DaemonSet" && target.Kind != "Job" {
		return errors.New("artifact target kind is unsupported")
	}
	if (target.Kind == "Job" && target.APIVersion != "batch/v1") ||
		(target.Kind != "Job" && target.APIVersion != "apps/v1") {
		return errors.New("artifact target apiVersion does not match kind")
	}
	for _, value := range []string{target.Namespace, target.Name, target.Container} {
		if !componentIDPattern.MatchString(value) {
			return errors.New("artifact target identity is invalid")
		}
	}
	if target.ContainerType != "container" && target.ContainerType != "init-container" {
		return errors.New("artifact target containerType is invalid")
	}
	return nil
}

func (target ArtifactTarget) key() string {
	return target.APIVersion + "\x00" + target.Kind + "\x00" + target.Namespace + "\x00" + target.Name + "\x00" + target.ContainerType + "\x00" + target.Container
}

func (target RuntimeResourceTarget) validate() error {
	return (ArtifactTarget{
		APIVersion: target.APIVersion, Kind: target.Kind, Namespace: target.Namespace,
		Name: target.Name, Container: target.Container, ContainerType: target.ContainerType,
	}).validate()
}

func (target RuntimeResourceTarget) key() string {
	return target.APIVersion + "\x00" + target.Kind + "\x00" + target.Namespace + "\x00" + target.Name + "\x00" + target.ContainerType + "\x00" + target.Container
}

func validateRuntimeResourceTargets(componentID string, targets []RuntimeResourceTarget) error {
	if len(targets) > 16 {
		return fmt.Errorf("component %q runtime resource target count is invalid", componentID)
	}
	previous := ""
	for index, target := range targets {
		if err := target.validate(); err != nil {
			return fmt.Errorf("component %q runtime resource target %d: %w", componentID, index, err)
		}
		key := target.key()
		if previous != "" && previous >= key {
			return fmt.Errorf("component %q runtime resource targets must be strictly identity ordered", componentID)
		}
		previous = key
	}
	return nil
}

func (workload Workload) validate(componentID string) error {
	if workload.Kind != "Deployment" && workload.Kind != "DaemonSet" && workload.Kind != "Job" {
		return fmt.Errorf("component %q workload kind is unsupported", componentID)
	}
	if (workload.Kind == "Job" && workload.APIVersion != "batch/v1") ||
		(workload.Kind != "Job" && workload.APIVersion != "apps/v1") {
		return fmt.Errorf("component %q workload apiVersion does not match kind", componentID)
	}
	for label, value := range map[string]string{
		"namespace": workload.Namespace,
		"name":      workload.Name,
		"container": workload.Container,
	} {
		if !componentIDPattern.MatchString(value) {
			return fmt.Errorf("component %q workload %s is invalid", componentID, label)
		}
	}
	if !fieldManagerPattern.MatchString(workload.FieldManager) {
		return fmt.Errorf("component %q field manager is invalid", componentID)
	}
	if workload.Replicas < 0 || workload.Replicas > 10000 {
		return fmt.Errorf("component %q replicas is invalid", componentID)
	}
	allowedMode := map[string]bool{"rolling": true, "recreate": true, "on-delete": true, "job": true}
	if !allowedMode[workload.RolloutMode] {
		return fmt.Errorf("component %q rollout mode is invalid", componentID)
	}
	if workload.Kind == "Job" && workload.RolloutMode != "job" {
		return fmt.Errorf("component %q Job requires job rollout mode", componentID)
	}
	if workload.Kind == "Deployment" && workload.Replicas < 1 {
		return fmt.Errorf("component %q Deployment requires positive replicas", componentID)
	}
	if workload.Kind == "Deployment" && workload.RolloutMode != "rolling" && workload.RolloutMode != "recreate" {
		return fmt.Errorf("component %q Deployment rollout mode is invalid", componentID)
	}
	if workload.Kind != "Deployment" && workload.Replicas != 0 {
		return fmt.Errorf("component %q non-Deployment replicas must be zero", componentID)
	}
	if workload.PreservedUnavailable < 0 || (workload.Kind != "DaemonSet" && workload.PreservedUnavailable != 0) {
		return fmt.Errorf("component %q preservedUnavailable is invalid", componentID)
	}
	if workload.NodeParticipation != "" && (workload.NodeParticipation != "reachable" || workload.Kind != "DaemonSet" || workload.RolloutMode != "rolling" || workload.PreservedUnavailable != 0) {
		return fmt.Errorf("component %q nodeParticipation requires a rolling DaemonSet without preservedUnavailable", componentID)
	}
	if workload.HealthTimeoutSeconds != 0 && (workload.HealthTimeoutSeconds < 120 || workload.HealthTimeoutSeconds > 300) {
		return fmt.Errorf("component %q healthTimeoutSeconds must be omitted or between 120 and 300", componentID)
	}
	return nil
}

func (probe HealthProbe) validate() error {
	allowed := map[string]bool{
		"deployment":                true,
		"daemonset":                 true,
		"job":                       true,
		"service-http":              true,
		"service-http-via-workload": true,
		"pod-http":                  true,
		"public-route-http":         true,
		"leader-lease":              true,
		"edge-group-authority":      true,
	}
	if !allowed[probe.Type] || !componentIDPattern.MatchString(probe.Name) {
		return errors.New("unsupported health probe")
	}
	if strings.ContainsAny(probe.Port+probe.Path+probe.Expected+probe.Address+probe.Host+probe.SourceWorkload+probe.SourceContainer, "\r\n\x00") {
		return errors.New("health probe contains control characters")
	}
	if (probe.Type == "service-http" || probe.Type == "service-http-via-workload" || probe.Type == "pod-http") &&
		(probe.Port == "" || !strings.HasPrefix(probe.Path, "/")) {
		return errors.New("HTTP health probe requires port and absolute path")
	}
	hasSource := probe.SourceWorkload != "" || probe.SourceContainer != ""
	if probe.Type == "service-http-via-workload" || (probe.Type == "pod-http" && hasSource) {
		if !componentIDPattern.MatchString(probe.SourceWorkload) || !componentIDPattern.MatchString(probe.SourceContainer) {
			return errors.New("workload-originated HTTP probe source is invalid")
		}
	} else if hasSource {
		return errors.New("non-workload-originated probe contains source workload fields")
	}
	if probe.Type == "edge-group-authority" && (probe.Port != "" || probe.Path != "" || probe.Expected != "") {
		return errors.New("edge group authority probe does not accept HTTP fields")
	}
	if probe.Type == "public-route-http" {
		address, err := netip.ParseAddrPort(probe.Address)
		if err != nil || address.Port() != 443 || !publicCanaryHostPattern.MatchString(probe.Host) ||
			probe.Port != "" || !strings.HasPrefix(probe.Path, "/") || strings.ContainsAny(probe.Path, "?#") ||
			probe.Expected == "" || len(probe.Expected) > 256 {
			return errors.New("public route health probe is invalid")
		}
	} else if probe.Address != "" || probe.Host != "" {
		return errors.New("non-public health probe contains public route fields")
	}
	return nil
}

// A disconnected standby is a distinct state from a failed release. Its
// installed revision is still the rollback target. The direct writer checks
// the pinned isolation guard and both node-local images before mutation.
func (r PlanRelease) validateFrontRecovery() error {
	if r.UnreadyFrontGuardDigest == "" {
		return nil
	}
	if !digestPattern.MatchString(r.UnreadyFrontGuardDigest) || !strings.HasPrefix(r.ComponentID, "edge-client-front-") ||
		r.Workload.Kind != "DaemonSet" || r.Workload.Container != "edge-front" || r.Workload.NodeParticipation != "" ||
		r.Delivery != nil || r.Transition != nil || r.WorkerTarget != nil || !r.ExpectedPreviousPresent ||
		r.RetrySameLKG || len(r.RuntimeResourcesFromForward) > 0 ||
		!releaseHasHealthProbe(r, "pod-http") || !releaseHasHealthProbe(r, "daemonset") {
		return errors.New("standby recovery requires a direct Front with an exact predecessor and isolation guard")
	}
	return nil
}

// A failed standby attempt can leave the exact original resources installed
// but with new controller and Pod identities. It cannot authorize a different
// predecessor or reuse the failed attempt's isolation observation.
func validateStandbySuccessor(intent, prior Intent, priorSHA string) error {
	if intent.UnreadyFrontGuardDigest == "" || intent.SupersedesFailedConfigSHA == "" {
		return nil
	}
	if intent.SupersedesFailedConfigSHA != priorSHA || !sameIntentPredecessor(intent, prior) ||
		!digestPattern.MatchString(prior.UnreadyFrontGuardDigest) || prior.UnreadyFrontGuardDigest == intent.UnreadyFrontGuardDigest {
		return errors.New("standby successor requires the preceding isolated attempt, same installed revision and fresh guard")
	}
	return nil
}

func (intent Intent) Validate() error {
	if intent.APIVersion != IntentAPIVersion || intent.Kind != IntentKind {
		return fmt.Errorf("unsupported intent identity %q/%q", intent.APIVersion, intent.Kind)
	}
	if !componentIDPattern.MatchString(intent.Component) || intent.Generation < 1 {
		return errors.New("production intent component/generation is invalid")
	}
	if intent.ExpectedPreviousRepository != "" && (!intent.ExpectedPreviousPresent || !repositoryPattern.MatchString(intent.ExpectedPreviousRepository)) {
		return errors.New("production intent predecessor repository is invalid")
	}
	if intent.ExpectedPreviousPresent {
		if !shaPattern.MatchString(intent.ExpectedPreviousConfigSHA) ||
			!shaPattern.MatchString(intent.ExpectedPreviousManifestSHA) ||
			!shaPattern.MatchString(intent.ExpectedPreviousOCIRevision) ||
			!digestPattern.MatchString(intent.ExpectedPreviousImageDigest) {
			return errors.New("production intent predecessor identity is invalid")
		}
	} else if intent.ExpectedPreviousConfigSHA != "" || intent.ExpectedPreviousManifestSHA != "" ||
		intent.ExpectedPreviousOCIRevision != "" || intent.ExpectedPreviousImageDigest != "" {
		return errors.New("absent production predecessor must be the first empty identity")
	}
	if intent.SupersedesFailedConfigSHA != "" {
		if !intent.ExpectedPreviousPresent || !shaPattern.MatchString(intent.SupersedesFailedConfigSHA) ||
			intent.SupersedesFailedConfigSHA == intent.ExpectedPreviousConfigSHA {
			return errors.New("superseded failed production atom identity is invalid")
		}
	}
	if err := validateRuntimeResourceTargets(intent.Component, intent.RuntimeResourcesFromForward); err != nil {
		return err
	}
	if len(intent.RuntimeResourcesFromForward) > 0 && !intent.ExpectedPreviousPresent {
		return errors.New("runtime resource rollback bindings require an explicit predecessor")
	}
	if intent.Rollback != "previous-git-lkg" {
		return errors.New("production intent rollback must be previous-git-lkg")
	}
	return nil
}

// BuildPlan maps changed paths to components and enforces that every runtime
// component selected by the change has an intent changed in the same commit.
// Unclassified paths are validation-only; callers decide whether their normal
// CI checks are sufficient for those paths.
func BuildPlan(registry Registry, baseSHA, headSHA string, changedPaths []string) (Plan, error) {
	return buildPlan(registry, baseSHA, headSHA, changedPaths, nil)
}

// BuildHostPlan gives the qualified package the same shared-source coverage
// as an explicit component intent. Only actual build inputs can be shared.
func BuildHostPlan(registry Registry, baseSHA, headSHA string, changedPaths []string, before, after HostPublication, compiled map[string]bool) (Plan, error) {
	if !before.valid() || !after.valid() || after.Generation != before.Generation+1 {
		return Plan{}, errors.New("host publication must advance one generation")
	}
	host := &HostPackagePlan{HostPublication: after}
	for _, name := range changedPaths {
		if compiled[name] && !strings.HasSuffix(name, "_test.go") {
			host.ChangedPaths = append(host.ChangedPaths, name)
		}
	}
	sort.Strings(host.ChangedPaths)
	return buildPlan(registry, baseSHA, headSHA, changedPaths, host)
}

func buildPlan(registry Registry, baseSHA, headSHA string, changedPaths []string, host *HostPackagePlan) (Plan, error) {
	if err := registry.Validate(); err != nil {
		return Plan{}, err
	}
	if !shaPattern.MatchString(baseSHA) || !shaPattern.MatchString(headSHA) || baseSHA == headSHA {
		return Plan{}, errors.New("release plan base/head identity is invalid")
	}
	if len(changedPaths) == 0 {
		return Plan{}, errors.New("release plan changed path set is empty")
	}
	changed := make(map[string]struct{}, len(changedPaths))
	for _, raw := range changedPaths {
		normalized, err := normalizeRepositoryPath(raw)
		if err != nil || normalized != raw {
			return Plan{}, fmt.Errorf("invalid changed path %q", raw)
		}
		if _, exists := changed[raw]; exists {
			return Plan{}, fmt.Errorf("duplicate changed path %q", raw)
		}
		changed[raw] = struct{}{}
	}

	if _, requested := changed[HostIntentPath]; requested != (host != nil) {
		return Plan{}, errors.New("missing or unrequested host publication intent")
	}

	type candidate struct {
		component     Component
		selectedPaths []string
		intentChanged bool
	}
	candidates := make([]candidate, 0, len(registry.Components))
	for _, component := range registry.Components {
		selectedPaths := make([]string, 0)
		for changedPath := range changed {
			if strings.HasSuffix(changedPath, "_test.go") {
				continue
			}
			if changedPath == component.ManifestPath {
				selectedPaths = append(selectedPaths, changedPath)
				continue
			}
			for _, root := range component.SourceRoots {
				if pathMatchesRoot(changedPath, root) {
					selectedPaths = append(selectedPaths, changedPath)
					break
				}
			}
		}
		_, intentChanged := changed[component.IntentPath]
		if len(selectedPaths) == 0 && !intentChanged {
			continue
		}
		sort.Strings(selectedPaths)
		candidates = append(candidates, candidate{component: component, selectedPaths: selectedPaths, intentChanged: intentChanged})
	}

	plan := Plan{APIVersion: IntentAPIVersion, Kind: "ProductionReleasePlan", BaseSHA: baseSHA, HeadSHA: headSHA, Host: host}
	if len(candidates) == 0 {
		return plan, nil
	}
	selectedCandidates := make([]candidate, 0, len(candidates))
	selectedPathSet := make(map[string]struct{})
	selectedName := HostIntentPath
	if host != nil {
		for _, source := range host.ChangedPaths {
			selectedPathSet[source] = struct{}{}
		}
	}
	for _, item := range candidates {
		if item.intentChanged {
			selectedCandidates = append(selectedCandidates, item)
		}
	}
	if len(selectedCandidates) == 0 && host == nil {
		return Plan{}, fmt.Errorf("component %q runtime change is missing same-commit production intent", candidates[0].component.ID)
	}
	if len(selectedCandidates) > 0 {
		selectedName = selectedCandidates[0].component.ID
	}
	selectedManifest := make(map[string]bool)
	for _, selectedCandidate := range selectedCandidates {
		selectedManifest[selectedCandidate.component.ManifestPath] = true
		for _, changedPath := range selectedCandidate.selectedPaths {
			selectedPathSet[changedPath] = struct{}{}
		}
	}
	for _, item := range candidates {
		if item.intentChanged || len(item.selectedPaths) == 0 {
			continue
		}
		for _, changedPath := range item.selectedPaths {
			if changedPath == item.component.ManifestPath && !selectedManifest[changedPath] {
				return Plan{}, fmt.Errorf("runtime commit changes multiple component manifests %q and %q", selectedName, item.component.ID)
			}
			if _, shared := selectedPathSet[changedPath]; !shared {
				return Plan{}, fmt.Errorf("runtime path %q is not shared by selected component %q", changedPath, selectedName)
			}
		}
	}
	for _, item := range selectedCandidates {
		plan.Releases = append(plan.Releases, PlanRelease{
			ComponentID:  item.component.ID,
			ChangedPaths: item.selectedPaths,
			IntentPath:   item.component.IntentPath,
		})
	}
	return plan, nil
}

// BindIntents turns a path-only plan into the immutable server-side plan used
// by build and deploy jobs. current contains intents from HeadSHA. previous
// contains intents from BaseSHA after the first v2 production atom.
// SupersededIntents keeps failed production intents scoped by component and commit.
type SupersededIntents map[string]map[string]Intent

func BindIntents(registry Registry, plan Plan, current, previous map[string]Intent, previousConfigSHA map[string]string, superseded ...SupersededIntents) (Plan, error) {
	if plan.PlanDigest != "" {
		return Plan{}, errors.New("release plan is already bound")
	}
	components := make(map[string]Component, len(registry.Components))
	for _, component := range registry.Components {
		components[component.ID] = component
	}
	for index := range plan.Releases {
		release := &plan.Releases[index]
		component, exists := components[release.ComponentID]
		if !exists {
			return Plan{}, fmt.Errorf("release plan references unknown component %q", release.ComponentID)
		}
		intent, exists := current[release.ComponentID]
		if !exists {
			return Plan{}, fmt.Errorf("component %q intent was not loaded", release.ComponentID)
		}
		if err := intent.Validate(); err != nil {
			return Plan{}, fmt.Errorf("component %q intent: %w", release.ComponentID, err)
		}
		if intent.Component != component.ID {
			return Plan{}, fmt.Errorf("component %q intent identity mismatch", component.ID)
		}
		prior, hasPrior := previous[component.ID]
		retrySameLKG := false
		if err := validateStandbySuccessor(intent, prior, previousConfigSHA[component.ID]); err != nil {
			return Plan{}, err
		}
		if hasPrior {
			if err := prior.Validate(); err != nil {
				return Plan{}, fmt.Errorf("component %q previous intent: %w", component.ID, err)
			}
			if prior.Component != component.ID || intent.Generation != prior.Generation+1 {
				return Plan{}, fmt.Errorf("component %q intent generation is not consecutive", component.ID)
			}
			priorConfigSHA := previousConfigSHA[component.ID]
			normalSuccessor := intent.ExpectedPreviousPresent && shaPattern.MatchString(priorConfigSHA) &&
				intent.ExpectedPreviousConfigSHA == priorConfigSHA &&
				intent.ExpectedPreviousManifestSHA == priorConfigSHA && intent.ExpectedPreviousOCIRevision == priorConfigSHA
			var failedIntent Intent
			failedIntentFound := false
			if len(superseded) == 1 {
				failedIntent, failedIntentFound = superseded[0][component.ID][intent.SupersedesFailedConfigSHA]
			}
			immediateFailedAtom := intent.SupersedesFailedConfigSHA == priorConfigSHA && sameIntentPredecessor(intent, prior)
			historicalFailedAtom := failedIntentFound && intent.SupersedesFailedConfigSHA != "" &&
				failedIntent.Validate() == nil && failedIntent.Component == component.ID && failedIntent.Generation <= prior.Generation &&
				intent.ExpectedPreviousPresent && sameIntentPredecessor(intent, prior) && sameIntentPredecessor(intent, failedIntent)
			correctedFailedPreflightAtom := failedIntentFound && intent.SupersedesFailedConfigSHA == priorConfigSHA &&
				intentsEqual(failedIntent, prior) && intent.ExpectedPreviousPresent &&
				intent.ExpectedPreviousConfigSHA == intent.ExpectedPreviousManifestSHA &&
				intent.ExpectedPreviousConfigSHA == intent.ExpectedPreviousOCIRevision
			// A failed preflight can leave Guardian serving a newer forward
			// target than the predecessor recorded by the failed intent. An
			// explicit supersede may repair that metadata by naming the live
			// Guardian LKG; execution still verifies those exact bytes through
			// LoadStableLKG before any mutation.
			liveLKGRepairAtom := failedIntentFound && intentsEqual(failedIntent, prior) &&
				intent.SupersedesFailedConfigSHA != "" && intent.ExpectedPreviousPresent &&
				shaPattern.MatchString(intent.ExpectedPreviousConfigSHA) &&
				intent.ExpectedPreviousConfigSHA == intent.ExpectedPreviousManifestSHA &&
				intent.ExpectedPreviousConfigSHA == intent.ExpectedPreviousOCIRevision
			// A live-LKG repair attempt can itself fail before mutation because
			// Guardian's rollback record and the live owned workload are different
			// immutable facts. Permit the next atom to restore the historical
			// Guardian LKG only when it explicitly supersedes that exact workload,
			// the prior attempt named the same workload, and the workload's own
			// reviewed intent names the same rollback predecessor. Execution still
			// verifies both immutable images and binds the live workload CAS.
			chainedLiveWorkloadRepairAtom := failedIntentFound && failedIntent.Validate() == nil &&
				failedIntent.Component == component.ID && failedIntent.Generation < prior.Generation &&
				prior.SupersedesFailedConfigSHA != "" && prior.ExpectedPreviousPresent &&
				intent.SupersedesFailedConfigSHA == prior.ExpectedPreviousConfigSHA &&
				prior.ExpectedPreviousConfigSHA == prior.ExpectedPreviousManifestSHA &&
				prior.ExpectedPreviousConfigSHA == prior.ExpectedPreviousOCIRevision &&
				intent.ExpectedPreviousPresent && sameIntentPredecessor(intent, failedIntent)
			failedAtomSuccessor := immediateFailedAtom || historicalFailedAtom || correctedFailedPreflightAtom ||
				liveLKGRepairAtom || chainedLiveWorkloadRepairAtom
			retrySameLKG = intent.ExpectedPreviousPresent == prior.ExpectedPreviousPresent &&
				intent.ExpectedPreviousConfigSHA == prior.ExpectedPreviousConfigSHA &&
				intent.ExpectedPreviousManifestSHA == prior.ExpectedPreviousManifestSHA &&
				intent.ExpectedPreviousOCIRevision == prior.ExpectedPreviousOCIRevision &&
				intent.ExpectedPreviousImageDigest == prior.ExpectedPreviousImageDigest && intent.Rollback == prior.Rollback &&
				runtimeResourceTargetsEqual(intent.RuntimeResourcesFromForward, prior.RuntimeResourcesFromForward) &&
				intent.SupersedesFailedConfigSHA == ""
			if !normalSuccessor && !failedAtomSuccessor && !retrySameLKG {
				return Plan{}, fmt.Errorf("component %q predecessor is not the prior production atom", component.ID)
			}
		} else if intent.Generation != 1 {
			return Plan{}, fmt.Errorf("component %q first v2 intent must use generation 1", component.ID)
		}
		intentBytes, err := CanonicalJSON(intent)
		if err != nil {
			return Plan{}, err
		}
		intentHash := sha256.Sum256(intentBytes)
		release.IntentDigest = fmt.Sprintf("sha256:%x", intentHash)
		release.IntentGeneration = intent.Generation
		release.ExpectedPreviousPresent = intent.ExpectedPreviousPresent
		release.ExpectedPreviousConfigSHA = intent.ExpectedPreviousConfigSHA
		release.ExpectedPreviousManifestSHA = intent.ExpectedPreviousManifestSHA
		release.ExpectedPreviousOCIRevision = intent.ExpectedPreviousOCIRevision
		release.ExpectedPreviousImageDigest = intent.ExpectedPreviousImageDigest
		release.ExpectedPreviousRepository = intent.ExpectedPreviousRepository
		release.SupersedesFailedConfigSHA = intent.SupersedesFailedConfigSHA
		release.UnreadyFrontGuardDigest = intent.UnreadyFrontGuardDigest
		release.RuntimeResourcesFromForward = append([]RuntimeResourceTarget(nil), intent.RuntimeResourcesFromForward...)
		release.ManifestPath = component.ManifestPath
		release.ManifestVariables = make(map[string]string, len(component.ManifestVariables))
		for key, value := range component.ManifestVariables {
			release.ManifestVariables[key] = value
		}
		release.RetrySameLKG = retrySameLKG
		release.Artifact = component.Artifact
		release.ArtifactTargets = append([]ArtifactTarget(nil), component.ArtifactTargets...)
		if component.Transition != nil {
			copyTransition := *component.Transition
			if component.Transition.EdgeGroupAB != nil {
				copyEdge := *component.Transition.EdgeGroupAB
				copyTransition.EdgeGroupAB = &copyEdge
			}
			release.Transition = &copyTransition
		}
		release.Workload = component.Workload
		release.Health = append([]HealthProbe(nil), component.Health...)
		release.Concurrency = component.Concurrency
		if component.Delivery != nil {
			copyDelivery := *component.Delivery
			release.Delivery = &copyDelivery
		}
		if release.Transition != nil && release.Transition.EdgeGroupAB != nil && release.Delivery != nil {
			release.WorkerTarget = &WorkerTarget{Scope: "group", Group: release.Transition.EdgeGroupAB.GroupID}
		}
		if err := release.validateFrontRecovery(); err != nil {
			return Plan{}, err
		}
		if err := release.ValidateWorkerTarget(); err != nil {
			return Plan{}, fmt.Errorf("bind Worker target %q: %w", component.ID, err)
		}
	}
	unsigned, err := CanonicalJSON(plan)
	if err != nil {
		return Plan{}, err
	}
	digest := sha256.Sum256(unsigned)
	plan.PlanDigest = fmt.Sprintf("sha256:%x", digest)
	return plan, nil
}

func runtimeResourceTargetsEqual(left, right []RuntimeResourceTarget) bool {
	leftBytes, leftErr := CanonicalJSON(left)
	rightBytes, rightErr := CanonicalJSON(right)
	return leftErr == nil && rightErr == nil && bytes.Equal(leftBytes, rightBytes)
}

func intentsEqual(left, right Intent) bool {
	leftBytes, leftErr := CanonicalJSON(left)
	rightBytes, rightErr := CanonicalJSON(right)
	return leftErr == nil && rightErr == nil && bytes.Equal(leftBytes, rightBytes)
}

func sameIntentPredecessor(left, right Intent) bool {
	return left.ExpectedPreviousPresent == right.ExpectedPreviousPresent &&
		left.ExpectedPreviousConfigSHA == right.ExpectedPreviousConfigSHA &&
		left.ExpectedPreviousManifestSHA == right.ExpectedPreviousManifestSHA &&
		left.ExpectedPreviousOCIRevision == right.ExpectedPreviousOCIRevision &&
		left.ExpectedPreviousImageDigest == right.ExpectedPreviousImageDigest && left.Rollback == right.Rollback
}

func normalizeRepositoryPath(value string) (string, error) {
	if value == "" || strings.Contains(value, "\\") || strings.HasPrefix(value, "/") || strings.ContainsRune(value, '\x00') {
		return "", errors.New("repository path is invalid")
	}
	normalized := path.Clean(value)
	if normalized == "." || normalized == ".." || strings.HasPrefix(normalized, "../") {
		return "", errors.New("repository path escapes root")
	}
	return normalized, nil
}

func pathMatchesRoot(changedPath, root string) bool {
	return changedPath == root || strings.HasPrefix(changedPath, root+"/")
}

// CanonicalJSON returns the byte-exact receipt representation.
func CanonicalJSON(value any) ([]byte, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var generic any
	if err := decoder.Decode(&generic); err != nil {
		return nil, err
	}
	return json.Marshal(generic)
}
