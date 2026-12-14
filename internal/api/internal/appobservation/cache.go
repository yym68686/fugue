package appobservation

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"

	"golang.org/x/sync/singleflight"
)

const (
	defaultManagedAppStatusCacheTTL       = 45 * time.Second
	defaultManagedAppStatusRefreshTimeout = 5 * time.Second
	defaultManagedAppStatusRefreshBackoff = 15 * time.Second
	listRefreshKey                        = "list"
	inventoryRefreshKey                   = "inventory"
)

var ErrRefreshBackoff = errors.New("managed app status refresh backoff active")

type Cache struct {
	ttl                  time.Duration
	refreshTimeout       time.Duration
	refreshBackoff       time.Duration
	mu                   sync.RWMutex
	byApp                map[string]AppEntry
	list                 ListSnapshot
	listRefreshNotBefore time.Time
	observationSequence  uint64
	group                singleflight.Group
}

type AppEntry struct {
	Managed     runtime.ManagedAppObject
	Found       bool
	OK          bool
	ClusterID   string
	Evidence    Evidence
	RefreshedAt time.Time
	ExpiresAt   time.Time
	Sequence    Sequence
}

type ListEntry struct {
	Items       map[string]runtime.ManagedAppObject
	Evidence    map[string]Evidence
	OK          bool
	ClusterID   string
	RefreshedAt time.Time
	ExpiresAt   time.Time
	Sequence    Sequence
}

// ListSnapshot keeps its collection immutable. Individual or bulk lookups
// return detached data without copying the entire inventory on each cache hit.
type ListSnapshot struct {
	items       map[string]runtime.ManagedAppObject
	evidence    map[string]Evidence
	OK          bool
	ClusterID   string
	RefreshedAt time.Time
	ExpiresAt   time.Time
	Sequence    Sequence
}

func NewListSnapshot(entry ListEntry) ListSnapshot {
	items := make(map[string]runtime.ManagedAppObject, len(entry.Items))
	for key, managed := range entry.Items {
		items[key] = copyManagedApp(managed)
	}
	evidence := make(map[string]Evidence, len(entry.Evidence))
	for key, observed := range entry.Evidence {
		evidence[key] = observed.copy()
	}
	return ListSnapshot{
		items: items, evidence: evidence,
		OK: entry.OK, ClusterID: entry.ClusterID, RefreshedAt: entry.RefreshedAt,
		ExpiresAt: entry.ExpiresAt, Sequence: entry.Sequence,
	}
}

func (s ListSnapshot) App(key string) AppEntry {
	return s.app(key).copy()
}

func (s ListSnapshot) EvidenceFor(key string) (Evidence, bool) {
	_, found := s.items[key]
	return s.evidence[key].copy(), found
}

func (s ListSnapshot) ManagedApps() map[string]runtime.ManagedAppObject {
	if s.items == nil {
		return nil
	}
	items := make(map[string]runtime.ManagedAppObject, len(s.items))
	for key, managed := range s.items {
		items[key] = copyManagedApp(managed)
	}
	return items
}

func (s ListSnapshot) ManagedCount() int {
	return len(s.items)
}

func (s ListSnapshot) app(key string) AppEntry {
	managed, found := s.items[key]
	return AppEntry{
		Managed: managed, Found: found, OK: s.OK, ClusterID: s.ClusterID,
		Evidence: s.evidence[key], RefreshedAt: s.RefreshedAt, ExpiresAt: s.ExpiresAt, Sequence: s.Sequence,
	}
}

type Sequence struct {
	RefreshStarted   uint64
	ManagedAppsRead  uint64
	KubeSnapshotRead uint64
	DurableAppsRead  uint64
	RefreshCompleted uint64
}

// Evidence contains only authoritative results from the same
// Kubernetes snapshot as the ManagedApp observation. Nil fields mean that a
// resource is not applicable (for example a background app has no Service),
// while a non-nil false is an authoritative absence.
type Evidence struct {
	AppObservationKey            string
	NamespacePresent             *bool
	ServicePresent               *bool
	EndpointPresent              *bool
	EndpointReady                *bool
	PhysicalReplicas             *int
	ServingReplicas              *int
	PhysicalDesiredReplicas      *int
	ImagePresent                 *bool
	ImageRef                     string
	CurrentRuntimeID             string
	InvariantViolations          []string
	EvidenceSources              []string
	ManagedGeneration            int64
	ManagedObservedGeneration    int64
	ManagedImageDigest           string
	ManagedDesiredReplicas       int
	ManagedReadyReplicas         int
	DeploymentUID                string
	DeploymentReleaseKey         string
	DeploymentGeneration         int64
	DeploymentObservedGeneration int64
	DeploymentImageDigest        string
	DeploymentReplicas           int
	WorkloadStopPending          bool
	DeploymentUpdatedReplicas    int
	DeploymentReadyReplicas      int
	DeploymentAvailableReplicas  int
	ImageLocationStatus          string
	ImageLocationSource          string
	ImageLocationObservedAt      time.Time
	ServingReleaseID             string
	ServingReleaseReady          bool
	ServingReleaseCreatedAt      time.Time
	ServingReleaseReadyAt        *time.Time
}

func (entry AppEntry) copy() AppEntry {
	entry.Managed = copyManagedApp(entry.Managed)
	entry.Evidence = entry.Evidence.copy()
	return entry
}

func (e Evidence) copy() Evidence {
	e.NamespacePresent = copyField(e.NamespacePresent)
	e.ServicePresent = copyField(e.ServicePresent)
	e.EndpointPresent = copyField(e.EndpointPresent)
	e.EndpointReady = copyField(e.EndpointReady)
	e.PhysicalReplicas = copyField(e.PhysicalReplicas)
	e.ServingReplicas = copyField(e.ServingReplicas)
	e.PhysicalDesiredReplicas = copyField(e.PhysicalDesiredReplicas)
	e.ImagePresent = copyField(e.ImagePresent)
	e.ServingReleaseReadyAt = copyField(e.ServingReleaseReadyAt)
	e.InvariantViolations = slices.Clone(e.InvariantViolations)
	e.EvidenceSources = slices.Clone(e.EvidenceSources)
	return e
}

func New(ttl, refreshTimeout time.Duration) Cache {
	if ttl <= 0 {
		ttl = defaultManagedAppStatusCacheTTL
	}
	if refreshTimeout <= 0 {
		refreshTimeout = defaultManagedAppStatusRefreshTimeout
	}
	return Cache{
		ttl:            ttl,
		refreshTimeout: refreshTimeout,
		refreshBackoff: defaultManagedAppStatusRefreshBackoff,
		byApp:          make(map[string]AppEntry),
	}
}

func (c *Cache) TTL() time.Duration {
	if c == nil || c.ttl <= 0 {
		return defaultManagedAppStatusCacheTTL
	}
	return c.ttl
}

func (c *Cache) RefreshTimeout() time.Duration {
	if c == nil || c.refreshTimeout <= 0 {
		return defaultManagedAppStatusRefreshTimeout
	}
	return c.refreshTimeout
}

func (c *Cache) refreshBackoffDuration() time.Duration {
	if c == nil || c.refreshBackoff <= 0 {
		return defaultManagedAppStatusRefreshBackoff
	}
	return c.refreshBackoff
}

func (c *Cache) NextSequence() uint64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	c.observationSequence++
	sequence := c.observationSequence
	c.mu.Unlock()
	return sequence
}

func (c *Cache) GetApp(key string) (AppEntry, bool, bool) {
	if c == nil {
		return AppEntry{}, false, false
	}
	c.mu.RLock()
	entry, ok := c.byApp[key]
	c.mu.RUnlock()
	if !ok || !entry.OK {
		return AppEntry{}, false, false
	}
	return entry.copy(), true, time.Now().After(entry.ExpiresAt)
}

func (c *Cache) GetObservedApp(key string) (AppEntry, bool, bool) {
	entry, ok, expired := c.GetApp(key)
	if ok && strings.TrimSpace(entry.ClusterID) == "" {
		expired = true
	}
	return entry, ok, expired
}

func (c *Cache) ListRefreshAllowed(now time.Time) bool {
	if c == nil {
		return true
	}
	if now.IsZero() {
		now = time.Now()
	}
	c.mu.RLock()
	notBefore := c.listRefreshNotBefore
	c.mu.RUnlock()
	return notBefore.IsZero() || !now.Before(notBefore)
}

func (c *Cache) recordListRefreshResult(err error) {
	if c == nil {
		return
	}
	c.mu.Lock()
	if err != nil {
		c.listRefreshNotBefore = time.Now().Add(c.refreshBackoffDuration())
	} else {
		c.listRefreshNotBefore = time.Time{}
	}
	c.mu.Unlock()
}

func (c *Cache) SetApp(key string, entry AppEntry) {
	if c == nil || strings.TrimSpace(key) == "" {
		return
	}
	entry = entry.copy()
	c.mu.Lock()
	if c.byApp == nil {
		c.byApp = make(map[string]AppEntry)
	}
	c.byApp[key] = entry
	c.mu.Unlock()
}

func (c *Cache) GetList() (ListSnapshot, bool, bool) {
	if c == nil {
		return ListSnapshot{}, false, false
	}
	c.mu.RLock()
	entry := c.list
	c.mu.RUnlock()
	if !entry.OK {
		return ListSnapshot{}, false, false
	}
	return entry, true, time.Now().After(entry.ExpiresAt)
}

func (c *Cache) GetObservedList() (ListSnapshot, bool, bool) {
	entry, ok, expired := c.GetList()
	if ok && strings.TrimSpace(entry.ClusterID) == "" {
		expired = true
	}
	return entry, ok, expired
}

func (c *Cache) SetList(entry ListEntry) ListSnapshot {
	snapshot := NewListSnapshot(entry)
	if c == nil {
		return snapshot
	}

	c.mu.Lock()
	if c.byApp == nil {
		c.byApp = make(map[string]AppEntry)
	}

	c.list = snapshot
	for appID := range c.byApp {
		if _, present := snapshot.items[appID]; !present {
			c.byApp[appID] = snapshot.cacheEntry(appID)
		}
	}
	for appID := range snapshot.items {
		c.byApp[appID] = snapshot.cacheEntry(appID)
	}
	c.mu.Unlock()
	return snapshot
}

func (s ListSnapshot) cacheEntry(key string) AppEntry {
	entry := s.app(key)
	entry.OK = true
	return entry
}

func (c *Cache) Invalidate() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.byApp = make(map[string]AppEntry)
	c.list = ListSnapshot{}
	c.listRefreshNotBefore = time.Time{}
	c.mu.Unlock()
}

func (c *Cache) RefreshApp(key string, fetch func() (AppEntry, error)) (AppEntry, error) {
	entry, err := coalesce(&c.group, "app:"+key, fetch)
	return entry.copy(), err
}

func (c *Cache) RefreshInventory(fetch func() (ListSnapshot, error)) (ListSnapshot, error) {
	return coalesce(&c.group, inventoryRefreshKey, fetch)
}

func (c *Cache) RefreshList(fetch func() (ListSnapshot, error)) (ListSnapshot, error) {
	if !c.ListRefreshAllowed(time.Now()) {
		return ListSnapshot{}, ErrRefreshBackoff
	}
	return coalesce(&c.group, listRefreshKey, c.listRefresh(fetch))
}

func (c *Cache) RefreshListAsync(fetch func() (ListSnapshot, error), report func(error)) {
	if !c.ListRefreshAllowed(time.Now()) {
		return
	}
	c.group.DoChan(listRefreshKey, func() (any, error) {
		entry, err := c.listRefresh(fetch)()
		if err != nil && report != nil {
			report(err)
		}
		return entry, err
	})
}

func (c *Cache) listRefresh(fetch func() (ListSnapshot, error)) func() (ListSnapshot, error) {
	return func() (ListSnapshot, error) {
		if !c.ListRefreshAllowed(time.Now()) {
			return ListSnapshot{}, ErrRefreshBackoff
		}
		entry, err := fetch()
		c.recordListRefreshResult(err)
		return entry, err
	}
}

func coalesce[T any](group *singleflight.Group, key string, fetch func() (T, error)) (T, error) {
	value, err, _ := group.Do(key, func() (any, error) { return fetch() })
	if err != nil {
		var zero T
		return zero, err
	}
	return value.(T), nil
}

// copyManagedApp detaches the Kubernetes object without applying desired-state
// normalization or discarding observed data.
func copyManagedApp(app runtime.ManagedAppObject) runtime.ManagedAppObject {
	app.Metadata.Labels = maps.Clone(app.Metadata.Labels)
	app.Metadata.Annotations = maps.Clone(app.Metadata.Annotations)
	app.Spec.Route = copyField(app.Spec.Route)
	if app.Spec.Route != nil {
		app.Spec.Route.DNSRouting = model.CloneAppStaticEdgeRouting(app.Spec.Route.DNSRouting)
	}
	app.Spec.Source = model.CloneAppSource(app.Spec.Source)
	app.Spec.AppSpec = app.Spec.AppSpec.DeepCopy()
	app.Spec.Bindings = slices.Clone(app.Spec.Bindings)
	for i := range app.Spec.Bindings {
		app.Spec.Bindings[i].Env = maps.Clone(app.Spec.Bindings[i].Env)
	}
	app.Spec.BackingServices = slices.Clone(app.Spec.BackingServices)
	for i := range app.Spec.BackingServices {
		service := &app.Spec.BackingServices[i]
		service.Spec.Postgres = model.CloneAppPostgresSpec(service.Spec.Postgres)
		service.RuntimeStatus = copyField(service.RuntimeStatus)
		service.CurrentRuntimeStartedAt = copyField(service.CurrentRuntimeStartedAt)
		service.CurrentRuntimeReadyAt = copyField(service.CurrentRuntimeReadyAt)
		if usage := copyField(service.CurrentResourceUsage); usage != nil {
			usage.CPUMilliCores = copyField(usage.CPUMilliCores)
			usage.MemoryBytes = copyField(usage.MemoryBytes)
			usage.EphemeralStorageBytes = copyField(usage.EphemeralStorageBytes)
			usage.PersistentStorageUsedBytes = copyField(usage.PersistentStorageUsedBytes)
			usage.PersistentStorageCapacityBytes = copyField(usage.PersistentStorageCapacityBytes)
			service.CurrentResourceUsage = usage
		}
	}
	app.Spec.Scheduling.NodeSelector = maps.Clone(app.Spec.Scheduling.NodeSelector)
	app.Spec.Scheduling.Tolerations = slices.Clone(app.Spec.Scheduling.Tolerations)
	for i := range app.Spec.Scheduling.Tolerations {
		app.Spec.Scheduling.Tolerations[i].TolerationSeconds = copyField(app.Spec.Scheduling.Tolerations[i].TolerationSeconds)
	}
	app.Status.BackingServices = slices.Clone(app.Status.BackingServices)
	app.Status.Conditions = slices.Clone(app.Status.Conditions)
	return app
}

func copyField[T any](value *T) *T {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}
