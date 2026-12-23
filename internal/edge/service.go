package edge

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"mime"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/httpx"
	"fugue/internal/lkgcache"
	"fugue/internal/model"
	"fugue/internal/originbinding"
	"fugue/internal/platformcontrol"
	"fugue/internal/routeartifact"
	"fugue/internal/routeproof"
	"fugue/internal/tcpdiag"
	"fugue/internal/trafficbinding"
	"fugue/internal/weightedselector"
)

const cacheFileVersion = 2

// Keep a signed last-known-good route snapshot available through prolonged
// control-plane or candidate-authority outages. The snapshot remains marked
// unhealthy and never extends its signed validity; this bound only prevents a
// worker restart from turning every public hostname into an edge 404.
const edgeEmergencyLKGMaxAge = 30 * 24 * time.Hour

const edgePeerFallbackHeader = "X-Fugue-Edge-Peer-Fallback"
const edgeClientRemoteAddrHeader = "X-Fugue-Edge-Client-Remote-Addr"
const edgeRequestIDHeader = "X-Fugue-Edge-Request-Id"
const edgeTraceIDHeader = "X-Fugue-Trace-Id"
const edgeRouteDecisionIDHeader = "X-Fugue-Route-Decision-Id"
const edgeRouteBundleVersionHeader = "X-Fugue-Route-Bundle-Version"
const edgeServingActiveHeader = "X-Fugue-Edge-Serving-Active"
const edgeStatusClientClosedRequest = 499

// A full response owns one buffer until the stream finishes. Retain at
// most 128 KiB across uploads and responses after a burst, also on standby.
type edgeProxyBuffers chan []byte

const edgeCopyBufferSize = 16 << 10

var proxyBuffers = make(edgeProxyBuffers, 8)

func (b edgeProxyBuffers) Get() []byte {
	select {
	case p := <-b:
		return p
	default:
		return make([]byte, edgeCopyBufferSize)
	}
}

func (b edgeProxyBuffers) Put(p []byte) {
	if cap(p) != edgeCopyBufferSize {
		return
	}
	p = p[:cap(p)]
	clear(p)
	select {
	case b <- p:
	default:
	}
}

const (
	// Origin transports are already isolated by deployment generation and each
	// transport dials one origin host. Keep the pool bounded per deployment,
	// while avoiding net/http's two-idle-connection default under API traffic.
	edgeOriginMaxIdleConns        = 16
	edgeOriginMaxIdleConnsPerHost = 16

	// The API allows 120s for the first byte on an unused HTTP/1 connection.
	// Keep the normal 90s idle reuse with a margin before that deadline. API
	// initial-idle support must be deployed before this policy is activated.
	edgeControlPlaneOriginIdleTimeout = 90 * time.Second
)

type Service struct {
	releases            routeartifact.ReleaseProjector
	lastBusinessSuccess time.Time // Protected by mu, ordered by request start.
	Config              config.EdgeConfig
	PlatformTokenFile   string
	RouteBundleSource   RouteBundleSourceConfig
	// requireEdgeControlRouteSource is false only for package-local unit
	// fixtures. Production constructors always set it to true.
	requireEdgeControlRouteSource bool
	InventoryProducer             InventoryProducerConfig
	HTTPClient                    *http.Client
	RouteBundleHTTPClient         *http.Client
	InventoryProducerHTTPClient   *http.Client
	edgeEnrollment                *model.EdgeNodeEnrollment
	Logger                        *log.Logger
	caddyWarmup                   func(context.Context, string, string) error
	caddyImportedTLSRoots         *x509.CertPool
	cacheWarmupClientFactory      func(string, string) *http.Client
	proxyBase                     http.RoundTripper
	originServiceLiteralDial      edgeOriginDialFunc
	originDispatchMu              sync.Mutex
	originDispatches              map[string]originDispatchResult
	originDispatchSweepAfter      time.Time
	gateway                       *serviceGateway  // optional signed local Service transport for standalone Edge
	originRelay                   *edgeOriginRelay // assigned before serving starts
	proxyTransportMu              sync.Mutex
	proxyTransportPrototype       *http.Transport
	proxyAppServiceTransport      *http.Transport
	proxyTransports               map[string]*http.Transport
	proxyTransportActiveKeys      map[string]struct{}
	proxyTransportBundleSet       bool
	bodyBuffer                    *edgeRequestBodyBufferManager
	httpCacheOnce                 sync.Once
	httpCache                     *edgeHTTPCacheDisk
	requestBodyPolicyMu           sync.Mutex
	requestBodyPolicyGuards       map[string]*edgeRequestBodyPolicyGuard
	caddyWarmupMu                 sync.Mutex
	caddyTLSInstallMu             sync.Mutex
	caddyWarmupCancel             context.CancelFunc
	caddyWarmupDone               <-chan struct{}
	caddyWarmupIdentity           string
	caddyWarmupSequence           uint64

	mu                       sync.Mutex
	snapshot                 Status
	bundle                   *model.EdgeRouteBundle
	routeIndex               atomic.Pointer[edgeRouteIndex]
	successfulProofs         atomic.Uint64
	hostedRoutes             map[string]edgeHostedRoute // mutated only under mu
	hostedAfter              string
	routeHealthMode          edgeRouteHealthMode
	etag                     string
	routePublication         routePublicationMetadata
	metrics                  telemetry
	performanceBaseline      telemetry
	networkSampleMu          sync.Mutex
	networkSamples           []model.EdgeNetworkSample
	clientProbeMu            sync.Mutex
	clientProbePermits       map[string]time.Time
	clientProbeLast          time.Time
	originNetworkProbeMu     sync.Mutex
	originNetworkProbeLast   time.Time
	originNetworkProbeCursor string
	frontNetworkDiagMu       sync.Mutex
	frontNetworkDiag         FrontNetworkObservationStatus
	frontNetworkInFlight     atomic.Bool
	frontNetworkLast         atomic.Int64
	discovery                http3Discovery
	// Host identity and workload mode come from the selected generation.
	// Discovery starts withdrawn until Core confirms that exact owner.
	hostDrain               *atomic.Bool
	hostDiscovery           *hostDiscovery
	cacheRevalidating       map[string]struct{}
	bodyBufferActiveMu      sync.Mutex
	activeBodyBufferReads   map[string]edgeActiveRequestBodyBuffer
	activeProxyRequests     int64
	parkedReleased          atomic.Bool
	flows                   edgeFlowControl
	walMu                   sync.Mutex
	walActionLast           map[string]time.Time
	platformConsumerMu      sync.Mutex
	platformServingEvidence *platformServingEvidence
	platformServing         PlatformServingStatus
	servingObservations     servingObservations
	platformCandidate       PlatformCandidateStatus
	platformTLSReadiness    *platformTLSReadinessReceipt
	platformTLSCandidate    PlatformTLSCandidateStatus
	peerLookupIP            func(context.Context, string, string) ([]netip.Addr, error)
}

type Status struct {
	PlatformServing              *PlatformServingStatus        `json:"platform_serving,omitempty"`
	Status                       string                        `json:"status"`
	Healthy                      bool                          `json:"healthy"`
	EdgeID                       string                        `json:"edge_id,omitempty"`
	EdgeGroupID                  string                        `json:"edge_group_id,omitempty"`
	BundleVersion                string                        `json:"bundle_version,omitempty"`
	RouteBundleSource            string                        `json:"route_bundle_source,omitempty"`
	PublicationSequence          uint64                        `json:"publication_sequence,omitempty"`
	RecoveryEpoch                uint64                        `json:"recovery_epoch,omitempty"`
	ServingGeneration            string                        `json:"serving_generation,omitempty"`
	LKGGeneration                string                        `json:"lkg_generation,omitempty"`
	LastGoodGeneration           string                        `json:"last_good_generation,omitempty"`
	CacheCorruptGeneration       string                        `json:"cache_corrupt_generation,omitempty"`
	BundleValidUntil             *time.Time                    `json:"bundle_valid_until,omitempty"`
	RouteCount                   int                           `json:"route_count"`
	TLSAllowlistCount            int                           `json:"tls_allowlist_count"`
	LastSyncAt                   *time.Time                    `json:"last_sync_at,omitempty"`
	LastSuccessAt                *time.Time                    `json:"last_success_at,omitempty"`
	LastError                    string                        `json:"last_error,omitempty"`
	DegradedReason               string                        `json:"degraded_reason,omitempty"`
	StaleCache                   bool                          `json:"stale_cache"`
	MaxStaleExceeded             bool                          `json:"max_stale_exceeded,omitempty"`
	FailureClass                 string                        `json:"failure_class,omitempty"`
	CachePath                    string                        `json:"cache_path,omitempty"`
	CaddyEnabled                 bool                          `json:"caddy_enabled,omitempty"`
	CaddyListenAddr              string                        `json:"caddy_listen_addr,omitempty"`
	CaddyTLSMode                 string                        `json:"caddy_tls_mode,omitempty"`
	CaddyAppliedVersion          string                        `json:"caddy_applied_version,omitempty"`
	CaddyLastApplyAt             *time.Time                    `json:"caddy_last_apply_at,omitempty"`
	CaddyLastError               string                        `json:"caddy_last_error,omitempty"`
	InventoryProducerActive      bool                          `json:"inventory_producer_active,omitempty"`
	InventoryHeartbeatAt         *time.Time                    `json:"inventory_heartbeat_at,omitempty"`
	InventoryHeartbeatGeneration uint64                        `json:"inventory_heartbeat_generation,omitempty"`
	InventoryHeartbeatError      string                        `json:"inventory_heartbeat_error,omitempty"`
	CandidateBundleLoaded        bool                          `json:"candidate_bundle_loaded,omitempty"`
	CandidateRecordDigest        string                        `json:"candidate_record_digest,omitempty"`
	CandidateReleaseRecordDigest string                        `json:"candidate_release_record_digest,omitempty"`
	CandidateWorkerSlot          string                        `json:"candidate_worker_slot,omitempty"`
	PlatformCandidate            PlatformCandidateStatus       `json:"platform_candidate,omitempty"`
	PlatformTLSCandidate         PlatformTLSCandidateStatus    `json:"platform_tls_candidate,omitempty"`
	FrontNetworkObservation      FrontNetworkObservationStatus `json:"front_network_observation,omitempty"`
}

type FrontNetworkObservationStatus struct {
	Attempts      uint64            `json:"attempts"`
	Successes     uint64            `json:"successes"`
	LastAttemptAt *time.Time        `json:"last_attempt_at,omitempty"`
	LastSuccessAt *time.Time        `json:"last_success_at,omitempty"`
	Rejections    map[string]uint64 `json:"rejections,omitempty"`
}

type edgeDesiredStateEnvelope struct {
	DesiredState edgeDesiredState `json:"desired_state"`
}

type edgeDesiredState struct {
	Enrollment        *model.EdgeNodeEnrollment `json:"enrollment,omitempty"`
	EdgeID            string                    `json:"edge_id"`
	EdgeGroupID       string                    `json:"edge_group_id"`
	WorkloadMode      string                    `json:"workload_mode"`
	CanaryState       string                    `json:"canary_state"`
	CanaryWeight      int                       `json:"canary_weight"`
	PublicProbeStatus string                    `json:"public_probe_status"`
	DNSEligible       bool                      `json:"dns_eligible"`
	Draining          bool                      `json:"draining"`
	RouteReady        bool                      `json:"route_ready"`
	TLSReady          bool                      `json:"tls_ready"`
	LastHeartbeatAt   *time.Time                `json:"last_heartbeat_at,omitempty"`
}

type cacheFile struct {
	Version                      int                   `json:"version"`
	ETag                         string                `json:"etag,omitempty"`
	CachedAt                     time.Time             `json:"cached_at"`
	RouteBundleSource            string                `json:"route_bundle_source,omitempty"`
	PublicationSequence          uint64                `json:"publication_sequence,omitempty"`
	RecoveryEpoch                uint64                `json:"recovery_epoch,omitempty"`
	Candidate                    bool                  `json:"candidate,omitempty"`
	CandidatePublicationSequence uint64                `json:"candidate_publication_sequence,omitempty"`
	CandidateRecordDigest        string                `json:"candidate_record_digest,omitempty"`
	ReleaseRecordDigest          string                `json:"release_record_digest,omitempty"`
	CandidateWorkerSlot          string                `json:"candidate_worker_slot,omitempty"`
	Bundle                       model.EdgeRouteBundle `json:"bundle"`
}

type telemetry struct {
	proxyObservations           uint64
	BundleSyncSuccess           uint64
	BundleSyncNotModified       uint64
	BundleSyncError             uint64
	LastSyncDuration            time.Duration
	CacheWriteSuccess           uint64
	CacheWriteError             uint64
	CacheLoadSuccess            uint64
	CacheLoadMiss               uint64
	CacheLoadError              uint64
	CaddyConfigSuccess          uint64
	CaddyConfigError            uint64
	CaddyAppliedVersion         string
	CaddyAppliedSignature       string
	CaddyRouteCount             int
	CaddyLastApplyAt            *time.Time
	CaddyLastError              string
	CaddyWarmupSuccess          uint64
	CaddyWarmupError            uint64
	CaddyWarmupSignature        string
	CaddyWarmupHost             string
	CaddyWarmupDuration         time.Duration
	CaddyWarmupAt               *time.Time
	CaddyWarmupLastError        string
	CacheWarmupSuccess          uint64
	CacheWarmupError            uint64
	CacheWarmupSignature        string
	CacheWarmupTargets          string
	CacheWarmupDuration         time.Duration
	CacheWarmupAt               *time.Time
	CacheWarmupLastError        string
	RouteRequests               map[routeMetricKey]uint64
	performanceRoutes           map[routeMetricKey]performanceRoute
	RouteStatuses               map[routeStatusMetricKey]uint64
	RouteUpstreamErrors         map[routeMetricKey]uint64
	RouteFallbackHits           map[routeMetricKey]uint64
	RouteWebSocketResults       map[routeResultMetricKey]uint64
	RouteSSEResults             map[routeResultMetricKey]uint64
	RouteStreamingResults       map[routeResultMetricKey]uint64
	RouteUploadRequests         map[routeMetricKey]uint64
	RouteDurationCount          map[routeMetricKey]uint64
	RouteDurationSum            map[routeMetricKey]float64
	RouteLatencyCount           map[routeMetricKey]uint64
	RouteLatencySum             map[routeMetricKey]float64
	RouteTTFBCount              map[routeMetricKey]uint64
	RouteTTFBSum                map[routeMetricKey]float64
	RouteCacheLookupCount       map[routeMetricKey]uint64
	RouteCacheLookupSum         map[routeMetricKey]float64
	RouteOriginConnCount        map[routeMetricKey]uint64
	RouteOriginConnSum          map[routeMetricKey]float64
	RouteOriginDNSCount         map[routeMetricKey]uint64
	RouteOriginDNSSum           map[routeMetricKey]float64
	RouteOriginTTFBCount        map[routeMetricKey]uint64
	RouteOriginTTFBSum          map[routeMetricKey]float64
	RouteOriginTotalCount       map[routeMetricKey]uint64
	RouteOriginTotalSum         map[routeMetricKey]float64
	RouteOriginWriteCount       map[routeMetricKey]uint64
	RouteOriginWriteSum         map[routeMetricKey]float64
	RouteOriginWaitCount        map[routeMetricKey]uint64
	RouteOriginWaitSum          map[routeMetricKey]float64
	RouteBodyReadCount          map[routeMetricKey]uint64
	RouteBodyReadSum            map[routeMetricKey]float64
	RouteBodyWriteCount         map[routeMetricKey]uint64
	RouteBodyWriteSum           map[routeMetricKey]float64
	RouteBodyThroughputCount    map[routeMetricKey]uint64
	RouteBodyThroughputSum      map[routeMetricKey]float64
	RouteBodyMinThroughputCount map[routeMetricKey]uint64
	RouteBodyMinThroughputSum   map[routeMetricKey]float64
	RouteBodyMaxReadGapCount    map[routeMetricKey]uint64
	RouteBodyMaxReadGapSum      map[routeMetricKey]float64
	RouteBodyRequestBytes       map[routeMetricKey]uint64
	RouteBodyReadBytes          map[routeMetricKey]uint64
	RouteBodyIncompleteCount    map[routeMetricKey]uint64
	RouteBodyReadErrorCount     map[routeMetricKey]uint64
	RouteResponseBytes          map[routeMetricKey]uint64
	RouteClientCancelCount      map[routeMetricKey]uint64
	RouteWriteCount             map[routeMetricKey]uint64
	RouteWriteSum               map[routeMetricKey]float64
	RouteCacheStatus            map[routeCacheMetricKey]uint64
	PlatformReleaseRequests     map[platformReleaseMetricKey]uint64
}

type metricSnapshot struct {
	Status            Status
	Metrics           telemetry
	BundleGeneratedAt *time.Time
}

type statusError struct {
	StatusCode int
	Body       string
}

type routeMetricKey struct {
	Hostname      string
	PathPrefix    string
	Method        string
	AppID         string
	RouteKind     string
	ClientCountry string
	ClientRegion  string
	ClientASN     string
}

// A version can change while a request or a heartbeat is in flight. Keep
// one boundary per label and existing counter key, never a counter series
// per publication. A delta crossing a boundary has no single label.
type performanceRoute struct {
	generation, region performanceLabel
}

type performanceLabel struct {
	value string
	since uint64
}

func (l *performanceLabel) observe(value string, count uint64) {
	if l.value != value {
		l.value, l.since = value, count
	}
}

func (l performanceLabel) forDelta(baseline uint64) string {
	if l.since > baseline {
		return ""
	}
	return l.value
}

type routeStatusMetricKey struct {
	RouteMetricKey routeMetricKey
	StatusCode     int
}

type routeResultMetricKey struct {
	RouteMetricKey routeMetricKey
	Result         string
}

type routeCacheMetricKey struct {
	RouteMetricKey routeMetricKey
	CacheStatus    string
	CachePolicyID  string
	AssetClass     string
}

type platformReleaseMetricKey struct {
	Group              string
	Slot               string
	ReleaseEpoch       string
	StatusClass        string
	PlatformErrorClass string
}

type edgeProxyObservation struct {
	RequestBodyBufferAttempted bool
	RequestBodyStreamFallback  bool
	RequestBodyBufferReason    string
	RequestBodyLimit           int64
	RequestBodyBudgetSnapshot  *edgeBodyBudgetSnapshot

	originTraceMu           *sync.RWMutex
	ReceivedAt              time.Time
	HostCompletedAt         time.Time
	Host                    string
	Route                   model.EdgeRouteBinding
	NetworkRoute            *model.EdgeRouteBinding
	BundleVersion           string
	ReleaseID               string
	ReleaseRole             string
	TrafficWeight           int
	Method                  string
	Path                    string
	TraceID                 string
	RequestID               string
	EdgeRequestID           string
	Protocol                string
	ProxyProtocol           string
	DispatchWait            time.Duration
	FlowRejected            bool
	Rejection               *flowRejection
	MaxResponseWrite        time.Duration
	SlowWrites              int64
	ClientIP                string
	ClientRemoteAddr        string
	ClientCountry           string
	ClientRegion            string
	ClientASN               string
	StatusCode              int
	Duration                time.Duration
	TTFB                    time.Duration
	Upstream                time.Duration
	CacheLookup             time.Duration
	BeforeOrigin            time.Duration
	OriginAcquire           time.Duration
	OriginDNS               time.Duration
	OriginDNSError          string
	OriginConnect           time.Duration
	OriginConnectError      string
	OriginGotConn           bool
	OriginConnectionReused  bool
	OriginRemoteAddr        string
	OriginLocalAddr         string
	OriginWroteHeaders      bool
	OriginWroteRequest      bool
	OriginRequestWrite      time.Duration
	OriginRequestWriteErr   error
	OriginTTFB              time.Duration
	OriginTotal             time.Duration
	ResponseWrite           time.Duration
	UpstreamError           string
	Proxied                 bool
	FallbackHit             bool
	WebSocket               bool
	SSE                     bool
	Streaming               bool
	Upload                  bool
	PeerFallback            bool
	PeerFallbackSkip        string
	PeerAddress             string
	peerObservation         *edgeProxyObservation
	originAttempts          []edgeOriginAttempt
	RelayMode               string
	RelayReason             string
	RelayPeer               string
	RelayLocalState         string
	RelayEvidence           *relayDecisionEvidence
	RelayDispatchID         string
	RelayDispatched         bool
	RelayPrepare            time.Duration
	RelayConnect            time.Duration
	RelayWrite              time.Duration
	RelayTTFB               time.Duration
	RelayError              string
	InternalWarmup          bool
	HealthProbe             bool
	HealthProbeID           string
	HealthProbeSource       string
	HealthProbeTargetIP     string
	HealthProbeUserAgent    string
	CacheWarmupID           string
	ClientCanceled          bool
	CacheStatus             string
	CachePolicyID           string
	CacheKeyHash            string
	AssetClass              string
	RequestBytes            int64
	RequestBodyReadBytes    int64
	RequestBodyReadError    string
	RequestBodyEOF          bool
	RequestBodyBuffered     bool
	RequestBodyBufferBytes  int64
	RequestBodyBuffer       time.Duration
	RequestBodyBufferError  string
	RequestBodyBufferPath   string
	RequestBodyBufferBudget int64
	RequestBodyBufferUsed   int64
	RequestBodyBufferActive int64
	BodyReadBlock           time.Duration
	FinalReadWait           time.Duration
	FileWrite               time.Duration
	FirstBodyByte           time.Duration
	LastBodyByte            time.Duration
	MaxReadGap              time.Duration
	ReadCalls               int64
	AvgBPS                  int64
	MinWindowBPS            int64
	EdgeProxyTCPInfo        tcpdiag.Snapshot
	ResponseBytes           int64

	OriginConnectionWasIdle     bool
	OriginConnectionIdle        time.Duration
	OriginTransportErrorKind    string
	OriginResolutionMode        string
	ServiceOutcome              string
	OriginDispatchDialFailed    bool
	OriginDispatch              string
	OriginTLSProtocol           string
	OriginTLSErrorKind          string
	OriginResponseBodyErrorKind string
	ResponseWriteErrorKind      string
}

func (o *edgeProxyObservation) initializeOriginTrace() {
	if o != nil && o.originTraceMu == nil {
		o.originTraceMu = &sync.RWMutex{}
	}
}

func (o *edgeProxyObservation) withOriginTraceUpdate(update func(*edgeProxyObservation)) {
	if o == nil || update == nil {
		return
	}
	o.initializeOriginTrace()
	o.originTraceMu.Lock()
	defer o.originTraceMu.Unlock()
	update(o)
}

func (o *edgeProxyObservation) originTraceSnapshot() edgeProxyObservation {
	if o == nil {
		return edgeProxyObservation{}
	}
	if o.originTraceMu == nil {
		return *o
	}
	o.originTraceMu.RLock()
	defer o.originTraceMu.RUnlock()
	return *o
}

func (e statusError) Error() string {
	if e.Body == "" {
		return fmt.Sprintf("edge routes returned status %d", e.StatusCode)
	}
	return fmt.Sprintf("edge routes returned status %d: %s", e.StatusCode, e.Body)
}

func preferNodeScopedEdgeToken(path, fallback string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return strings.TrimSpace(fallback)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return strings.TrimSpace(fallback)
	}
	workloadMode, token := "", ""
	for _, line := range strings.Split(string(body), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if len(value) >= 2 && ((value[0] == '\'' && value[len(value)-1] == '\'') || (value[0] == '"' && value[len(value)-1] == '"')) {
			value = value[1 : len(value)-1]
		}
		switch key {
		case "FUGUE_EDGE_WORKLOAD_MODE":
			workloadMode = value
		case "FUGUE_EDGE_TOKEN", "FUGUE_EDGE_NODE_TOKEN":
			if token == "" && value != "" {
				token = value
			}
		}
	}
	// Static credentials are managed by the deployment, not node-updater.
	if model.NormalizeEdgeWorkloadMode(workloadMode) == model.EdgeWorkloadModeDynamic && token != "" {
		return token
	}
	return strings.TrimSpace(fallback)
}

func NewServiceWithRouteBundleSource(cfg config.EdgeConfig, routeBundleSource RouteBundleSourceConfig, logger *log.Logger) *Service {
	return newServiceWithEdgeSources(cfg, routeBundleSource, InventoryProducerConfig{}, true, logger)
}

func NewServiceWithEdgeSources(cfg config.EdgeConfig, routeBundleSource RouteBundleSourceConfig, inventoryProducer InventoryProducerConfig, logger *log.Logger) *Service {
	return newServiceWithEdgeSources(cfg, routeBundleSource, inventoryProducer, true, logger)
}

func newServiceWithEdgeSources(cfg config.EdgeConfig, routeBundleSource RouteBundleSourceConfig, inventoryProducer InventoryProducerConfig, requireEdgeControlRouteSource bool, logger *log.Logger) *Service {
	cfg.EdgeToken = preferNodeScopedEdgeToken(cfg.EdgeNodeEnvFile, cfg.EdgeToken)
	if logger == nil {
		logger = log.Default()
	}
	timeout := cfg.HTTPTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	service := &Service{
		Config:                        cfg,
		RouteBundleSource:             routeBundleSource,
		requireEdgeControlRouteSource: requireEdgeControlRouteSource,
		InventoryProducer:             inventoryProducer,
		HTTPClient: &http.Client{
			Timeout: timeout,
		},
		RouteBundleHTTPClient:       newEdgeRouteBundleHTTPClient(timeout),
		InventoryProducerHTTPClient: newInventoryProducerHTTPClient(timeout),
		Logger:                      logger,
		caddyWarmup:                 warmupCaddyTLS,
		cacheWarmupClientFactory:    newEdgeCacheWarmupClient,
		proxyBase:                   newDefaultEdgeProxyTransport(),
		proxyTransports:             map[string]*http.Transport{},
		proxyTransportActiveKeys:    map[string]struct{}{},
		bodyBuffer:                  newEdgeRequestBodyBufferManager(cfg),
		requestBodyPolicyGuards:     map[string]*edgeRequestBodyPolicyGuard{},
		walActionLast:               map[string]time.Time{},
		snapshot: Status{
			Status:      "unhealthy",
			EdgeID:      strings.TrimSpace(cfg.EdgeID),
			EdgeGroupID: strings.TrimSpace(cfg.EdgeGroupID),
			CachePath:   strings.TrimSpace(cfg.CachePath),
		},
	}
	service.flows.transferPath, service.flows.node = cfg.TransferObservationPath, cfg.EdgeID
	service.snapshot.CaddyEnabled = cfg.CaddyEnabled
	service.snapshot.CaddyListenAddr = strings.TrimSpace(cfg.CaddyListenAddr)
	service.snapshot.CaddyTLSMode = strings.TrimSpace(cfg.CaddyTLSMode)
	return service
}

func (s *Service) Run(ctx context.Context) error {
	if s.Logger == nil {
		s.Logger = log.Default()
	}
	if s.HTTPClient == nil {
		s.HTTPClient = &http.Client{Timeout: s.Config.HTTPTimeout}
	}
	if s.RouteBundleHTTPClient == nil {
		s.RouteBundleHTTPClient = newEdgeRouteBundleHTTPClient(s.Config.HTTPTimeout)
	}
	if err := s.installRouteBundleBootstrap(); err != nil {
		return err
	}
	if s.InventoryProducerHTTPClient == nil {
		s.InventoryProducerHTTPClient = newInventoryProducerHTTPClient(s.Config.HTTPTimeout)
	}
	if s.proxyBase == nil {
		s.proxyBase = newDefaultEdgeProxyTransport()
	}
	defer s.closeEdgeProxyTransports()
	defer s.cancelCurrentCaddyWarmup()
	if err := s.RefreshDesiredState(ctx); err != nil && s.Logger != nil {
		s.Logger.Printf("edge desired state refresh failed on startup: %s", s.redact(err.Error()))
	}
	if err := s.validateConfig(); err != nil {
		return err
	}

	if err := s.LoadCache(); err != nil {
		s.Logger.Printf("edge route cache unavailable: %v", err)
	}
	if err := s.reserveHostedRoutesOnRestart(); err != nil {
		return fmt.Errorf("load host selection directory: %w", err)
	}

	if root := os.Getenv("FUGUE_EDGE_SERVICE_GATEWAY_DIR"); root != "" {
		closeGateway, err := s.startServiceGateway(ctx, root)
		if err != nil {
			return err
		}
		defer closeGateway()
	}

	if relayServer, relayListener, err := s.initOriginRelay(); err != nil {
		s.Logger.Printf("edge origin relay disabled: %v", err)
	} else if relayServer != nil {
		relayCtx, cancelRelay := context.WithCancel(ctx)
		go s.originRelay.run(relayCtx)
		go func() {
			if err := relayServer.ServeTLS(relayListener, "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
				cancelRelay()
				s.Logger.Printf("edge origin relay listener stopped")
			}
		}()
		defer func() {
			cancelRelay()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if relayServer.Shutdown(shutdownCtx) != nil {
				_ = relayServer.Close()
			}
		}()
	}

	if s.Config.CaddyHTTP3ExternalIngress {
		monitor, stopMonitor := context.WithCancel(ctx)
		defer stopMonitor()
		go s.monitorHTTP3Readiness(monitor)
	}

	proxyShutdown, err := s.startProxyServer()
	if err != nil {
		return err
	}
	if proxyShutdown != nil {
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := proxyShutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
				s.Logger.Printf("edge data proxy shutdown failed: %v", err)
			}
		}()
	}

	shutdown, err := s.startHTTPServer()
	if err != nil {
		return err
	}
	if shutdown != nil {
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
				s.Logger.Printf("edge health server shutdown failed: %v", err)
			}
		}()
	}

	if err := s.applyCurrentCaddyConfig(ctx); err != nil {
		s.Logger.Printf("edge caddy config apply failed on startup: %v", err)
	}

	s.Logger.Printf("fugue-edge shadow started; api=%s edge_id=%s edge_group_id=%s cache=%s listen=%s interval=%s caddy_enabled=%t caddy_listen=%s caddy_tls_mode=%s proxy_listen=%s", safeBaseURL(s.Config.APIURL), s.Config.EdgeID, s.Config.EdgeGroupID, s.Config.CachePath, s.Config.ListenAddr, s.syncInterval(), s.Config.CaddyEnabled, s.Config.CaddyListenAddr, s.normalizedCaddyTLSMode(), s.Config.CaddyProxyListenAddr)
	_ = s.SyncOnce(ctx)
	s.startHeartbeatLoop(ctx)
	s.startInventoryProducerLoop(ctx)
	go s.runPlatformShadowConsumer(ctx)
	go s.runHostedRoutes(ctx)
	go s.runHTTPCacheGC(ctx)
	go s.runOriginNetworkProbes(ctx)

	ticker := time.NewTicker(s.syncInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			_ = s.SyncOnce(ctx)
		}
	}
}

func (s *Service) SyncOnce(ctx context.Context) (err error) {
	started := time.Now()
	result := "error"
	defer func() {
		duration := time.Since(started)
		s.recordSyncAttempt(result, duration)
		switch result {
		case "success":
			status := s.Status()
			s.logSyncSuccess(status.BundleVersion, status.RouteCount, status.TLSAllowlistCount, duration)
		case "not_modified":
			status := s.Status()
			s.logSyncNotModified(status.BundleVersion, duration)
		default:
			if err != nil {
				s.logSyncFailure(err)
				s.recordEdgeServeLKGWAL("control_plane_sync_failed", err)
				s.retryCurrentCaddyConfig(ctx, "route sync failed")
			}
		}
	}()

	if desiredErr := s.RefreshDesiredState(ctx); desiredErr != nil {
		if strings.TrimSpace(s.Config.EdgeGroupID) == "" {
			err = desiredErr
			s.recordSyncError(err)
			return err
		}
		if s.Logger != nil {
			s.Logger.Printf("edge desired state refresh failed; continuing with current state: %s", s.redact(desiredErr.Error()))
		}
	}
	if err := s.validateConfig(); err != nil {
		s.recordSyncError(err)
		return err
	}
	req, routeSelection, err := s.newRoutesRequestWithSelection(ctx)
	if err != nil {
		if errors.Is(err, errWorkerListenerParked) {
			s.releaseParkedResources()
			result = "not_modified"
			return nil
		}
		s.recordSyncError(err)
		return err
	}

	s.parkedReleased.Store(false)
	resp, err := s.RouteBundleHTTPClient.Do(req)
	if err != nil {
		err = fmt.Errorf("fetch edge route bundle: %s", s.redact(err.Error()))
		s.recordSyncError(err)
		return err
	}
	defer resp.Body.Close()

	now := time.Now().UTC()
	switch resp.StatusCode {
	case http.StatusOK:
		var previousBundle *model.EdgeRouteBundle
		bundle, publication, err := s.readVerifiedPublication(resp, routeSelection, now)
		if err != nil {
			s.recordSyncError(err)
			return err
		}
		currentPublication, currentBundle := s.currentRoutePublicationAndBundle()
		previousBundle = currentBundle
		if err = validateRoutePublicationAdvance(currentPublication, publication); err != nil {
			s.recordSyncError(err)
			return err
		}
		if err = validateNonCatastrophicGroupBundle(currentBundle, bundle, publication.RecoveryEpoch > currentPublication.RecoveryEpoch); err != nil {
			s.recordSyncError(err)
			return err
		}
		if err = s.validateRouteBundleSourceSelection(routeSelection); err != nil {
			s.recordSyncError(err)
			return err
		}
		publication = retainActivatedCandidateAttestation(routeSelection, s.Config.EdgeSlot, currentPublication, publication)
		etag := strings.TrimSpace(resp.Header.Get("ETag"))
		if etag == "" {
			etag = quoteETag(bundle.Version)
		}
		configSignature, err := s.applyCaddyConfigOnly(ctx, bundle)
		if err != nil {
			s.recordEdgeCaddyReloadWAL("bundle_sync", err)
			err = fmt.Errorf("apply caddy config: %w", err)
			s.recordSyncError(err)
			return err
		}
		if routeSelection.privatePrewarm {
			// Applying to an isolated Caddy can block. Never checkpoint a
			// private observation if the serving predecessor changed meanwhile.
			if err := s.validateRouteBundleSourceSelection(routeSelection); err != nil {
				s.recordSyncError(err)
				return err
			}
		}
		if err := s.writeCache(cacheFile{
			Version:                      cacheFileVersion,
			ETag:                         etag,
			CachedAt:                     now,
			RouteBundleSource:            publication.Source,
			PublicationSequence:          publication.PublicationSequence,
			RecoveryEpoch:                publication.RecoveryEpoch,
			Candidate:                    publication.Candidate,
			CandidatePublicationSequence: publication.CandidatePublicationSequence,
			CandidateRecordDigest:        publication.CandidateRecord,
			ReleaseRecordDigest:          publication.ReleaseRecord,
			CandidateWorkerSlot:          publication.WorkerSlot,
			Bundle:                       bundle,
		}); err != nil {
			if previousBundle != nil && s.Config.CaddyEnabled {
				if _, restoreErr := s.applyCaddyConfigOnly(ctx, *previousBundle); restoreErr != nil {
					err = errors.Join(err, fmt.Errorf("restore edge route LKG after cache failure: %w", restoreErr))
				}
			}
			s.recordSyncError(err)
			return err
		}
		s.recordSyncSuccessWithPublication(bundle, etag, now, false, publication)
		s.acceptFactSession(resp.Header)
		s.scheduleCurrentCaddyWarmup(bundle, configSignature)
		result = "success"
		return nil
	case http.StatusNotModified:
		if !s.hasBundle() {
			err := fmt.Errorf("edge routes returned 304 without a cached bundle")
			s.recordSyncError(err)
			return err
		}
		currentPublication, currentBundle := s.currentRoutePublicationAndBundle()
		if currentBundle == nil {
			err := fmt.Errorf("edge-control routes returned 304 without a cached publication")
			s.recordSyncError(err)
			return err
		}
		observedPublication, publicationErr := routePublicationFromResponse(resp.Header, *currentBundle, s.Config.EdgeGroupID)
		if routeSelection.candidate {
			observedPublication, publicationErr = bindCandidatePublication(resp.Header, observedPublication, s.Config.EdgeSlot)
		}
		if publicationErr == nil {
			observedPublication = retainActivatedCandidateAttestation(routeSelection, s.Config.EdgeSlot, currentPublication, observedPublication)
		}
		if publicationErr != nil || validateRouteBundleActivationBinding(routeSelection, observedPublication) != nil ||
			observedPublication != currentPublication || s.validateRouteBundleSourceSelection(routeSelection) != nil {
			err := fmt.Errorf("edge-control routes returned 304 with mismatched publication metadata")
			s.recordSyncError(err)
			return err
		}
		s.recordNotModified(now)
		s.acceptFactSession(resp.Header)
		if err := s.applyCurrentCaddyConfig(ctx); err != nil {
			s.recordEdgeCaddyReloadWAL("not_modified", err)
			if s.Logger != nil {
				status := s.Status()
				s.Logger.Printf("edge caddy config apply failed; version=%s error=%s", status.BundleVersion, s.redact(err.Error()))
			}
		}
		result = "not_modified"
		return nil
	case http.StatusNoContent:
		// Edge-control deliberately returns 204 while a candidate slot is
		// empty. This is a normal steady state for an inactive B slot; retain
		// the last verified bundle and keep serving it instead of turning the
		// slot unhealthy. A 204 from the active route is still an error because
		// the active slot must always publish a bundle.
		if !routeSelection.candidate {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			err = statusError{StatusCode: resp.StatusCode, Body: s.redact(strings.TrimSpace(string(body)))}
			s.recordSyncError(err)
			return err
		}
		// The activation may change after source selection but before the 204
		// response arrives. Recheck it before applying inactive-slot semantics so
		// an active worker can never turn an empty candidate response into ready.
		if err = s.validateRouteBundleSourceSelection(routeSelection); err != nil {
			s.recordSyncError(err)
			return err
		}
		s.recordNoCandidate(now)
		// The retained verified bundle may never have reached Caddy if its
		// sidecar was unavailable at startup. Empty candidates do not imply
		// successful local apply; retry without waiting for a config change.
		s.retryCurrentCaddyConfig(ctx, "inactive candidate is empty")
		result = "not_modified"
		return nil
	default:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		var err error = statusError{
			StatusCode: resp.StatusCode,
			Body:       s.redact(strings.TrimSpace(string(body))),
		}
		s.recordSyncError(err)
		return err
	}
}

func (s *Service) retryCurrentCaddyConfig(ctx context.Context, reason string) {
	if !s.Config.CaddyEnabled || !s.hasBundle() {
		return
	}
	if err := s.applyCurrentCaddyConfig(ctx); err != nil {
		s.recordEdgeCaddyReloadWAL(reason, err)
		if s.Logger != nil {
			status := s.Status()
			s.Logger.Printf("edge caddy cached config reapply failed; reason=%s version=%s error=%s", strings.TrimSpace(reason), status.BundleVersion, s.redact(err.Error()))
		}
		return
	}
	s.recordEdgeCaddyReloadWAL(reason, nil)
}

func (s *Service) LoadCache() error {
	path := strings.TrimSpace(s.Config.CachePath)
	if path == "" {
		s.recordCacheLoad("miss")
		s.logCacheMiss("path not configured")
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			s.recordCacheLoad("miss")
			s.logCacheMiss(path)
			return nil
		}
		err = fmt.Errorf("read edge route cache: %w", err)
		s.recordCacheLoad("error")
		return err
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		s.recordCacheLoad("miss")
		s.logCacheMiss(path)
		return nil
	}
	var cached cacheFile
	if err := json.Unmarshal(data, &cached); err != nil {
		err = fmt.Errorf("decode edge route cache: %w", err)
		s.recordCacheLoad("error")
		if fallbackErr := s.LoadPreviousCache(); fallbackErr == nil {
			s.recordCacheCorruptGeneration("unknown")
			return nil
		}
		return err
	}
	if cached.Bundle.Version == "" {
		err := fmt.Errorf("edge route cache missing bundle version")
		s.recordCacheLoad("error")
		if fallbackErr := s.LoadPreviousCache(); fallbackErr == nil {
			s.recordCacheCorruptGeneration(edgeCacheGeneration(cached.Bundle))
			return nil
		}
		return err
	}
	now := time.Now().UTC()
	if err := s.verifyCachedBundle(cached, now); err != nil {
		// A signed route bundle remains a usable last-known-good data-plane
		// snapshot after MaxStale. Keep serving it while reporting unhealthy so
		// route selection and heartbeats can quarantine this edge. This prevents
		// a control-plane outage or worker restart from turning every hostname
		// into an edge 404.
		if fallbackErr := s.verifyCachedBundleForServing(cached, now); fallbackErr != nil {
			err = fmt.Errorf("verify edge route cache: %w", err)
			s.recordCacheLoad("error")
			if previousErr := s.LoadPreviousCache(); previousErr == nil {
				s.recordCacheCorruptGeneration(edgeCacheGeneration(cached.Bundle))
				return nil
			}
			return err
		}
		if s.Logger != nil {
			s.Logger.Printf("edge route cache loaded past max_stale; serving signed LKG while unhealthy; version=%s", cached.Bundle.Version)
		}
	}
	if err := s.validateCachedRouteSource(cached); err != nil {
		err = fmt.Errorf("verify edge route cache source: %w", err)
		s.recordCacheLoad("error")
		if fallbackErr := s.LoadPreviousCache(); fallbackErr == nil {
			s.recordCacheCorruptGeneration(edgeCacheGeneration(cached.Bundle))
			return nil
		}
		return err
	}
	s.recordCacheLoaded(cached)
	s.recordCacheLoad("success")
	s.logCacheLoaded(cached)
	s.recordEdgeServeLKGWAL("load_cache", nil)
	return nil
}

func (s *Service) verifyCachedBundleForServing(cached cacheFile, now time.Time) error {
	validUntil := cached.Bundle.ValidUntil.UTC()
	now = now.UTC()
	if validUntil.IsZero() || now.IsZero() || now.Before(validUntil) || now.Sub(validUntil) > edgeEmergencyLKGMaxAge {
		return bundleauth.ErrExpiredBundle
	}
	// Verify at the end of the original validity window. This path can retain
	// a signed LKG for emergency serving, but it cannot extend its validity.
	verifyAt := validUntil.Add(-time.Nanosecond)
	return s.verifyBundle(cached.Bundle, verifyAt)
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", s.handleLivez)
	mux.HandleFunc("GET /readyz", s.handleReadyz)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /edge/bundle", s.handleBundle)
	mux.HandleFunc("GET /edge/tls/ask", s.handleTLSAsk)
	mux.HandleFunc("GET /edge/request-body-buffers", s.handleRequestBodyBuffers)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	return mux
}

func (s *Service) ProxyHandler() http.Handler {
	return http.HandlerFunc(s.handleProxy)
}

func (s *Service) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.snapshot
	if s.bundle != nil && trafficbinding.EvidenceExpired(s.bundle.TrafficRelease, time.Now()) {
		out.Healthy, out.StaleCache, out.MaxStaleExceeded = false, true, true
		out.Status, out.DegradedReason = "unhealthy", "application version evidence expired"
	}
	out.PlatformCandidate = s.platformCandidate
	if s.PlatformTokenFile != "" {
		serving := s.platformServing
		out.PlatformServing = &serving
	}
	out.PlatformTLSCandidate = s.platformTLSCandidate
	bundleVersion := ""
	if s.bundle != nil && s.snapshot.CaddyAppliedVersion == s.bundle.Version && s.platformTLSCandidate.State == "shadow_verified" {
		bundleVersion = s.bundle.Version
	}
	out.PlatformTLSCandidate.Readiness = summarizePlatformTLSReadiness(s.platformTLSReadiness, bundleVersion, time.Now().UTC())
	if readiness := out.PlatformTLSCandidate.Readiness; readiness != nil {
		out.PlatformTLSCandidate.TLSVerified = readiness.Probes > 0 && readiness.ReadyProbes == readiness.Probes
	}
	out.FrontNetworkObservation = s.frontNetworkObservationStatus()
	return out
}

func (s *Service) frontNetworkObservationStatus() FrontNetworkObservationStatus {
	if s == nil {
		return FrontNetworkObservationStatus{}
	}
	s.frontNetworkDiagMu.Lock()
	defer s.frontNetworkDiagMu.Unlock()
	out := s.frontNetworkDiag
	if s.frontNetworkDiag.Rejections != nil {
		out.Rejections = make(map[string]uint64, len(s.frontNetworkDiag.Rejections))
		for reason, count := range s.frontNetworkDiag.Rejections {
			out.Rejections[reason] = count
		}
	}
	return out
}

func (s *Service) Bundle() (model.EdgeRouteBundle, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bundle == nil {
		return model.EdgeRouteBundle{}, false
	}
	return *s.bundle, true
}

func (s *Service) routeForHost(host string) (model.EdgeRouteBinding, bool, bool) {
	host = normalizeRouteHost(host)
	if host == "" {
		return model.EdgeRouteBinding{}, false, false
	}
	return s.currentRouteIndex().routeForHost(host)
}

func (s *Service) routeForRequest(host, requestPath string) (model.EdgeRouteBinding, bool, bool) {
	route, ok, fallback, _, _ := s.routeForRequestWithBundle(host, requestPath)
	return route, ok, fallback
}

func (s *Service) routeForRequestWithBundle(host, requestPath string) (model.EdgeRouteBinding, bool, bool, string, routePublicationMetadata) {
	host = normalizeRouteHost(host)
	if host == "" {
		return model.EdgeRouteBinding{}, false, false, "", routePublicationMetadata{}
	}
	return s.currentRouteIndex().routeForRequest(host, requestPath)
}

func (s *Service) currentRouteIndex() *edgeRouteIndex {
	if index := s.routeIndex.Load(); index != nil {
		return index
	}
	// Production bundle updates publish the index eagerly. The fallback keeps
	// package-local fixtures and a partially initialized service fail-safe.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bundle == nil {
		return nil
	}
	index := buildEdgeRouteIndex(*s.bundle, s.Config.EdgeGroupID, s.routePublication)
	s.attachHostedRoutes(index, *s.bundle)
	s.routeIndex.CompareAndSwap(nil, index)
	return s.routeIndex.Load()
}

func selectWeightedEdgeRouteUpstream(r *http.Request, route model.EdgeRouteBinding, host, traceID, edgeRequestID string) (model.EdgeRouteBinding, model.EdgeRouteUpstream) {
	if len(route.Upstreams) == 0 {
		return route, model.EdgeRouteUpstream{}
	}
	candidates := make([]model.EdgeRouteUpstream, 0, len(route.Upstreams))
	weighted := make([]weightedselector.Candidate, 0, len(route.Upstreams))
	for _, upstream := range route.Upstreams {
		candidates = append(candidates, upstream)
		active := strings.TrimSpace(upstream.UpstreamURL) != "" &&
			upstream.Weight > 0 &&
			(strings.TrimSpace(upstream.Status) == "" || strings.EqualFold(strings.TrimSpace(upstream.Status), model.EdgeRouteStatusActive))
		weighted = append(weighted, weightedselector.Candidate{
			ID:     firstNonEmpty(upstream.ReleaseID, upstream.Role, upstream.UpstreamURL),
			Weight: upstream.Weight,
			Active: active,
		})
	}
	if len(candidates) == 0 {
		return route, model.EdgeRouteUpstream{}
	}
	stickinessKey := weightedReleaseStickinessKey(r, host, route, traceID, edgeRequestID)
	selection, ok := weightedselector.Select(weighted, stickinessKey)
	if !ok || selection.Index < 0 || selection.Index >= len(candidates) {
		return route, model.EdgeRouteUpstream{}
	}
	selected := candidates[selection.Index]
	return edgeRouteWithUpstream(route, selected), selected
}

func edgeRouteWithUpstream(route model.EdgeRouteBinding, selected model.EdgeRouteUpstream) model.EdgeRouteBinding {
	route.UpstreamURL = selected.UpstreamURL
	route.UpstreamKind = firstNonEmpty(selected.UpstreamKind, route.UpstreamKind)
	route.UpstreamScope = firstNonEmpty(selected.UpstreamScope, route.UpstreamScope)
	route.RuntimeID = firstNonEmpty(selected.RuntimeID, route.RuntimeID)
	route.ServicePort = firstNonEmptyInt(selected.ServicePort, route.ServicePort)
	route.DeploymentGeneration = firstNonEmpty(selected.DeploymentGeneration, route.DeploymentGeneration)
	return route
}

func weightedReleaseStickinessKey(r *http.Request, host string, route model.EdgeRouteBinding, traceID, edgeRequestID string) string {
	parts := []string{
		normalizeRouteHost(host),
		model.NormalizeAppRoutePathPrefix(route.PathPrefix),
		strings.TrimSpace(route.AppID),
	}
	identity := ""
	if r != nil {
		if cookie, err := r.Cookie("Fugue-Release-Stickiness"); err == nil {
			identity = strings.TrimSpace(cookie.Value)
		}
		identity = firstNonEmpty(identity,
			strings.TrimSpace(r.Header.Get("X-Fugue-Release-Stickiness")),
			strings.TrimSpace(r.Header.Get("X-API-Key")),
			strings.TrimSpace(r.Header.Get("Authorization")),
		)
	}
	if identity == "" {
		identity = firstNonEmpty(strings.TrimSpace(traceID), strings.TrimSpace(edgeRequestID), time.Now().UTC().Format("200601021504"))
	}
	parts = append(parts, identity)
	return strings.Join(parts, "\x00")
}

func (s *Service) hasBundle() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bundle != nil
}

func (s *Service) handleHealthz(w http.ResponseWriter, r *http.Request) {
	s.handleReadyz(w, r)
}

func (s *Service) handleLivez(w http.ResponseWriter, _ *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "live"})
}

func (s *Service) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	status := s.Status()
	code := http.StatusOK
	if !status.Healthy {
		code = http.StatusServiceUnavailable
	}
	httpx.WriteJSON(w, code, status)
}

func (s *Service) handleBundle(w http.ResponseWriter, r *http.Request) {
	bundle, ok := s.Bundle()
	if !ok {
		httpx.WriteError(w, http.StatusServiceUnavailable, "edge route bundle is unavailable")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, bundle)
}

func (s *Service) handleTLSAsk(w http.ResponseWriter, r *http.Request) {
	if s.normalizedCaddyTLSMode() == caddyTLSModeSharedOnly {
		http.Error(w, "this executor only consumes shared certificates", http.StatusForbidden)
		return
	}
	host := normalizeRouteHost(r.URL.Query().Get("domain"))
	if host == "" {
		http.Error(w, "domain is required", http.StatusBadRequest)
		return
	}
	index := s.currentRouteIndex()
	route, ok, _ := index.routeForHost(host)
	if !ok {
		http.Error(w, "domain is not in the current route bundle", http.StatusForbidden)
		return
	}
	if !s.routeCanIssueTLS(route, index.tlsAllowlist) {
		http.Error(w, "route is not active", http.StatusForbidden)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Service) routeCanIssueTLS(route model.EdgeRouteBinding, allowlist []model.EdgeTLSAllowlistEntry) bool {
	if strings.EqualFold(strings.TrimSpace(route.Status), model.EdgeRouteStatusActive) {
		return true
	}
	// Custom domains need a certificate before their route can become active.
	// Allow on-demand TLS permission for those routes while they are still
	// warming up so certificate issuance can complete and the readiness report
	// can advance the route to active.
	if strings.EqualFold(strings.TrimSpace(route.RouteKind), model.EdgeRouteKindCustomDomain) &&
		!strings.EqualFold(strings.TrimSpace(route.Status), model.EdgeRouteStatusDisabled) {
		return true
	}
	// A verified custom hostname still needs TLS to serve its local stopped
	// page. This does not authorize an origin or invent domain ownership.
	if route.Status == model.EdgeRouteStatusDisabled && route.RouteKind == model.EdgeRouteKindCustomDomain && route.TLSPolicy == model.EdgeRouteTLSPolicyCustomDomain && s.routeWarmupAllowedForThisEdge(route) && route.AppID != "" && route.TenantID != "" && route.UpstreamURL == "" && len(route.Upstreams) == 0 {
		matched := 0
		for _, entry := range allowlist {
			if entry.Hostname == route.Hostname {
				if entry.AppID != route.AppID || entry.TenantID != route.TenantID || entry.Status != model.AppDomainStatusVerified {
					return false
				}
				matched++
			}
		}
		return matched == 1
	}
	return false
}

func (s *Service) handleProxy(w http.ResponseWriter, r *http.Request) {
	clientProtocol := s.clientProtocol(r)
	r.Header.Del(edgeClientProtocolHeader)
	if clientProtocol == "HTTP/3.0" && r.Header.Get("Early-Data") == "1" {
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusTooEarly)
		return
	}
	if s.originRelay != nil {
		stripOriginRelayHeaders(r.Header)
	}
	if strings.HasPrefix(r.URL.Path, "/.well-known/acme-challenge/") && s.Config.CaddyHTTPListenAddr != "" {
		s.handleSharedHTTP01Challenge(w, r)
		return
	}
	if _, requested := r.Header[http.CanonicalHeaderKey("X-Fugue-Network-Probe")]; requested {
		s.handleClientMeasurement(w, r)
		return
	}
	if _, requested := r.Header[http.CanonicalHeaderKey(routeproof.RequestHeader)]; requested {
		s.handleRouteProof(w, r)
		return
	}
	atomic.AddInt64(&s.activeProxyRequests, 1)
	defer atomic.AddInt64(&s.activeProxyRequests, -1)
	startedAt := time.Now()
	selection := s.selectProxy(w, r, clientProtocol, startedAt)
	observed := selection.observed
	// The request-body policy below can install and cancel an internal child
	// context during cleanup. Only the incoming context proves client cancel.
	clientContext := r.Context()
	s.flows.observeProtocol(clientProtocol)
	defer func() {
		completed := observed.originTraceSnapshot()
		completed.completePeerOutcome()
		// ReverseProxy aborts the handler when copying an already-started
		// response fails. Keep that panic intact, but retain its outcome even
		// though the code after ServeHTTP is not reached. A canceled client
		// must not be counted as an origin failure.
		if errors.Is(clientContext.Err(), context.Canceled) &&
			(completed.OriginResponseBodyErrorKind != "" || completed.ResponseWriteErrorKind != "") {
			completed.ClientCanceled = true
		}
		completed.Duration = time.Since(startedAt)
		if !selection.candidate && clientContext.Err() == nil && businessHTTPSRequest(r) {
			s.recordBusinessSuccess(completed, startedAt)
		}
		if !selection.candidate && !selection.hosted {
			s.recordOriginDispatch(completed)
		}
		if !completed.InternalWarmup {
			s.recordProxyObservation(completed)
		}
		s.logProxyObservation(completed)
		if s.Logger != nil && (completed.HealthProbe || completed.InternalWarmup) {
			s.Logger.Printf("edge_request_audit request_source=%s probe_id=%s cache_warmup_id=%s hostname=%s target_ip=%s source_node=%s path=%s user_agent=%s reached_app=%t status=%d request_count=1", edgeRequestSourceForObservation(completed), logSafeValue(completed.HealthProbeID), logSafeValue(completed.CacheWarmupID), logSafeValue(completed.Host), logSafeValue(completed.HealthProbeTargetIP), logSafeValue(firstNonEmpty(completed.HealthProbeSource, s.Config.EdgeID)), logSafeValue(completed.Path), logSafeValue(completed.HealthProbeUserAgent), completed.HealthProbe && completed.OriginWroteRequest, completed.StatusCode)
		}
	}()

	target, flow := s.admitProxy(w, r, selection)
	if flow == nil {
		return
	}
	defer flow.finish()
	observed.DispatchWait = flow.wait
	var releaseRequestBodyPolicy func()
	// Body instrumentation can wrap http.NoBody. Determine eligibility from
	// the original request before applying either wrapper.
	_, directOrigin, bindingErr := s.originServiceDial(observed.Route, observed.ReleaseID, time.Now())
	if bindingErr != nil {
		recordEdgeOriginBindingError(bindingErr)
		observed.OriginResolutionMode = "service_vip_rejected"
		observed.StatusCode = http.StatusServiceUnavailable
		observed.UpstreamError = bindingErr.Error()
		observed.OriginTransportErrorKind = originTransportErrorKind(bindingErr)
		http.Error(w, bindingErr.Error(), http.StatusServiceUnavailable)
		return
	}
	peerFallbackAllowed := s.gateway == nil && !directOrigin && !selection.hosted && s.peerFallbackAllowed(r, observed)
	r, releaseRequestBodyPolicy, handled, policyStatus := s.applyEdgeRequestBodyPolicy(w, r, observed.Route)
	if handled {
		observed.StatusCode = policyStatus
		return
	}
	if releaseRequestBodyPolicy != nil {
		defer releaseRequestBodyPolicy()
	}
	observeEdgeProxyRequestBody(r, observed, flow)
	observedWriter := newEdgeProxyObservationResponseWriter(w, startedAt, observed)
	observedWriter.flow = flow
	if s.Config.CaddyHTTP3ExternalIngress || s.hostDiscovery != nil {
		observedWriter.http3Discovery = s
	}
	observed.Proxied = true
	if s.serveProxyCache(observedWriter, r, target, selection, flow) {
		return
	}
	bufferedBody := false
	if handled, status := s.bufferRequestBodyForOrigin(observedWriter, r, observed); handled {
		observed.StatusCode = status
		return
	} else if observed.RequestBodyBuffered {
		bufferedBody = true
	}
	if bufferedBody && r.Body != nil {
		defer r.Body.Close()
		if s.gateway != nil {
			target = s.bufferedGatewayTarget(r, selection, flow, target)
		}
	}
	flow.trackUpload(r)
	if s.gateway == nil && s.originRelay != nil && s.originRelay.tryForward(observedWriter, r, observed.Host, observed) {
		return
	}
	proxy := s.newEdgeReverseProxy(observed.Host, target, observed.Route, observed, peerFallbackAllowed, selection.cache)
	if transport, ok := proxy.Transport.(*edgeProxyTransport); ok {
		transport.flow = flow
	}
	proxy.BufferPool = flow.responseBuffers(observed.SSE)
	proxy.ServeHTTP(observedWriter, r)
	if observed.ClientCanceled {
		if observed.StatusCode == 0 {
			observed.StatusCode = edgeStatusClientClosedRequest
		}
		return
	}
	if observed.UpstreamError != "" && !observedWriter.wroteHeader && peerFallbackAllowed {
		if s.proxyPeerFallback(w, r, observed.Host, observed.Route, observed, flow) {
			return
		}
		if r.Context().Err() != nil {
			observed.ClientCanceled = true
			observed.StatusCode = edgeStatusClientClosedRequest
			return
		}
	}
	if observed.UpstreamError != "" && !observedWriter.wroteHeader {
		http.Error(observedWriter, "upstream app is unavailable", http.StatusBadGateway)
		return
	}
	observed.StatusCode = observedWriter.statusCode()
	observed.ResponseBytes = observedWriter.bytesWritten
	s.finishProxyCache(observedWriter, selection)
	if !observedWriter.wroteHeader && observed.WebSocket && observed.UpstreamError == "" {
		observed.StatusCode = http.StatusSwitchingProtocols
	}
}

// Keep route selection and cache work outside the lifetime of a streaming
// handler. Only the chosen policy and observation are needed during copy.
type proxySelection struct {
	observed                   *edgeProxyObservation
	cache                      *edgeHTTPCacheDecision
	matched, candidate, hosted bool
}

func (s *Service) selectProxy(w http.ResponseWriter, r *http.Request, clientProtocol string, startedAt time.Time) proxySelection {
	host := normalizeRouteHost(firstNonEmptyHeader(r, "X-Fugue-Edge-Route-Host", r.Host))
	route, ok, fallbackHit, bundleVersion, publication := s.routeForRequestWithBundle(host, r.URL.Path)
	edgeRequestID := edgeRequestIDForProxy(r)
	traceID := edgeTraceIDForProxy(r)
	writeCandidateRouteAttestationHeaders(w, publication)
	selectedRoute := route
	selectedUpstream := model.EdgeRouteUpstream{}
	if ok {
		selectedRoute, selectedUpstream = selectWeightedEdgeRouteUpstream(r, route, host, traceID, edgeRequestID)
	}
	if edgeRequestID != "" {
		w.Header().Set(edgeRequestIDHeader, edgeRequestID)
	}
	if traceID != "" {
		w.Header().Set(edgeTraceIDHeader, traceID)
	}
	observed := &edgeProxyObservation{
		ReceivedAt:           startedAt.UTC(),
		Host:                 host,
		Route:                selectedRoute,
		NetworkRoute:         &route,
		BundleVersion:        bundleVersion,
		ReleaseID:            strings.TrimSpace(selectedUpstream.ReleaseID),
		ReleaseRole:          strings.TrimSpace(selectedUpstream.Role),
		TrafficWeight:        selectedUpstream.Weight,
		Method:               r.Method,
		Path:                 safeProxyLogPath(r),
		TraceID:              traceID,
		RequestID:            edgeRequestIDFromRequest(r),
		EdgeRequestID:        edgeRequestID,
		Protocol:             clientProtocol,
		ProxyProtocol:        r.Proto,
		ClientIP:             edgeClientIPFromRequest(r),
		ClientRemoteAddr:     edgeClientRemoteAddrFromRequest(r),
		ClientCountry:        edgeClientCountryFromRequest(r),
		ClientRegion:         edgeClientRegionFromRequest(r),
		ClientASN:            edgeClientASNFromRequest(r),
		FallbackHit:          fallbackHit,
		WebSocket:            edgeRequestIsWebSocket(r),
		SSE:                  edgeRequestWantsSSE(r),
		Upload:               edgeRequestHasUpload(r),
		InternalWarmup:       edgeRequestIsInternalCacheWarmup(r),
		HealthProbe:          strings.TrimSpace(r.Header.Get(edgeHealthProbeHeader)) == "1",
		HealthProbeID:        strings.TrimSpace(r.Header.Get(edgeHealthProbeIDHeader)),
		HealthProbeSource:    strings.TrimSpace(r.Header.Get(edgeHealthProbeSourceHeader)),
		HealthProbeTargetIP:  strings.TrimSpace(r.Header.Get(edgeHealthProbeTargetIPHeader)),
		HealthProbeUserAgent: strings.TrimSpace(r.UserAgent()),
		CacheWarmupID:        strings.TrimSpace(r.Header.Get(edgeCacheWarmupIDHeader)),
	}
	if r.ContentLength > 0 {
		observed.RequestBytes = r.ContentLength
	}
	observed.Streaming = observed.WebSocket || observed.SSE
	if ok && clientProtocol != "HTTP/3.0" {
		s.observePublicClientNetwork(r, route, bundleVersion, startedAt)
	}
	cacheDecision := s.edgeCacheDecisionForSelection(r, selectedRoute, publication.HostedDecision)
	if fallbackHit && len(route.Upstreams) > 0 {
		cacheDecision.Enabled = false
		cacheDecision.Status = edgeCacheStatusBypass
		cacheDecision.Reason = "fallback release route"
	}
	observed.CacheStatus = cacheDecision.Status
	observed.CachePolicyID = cacheDecision.PolicyID
	observed.CacheKeyHash = cacheDecision.KeyHash
	observed.AssetClass = cacheDecision.AssetClass
	return proxySelection{observed: observed, cache: &cacheDecision, matched: ok, candidate: publication.Candidate, hosted: publication.HostedDecision != ""}
}

func (s *Service) admitProxy(w http.ResponseWriter, r *http.Request, selection proxySelection) (*url.URL, *edgeFlow) {
	observed := selection.observed
	clientContext := r.Context()
	if !selection.matched {
		observed.StatusCode = http.StatusNotFound
		http.Error(w, "edge route not found", http.StatusNotFound)
		return nil, nil
	}
	if !strings.EqualFold(strings.TrimSpace(observed.Route.Status), model.EdgeRouteStatusActive) {
		if decisionID := strings.TrimSpace(observed.Route.DecisionID); decisionID != "" {
			w.Header().Set(edgeRouteDecisionIDHeader, decisionID)
		}
		if observed.BundleVersion != "" {
			w.Header().Set(edgeRouteBundleVersionHeader, observed.BundleVersion)
		}
		observed.StatusCode = http.StatusServiceUnavailable
		message := strings.TrimSpace(observed.Route.StatusReason)
		if message == "" {
			message = "edge route is not active"
		}
		http.Error(w, message, http.StatusServiceUnavailable)
		return nil, nil
	}
	target, err := url.Parse(strings.TrimSpace(observed.Route.UpstreamURL))
	if err != nil || target.Scheme == "" || target.Host == "" {
		observed.StatusCode = http.StatusServiceUnavailable
		http.Error(w, "edge route upstream is unavailable", http.StatusServiceUnavailable)
		return nil, nil
	}
	queueStart := time.Now()
	shape := requestFlow(r)
	shape.originKey = edgeOriginTransportKeyForRoute(observed.Route, observed.ReleaseID)
	if policy, ok := model.MatchEdgeRequestBodyPolicy(observed.Route.RequestBodyPolicies, r.Method, r.URL.Path); ok {
		shape.wait = min(shape.wait, time.Duration(policy.TimeoutSeconds)*time.Second/4)
	}
	flow, err := s.flows.acquireRequest(clientContext, observed.Route.TenantID, shape)
	if err != nil {
		observed.DispatchWait = time.Since(queueStart)
		if clientContext.Err() != nil {
			observed.StatusCode = edgeStatusClientClosedRequest
			observed.ClientCanceled = true
			w.WriteHeader(observed.StatusCode)
			return nil, nil
		}
		observed.FlowRejected = true
		errors.As(err, &observed.Rejection)
		observed.StatusCode = http.StatusServiceUnavailable
		w.Header().Set("Retry-After", "1")
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "edge temporarily busy", observed.StatusCode)
		return nil, nil
	}
	return target, flow
}

func (s *Service) serveProxyCache(w *edgeProxyObservationResponseWriter, r *http.Request, target *url.URL, selection proxySelection, flow *edgeFlow) bool {
	observed, decision := selection.observed, selection.cache
	if !decision.Enabled {
		return false
	}
	started := time.Now()
	entry, ok := s.edgeCacheLoad(*decision, flow)
	observed.CacheLookup = time.Since(started)
	if ok {
		served, status, cacheStatus := s.edgeCacheServeIfFresh(w, *decision, entry, observed.serverTiming(false))
		if served {
			if cacheStatus == edgeCacheStatusStale {
				s.edgeCacheRevalidateAsync(r, target, observed.Route, observed.ReleaseID, *decision, observed.Host)
			}
			observed.Proxied = false
			observed.StatusCode = status
			observed.CacheStatus = cacheStatus
			observed.ResponseBytes = w.bytesWritten
			return true
		}
	}
	s.captureCacheMiss(w, decision)
	return false
}

func (s *Service) finishProxyCache(w *edgeProxyObservationResponseWriter, selection proxySelection) {
	observed, decision := selection.observed, selection.cache
	if !decision.Enabled {
		return
	}
	if !s.edgeCacheShouldStore(*decision, w) {
		if observed.CacheStatus == "" || observed.CacheStatus == edgeCacheStatusMiss {
			observed.CacheStatus = edgeCacheStatusBypass
		}
		return
	}
	err := s.edgeCacheStore(*decision, edgeHTTPCacheEntry{
		Header:     w.headerSnapshot,
		StatusCode: w.statusCode(),
		Body:       w.body,
		BodySize:   w.bytesWritten,
	})
	if err != nil && s.Logger != nil {
		s.Logger.Printf("edge http cache store failed; host=%s policy=%s key=%s error=%v", observed.Host, decision.PolicyID, decision.KeyHash, err)
		observed.CacheStatus = edgeCacheStatusError
	} else if observed.CacheStatus != edgeCacheStatusStale {
		observed.CacheStatus = edgeCacheStatusMiss
	}
}

// writeCandidateRouteAttestationHeaders exposes only the immutable identity
// already verified while loading a candidate publication. The identity remains
// attached after that exact candidate is promoted so the post-activation canary
// can bind the routed response to the release. No request input can synthesize it.
func writeCandidateRouteAttestationHeaders(w http.ResponseWriter, publication routePublicationMetadata) {
	if w == nil {
		return
	}
	if !edgeRouteDigestPattern.MatchString(publication.CandidateRecord) ||
		!edgeRouteDigestPattern.MatchString(publication.ReleaseRecord) ||
		(publication.WorkerSlot != model.EdgeSlotA && publication.WorkerSlot != model.EdgeSlotB) {
		return
	}
	w.Header().Set(edgeControlCandidateRecordHeader, publication.CandidateRecord)
	w.Header().Set(edgeControlReleaseRecordHeader, publication.ReleaseRecord)
	w.Header().Set(edgeControlCandidateSlotHeader, publication.WorkerSlot)
}

func (s *Service) edgeCacheRevalidateAsync(r *http.Request, target *url.URL, route model.EdgeRouteBinding, releaseID string, decision edgeHTTPCacheDecision, host string) {
	if s == nil || r == nil || target == nil || strings.TrimSpace(decision.KeyHash) == "" {
		return
	}
	if !s.startEdgeCacheRevalidation(decision.KeyHash) {
		return
	}
	targetCopy := *target
	routeCopy := route
	decisionCopy := decision
	host = strings.TrimSpace(host)
	go func() {
		defer s.finishEdgeCacheRevalidation(decisionCopy.KeyHash)
		if err := s.edgeCacheRevalidate(r, &targetCopy, routeCopy, releaseID, decisionCopy, host); err != nil && s.Logger != nil {
			s.Logger.Printf("edge http cache revalidation failed; host=%s policy=%s key=%s error=%v", host, decisionCopy.PolicyID, decisionCopy.KeyHash, err)
		}
	}()
}

func (s *Service) edgeCacheRevalidate(r *http.Request, target *url.URL, route model.EdgeRouteBinding, releaseID string, decision edgeHTTPCacheDecision, host string) error {
	timeout := s.edgeCacheRevalidationTimeout()
	ctx := context.Background()
	cancel := func() {}
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, timeout)
	}
	defer cancel()

	flow, err := s.flows.acquire(ctx, route.TenantID)
	if err != nil {
		return err
	}
	defer flow.finish()
	req := r.Clone(ctx)
	req.Body = nil
	req.GetBody = nil
	req.Header = r.Header.Clone()
	req.Header.Del("If-None-Match")
	req.Header.Del("If-Modified-Since")
	req.Header.Del("If-Range")
	req.Header.Del("Range")

	observed := edgeProxyObservation{
		ReceivedAt:    time.Now().UTC(),
		Host:          host,
		Route:         route,
		ReleaseID:     releaseID,
		Method:        req.Method,
		Path:          safeProxyLogPath(req),
		TraceID:       edgeTraceIDForProxy(req),
		RequestID:     edgeRequestIDFromRequest(req),
		CacheStatus:   edgeCacheStatusMiss,
		CachePolicyID: decision.PolicyID,
		CacheKeyHash:  decision.KeyHash,
		AssetClass:    decision.AssetClass,
	}
	writer := newEdgeProxyObservationResponseWriter(newEdgeCacheRevalidationResponseWriter(), time.Now(), &observed)
	writer.flow = flow
	if s.Config.CaddyHTTP3ExternalIngress || s.hostDiscovery != nil {
		writer.http3Discovery = s
	}
	cacheDecision := decision
	cacheDecision.Status = edgeCacheStatusMiss
	cacheDecision.Cacheable = true
	s.captureCacheMiss(writer, &cacheDecision)
	proxy := s.newEdgeReverseProxy(host, target, route, &observed, false, &cacheDecision)
	proxy.ServeHTTP(writer, req)
	if observed.UpstreamError != "" {
		return fmt.Errorf("origin request failed: %s", observed.UpstreamError)
	}
	if !writer.wroteHeader {
		return fmt.Errorf("origin response did not write headers")
	}
	if !s.edgeCacheShouldStore(cacheDecision, writer) {
		return fmt.Errorf("origin response is not cacheable: status=%d content_type=%q cache_control=%q vary=%q set_cookie=%t", writer.statusCode(), cacheDecision.OriginContentType, cacheDecision.OriginCacheControl, strings.Join(cacheDecision.OriginVary, ","), cacheDecision.OriginSetCookie)
	}
	return s.edgeCacheStore(cacheDecision, edgeHTTPCacheEntry{
		Header:     writer.headerSnapshot,
		StatusCode: writer.statusCode(),
		Body:       writer.body,
		BodySize:   writer.bytesWritten,
	})
}

func (s *Service) edgeCacheRevalidationTimeout() time.Duration {
	if s == nil {
		return 10 * time.Second
	}
	if s.Config.HTTPTimeout > 0 {
		return s.Config.HTTPTimeout
	}
	if s.HTTPClient != nil && s.HTTPClient.Timeout > 0 {
		return s.HTTPClient.Timeout
	}
	return 10 * time.Second
}

func (s *Service) startEdgeCacheRevalidation(key string) bool {
	key = strings.TrimSpace(key)
	if s == nil || key == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cacheRevalidating == nil {
		s.cacheRevalidating = make(map[string]struct{})
	}
	if _, ok := s.cacheRevalidating[key]; ok {
		return false
	}
	s.cacheRevalidating[key] = struct{}{}
	return true
}

func (s *Service) finishEdgeCacheRevalidation(key string) {
	key = strings.TrimSpace(key)
	if s == nil || key == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.cacheRevalidating, key)
}

func (s *Service) newEdgeReverseProxy(host string, target *url.URL, route model.EdgeRouteBinding, observed *edgeProxyObservation, suppressErrorResponse bool, cacheDecision *edgeHTTPCacheDecision) *httputil.ReverseProxy {
	return newEdgeReverseProxy(host, target, route, observed, suppressErrorResponse, cacheDecision, s.newEdgeProxyTransport(observed), s.Config.EdgeID)
}

func newEdgeReverseProxy(host string, target *url.URL, route model.EdgeRouteBinding, observed *edgeProxyObservation, suppressErrorResponse bool, cacheDecision *edgeHTTPCacheDecision, transport http.RoundTripper, edgeID string) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		BufferPool: proxyBuffers,
		Rewrite: func(req *httputil.ProxyRequest) {
			req.Out.GetBody = nil
			req.SetURL(target)
			setEdgeXForwarded(req)
			req.Out.Header.Del(edgeClientRemoteAddrHeader)
			req.Out.Header.Del(edgeCacheWarmupHeader)
			req.Out.Header.Del(edgeCacheWarmupDiscoveryHeader)
			req.Out.Header.Del(edgeCacheWarmupIDHeader)
			req.Out.Header.Del(edgeCacheWarmupSourceHeader)
			req.Out.Header.Del(routeproof.OriginDispatchAuthorizationHeader)
			if observed != nil && observed.InternalWarmup {
				req.Out.Header.Set(edgeCacheWarmupHeader, "1")
				if strings.TrimSpace(req.In.Header.Get(edgeCacheWarmupDiscoveryHeader)) == "1" {
					req.Out.Header.Set(edgeCacheWarmupDiscoveryHeader, "1")
				}
				req.Out.Header.Set(edgeCacheWarmupIDHeader, firstNonEmpty(observed.CacheWarmupID, "unknown"))
				req.Out.Header.Set(edgeCacheWarmupSourceHeader, strings.TrimSpace(edgeID))
			}
			if observed != nil && observed.HealthProbe {
				req.Out.Header.Set(edgeHealthProbeHeader, "1")
				req.Out.Header.Set(edgeHealthProbeIDHeader, observed.HealthProbeID)
				req.Out.Header.Set(edgeHealthProbeSourceHeader, observed.HealthProbeSource)
				req.Out.Header.Set(edgeHealthProbeTargetIPHeader, observed.HealthProbeTargetIP)
			}
			req.Out.Host = target.Host
			publicHost := req.In.Header.Get("X-Forwarded-Host")
			if normalizeRouteHost(publicHost) != host {
				publicHost = host
			}
			req.Out.Header.Set("X-Forwarded-Host", publicHost)
			req.Out.Header.Del(gatewayProof)
			req.Out.Header.Del("X-Fugue-Release-ID")
			req.Out.Header.Del("X-Fugue-Release-Role")
			req.Out.Header.Set("X-Fugue-Edge-Route", strings.TrimSpace(route.Hostname))
			req.Out.Header.Set("X-Fugue-Edge-App-ID", strings.TrimSpace(route.AppID))
			if observed != nil {
				if releaseID := strings.TrimSpace(observed.ReleaseID); releaseID != "" {
					req.Out.Header.Set("X-Fugue-Release-ID", releaseID)
				}
				if releaseRole := strings.TrimSpace(observed.ReleaseRole); releaseRole != "" {
					req.Out.Header.Set("X-Fugue-Release-Role", releaseRole)
				}
			}
			if observed != nil && strings.TrimSpace(observed.EdgeRequestID) != "" {
				req.Out.Header.Set(edgeRequestIDHeader, strings.TrimSpace(observed.EdgeRequestID))
			}
			if observed != nil && strings.TrimSpace(observed.TraceID) != "" {
				traceID := strings.TrimSpace(observed.TraceID)
				req.Out.Header.Set(edgeTraceIDHeader, traceID)
				if strings.TrimSpace(req.Out.Header.Get("traceparent")) == "" {
					req.Out.Header.Set("traceparent", edgeTraceparentForProxy(traceID, observed.EdgeRequestID))
				}
			}
		},
		Transport: transport,
		ErrorHandler: func(rw http.ResponseWriter, req *http.Request, proxyErr error) {
			if edgeOriginBindingError(proxyErr) {
				if observed != nil {
					observed.UpstreamError = proxyErr.Error()
					observed.StatusCode = http.StatusServiceUnavailable
					observed.OriginTransportErrorKind = originTransportErrorKind(proxyErr)
				}
				http.Error(rw, proxyErr.Error(), http.StatusServiceUnavailable)
				return
			}
			if observed != nil {
				observed.UpstreamError = strings.TrimSpace(proxyErr.Error())
				if edgeRequestBodyPolicyErrorIsTooLarge(proxyErr) {
					observed.StatusCode = http.StatusRequestEntityTooLarge
					http.Error(rw, "request body too large", http.StatusRequestEntityTooLarge)
					return
				}
				// A timeout reaching an enrolled Service VIP is an upstream
				// failure, not a slow client upload. Keep its status in 5xx
				// so rollout health and client retry policy see the failure.
				if observed.OriginResolutionMode == "service_vip" && originTransportErrorKind(proxyErr) == "timeout" &&
					!errors.Is(proxyErr, errEdgeRequestBodyPolicyReadTimeout) && !edgeRequestBodyPolicyDeadlineExpired(req) &&
					!edgeProxyErrorIsClientCanceled(req, proxyErr) {
					observed.StatusCode = http.StatusGatewayTimeout
					http.Error(rw, "upstream app timed out", http.StatusGatewayTimeout)
					return
				}
				if edgeRequestBodyPolicyErrorIsTimeout(req, proxyErr) {
					observed.StatusCode = http.StatusRequestTimeout
					http.Error(rw, "request timeout", http.StatusRequestTimeout)
					return
				}
				if edgeProxyErrorIsClientCanceled(req, proxyErr) {
					observed.ClientCanceled = true
					observed.StatusCode = edgeStatusClientClosedRequest
					if !suppressErrorResponse {
						rw.WriteHeader(edgeStatusClientClosedRequest)
					}
					return
				}
			}
			if suppressErrorResponse {
				return
			}
			http.Error(rw, "upstream app is unavailable", http.StatusBadGateway)
		},
		ModifyResponse: func(resp *http.Response) error {
			if resp != nil {
				resp.Header.Del(routeproof.OriginDispatchHeader)
				resp.Header.Del(routeproof.OriginDispatchCapabilityHeader)
				// Alternative transports are a property of the public listener.
				// Discard origin hints before cache capture and protocol upgrade.
				resp.Header.Del("Alt-Svc")
			}
			if observed != nil && resp != nil {
				// The client may omit Accept (or use */*); classify the actual
				// response before release-gate metrics are recorded. This keeps
				// streamed responses out of the non-stream duration percentile.
				if edgeResponseIsSSE(resp) {
					observed.SSE = true
					observed.Streaming = true
				}
				if observed.HealthProbe {
					resp.Header.Set(edgeHealthProbeReachedHeader, "1")
				}
				if strings.TrimSpace(observed.RequestID) == "" {
					observed.RequestID = edgeRequestIDFromHeader(resp.Header)
				}
				addEdgeServerTiming(resp.Header, observed.serverTiming(true))
			}
			if resp == nil || cacheDecision == nil || !cacheDecision.Enabled {
				return nil
			}
			cacheDecision.observeOriginResponse(resp)
			if !cacheDecision.originResponseAllowsStore(resp.StatusCode) {
				cacheDecision.Cacheable = false
				cacheDecision.Status = edgeCacheStatusBypass
				resp.Header.Set("X-Fugue-Cache", cacheDecision.Status)
				return nil
			}
			resp.Header.Set("X-Fugue-Cache", cacheDecision.Status)
			if control := strings.TrimSpace(cacheDecision.Policy.EdgeCacheControl); control != "" && !cacheDecision.ReleaseAsset {
				resp.Header.Set("Cache-Control", control)
			}
			if resp.StatusCode == http.StatusNotModified {
				resp.Header.Set("X-Fugue-Cache", edgeCacheStatusRevalidated)
			}
			return nil
		},
	}
}

func edgeResponseIsSSE(resp *http.Response) bool {
	if resp == nil {
		return false
	}
	contentType := strings.TrimSpace(resp.Header.Get("Content-Type"))
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err == nil {
		return strings.EqualFold(mediaType, "text/event-stream")
	}
	return strings.EqualFold(strings.TrimSpace(strings.Split(contentType, ";")[0]), "text/event-stream")
}

func edgeProxyErrorIsClientCanceled(req *http.Request, proxyErr error) bool {
	if errors.Is(proxyErr, context.Canceled) {
		return true
	}
	if req != nil && errors.Is(req.Context().Err(), context.Canceled) {
		return true
	}
	return false
}

type edgeProxyObservedRequestBody struct {
	flow *edgeFlow
	io.ReadCloser
	observation *edgeProxyObservation
	firstRead   time.Time
	lastRead    time.Time
}

func observeEdgeProxyRequestBody(r *http.Request, observed *edgeProxyObservation, flow *edgeFlow) {
	if r == nil || r.Body == nil || observed == nil {
		return
	}
	observed.initializeOriginTrace()
	r.Body = &edgeProxyObservedRequestBody{
		flow:        flow,
		ReadCloser:  r.Body,
		observation: observed,
	}
}

func (s *Service) bufferRequestBodyForOrigin(w http.ResponseWriter, r *http.Request, observed *edgeProxyObservation) (bool, int) {
	if !s.requestBodyBufferEligible(r, observed) {
		return false, 0
	}
	manager := s.edgeRequestBodyBufferManager()
	maxBytes := s.requestBodyBufferMaxBytes(manager)
	observed.RequestBodyBufferAttempted = true
	observed.RequestBodyLimit = maxBytes
	if maxBytes <= 0 {
		return false, 0
	}
	if r.ContentLength > maxBytes {
		err := fmt.Errorf("request body exceeds edge buffer limit: content_length=%d max_bytes=%d", r.ContentLength, maxBytes)
		observed.RequestBodyBufferError = err.Error()
		observed.RequestBodyBufferReason = "request_too_large"
		observed.RequestBodyBufferPath = manager.path
		observed.RequestBodyBufferBudget, observed.RequestBodyBufferUsed, observed.RequestBodyBufferActive = manager.stats()
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return true, http.StatusRequestEntityTooLarge
	}
	reservationBytes := int64(1)
	if r.ContentLength > 0 {
		reservationBytes = r.ContentLength
	}
	if s.flows.diskCongested() {
		observed.RequestBodyBufferReason = string(flowDisk)
		manager.recordStreamFallback(observed.RequestBodyBufferReason)
		streamUnconsumedRequestBody(r, observed, maxBytes)
		return false, 0
	}
	reservation, err := manager.reserve(reservationBytes)
	if err != nil {
		observed.captureBodyBufferError(err, "reservation_failed")
		manager.recordStreamFallback(observed.RequestBodyBufferReason)
		streamUnconsumedRequestBody(r, observed, maxBytes)
		return false, 0
	}
	snapshot := reservation.snapshot
	observed.RequestBodyBudgetSnapshot = &snapshot

	keepReservation := false
	defer func() {
		if reservation != nil && !keepReservation {
			reservation.release()
		}
	}()
	started := time.Now()
	observed.RequestBodyBufferPath = manager.path
	observed.RequestBodyBufferBudget, observed.RequestBodyBufferUsed, observed.RequestBodyBufferActive = manager.stats()
	if err := os.MkdirAll(observed.RequestBodyBufferPath, 0o700); err != nil {
		observed.captureBodyBufferError(err, "directory_create_failed")
		manager.recordStreamFallback(observed.RequestBodyBufferReason)
		streamUnconsumedRequestBody(r, observed, maxBytes)
		return false, 0
	}
	file, err := os.CreateTemp(observed.RequestBodyBufferPath, "edge-request-body-*")
	if err != nil {
		observed.captureBodyBufferError(err, "file_create_failed")
		manager.recordStreamFallback(observed.RequestBodyBufferReason)
		streamUnconsumedRequestBody(r, observed, maxBytes)
		return false, 0
	}
	observed.RequestBodyBuffered = true
	observed.RequestBodyBufferReason = "buffered"

	path := file.Name()
	cleanup := func() {
		_ = file.Close()
		_ = os.Remove(path)
	}
	bufferWriter := &edgeRequestBodyBufferWriter{
		file:        file,
		reservation: reservation,
		maxBytes:    maxBytes,
	}
	observed.EdgeProxyTCPInfo = edgeTCPInfoSnapshotFromContext(r.Context())
	activeID := s.startActiveRequestBodyBufferRead(*observed, r.ContentLength, started)
	stopProgress := s.startRequestBodyBufferProgressLogger(r.Context(), *observed, activeID)
	defer func() {
		if stopProgress != nil {
			stopProgress()
		}
		s.finishActiveRequestBodyBufferRead(activeID)
	}()
	copyResult, copyErr := s.copyRequestBodyToBuffer(r.Context(), bufferWriter, r.Body, observed, activeID, started)
	observed.EdgeProxyTCPInfo = edgeTCPInfoSnapshotFromContext(r.Context())
	s.updateActiveRequestBodyBufferTCPInfo(activeID, observed.EdgeProxyTCPInfo)
	written := copyResult.Written
	observed.RequestBodyBuffer = time.Since(started)
	observed.RequestBodyBufferBytes = written
	observed.BodyReadBlock = copyResult.BodyReadBlock
	observed.FinalReadWait = copyResult.FinalReadWait
	observed.FileWrite = copyResult.FileWrite
	observed.FirstBodyByte = copyResult.FirstBodyByte
	observed.LastBodyByte = copyResult.LastBodyByte
	observed.MaxReadGap = copyResult.MaxReadGap
	observed.ReadCalls = copyResult.ReadCalls
	observed.AvgBPS = copyResult.AvgBPS
	observed.MinWindowBPS = copyResult.MinWindowBPS
	s.logRequestBodyBufferSlowIfNeeded(*observed, activeID)
	closeErr := r.Body.Close()
	var tooLargeErr edgeRequestBodyBufferTooLargeError
	if errors.As(copyErr, &tooLargeErr) || edgeRequestBodyPolicyErrorIsTooLarge(copyErr) {
		cleanup()
		observed.RequestBodyBufferReason = "request_too_large"
		observed.RequestBodyBufferError = copyErr.Error()
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return true, http.StatusRequestEntityTooLarge
	}

	if reservation != nil {
		reservation.resize(written)
		observed.RequestBodyBufferBudget, observed.RequestBodyBufferUsed, observed.RequestBodyBufferActive = manager.stats()
	}
	if copyErr != nil || closeErr != nil {
		err := copyErr
		if err == nil {
			err = closeErr
		}
		cleanup()
		observed.captureBodyBufferError(err, "body_read_failed")
		if edgeRequestBodyPolicyErrorIsTimeout(r, err) {
			observed.RequestBodyBufferReason = "request_timeout"
			http.Error(w, "request timeout", http.StatusRequestTimeout)
			return true, http.StatusRequestTimeout
		}
		var writeErr *edgeBodyBufferWriteError
		if errors.As(err, &writeErr) {
			observed.captureBodyBufferError(err, "file_write_failed")
			http.Error(w, "edge request body buffer unavailable", http.StatusServiceUnavailable)
			return true, http.StatusServiceUnavailable
		}
		observed.ClientCanceled = true
		if w != nil {
			w.WriteHeader(edgeStatusClientClosedRequest)
		}
		return true, edgeStatusClientClosedRequest
	}

	if r.ContentLength >= 0 && written != r.ContentLength {
		cleanup()
		err := fmt.Errorf("request body length mismatch: read %d of %d bytes", written, r.ContentLength)
		observed.RequestBodyBufferError = err.Error()
		observed.ClientCanceled = true
		if w != nil {
			w.WriteHeader(edgeStatusClientClosedRequest)
		}
		return true, edgeStatusClientClosedRequest
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		cleanup()
		observed.captureBodyBufferError(err, "file_seek_failed")
		http.Error(w, "edge request body buffer unavailable", http.StatusServiceUnavailable)
		return true, http.StatusServiceUnavailable
	}
	r.Body = &edgeBufferedRequestBody{
		file:        file,
		remaining:   written,
		path:        path,
		reservation: reservation,
	}
	keepReservation = true
	r.ContentLength = written
	return false, 0
}

type edgeRequestBodyBufferCopyResult struct {
	Written       int64
	BytesRead     int64
	BodyReadBlock time.Duration
	FinalReadWait time.Duration
	FileWrite     time.Duration
	FirstBodyByte time.Duration
	LastBodyByte  time.Duration
	MaxReadGap    time.Duration
	ReadCalls     int64
	AvgBPS        int64
	MinWindowBPS  int64
}

func (s *Service) copyRequestBodyToBuffer(ctx context.Context, writer io.Writer, reader io.Reader, observed *edgeProxyObservation, activeID string, started time.Time) (edgeRequestBodyBufferCopyResult, error) {
	var result edgeRequestBodyBufferCopyResult
	if reader == nil {
		return result, nil
	}
	if writer == nil {
		return result, io.ErrClosedPipe
	}
	if started.IsZero() {
		started = time.Now()
	}
	progressEvery := s.requestBodyBufferProgressEvery()
	// Large known bodies already own the full disk reservation and a
	// 256 KiB upload permit. Coalesce fragments in one private slab within
	// that permit. Unknown lengths must still grow the reservation on each
	// read and surface policy failures without extra read-ahead.
	batch := observed != nil && observed.RequestBytes > edgeLargeUploadBytes
	var buf []byte
	if batch {
		buf = make([]byte, 64<<10)
	} else {
		buf = proxyBuffers.Get()
		defer proxyBuffers.Put(buf)
	}
	pending := 0
	var lastReadAt, reportedAt time.Time
	windowStarted := started
	var windowBytes int64
	for {
		if ctx != nil {
			select {
			case <-ctx.Done():
				return result, ctx.Err()
			default:
			}
		}
		readStarted := time.Now()
		n, readErr := reader.Read(buf[pending:])
		readFinished := time.Now()
		result.ReadCalls++
		wait := readFinished.Sub(readStarted)
		result.BodyReadBlock += wait
		// A canceled upload can end with no further successful read.
		// Count only time inside Read after the last byte, never disk writes.
		if n == 0 {
			result.FinalReadWait += wait
		} else {
			result.FinalReadWait = 0
			result.BytesRead += int64(n)
			if result.FirstBodyByte <= 0 {
				result.FirstBodyByte = readFinished.Sub(started)
			}
			if !lastReadAt.IsZero() {
				if gap := readFinished.Sub(lastReadAt); gap > result.MaxReadGap {
					result.MaxReadGap = gap
				}
			} else if result.FirstBodyByte > result.MaxReadGap {
				result.MaxReadGap = result.FirstBodyByte
			}
			lastReadAt = readFinished
			result.LastBodyByte = readFinished.Sub(started)
			windowBytes += int64(n)

			pending += n
		}
		// A final empty EOF read also seals the tail. Never turn a failed
		// read into a partial submission or replay an already consumed POST.
		flush := pending > 0 && (!batch || pending == len(buf) || errors.Is(readErr, io.EOF) || result.BytesRead >= observed.RequestBytes)
		if flush {
			writeStarted := time.Now()
			written, writeErr := writer.Write(buf[:pending])
			result.FileWrite += time.Since(writeStarted)
			result.Written += int64(written)
			if written != pending && writeErr == nil {
				writeErr = io.ErrShortWrite
			}
			if writeErr != nil {
				return result, &edgeBodyBufferWriteError{err: writeErr}
			}
			pending = 0
		}
		if n > 0 {
			if elapsed := time.Since(started); elapsed > 0 {
				result.AvgBPS = int64(float64(result.BytesRead) / elapsed.Seconds())
			}
			if windowElapsed := readFinished.Sub(windowStarted); windowElapsed >= progressEvery {
				windowBPS := int64(float64(windowBytes) / windowElapsed.Seconds())
				if result.MinWindowBPS <= 0 || windowBPS < result.MinWindowBPS {
					result.MinWindowBPS = windowBPS
				}
				windowStarted = readFinished
				windowBytes = 0
			}
			// Avoid contending on the shared progress map for each fragment.
			// Report the first read, every full batch and slow progress.
			if !batch || flush || readFinished.Sub(reportedAt) >= min(progressEvery, 100*time.Millisecond) {
				s.updateActiveRequestBodyBufferRead(activeID, result, lastReadAt)
				reportedAt = readFinished
			}
		}
		if errors.Is(readErr, io.EOF) {
			if windowBytes > 0 {
				if windowElapsed := time.Since(windowStarted); windowElapsed > 0 {
					windowBPS := int64(float64(windowBytes) / windowElapsed.Seconds())
					if result.MinWindowBPS <= 0 || windowBPS < result.MinWindowBPS {
						result.MinWindowBPS = windowBPS
					}
				}
			}
			if result.MinWindowBPS <= 0 {
				result.MinWindowBPS = result.AvgBPS
			}
			if snapshot, ok := s.activeRequestBodyBufferReadSnapshot(activeID, time.Now().UTC()); ok && snapshot.MinWindowObserved {
				result.MinWindowBPS = snapshot.MinWindowBPS
			}
			s.updateActiveRequestBodyBufferRead(activeID, result, lastReadAt)
			if observed != nil {
				observed.BodyReadBlock = result.BodyReadBlock
				observed.FileWrite = result.FileWrite
				observed.FirstBodyByte = result.FirstBodyByte
				observed.LastBodyByte = result.LastBodyByte
				observed.MaxReadGap = result.MaxReadGap
				observed.ReadCalls = result.ReadCalls
				observed.AvgBPS = result.AvgBPS
				observed.MinWindowBPS = result.MinWindowBPS
			}
			return result, nil
		}
		if readErr != nil {
			return result, readErr
		}
	}
}

func (s *Service) requestBodyBufferSlowThreshold() time.Duration {
	if s != nil && s.Config.RequestBodyBufferSlowThreshold > 0 {
		return s.Config.RequestBodyBufferSlowThreshold
	}
	return 30 * time.Second
}

func (s *Service) requestBodyBufferProgressEvery() time.Duration {
	if s != nil && s.Config.RequestBodyBufferProgressEvery > 0 {
		return s.Config.RequestBodyBufferProgressEvery
	}
	return 10 * time.Second
}

func (s *Service) requestBodyBufferMaxBytes(manager *edgeRequestBodyBufferManager) int64 {
	if s == nil {
		return 0
	}
	baseMaxBytes := int64(s.Config.RequestBodyBufferMaxBytes)
	if baseMaxBytes <= 0 {
		return 0
	}
	if manager == nil {
		return baseMaxBytes
	}
	ratio := s.Config.RequestBodyBufferMaxBudgetRatio
	if ratio <= 0 {
		return baseMaxBytes
	}
	if ratio > 1 {
		ratio = 1
	}
	budget := manager.currentBudget()
	if budget <= 0 {
		return baseMaxBytes
	}
	dynamicMaxBytes := int64(float64(budget) * ratio)
	if dynamicMaxBytes > baseMaxBytes {
		return dynamicMaxBytes
	}
	return baseMaxBytes
}

func (s *Service) requestBodyBufferEligible(r *http.Request, observed *edgeProxyObservation) bool {
	if s == nil || r == nil || r.Body == nil || observed == nil {
		return false
	}
	if s.Config.RequestBodyBufferMaxBytes <= 0 || observed.WebSocket || !observed.SSE || !observed.Upload {
		return false
	}
	switch r.Method {
	case http.MethodPost, http.MethodPut, http.MethodPatch:
	default:
		return false
	}
	if r.ContentLength == 0 {
		return false
	}
	contentType := strings.TrimSpace(r.Header.Get("Content-Type"))
	if contentType == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		mediaType = strings.TrimSpace(strings.Split(contentType, ";")[0])
	}
	mediaType = strings.ToLower(strings.TrimSpace(mediaType))
	return mediaType == "application/json" || strings.HasSuffix(mediaType, "+json")
}

func (b *edgeProxyObservedRequestBody) Read(data []byte) (int, error) {
	started := time.Now()
	if b.flow != nil {
		b.flow.readStarted.Store(int64(started.Sub(edgeFlowEpoch)) + 1)
	}
	n, err := b.ReadCloser.Read(data)
	finished := time.Now()
	if b.flow != nil {
		b.flow.readStarted.Store(0)
	}
	if b.observation != nil {
		b.observation.withOriginTraceUpdate(func(o *edgeProxyObservation) {
			// The spool copy loop also samples disk time and progress. Keep
			// its measurements authoritative for bodies it actually buffers.
			if !o.RequestBodyBuffered {
				if b.firstRead.IsZero() {
					b.firstRead = started
				}
				o.BodyReadBlock += finished.Sub(started)
				o.ReadCalls++
				if n > 0 {
					if o.RequestBodyReadBytes == 0 {
						o.FirstBodyByte = finished.Sub(b.firstRead)
						o.MaxReadGap = o.FirstBodyByte
					}
					if !b.lastRead.IsZero() {
						o.MaxReadGap = max(o.MaxReadGap, finished.Sub(b.lastRead))
					}
					o.LastBodyByte = finished.Sub(b.firstRead)
					b.lastRead = finished
				}
			}
			if n > 0 {
				o.RequestBodyReadBytes += int64(n)
			}
			if errors.Is(err, io.EOF) {
				o.RequestBodyEOF = true
			} else if err != nil && strings.TrimSpace(o.RequestBodyReadError) == "" {
				o.RequestBodyReadError = err.Error()
			}
		})
	}
	return n, err
}

func (b *edgeProxyObservedRequestBody) Close() error {
	return b.ReadCloser.Close()
}

type edgeBufferedRequestBody struct {
	file        *os.File
	remaining   int64
	eof         bool
	path        string
	reservation *edgeRequestBodyBufferReservation
	once        sync.Once
	closeErr    error
}

type edgeRequestBodyBufferTooLargeError struct {
	readBytes int64
	maxBytes  int64
}

func (e edgeRequestBodyBufferTooLargeError) Error() string {
	return fmt.Sprintf("request body exceeds edge buffer limit: read_bytes=%d max_bytes=%d", e.readBytes, e.maxBytes)
}

type edgeRequestBodyBufferWriter struct {
	file        *os.File
	reservation *edgeRequestBodyBufferReservation
	maxBytes    int64
	written     int64
}

func (w *edgeRequestBodyBufferWriter) Write(data []byte) (int, error) {
	if w == nil || w.file == nil {
		return 0, io.ErrClosedPipe
	}
	if len(data) == 0 {
		return 0, nil
	}
	target := w.written + int64(len(data))
	if w.maxBytes > 0 && target > w.maxBytes {
		allowed := w.maxBytes - w.written
		if allowed <= 0 {
			return 0, edgeRequestBodyBufferTooLargeError{readBytes: target, maxBytes: w.maxBytes}
		}
		if w.reservation != nil {
			if err := w.reservation.grow(w.written + allowed); err != nil {
				return 0, err
			}
		}
		n, err := w.file.Write(data[:allowed])
		w.written += int64(n)
		if err != nil {
			return n, err
		}
		return n, edgeRequestBodyBufferTooLargeError{readBytes: target, maxBytes: w.maxBytes}
	}
	if w.reservation != nil {
		if err := w.reservation.grow(target); err != nil {
			return 0, err
		}
	}
	n, err := w.file.Write(data)
	w.written += int64(n)
	return n, err
}

func (b *edgeBufferedRequestBody) Read(data []byte) (int, error) {
	if b == nil || b.file == nil || b.eof {
		return 0, io.EOF
	}
	n, err := b.file.Read(data)
	// The spool is sealed at exactly Content-Length. net/http may perform
	// a final length check after the file has already been unlinked.
	b.remaining -= int64(n)
	if err == io.EOF || (err == nil && b.remaining == 0) {
		b.eof = true
		_ = b.Close()
	}
	return n, err
}

func (b *edgeBufferedRequestBody) Close() error {
	if b == nil {
		return nil
	}
	b.once.Do(func() {
		if b.file != nil {
			b.closeErr = b.file.Close()
		}
		if strings.TrimSpace(b.path) != "" {
			if err := os.Remove(b.path); err != nil && !errors.Is(err, os.ErrNotExist) && b.closeErr == nil {
				b.closeErr = err
			}
		}
		if b.reservation != nil {
			b.reservation.release()
		}
	})
	return b.closeErr
}

type edgeRequestBodyBufferManager struct {
	mu           sync.Mutex
	path         string
	budget       int64
	dynamic      bool
	reserveBytes int64
	diskRatio    float64
	used         int64
	active       int64
	sample       edgeBodyBudgetSnapshot
	fallbacks    map[string]uint64
	disabled     bool
	reason       string
}

type edgeRequestBodyBufferReservation struct {
	manager  *edgeRequestBodyBufferManager
	bytes    int64
	snapshot edgeBodyBudgetSnapshot
	once     sync.Once
}

func newEdgeRequestBodyBufferManager(cfg config.EdgeConfig) *edgeRequestBodyBufferManager {
	path := strings.TrimSpace(cfg.RequestBodyBufferPath)
	if path == "" {
		path = "/var/lib/fugue/edge/request-body-buffer"
	}
	m := &edgeRequestBodyBufferManager{path: path, budget: cfg.RequestBodyBufferTotalMaxBytes, dynamic: cfg.RequestBodyBufferTotalMaxBytes <= 0, reserveBytes: cfg.RequestBodyBufferReserveBytes, diskRatio: cfg.RequestBodyBufferDiskRatio}
	m.refreshBudgetLocked()
	return m
}

func filesystemAvailableBytes(path string) (int64, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		path = "/"
	}
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return 0, err
	}
	return int64(stat.Bavail) * int64(stat.Bsize), nil
}

func (s *Service) edgeRequestBodyBufferManager() *edgeRequestBodyBufferManager {
	if s == nil {
		return newEdgeRequestBodyBufferManager(config.EdgeConfig{})
	}
	if s.bodyBuffer == nil {
		s.bodyBuffer = newEdgeRequestBodyBufferManager(s.Config)
	}
	return s.bodyBuffer
}

func (m *edgeRequestBodyBufferManager) reserve(bytes int64) (*edgeRequestBodyBufferReservation, error) {
	if m == nil {
		return nil, fmt.Errorf("edge request body buffer manager is unavailable")
	}
	if bytes <= 0 {
		bytes = 1
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.refreshBudgetLocked()
	if m.disabled || m.budget <= 0 {
		return nil, m.unavailableLocked(bytes, m.sample.Reason)
	}
	if bytes > m.budget {
		return nil, m.unavailableLocked(bytes, "reservation_exceeds_budget")
	}
	if bytes > m.budget-m.used {
		return nil, m.unavailableLocked(bytes, "budget_in_use")
	}
	snapshot := m.decisionLocked(bytes)

	m.used += bytes
	m.active++
	return &edgeRequestBodyBufferReservation{
		manager:  m,
		bytes:    bytes,
		snapshot: snapshot,
	}, nil
}

func (m *edgeRequestBodyBufferManager) currentBudget() int64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.refreshBudgetLocked()
	return m.budget
}

func (m *edgeRequestBodyBufferManager) refreshBudgetLocked() {
	if m == nil {
		return
	}
	if !m.dynamic {
		m.sample = edgeBodyBudgetSnapshot{Mode: "fixed", Budget: m.budget, SampledAt: time.Now().UTC(), Reason: "available"}
		return
	}
	m.sample = sampleEdgeBodyBudget(m.path, m.reserveBytes, m.diskRatio)
	m.budget = m.sample.Budget
	m.reason = m.sample.Reason
}

func (r *edgeRequestBodyBufferReservation) resize(bytes int64) {
	if r == nil || r.manager == nil || bytes < 0 {
		return
	}
	r.manager.mu.Lock()
	defer r.manager.mu.Unlock()
	delta := bytes - r.bytes
	r.manager.used += delta
	if r.manager.used < 0 {
		r.manager.used = 0
	}
	r.bytes = bytes
}

func (r *edgeRequestBodyBufferReservation) grow(bytes int64) error {
	if r == nil || r.manager == nil {
		return nil
	}
	if bytes <= r.bytes {
		return nil
	}
	r.manager.mu.Lock()
	defer r.manager.mu.Unlock()
	r.manager.refreshBudgetLocked()
	if r.manager.disabled || r.manager.budget <= 0 {
		return r.manager.unavailableLocked(bytes, r.manager.sample.Reason)
	}
	if bytes > r.manager.budget {
		return r.manager.unavailableLocked(bytes, "reservation_exceeds_budget")
	}
	delta := bytes - r.bytes
	if delta > r.manager.budget-r.manager.used {
		return r.manager.unavailableLocked(delta, "budget_in_use")
	}

	r.manager.used += delta
	r.bytes = bytes
	return nil
}

func (r *edgeRequestBodyBufferReservation) release() {
	if r == nil || r.manager == nil {
		return
	}
	r.once.Do(func() {
		r.manager.mu.Lock()
		defer r.manager.mu.Unlock()
		r.manager.used -= r.bytes
		if r.manager.used < 0 {
			r.manager.used = 0
		}
		if r.manager.active > 0 {
			r.manager.active--
		}
	})
}

func (m *edgeRequestBodyBufferManager) usedBytes() int64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.used
}

func (m *edgeRequestBodyBufferManager) activeRequests() int64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.active
}

func (m *edgeRequestBodyBufferManager) stats() (int64, int64, int64) {
	if m == nil {
		return 0, 0, 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.budget, m.used, m.active
}

func setEdgeXForwarded(req *httputil.ProxyRequest) {
	if req == nil {
		return
	}
	if forwardedFor := lastForwardedForValue(req.In.Header.Values("X-Forwarded-For")); forwardedFor != "" {
		req.Out.Header.Set("X-Forwarded-For", forwardedFor)
	}
	req.SetXForwarded()
	// Caddy overwrites this header from the actual public request. Preserve its
	// scheme across the private HTTP hop to the edge proxy.
	if scheme := req.In.Header.Get("X-Forwarded-Proto"); scheme == "http" || scheme == "https" {
		req.Out.Header.Set("X-Forwarded-Proto", scheme)
	}
}

func lastForwardedForValue(values []string) string {
	for i := len(values) - 1; i >= 0; i-- {
		parts := strings.Split(values[i], ",")
		for j := len(parts) - 1; j >= 0; j-- {
			if candidate := strings.TrimSpace(parts[j]); candidate != "" {
				return candidate
			}
		}
	}
	return ""
}

func edgeClientCountryFromRequest(r *http.Request) string {
	return normalizeEdgeClientScopeValue(firstNonEmptyHeaders(r,
		"X-Fugue-Client-Country",
		"CF-IPCountry",
		"CloudFront-Viewer-Country",
		"X-Vercel-IP-Country",
		"X-Client-Country",
	))
}

func edgeClientRegionFromRequest(r *http.Request) string {
	return normalizeEdgeClientScopeValue(firstNonEmptyHeaders(r,
		"X-Fugue-Client-Region",
		"CloudFront-Viewer-Country-Region",
		"X-Vercel-IP-Country-Region",
		"CF-Region",
		"X-Client-Region",
	))
}

func edgeClientASNFromRequest(r *http.Request) string {
	value := normalizeEdgeClientScopeValue(firstNonEmptyHeaders(r,
		"X-Fugue-Client-ASN",
		"CF-Connecting-ASN",
		"X-Vercel-IP-ASN",
		"Fastly-Client-ASN",
		"X-Client-ASN",
	))
	value = strings.TrimPrefix(strings.ToLower(value), "as")
	if value == "" {
		return ""
	}
	return "as" + value
}

func edgeRequestIsInternalCacheWarmup(r *http.Request) bool {
	if r == nil || strings.TrimSpace(r.Header.Get(edgeCacheWarmupHeader)) != "1" {
		return false
	}
	return edgeRemoteAddressIsLoopback(r.RemoteAddr) && edgeRemoteAddressIsLoopback(edgeClientRemoteAddrFromRequest(r))
}

func edgeRemoteAddressIsLoopback(remoteAddress string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(remoteAddress))
	if err != nil {
		host = remoteAddress
	}
	ip := net.ParseIP(strings.Trim(strings.TrimSpace(host), "[]"))
	return ip != nil && ip.IsLoopback()
}

func edgeRequestSource(internalWarmup bool) string {
	if internalWarmup {
		return "cache_warmup"
	}
	return "external"
}

// Internal probe and warmup markers are emitted as separate audit sources.
func edgeRequestSourceForObservation(observed edgeProxyObservation) string {
	if observed.HealthProbe {
		return "health_probe"
	}
	return edgeRequestSource(observed.InternalWarmup)
}

func normalizeEdgeClientScopeValue(value string) string {
	value = strings.TrimSpace(value)
	if value == "" || strings.EqualFold(value, "unknown") || strings.EqualFold(value, "xx") {
		return ""
	}
	return strings.ToLower(value)
}

type edgeProxyTransport struct {
	flow        *edgeFlow
	base        http.RoundTripper
	observation *edgeProxyObservation
	service     *Service
	serviceDial bool
}

func (s *Service) newEdgeProxyTransport(observation *edgeProxyObservation) http.RoundTripper {
	if observation != nil {
		observation.initializeOriginTrace()
	}
	base := http.RoundTripper(nil)
	if s != nil {
		if s.gateway != nil && observation != nil && observation.Route.UpstreamKind == model.EdgeRouteUpstreamKindKubernetesService {
			base = gatewayTransport{gateway: s.gateway, generation: observation.Route.RouteGeneration, decision: observation.Route.DecisionID, observation: observation}
		} else {
			base = s.edgeProxyBaseForObservation(observation)
		}
	}
	if base == nil {
		base = newDefaultEdgeProxyTransport()
	}
	return &edgeProxyTransport{
		base:        base,
		observation: observation,
		service:     s,
		serviceDial: s != nil && s.RouteBundleSource.OriginBindingMode == edgeOriginBindingDirect &&
			observation != nil && !observation.PeerFallback && edgeOriginIsAppService(observation.Route) && s.proxyBaseIsHTTPTransport(),
	}
}

func (s *Service) proxyBaseIsHTTPTransport() bool {
	_, ok := s.proxyBase.(*http.Transport)
	return ok
}

func (s *Service) edgeProxyBaseForObservation(observation *edgeProxyObservation) http.RoundTripper {
	if s == nil || s.proxyBase == nil {
		return nil
	}
	prototype, ok := s.proxyBase.(*http.Transport)
	if !ok {
		// Tests and specialized callers can inject a complete RoundTripper.
		return s.proxyBase
	}
	freshAppService := observation != nil && !observation.PeerFallback && edgeOriginIsAppService(observation.Route)
	key := edgeOriginTransportKey(observation)
	if !freshAppService && key == "" {
		return prototype
	}

	s.proxyTransportMu.Lock()
	defer s.proxyTransportMu.Unlock()
	if s.proxyTransportPrototype != prototype {
		s.closeEdgeProxyTransportsLocked()
		s.proxyTransportPrototype = prototype
	}
	if freshAppService {
		if s.proxyAppServiceTransport == nil {
			// A Service's address and signed route can stay unchanged across a
			// Pod handoff. An existing TCP connection still targets its original
			// Pod, even after that endpoint stops receiving new connections.
			// Dial per request so endpoint selection is current, without closing
			// any in-flight response or upgraded connection.
			transport := prototype.Clone()
			// Keep HTTP/1 sockets out of the idle pool without sending
			// Connection: close, which can reset an early upload rejection.
			transport.Protocols = new(http.Protocols)
			transport.Protocols.SetHTTP1(true)
			transport.MaxIdleConnsPerHost = -1
			if s.RouteBundleSource.OriginBindingMode == edgeOriginBindingDirect {
				// For bound requests, only this transport owns the dial.
				// Stale sockets, proxies and custom TLS hooks must not bypass it.
				transport.Proxy = nil
				transport.DialTLS = nil
				transport.DialTLSContext = nil
				dial := transport.DialContext
				if dial == nil {
					dial = edgeOriginNetworkDialer(5*time.Second, 30*time.Second)
				}
				literalDial := s.originServiceLiteralDial
				if literalDial == nil {
					literalDial = (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext
				}
				transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
					if binding, ok := ctx.Value(edgeOriginServiceDialKey{}).(edgeOriginServiceDial); ok {
						return dialEdgeOriginService(ctx, literalDial, network, address, binding)
					}
					return dial(ctx, network, address)
				}
			}
			s.proxyAppServiceTransport = transport
		}
		return s.proxyAppServiceTransport
	}
	if transport := s.proxyTransports[key]; transport != nil {
		return transport
	}
	transport := prototype.Clone()
	if strings.EqualFold(strings.TrimSpace(observation.Route.RouteKind), model.EdgeRouteKindControlPlaneAPI) &&
		(transport.IdleConnTimeout <= 0 || transport.IdleConnTimeout > edgeControlPlaneOriginIdleTimeout) {
		transport.IdleConnTimeout = edgeControlPlaneOriginIdleTimeout
	}
	if s.proxyTransportBundleSet {
		if _, active := s.proxyTransportActiveKeys[key]; !active {
			// A request can race a bundle swap after reading the old route. Let it
			// finish without making its obsolete connection reusable.
			transport.DisableKeepAlives = true
			return transport
		}
	}
	if s.proxyTransports == nil {
		s.proxyTransports = map[string]*http.Transport{}
	}
	s.proxyTransports[key] = transport
	return transport
}

func edgeOriginIsAppService(route model.EdgeRouteBinding) bool {
	return model.FreshAppServiceOrigin(route.RouteKind, route.UpstreamKind, route.UpstreamScope, route.AppID)
}

func edgeOriginTransportKey(observation *edgeProxyObservation) string {
	if observation == nil {
		return ""
	}
	return edgeOriginTransportKeyForRoute(observation.Route, observation.ReleaseID)
}

func edgeOriginTransportKeyForRoute(route model.EdgeRouteBinding, releaseID string) string {
	upstreamURL := strings.TrimSpace(route.UpstreamURL)
	if upstreamURL == "" {
		return ""
	}
	generation := strings.TrimSpace(route.DeploymentGeneration)
	if generation == "" {
		generation = strings.TrimSpace(route.RouteGeneration)
	}
	idlePolicy := ""
	if strings.EqualFold(strings.TrimSpace(route.RouteKind), model.EdgeRouteKindControlPlaneAPI) {
		idlePolicy = model.EdgeRouteKindControlPlaneAPI
	}
	return strings.Join([]string{
		idlePolicy,
		strings.TrimSpace(route.AppID),
		strings.TrimSpace(route.RuntimeID),
		upstreamURL,
		generation,
		strings.TrimSpace(releaseID),
	}, "\x00")
}

func edgeOriginTransportKeys(bundle model.EdgeRouteBundle) map[string]struct{} {
	keys := make(map[string]struct{}, len(bundle.Routes))
	for _, route := range bundle.Routes {
		if key := edgeOriginTransportKeyForRoute(route, ""); key != "" {
			keys[key] = struct{}{}
		}
		for _, upstream := range route.Upstreams {
			active := strings.TrimSpace(upstream.UpstreamURL) != "" &&
				upstream.Weight > 0 &&
				(strings.TrimSpace(upstream.Status) == "" || strings.EqualFold(strings.TrimSpace(upstream.Status), model.EdgeRouteStatusActive))
			if !active {
				continue
			}
			selectedRoute := edgeRouteWithUpstream(route, upstream)
			if key := edgeOriginTransportKeyForRoute(selectedRoute, upstream.ReleaseID); key != "" {
				keys[key] = struct{}{}
			}
		}
	}
	return keys
}

func (s *Service) reconcileEdgeProxyTransports(bundle model.EdgeRouteBundle) {
	if s == nil {
		return
	}
	if s.gateway != nil {
		s.gateway.reconcileReads()
	}
	activeKeys := edgeOriginTransportKeys(bundle)
	s.proxyTransportMu.Lock()
	defer s.proxyTransportMu.Unlock()
	s.proxyTransportActiveKeys = activeKeys
	s.proxyTransportBundleSet = true
	for key, transport := range s.proxyTransports {
		if _, active := activeKeys[key]; active {
			continue
		}
		transport.CloseIdleConnections()
		delete(s.proxyTransports, key)
	}
}

// A physical standby does not fetch the candidate feed. On its first
// idle sync, return unused pages from the last release and idle origins.
// A prepared listener and its retained connections must remain intact.
func (s *Service) releaseParkedResources() {
	if atomic.LoadInt64(&s.activeProxyRequests) != 0 || s.parkedReleased.Swap(true) {
		return
	}
	s.closeEdgeProxyTransports()
	debug.FreeOSMemory()
}

func (s *Service) closeEdgeProxyTransports() {
	if s == nil {
		return
	}
	s.proxyTransportMu.Lock()
	defer s.proxyTransportMu.Unlock()
	s.closeEdgeProxyTransportsLocked()
}

func (s *Service) closeEdgeProxyTransportsLocked() {
	if s.proxyAppServiceTransport != nil {
		s.proxyAppServiceTransport.CloseIdleConnections()
		s.proxyAppServiceTransport = nil
	}
	for key, transport := range s.proxyTransports {
		transport.CloseIdleConnections()
		delete(s.proxyTransports, key)
	}
}

func (t *edgeProxyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t == nil || t.base == nil {
		return nil, fmt.Errorf("edge proxy transport is unavailable")
	}
	if t.observation != nil {
		t.observation.initializeOriginTrace()
	}
	started := time.Now()
	if t.observation != nil {
		if !t.observation.ReceivedAt.IsZero() {
			t.observation.BeforeOrigin = started.Sub(t.observation.ReceivedAt)
		}
		var dnsStarted time.Time
		var connectStarted time.Time
		trace := &httptrace.ClientTrace{
			DNSStart: func(httptrace.DNSStartInfo) {
				t.observation.withOriginTraceUpdate(func(*edgeProxyObservation) {
					dnsStarted = time.Now()
				})
			},
			DNSDone: func(info httptrace.DNSDoneInfo) {
				t.observation.withOriginTraceUpdate(func(observed *edgeProxyObservation) {
					if !dnsStarted.IsZero() {
						observed.OriginDNS = time.Since(dnsStarted)
					}
					if info.Err != nil {
						observed.OriginDNSError = info.Err.Error()
					}
				})
			},
			GotConn: func(info httptrace.GotConnInfo) {
				t.observation.withOriginTraceUpdate(func(observed *edgeProxyObservation) {
					observed.OriginAcquire = time.Since(started)
					observed.OriginGotConn = true
					observed.OriginConnectionReused = info.Reused
					observed.OriginConnectionWasIdle = info.WasIdle
					observed.OriginConnectionIdle = info.IdleTime
					if info.Conn != nil {
						observed.OriginRemoteAddr = info.Conn.RemoteAddr().String()
						observed.OriginLocalAddr = info.Conn.LocalAddr().String()
					}
				})
				if t.service != nil {
					t.service.observeOriginNetwork(t.observation, info.Conn, time.Now().UTC())
				}
			},
			ConnectStart: func(_, _ string) {
				t.observation.withOriginTraceUpdate(func(*edgeProxyObservation) {
					connectStarted = time.Now()
				})
			},
			ConnectDone: func(_, _ string, err error) {
				t.observation.withOriginTraceUpdate(func(observed *edgeProxyObservation) {
					if !connectStarted.IsZero() {
						observed.OriginConnect = time.Since(connectStarted)
					}
					if err != nil {
						observed.OriginConnectError = err.Error()
					}
				})
			},
			TLSHandshakeDone: func(state tls.ConnectionState, err error) {
				t.observation.withOriginTraceUpdate(func(observed *edgeProxyObservation) {
					observed.OriginTLSProtocol = state.NegotiatedProtocol
					observed.OriginTLSErrorKind = originTransportErrorKind(err)
				})
			},
			WroteHeaders: func() {
				t.observation.withOriginTraceUpdate(func(observed *edgeProxyObservation) {
					observed.OriginWroteHeaders = true
				})
			},
			WroteRequest: func(info httptrace.WroteRequestInfo) {
				t.observation.withOriginTraceUpdate(func(observed *edgeProxyObservation) {
					observed.OriginWroteRequest = true
					observed.OriginRequestWrite = time.Since(started)
					if info.Err != nil {
						observed.OriginRequestWriteErr = info.Err
					}
				})
			},
			GotFirstResponseByte: func() {
				t.observation.withOriginTraceUpdate(func(observed *edgeProxyObservation) {
					if observed.OriginTTFB <= 0 {
						observed.OriginTTFB = time.Since(started)
					}
				})
			},
		}
		req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	}
	var resp *http.Response
	var err error
	var directTarget netip.AddrPort
	if t.observation != nil && !t.observation.PeerFallback {
		binding, direct, bindingErr := t.service.originServiceDial(t.observation.Route, t.observation.ReleaseID, time.Now())
		err = bindingErr
		if direct && err == nil {
			if !t.serviceDial {
				err = originbinding.ErrInvalid
			} else {
				req = prepareEdgeOriginRequest(req, binding)
				directTarget = binding.target
			}
		}
		if direct {
			t.observation.withOriginTraceUpdate(func(observed *edgeProxyObservation) {
				observed.OriginResolutionMode = "service_vip"
				if err != nil {
					observed.OriginResolutionMode = "service_vip_rejected"
				}
			})
		}
	}
	if err == nil {
		resp, err = t.base.RoundTrip(req)
		if _, paired := t.base.(gatewayTransport); paired && err == nil {
			t.flow.confirmGatewayStream(resp)
		}
		if req.Context().Err() == nil {
			if resp != nil {
				t.flow.recordOrigin(resp.StatusCode, false)
			} else if err != nil {
				t.flow.recordOrigin(0, true)
			}
		}
	}
	recordEdgeOriginBindingError(err)
	if t.observation != nil {
		var dialErr *net.OpError
		vipDialFailed := directTarget.IsValid() && req.Context().Err() == nil && errors.As(err, &dialErr) &&
			dialErr.Op == "dial" && !edgeOriginBindingError(err)
		t.observation.withOriginTraceUpdate(func(observed *edgeProxyObservation) {
			observed.Upstream = time.Since(started)
			observed.OriginTransportErrorKind = originTransportErrorKind(err)
			if resp != nil && observed.OriginTTFB <= 0 {
				observed.OriginTTFB = observed.Upstream
			}
			vipResponse := err == nil && resp != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 &&
				directTarget.IsValid() && observed.OriginGotConn && !observed.OriginConnectionReused &&
				observed.OriginRemoteAddr == directTarget.String()
			if vipResponse || (vipDialFailed && !observed.OriginGotConn) {
				upstream := selectedOriginUpstream(observed.Route, observed.ReleaseID)
				observed.OriginDispatch = routeproof.OriginDispatchIdentity(observed.Route, upstream)
				observed.OriginDispatchDialFailed = vipDialFailed
			}
		})
		if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols && resp.Body != nil {
			resp.Body = &edgeOriginTimingBody{
				ReadCloser:  resp.Body,
				observation: t.observation,
				startedAt:   started,
			}
		}
	}
	return resp, err
}

type edgeOriginTimingBody struct {
	io.ReadCloser
	observation *edgeProxyObservation
	startedAt   time.Time
	once        sync.Once
}

func (b *edgeOriginTimingBody) Read(data []byte) (int, error) {
	n, err := b.ReadCloser.Read(data)
	if errors.Is(err, io.EOF) {
		b.finish()
	} else if err != nil {
		kind := originTransportErrorKind(err)
		b.observation.withOriginTraceUpdate(func(observed *edgeProxyObservation) {
			observed.OriginResponseBodyErrorKind = kind
			observed.OriginTransportErrorKind = kind
			// Keep only the bounded classification: error text may contain URLs
			// or credentials, and a failed read does not make a POST replayable.
			observed.UpstreamError = "origin response body: " + kind
		})
		b.finish()
	}
	return n, err
}

func (b *edgeOriginTimingBody) Close() error {
	err := b.ReadCloser.Close()
	b.finish()
	return err
}

func (b *edgeOriginTimingBody) finish() {
	if b == nil || b.observation == nil || b.startedAt.IsZero() {
		return
	}
	b.once.Do(func() {
		b.observation.withOriginTraceUpdate(func(observed *edgeProxyObservation) {
			observed.OriginTotal = time.Since(b.startedAt)
		})
	})
}

func newDefaultEdgeProxyTransport() http.RoundTripper {
	dial := edgeOriginNetworkDialer(30*time.Second, 30*time.Second)
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		base = &http.Transport{
			Proxy:               nil,
			TLSHandshakeTimeout: 10 * time.Second,
			MaxIdleConns:        edgeOriginMaxIdleConns,
			MaxIdleConnsPerHost: edgeOriginMaxIdleConnsPerHost,
		}
	}
	transport := base.Clone()
	transport.Proxy = nil
	transport.DialContext = dial
	configureEdgeHTTP1(transport)
	transport.MaxIdleConns = edgeOriginMaxIdleConns
	transport.MaxIdleConnsPerHost = edgeOriginMaxIdleConnsPerHost
	return transport
}

// rootedKubernetesServiceDialAddress makes Kubernetes service DNS lookups
// absolute at the dial boundary. Keeping the route URL unchanged preserves the
// upstream HTTP Host header and TLS SNI while avoiding ndots search expansion.
func rootedKubernetesServiceDialAddress(address string) string {
	host, port, err := net.SplitHostPort(strings.TrimSpace(address))
	if err != nil || strings.HasSuffix(host, ".") {
		return address
	}
	if !strings.HasSuffix(strings.ToLower(host), ".svc.cluster.local") {
		return address
	}
	return net.JoinHostPort(host+".", port)
}

func (s *Service) handleMetrics(w http.ResponseWriter, r *http.Request) {
	snapshot := s.metricSnapshot()
	status := snapshot.Status
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	s.edgeRequestBodyBufferManager().writeMetrics(w)
	s.flows.writeMetrics(w)
	s.writeDiscoveryMetrics(w, time.Now())
	s.writeHTTPCacheMetrics(w)
	fmt.Fprintln(w, "# HELP fugue_edge_origin_dns_tcp_fallback_attempts_total Kubernetes origin DNS retries over TCP after a UDP transport failure.")
	fmt.Fprintln(w, "# TYPE fugue_edge_origin_dns_tcp_fallback_attempts_total counter")
	fmt.Fprintf(w, "fugue_edge_origin_dns_tcp_fallback_attempts_total %d\n", edgeOriginDNSTCPAttempts.Load())
	fmt.Fprintf(w, "fugue_edge_origin_dns_prefetches_total %d\n", edgeOriginDNSPrefetches.Load())
	fmt.Fprintf(w, "fugue_edge_origin_dns_prefetch_failures_total %d\n", edgeOriginDNSPrefetchFailures.Load())
	fmt.Fprintf(w, "fugue_edge_origin_dns_udp_timeouts_total %d\n", edgeOriginDNSUDPTimeouts.Load())
	fmt.Fprintf(w, "fugue_edge_origin_dns_late_udp_answers_total %d\n", edgeOriginDNSLateUDPAnswers.Load())
	fmt.Fprintf(w, "fugue_edge_origin_dns_tcp_answers_total %d\n", edgeOriginDNSTCPAnswers.Load())
	fmt.Fprintf(w, "fugue_edge_origin_service_direct_dials_total %d\n", edgeOriginDirectDials.Load())
	fmt.Fprintf(w, "fugue_edge_origin_service_direct_probes_total %d\n", edgeOriginDirectProbes.Load())
	fmt.Fprintf(w, "fugue_edge_route_proofs_succeeded_total %d\n", s.successfulProofs.Load())
	fmt.Fprintf(w, "fugue_edge_origin_service_direct_probe_failures_total %d\n", edgeOriginDirectProbeFailures.Load())
	fmt.Fprintf(w, "fugue_edge_origin_service_binding_rejections_total{reason=\"expired\"} %d\n", edgeOriginDirectExpired.Load())
	fmt.Fprintf(w, "fugue_edge_origin_service_binding_rejections_total{reason=\"invalid\"} %d\n", edgeOriginDirectInvalid.Load())
	fmt.Fprintf(w, "fugue_edge_origin_service_binding_rejections_total{reason=\"missing\"} %d\n", edgeOriginDirectMissing.Load())
	fmt.Fprintf(w, "fugue_edge_origin_service_shadow_probes_total %d\n", edgeOriginShadowProbes.Load())
	fmt.Fprintf(w, "fugue_edge_origin_service_shadow_probe_failures_total %d\n", edgeOriginShadowFailures.Load())
	s.mu.Lock()
	lastSuccess := s.lastBusinessSuccess
	s.mu.Unlock()
	if !lastSuccess.IsZero() {
		fmt.Fprintln(w, "# HELP fugue_edge_last_business_success_timestamp_seconds Start time of the latest completed successful business request.")
		fmt.Fprintln(w, "# TYPE fugue_edge_last_business_success_timestamp_seconds gauge")
		fmt.Fprintf(w, "fugue_edge_last_business_success_timestamp_seconds %d.%09d\n", lastSuccess.Unix(), lastSuccess.Nanosecond())
	}
	fmt.Fprintln(w, "# HELP fugue_edge_info Static low-cardinality fugue-edge identity labels.")
	fmt.Fprintln(w, "# TYPE fugue_edge_info gauge")
	fmt.Fprintf(w, "fugue_edge_info{component=\"worker\",group=\"%s\",slot=\"%s\",release_epoch=\"%s\"} 1\n", prometheusLabelValue(status.EdgeGroupID), prometheusLabelValue(s.Config.EdgeSlot), prometheusLabelValue(s.Config.EdgeReleaseEpoch))
	fmt.Fprintln(w, "# HELP fugue_edge_health Whether fugue-edge has a usable route bundle.")
	fmt.Fprintln(w, "# TYPE fugue_edge_health gauge")
	fmt.Fprintf(w, "fugue_edge_health %d\n", boolGauge(status.Healthy))
	fmt.Fprintln(w, "# HELP fugue_edge_stale_cache Whether fugue-edge is serving a last-known-good cached bundle after sync failure.")
	fmt.Fprintln(w, "# TYPE fugue_edge_stale_cache gauge")
	fmt.Fprintf(w, "fugue_edge_stale_cache %d\n", boolGauge(status.StaleCache))
	fmt.Fprintln(w, "# HELP fugue_edge_stale_age_seconds Seconds since the last successful bundle sync while serving a stale cache.")
	fmt.Fprintln(w, "# TYPE fugue_edge_stale_age_seconds gauge")
	fmt.Fprintf(w, "fugue_edge_stale_age_seconds %.0f\n", staleAgeSeconds(status.StaleCache, status.LastSuccessAt, time.Now().UTC()))
	fmt.Fprintln(w, "# HELP fugue_edge_degraded Whether fugue-edge is currently degraded.")
	fmt.Fprintln(w, "# TYPE fugue_edge_degraded gauge")
	fmt.Fprintf(w, "fugue_edge_degraded %d\n", boolGauge(strings.TrimSpace(status.DegradedReason) != ""))
	fmt.Fprintln(w, "# HELP fugue_edge_routes Number of routes in the current bundle.")
	fmt.Fprintln(w, "# TYPE fugue_edge_routes gauge")
	fmt.Fprintf(w, "fugue_edge_routes %d\n", status.RouteCount)
	fmt.Fprintln(w, "# HELP fugue_edge_tls_allowlist_entries Number of TLS allowlist entries in the current bundle.")
	fmt.Fprintln(w, "# TYPE fugue_edge_tls_allowlist_entries gauge")
	fmt.Fprintf(w, "fugue_edge_tls_allowlist_entries %d\n", status.TLSAllowlistCount)
	fmt.Fprintln(w, "# HELP fugue_edge_last_sync_timestamp_seconds Last route bundle sync attempt time.")
	fmt.Fprintln(w, "# TYPE fugue_edge_last_sync_timestamp_seconds gauge")
	fmt.Fprintf(w, "fugue_edge_last_sync_timestamp_seconds %.0f\n", unixSeconds(status.LastSyncAt))
	fmt.Fprintln(w, "# HELP fugue_edge_last_success_timestamp_seconds Last successful route bundle sync time.")
	fmt.Fprintln(w, "# TYPE fugue_edge_last_success_timestamp_seconds gauge")
	fmt.Fprintf(w, "fugue_edge_last_success_timestamp_seconds %.0f\n", unixSeconds(status.LastSuccessAt))
	fmt.Fprintln(w, "# HELP fugue_edge_bundle_sync_total Route bundle sync attempts by result.")
	fmt.Fprintln(w, "# TYPE fugue_edge_bundle_sync_total counter")
	fmt.Fprintf(w, "fugue_edge_bundle_sync_total{result=\"success\"} %d\n", snapshot.Metrics.BundleSyncSuccess)
	fmt.Fprintf(w, "fugue_edge_bundle_sync_total{result=\"not_modified\"} %d\n", snapshot.Metrics.BundleSyncNotModified)
	fmt.Fprintf(w, "fugue_edge_bundle_sync_total{result=\"error\"} %d\n", snapshot.Metrics.BundleSyncError)
	fmt.Fprintln(w, "# HELP fugue_edge_bundle_sync_duration_seconds Duration of the last route bundle sync attempt.")
	fmt.Fprintln(w, "# TYPE fugue_edge_bundle_sync_duration_seconds gauge")
	fmt.Fprintf(w, "fugue_edge_bundle_sync_duration_seconds %.6f\n", durationSeconds(snapshot.Metrics.LastSyncDuration))
	fmt.Fprintln(w, "# HELP fugue_edge_bundle_age_seconds Age of the current route bundle based on generated_at.")
	fmt.Fprintln(w, "# TYPE fugue_edge_bundle_age_seconds gauge")
	fmt.Fprintf(w, "fugue_edge_bundle_age_seconds %.0f\n", bundleAgeSeconds(snapshot.BundleGeneratedAt, time.Now().UTC()))
	fmt.Fprintln(w, "# HELP fugue_edge_cache_write_total Route bundle cache write attempts by result.")
	fmt.Fprintln(w, "# TYPE fugue_edge_cache_write_total counter")
	fmt.Fprintf(w, "fugue_edge_cache_write_total{result=\"success\"} %d\n", snapshot.Metrics.CacheWriteSuccess)
	fmt.Fprintf(w, "fugue_edge_cache_write_total{result=\"error\"} %d\n", snapshot.Metrics.CacheWriteError)
	fmt.Fprintln(w, "# HELP fugue_edge_cache_load_total Route bundle cache load attempts by result.")
	fmt.Fprintln(w, "# TYPE fugue_edge_cache_load_total counter")
	fmt.Fprintf(w, "fugue_edge_cache_load_total{result=\"success\"} %d\n", snapshot.Metrics.CacheLoadSuccess)
	fmt.Fprintf(w, "fugue_edge_cache_load_total{result=\"miss\"} %d\n", snapshot.Metrics.CacheLoadMiss)
	fmt.Fprintf(w, "fugue_edge_cache_load_total{result=\"error\"} %d\n", snapshot.Metrics.CacheLoadError)
	fmt.Fprintln(w, "# HELP fugue_edge_caddy_config_apply_total Caddy dynamic config apply attempts by result.")
	fmt.Fprintln(w, "# TYPE fugue_edge_caddy_config_apply_total counter")
	fmt.Fprintf(w, "fugue_edge_caddy_config_apply_total{result=\"success\"} %d\n", snapshot.Metrics.CaddyConfigSuccess)
	fmt.Fprintf(w, "fugue_edge_caddy_config_apply_total{result=\"error\"} %d\n", snapshot.Metrics.CaddyConfigError)
	fmt.Fprintln(w, "# HELP fugue_edge_caddy_tls_warmup_total Caddy local SNI TLS warmup attempts by result.")
	fmt.Fprintln(w, "# TYPE fugue_edge_caddy_tls_warmup_total counter")
	fmt.Fprintf(w, "fugue_edge_caddy_tls_warmup_total{result=\"success\"} %d\n", snapshot.Metrics.CaddyWarmupSuccess)
	fmt.Fprintf(w, "fugue_edge_caddy_tls_warmup_total{result=\"error\"} %d\n", snapshot.Metrics.CaddyWarmupError)
	fmt.Fprintln(w, "# HELP fugue_edge_caddy_tls_warmup_duration_seconds Duration of the last local SNI TLS warmup.")
	fmt.Fprintln(w, "# TYPE fugue_edge_caddy_tls_warmup_duration_seconds gauge")
	fmt.Fprintf(w, "fugue_edge_caddy_tls_warmup_duration_seconds %.6f\n", durationSeconds(snapshot.Metrics.CaddyWarmupDuration))
	fmt.Fprintln(w, "# HELP fugue_edge_http_cache_warmup_total HTTP edge cache warmup attempts by result.")
	fmt.Fprintln(w, "# TYPE fugue_edge_http_cache_warmup_total counter")
	fmt.Fprintf(w, "fugue_edge_http_cache_warmup_total{result=\"success\"} %d\n", snapshot.Metrics.CacheWarmupSuccess)
	fmt.Fprintf(w, "fugue_edge_http_cache_warmup_total{result=\"error\"} %d\n", snapshot.Metrics.CacheWarmupError)
	fmt.Fprintln(w, "# HELP fugue_edge_http_cache_warmup_duration_seconds Duration of the last HTTP edge cache warmup.")
	fmt.Fprintln(w, "# TYPE fugue_edge_http_cache_warmup_duration_seconds gauge")
	fmt.Fprintf(w, "fugue_edge_http_cache_warmup_duration_seconds %.6f\n", durationSeconds(snapshot.Metrics.CacheWarmupDuration))
	fmt.Fprintln(w, "# HELP fugue_edge_caddy_routes Number of host routes in the last applied Caddy config.")
	fmt.Fprintln(w, "# TYPE fugue_edge_caddy_routes gauge")
	fmt.Fprintf(w, "fugue_edge_caddy_routes %d\n", snapshot.Metrics.CaddyRouteCount)
	fmt.Fprintln(w, "# HELP fugue_edge_caddy_last_apply_timestamp_seconds Last successful Caddy config apply time.")
	fmt.Fprintln(w, "# TYPE fugue_edge_caddy_last_apply_timestamp_seconds gauge")
	fmt.Fprintf(w, "fugue_edge_caddy_last_apply_timestamp_seconds %.0f\n", unixSeconds(snapshot.Metrics.CaddyLastApplyAt))
	fmt.Fprintln(w, "# HELP fugue_edge_route_requests_total Edge data-plane requests. High-cardinality route dimensions are exported only to ClickHouse.")
	fmt.Fprintln(w, "# TYPE fugue_edge_route_requests_total counter")
	fmt.Fprintf(w, "fugue_edge_route_requests_total %d\n", sumRouteCounter(snapshot.Metrics.RouteRequests))
	fmt.Fprintln(w, "# HELP fugue_edge_platform_release_requests_total Low-cardinality request evidence for platform release gates.")
	fmt.Fprintln(w, "# TYPE fugue_edge_platform_release_requests_total counter")
	for _, key := range sortedPlatformReleaseMetricKeys(snapshot.Metrics.PlatformReleaseRequests) {
		fmt.Fprintf(w, "fugue_edge_platform_release_requests_total{component=\"worker\",group=\"%s\",slot=\"%s\",release_epoch=\"%s\",status_class=\"%s\",platform_error_class=\"%s\"} %d\n",
			prometheusLabelValue(key.Group), prometheusLabelValue(key.Slot), prometheusLabelValue(key.ReleaseEpoch),
			prometheusLabelValue(key.StatusClass), prometheusLabelValue(key.PlatformErrorClass), snapshot.Metrics.PlatformReleaseRequests[key])
	}
	fmt.Fprintln(w, "# HELP fugue_edge_route_upstream_errors_total Edge data-plane upstream proxy errors.")
	fmt.Fprintln(w, "# TYPE fugue_edge_route_upstream_errors_total counter")
	fmt.Fprintf(w, "fugue_edge_route_upstream_errors_total %d\n", sumRouteCounter(snapshot.Metrics.RouteUpstreamErrors))
	fmt.Fprintln(w, "# HELP fugue_edge_route_fallback_hits_total Edge data-plane requests that matched a non-active fallback route.")
	fmt.Fprintln(w, "# TYPE fugue_edge_route_fallback_hits_total counter")
	fmt.Fprintf(w, "fugue_edge_route_fallback_hits_total %d\n", sumRouteCounter(snapshot.Metrics.RouteFallbackHits))
	fmt.Fprintln(w, "# HELP fugue_edge_route_websocket_total Edge data-plane websocket requests.")
	fmt.Fprintln(w, "# TYPE fugue_edge_route_websocket_total counter")
	fmt.Fprintf(w, "fugue_edge_route_websocket_total %d\n", sumRouteResultCounter(snapshot.Metrics.RouteWebSocketResults))
	fmt.Fprintln(w, "# HELP fugue_edge_route_sse_total Edge data-plane SSE requests.")
	fmt.Fprintln(w, "# TYPE fugue_edge_route_sse_total counter")
	fmt.Fprintf(w, "fugue_edge_route_sse_total %d\n", sumRouteResultCounter(snapshot.Metrics.RouteSSEResults))
	fmt.Fprintln(w, "# HELP fugue_edge_route_streaming_total Edge data-plane streaming requests.")
	fmt.Fprintln(w, "# TYPE fugue_edge_route_streaming_total counter")
	fmt.Fprintf(w, "fugue_edge_route_streaming_total %d\n", sumRouteResultCounter(snapshot.Metrics.RouteStreamingResults))
	fmt.Fprintln(w, "# HELP fugue_edge_route_upload_requests_total Edge data-plane upload requests.")
	fmt.Fprintln(w, "# TYPE fugue_edge_route_upload_requests_total counter")
	fmt.Fprintf(w, "fugue_edge_route_upload_requests_total %d\n", sumRouteCounter(snapshot.Metrics.RouteUploadRequests))
	writeAggregateRouteSummary(w, "fugue_edge_request_body_read_seconds", "Time spent blocked reading buffered request bodies at the edge.", snapshot.Metrics.RouteBodyReadSum, snapshot.Metrics.RouteBodyReadCount)
	writeAggregateRouteSummary(w, "fugue_edge_request_body_file_write_seconds", "Time spent writing buffered request bodies to the edge temp file.", snapshot.Metrics.RouteBodyWriteSum, snapshot.Metrics.RouteBodyWriteCount)
	writeAggregateRouteSummary(w, "fugue_edge_request_body_throughput_bps", "Buffered request body read throughput in bytes per second at the edge.", snapshot.Metrics.RouteBodyThroughputSum, snapshot.Metrics.RouteBodyThroughputCount)
	writeAggregateRouteSummary(w, "fugue_edge_route_total_duration_seconds", "Edge data-plane request duration.", snapshot.Metrics.RouteDurationSum, snapshot.Metrics.RouteDurationCount)
	writeAggregateRouteSummary(w, "fugue_edge_route_upstream_latency_seconds", "Edge data-plane upstream proxy latency.", snapshot.Metrics.RouteLatencySum, snapshot.Metrics.RouteLatencyCount)
	writeAggregateRouteSummary(w, "fugue_edge_route_ttfb_seconds", "Edge data-plane proxy time-to-first-byte.", snapshot.Metrics.RouteTTFBSum, snapshot.Metrics.RouteTTFBCount)
	writeAggregateRouteSummary(w, "fugue_edge_route_cache_lookup_duration_seconds", "Edge data-plane local HTTP cache lookup duration.", snapshot.Metrics.RouteCacheLookupSum, snapshot.Metrics.RouteCacheLookupCount)
	writeAggregateRouteSummary(w, "fugue_edge_route_origin_dns_duration_seconds", "Edge data-plane origin DNS lookup duration.", snapshot.Metrics.RouteOriginDNSSum, snapshot.Metrics.RouteOriginDNSCount)
	writeAggregateRouteSummary(w, "fugue_edge_route_origin_connect_duration_seconds", "Edge data-plane origin TCP connect duration.", snapshot.Metrics.RouteOriginConnSum, snapshot.Metrics.RouteOriginConnCount)
	writeAggregateRouteSummary(w, "fugue_edge_route_origin_request_write_duration_seconds", "Edge data-plane origin request write duration.", snapshot.Metrics.RouteOriginWriteSum, snapshot.Metrics.RouteOriginWriteCount)
	writeAggregateRouteSummary(w, "fugue_edge_route_origin_response_header_wait_seconds", "Edge data-plane origin response-header wait duration.", snapshot.Metrics.RouteOriginWaitSum, snapshot.Metrics.RouteOriginWaitCount)
	writeAggregateRouteSummary(w, "fugue_edge_route_origin_ttfb_seconds", "Edge data-plane origin time-to-first-byte.", snapshot.Metrics.RouteOriginTTFBSum, snapshot.Metrics.RouteOriginTTFBCount)
	writeAggregateRouteSummary(w, "fugue_edge_route_origin_total_duration_seconds", "Edge data-plane origin response read duration.", snapshot.Metrics.RouteOriginTotalSum, snapshot.Metrics.RouteOriginTotalCount)
	writeAggregateRouteSummary(w, "fugue_edge_route_response_write_duration_seconds", "Edge data-plane response write duration.", snapshot.Metrics.RouteWriteSum, snapshot.Metrics.RouteWriteCount)
	fmt.Fprintln(w, "# HELP fugue_edge_route_cache_total Edge data-plane cache decisions.")
	fmt.Fprintln(w, "# TYPE fugue_edge_route_cache_total counter")
	fmt.Fprintf(w, "fugue_edge_route_cache_total %d\n", sumRouteCacheCounter(snapshot.Metrics.RouteCacheStatus))

}

func (s *Service) startHTTPServer() (func(context.Context) error, error) {
	addr := strings.TrimSpace(s.Config.ListenAddr)
	if addr == "" {
		return nil, nil
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen edge health server on %s: %w", addr, err)
	}
	server := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.Logger.Printf("edge health server failed: %v", err)
		}
	}()
	return server.Shutdown, nil
}

func (s *Service) startProxyServer() (func(context.Context) error, error) {
	if !s.Config.CaddyEnabled {
		return nil, nil
	}
	addr := strings.TrimSpace(s.Config.CaddyProxyListenAddr)
	if addr == "" {
		return nil, fmt.Errorf("FUGUE_EDGE_PROXY_LISTEN_ADDR is required when caddy mode is enabled")
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen edge data proxy on %s: %w", addr, err)
	}
	server := &http.Server{
		Handler:           s.ProxyHandler(),
		ReadHeaderTimeout: 10 * time.Second,
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
			return edgeContextWithDownstreamConn(ctx, conn)
		},
	}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.Logger.Printf("edge data proxy failed: %v", err)
		}
	}()
	return server.Shutdown, nil
}

func (s *Service) newRoutesRequestWithSelection(ctx context.Context) (*http.Request, routeSourceSelection, error) {
	selection, err := s.selectRouteBundleSource()
	if err != nil {
		return nil, routeSourceSelection{}, err
	}
	if s.RouteBundleSource.RequireListenerPreparation && !workerListenerPrepared(selection) {
		return nil, routeSourceSelection{}, errWorkerListenerParked
	}
	routeSource := selection.config
	baseURL := routeSource.url
	base, err := url.Parse(baseURL)
	if err != nil || base.Scheme == "" || base.Host == "" {
		return nil, routeSourceSelection{}, fmt.Errorf("invalid edge route bundle URL")
	}
	query := base.Query()
	if edgeID := strings.TrimSpace(s.Config.EdgeID); edgeID != "" {
		query.Set("edge_id", edgeID)
	}
	if edgeGroupID := strings.TrimSpace(s.Config.EdgeGroupID); edgeGroupID != "" {
		query.Set("edge_group_id", edgeGroupID)
	}
	base.RawQuery = query.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base.String(), nil)
	if err != nil {
		return nil, routeSourceSelection{}, fmt.Errorf("build edge routes request: %w", err)
	}
	if !routeSource.projected {
		token, err := s.routeReaderToken(routeSource.tokenFile)
		if err != nil {
			return nil, routeSourceSelection{}, err
		}
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if etag := s.currentETag(); etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	return req, selection, nil
}

func (s *Service) RefreshDesiredState(ctx context.Context) error {
	req, err := s.newDesiredStateRequest(ctx)
	if err != nil {
		if errors.Is(err, errEdgeDesiredStateDisabled) {
			return nil
		}
		return err
	}
	resp, err := s.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("fetch edge desired state: %s", s.redact(err.Error()))
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return statusError{
			StatusCode: resp.StatusCode,
			Body:       s.redact(strings.TrimSpace(string(body))),
		}
	}
	var envelope edgeDesiredStateEnvelope
	if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
		return fmt.Errorf("decode edge desired state: %w", err)
	}
	desired := envelope.DesiredState
	if strings.TrimSpace(desired.EdgeGroupID) == "" {
		return fmt.Errorf("edge desired state missing edge_group_id")
	}
	if s.hostDrain != nil && (desired.EdgeID != s.Config.EdgeID || desired.EdgeGroupID != s.Config.EdgeGroupID ||
		model.NormalizeEdgeWorkloadMode(desired.WorkloadMode) != s.Config.WorkloadMode) {
		return errors.New("standalone desired state does not match installed identity")
	}
	if desired.Enrollment != nil {
		if desired.EdgeID != s.Config.EdgeID || desired.EdgeGroupID != s.Config.EdgeGroupID {
			return errors.New("Edge enrollment desired state changed the projected identity")
		}
		if err := desired.Enrollment.Validate(s.Config.EdgeID, s.Config.EdgeGroupID, time.Now().UTC()); err != nil {
			return err
		}
	}
	if s.hostDrain != nil {
		s.hostDrain.Store(desired.Draining)
		return nil
	}
	s.applyDesiredState(desired)
	return nil
}

var errEdgeDesiredStateDisabled = errors.New("edge desired state disabled")

func (s *Service) newDesiredStateRequest(ctx context.Context) (*http.Request, error) {
	rawURL := strings.TrimSpace(s.Config.EdgeDesiredStateURL)
	if rawURL == "" && (s.hostDrain != nil || strings.EqualFold(strings.TrimSpace(s.Config.WorkloadMode), model.EdgeWorkloadModeDynamic)) {
		base := strings.TrimRight(strings.TrimSpace(s.Config.APIURL), "/")
		edgeID := strings.TrimSpace(s.Config.EdgeID)
		if base != "" && edgeID != "" {
			rawURL = base + "/v1/edge/nodes/" + url.PathEscape(edgeID) + "/desired-state"
		}
	}
	if rawURL == "" {
		return nil, errEdgeDesiredStateDisabled
	}
	if strings.TrimSpace(s.Config.EdgeToken) == "" {
		return nil, fmt.Errorf("FUGUE_EDGE_TOKEN is required to fetch desired state")
	}
	desiredURL, err := url.Parse(rawURL)
	if err != nil || desiredURL.Scheme == "" || desiredURL.Host == "" {
		return nil, fmt.Errorf("invalid FUGUE_EDGE_DESIRED_STATE_URL")
	}
	query := desiredURL.Query()
	query.Set("token", strings.TrimSpace(s.Config.EdgeToken))
	desiredURL.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, desiredURL.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("build edge desired state request: %w", err)
	}
	return req, nil
}

func (s *Service) applyDesiredState(desired edgeDesiredState) {
	edgeGroupID := strings.TrimSpace(desired.EdgeGroupID)
	if edgeGroupID == "" {
		return
	}
	workloadMode := model.NormalizeEdgeWorkloadMode(desired.WorkloadMode)
	s.mu.Lock()
	if s.Config.EdgeGroupID != edgeGroupID {
		s.Config.EdgeGroupID = edgeGroupID
	}
	if workloadMode != "" && s.Config.WorkloadMode != workloadMode {
		s.Config.WorkloadMode = workloadMode
	}
	s.Config.Draining = desired.Draining
	s.edgeEnrollment = desired.Enrollment
	s.snapshot.EdgeGroupID = edgeGroupID
	s.mu.Unlock()
}

func (s *Service) draining() bool {
	if s.hostDrain != nil {
		return s.hostDrain.Load()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.Config.Draining
}

func (s *Service) startHeartbeatLoop(ctx context.Context) {
	if !s.heartbeatEnabled() {
		if s.Logger != nil {
			s.Logger.Printf("edge heartbeat disabled; edge_id=%t edge_group_id=%t token=%t", strings.TrimSpace(s.Config.EdgeID) != "", strings.TrimSpace(s.Config.EdgeGroupID) != "", strings.TrimSpace(s.Config.EdgeToken) != "")
		}
		return
	}
	if s.hostDiscovery != nil && s.gateway != nil {
		go s.runHostServingObservations(ctx)
	}
	go func() {
		_ = s.HeartbeatOnce(ctx)
		ticker := time.NewTicker(s.heartbeatInterval())
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = s.HeartbeatOnce(ctx)
			}
		}
	}()
}

func (s *Service) HeartbeatOnce(ctx context.Context) error {
	var before routeSourceSelection
	if s.physicalMode() {
		var err error
		before, err = s.selectRouteBundleSource()
		if err != nil || before.reporterInactive {
			return err
		}
	}
	if !s.heartbeatEnabled() {
		if err := s.RefreshDesiredState(ctx); err != nil && s.Logger != nil {
			s.Logger.Printf("edge desired state refresh before heartbeat failed: %s", s.redact(err.Error()))
		}
	}
	if !s.heartbeatEnabled() {
		return nil
	}
	// The successful response body is optional telemetry. Give its bounded
	// drain a request-owned cancellation path without changing other clients.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	req, performanceMetrics, err := s.newHeartbeatRequest(ctx)
	if err != nil {
		s.logHeartbeatFailure(err)
		return err
	}
	if s.physicalMode() {
		after, err := s.selectRouteBundleSource()
		if err != nil || after != before {
			return errors.New("physical Worker selection changed before heartbeat")
		}
	}
	resp, err := s.sendHeartbeatWithOptionalNetworkSamples(req)
	if err != nil {
		err = fmt.Errorf("send edge heartbeat: %s", s.redact(err.Error()))
		s.logHeartbeatFailure(err)
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		err := statusError{
			StatusCode: resp.StatusCode,
			Body:       s.redact(strings.TrimSpace(string(body))),
		}
		s.logHeartbeatFailure(err)
		return err
	}
	drainSuccessfulHeartbeatResponse(resp, cancel)
	s.commitHeartbeatPerformanceBaseline(performanceMetrics)
	if s.Logger != nil {
		status := s.Status()
		s.Logger.Printf("edge heartbeat success; edge_id=%s edge_group_id=%s status=%s route_bundle=%s caddy_routes=%d", strings.TrimSpace(s.Config.EdgeID), strings.TrimSpace(s.Config.EdgeGroupID), edgeHealthStatus(status), status.BundleVersion, performanceMetrics.CaddyRouteCount)
	}
	return nil
}

func (s *Service) newHeartbeatRequest(ctx context.Context) (*http.Request, telemetry, error) {
	base, err := url.Parse(strings.TrimRight(strings.TrimSpace(s.Config.APIURL), "/"))
	if err != nil || base.Scheme == "" || base.Host == "" {
		return nil, telemetry{}, fmt.Errorf("invalid FUGUE_API_URL")
	}
	base.Path = strings.TrimRight(base.Path, "/") + "/v1/edge/heartbeat"
	query := base.Query()
	query.Set("token", strings.TrimSpace(s.Config.EdgeToken))
	base.RawQuery = query.Encode()

	snapshot := s.heartbeatSnapshot()
	performanceSamples := s.edgePerformanceSamplesForHeartbeat(snapshot)
	status := snapshot.Status
	cacheStatus := "missing"
	if status.BundleVersion != "" {
		cacheStatus = "ready"
	}
	if status.StaleCache {
		cacheStatus = "stale"
	}
	tlsStatus, tlsLastMessage, tlsReadyAt := s.heartbeatTLS(ctx, status)
	// These historical heartbeat fields describe the effective HTTP
	// listener. A host only reports it after the exact TLS check.
	if tlsStatus == model.EdgeTLSStatusReady {
		if index := s.appliedHostIndex(status.BundleVersion); index != nil {
			// Caddy reports distinct routable names. Multiple paths on the
			// same name and DNS-only records must not inflate this count.
			status.CaddyAppliedVersion = index.bundleVersion
			snapshot.Metrics.CaddyRouteCount = len(index.byHost)
		}
	}
	body := map[string]any{
		"edge_id":                  strings.TrimSpace(s.Config.EdgeID),
		"edge_group_id":            strings.TrimSpace(s.Config.EdgeGroupID),
		"slot":                     strings.TrimSpace(s.Config.EdgeSlot),
		"instance_uid":             strings.TrimSpace(s.Config.EdgeInstanceUID),
		"release_epoch":            strings.TrimSpace(s.Config.EdgeReleaseEpoch),
		"workload_mode":            strings.TrimSpace(s.Config.WorkloadMode),
		"region":                   strings.TrimSpace(s.Config.Region),
		"country":                  strings.TrimSpace(s.Config.Country),
		"public_hostname":          strings.TrimSpace(s.Config.PublicHostname),
		"public_ipv4":              strings.TrimSpace(s.Config.PublicIPv4),
		"public_ipv6":              strings.TrimSpace(s.Config.PublicIPv6),
		"mesh_ip":                  strings.TrimSpace(s.Config.MeshIP),
		"route_bundle_version":     strings.TrimSpace(status.BundleVersion),
		"route_bundle_source":      s.routeBundleSourceObservation(),
		"dns_bundle_version":       "",
		"serving_generation":       strings.TrimSpace(status.ServingGeneration),
		"lkg_generation":           strings.TrimSpace(status.LKGGeneration),
		"last_good_generation":     strings.TrimSpace(status.LastGoodGeneration),
		"cache_corrupt_generation": strings.TrimSpace(status.CacheCorruptGeneration),
		"caddy_route_count":        snapshot.Metrics.CaddyRouteCount,
		"caddy_applied_version":    strings.TrimSpace(status.CaddyAppliedVersion),
		"caddy_last_error":         strings.TrimSpace(status.CaddyLastError),
		"cache_status":             cacheStatus,
		"tls_status":               tlsStatus,
		"tls_last_message":         tlsLastMessage,
		"tls_ready_at":             tlsReadyAt,
		"max_stale_exceeded":       status.MaxStaleExceeded,
		"status":                   edgeHealthStatus(status),
		"healthy":                  status.Healthy,
		"draining":                 s.draining(),
		"last_error":               firstNonEmpty(strings.TrimSpace(status.LastError), strings.TrimSpace(status.CaddyLastError)),
	}
	if failureClass := strings.TrimSpace(status.FailureClass); failureClass != "" {
		body["failure_class"] = failureClass
	}
	if len(performanceSamples) > 0 {
		body["performance_samples"] = performanceSamples
	}
	if samples := s.originNetworkSamples(); len(samples) > 0 {
		body["network_samples"] = samples
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, telemetry{}, fmt.Errorf("marshal edge heartbeat: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base.String(), bytes.NewReader(payload))
	if err != nil {
		return nil, telemetry{}, fmt.Errorf("build edge heartbeat request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if servingActive, known := s.servingActiveForHeartbeat(); known {
		req.Header.Set(edgeServingActiveHeader, strconv.FormatBool(servingActive))
	}
	return req, snapshot.Metrics, nil
}

func (s *Service) servingActiveForHeartbeat() (bool, bool) {
	cfg := s.edgeRouteSourceConfig()
	if cfg.candidateURL == "" {
		return !s.physicalMode(), true
	}
	selection, err := s.selectRouteBundleSource()
	if err != nil {
		return false, s.physicalMode()
	}
	slot := strings.TrimSpace(s.Config.EdgeSlot)
	return !selection.reporterInactive && !selection.candidate && selection.activeSlot == slot, true
}

func (s *Service) commitHeartbeatPerformanceBaseline(metrics telemetry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.performanceBaseline = metrics
}

func (s *Service) edgePerformanceSamplesForHeartbeat(snapshot metricSnapshot) []model.EdgePerformanceSample {
	now := time.Now().UTC()
	s.mu.Lock()
	// The committed snapshot already owns cloned maps. A successful heartbeat
	// replaces the whole snapshot without ever modifying its counters.
	baseline := s.performanceBaseline
	bundle := s.bundle
	edgeID := strings.TrimSpace(s.Config.EdgeID)
	edgeGroupID := strings.TrimSpace(s.Config.EdgeGroupID)
	s.mu.Unlock()

	if bundle == nil || snapshot.Metrics.proxyObservations == baseline.proxyObservations {
		return nil
	}

	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	saturation := edgePerformanceSaturationSnapshot{
		ActiveRequests:    int(atomic.LoadInt64(&s.activeProxyRequests)),
		ActiveBodyBuffers: len(s.activeRequestBodyBufferReadSnapshots(now)),
		GoroutineCount:    runtime.NumGoroutine(),
		MemoryAllocBytes:  int64(mem.Alloc),
	}
	samples := buildEdgePerformanceSamples(snapshot.Metrics, baseline, edgeID, edgeGroupID, now, saturation)
	if len(samples) > edgePerformanceSampleHeartbeatLimit {
		samples = samples[:edgePerformanceSampleHeartbeatLimit]
	}
	return samples
}

type edgePerformanceSaturationSnapshot struct {
	ActiveRequests    int
	ActiveBodyBuffers int
	GoroutineCount    int
	MemoryAllocBytes  int64
}

func buildEdgePerformanceSamples(current, baseline telemetry, edgeID, edgeGroupID string, sampledAt time.Time, saturation edgePerformanceSaturationSnapshot) []model.EdgePerformanceSample {
	keys := sortedRouteMetricKeys(current.RouteRequests)
	if len(keys) == 0 {
		return nil
	}
	samples := make([]model.EdgePerformanceSample, 0, len(keys))
	for _, key := range keys {
		requestCount := int(deltaUint64(current.RouteRequests[key], baseline.RouteRequests[key]))
		if requestCount <= 0 {
			continue
		}
		totalCount := int(deltaUint64(current.RouteDurationCount[key], baseline.RouteDurationCount[key]))
		totalSum := deltaFloat64(current.RouteDurationSum[key], baseline.RouteDurationSum[key])
		ttfbCount := int(deltaUint64(current.RouteTTFBCount[key], baseline.RouteTTFBCount[key]))
		ttfbSum := deltaFloat64(current.RouteTTFBSum[key], baseline.RouteTTFBSum[key])
		upstreamCount := int(deltaUint64(current.RouteLatencyCount[key], baseline.RouteLatencyCount[key]))
		upstreamSum := deltaFloat64(current.RouteLatencySum[key], baseline.RouteLatencySum[key])
		originDNSCount := int(deltaUint64(current.RouteOriginDNSCount[key], baseline.RouteOriginDNSCount[key]))
		originDNSSum := deltaFloat64(current.RouteOriginDNSSum[key], baseline.RouteOriginDNSSum[key])
		originConnectCount := int(deltaUint64(current.RouteOriginConnCount[key], baseline.RouteOriginConnCount[key]))
		originConnectSum := deltaFloat64(current.RouteOriginConnSum[key], baseline.RouteOriginConnSum[key])
		originWriteCount := int(deltaUint64(current.RouteOriginWriteCount[key], baseline.RouteOriginWriteCount[key]))
		originWriteSum := deltaFloat64(current.RouteOriginWriteSum[key], baseline.RouteOriginWriteSum[key])
		originWaitCount := int(deltaUint64(current.RouteOriginWaitCount[key], baseline.RouteOriginWaitCount[key]))
		originWaitSum := deltaFloat64(current.RouteOriginWaitSum[key], baseline.RouteOriginWaitSum[key])
		originTTFBCount := int(deltaUint64(current.RouteOriginTTFBCount[key], baseline.RouteOriginTTFBCount[key]))
		originTTFBSum := deltaFloat64(current.RouteOriginTTFBSum[key], baseline.RouteOriginTTFBSum[key])
		originTotalCount := int(deltaUint64(current.RouteOriginTotalCount[key], baseline.RouteOriginTotalCount[key]))
		originTotalSum := deltaFloat64(current.RouteOriginTotalSum[key], baseline.RouteOriginTotalSum[key])
		bodyReadCount := int(deltaUint64(current.RouteBodyReadCount[key], baseline.RouteBodyReadCount[key]))
		bodyReadSum := deltaFloat64(current.RouteBodyReadSum[key], baseline.RouteBodyReadSum[key])
		bodyWriteCount := int(deltaUint64(current.RouteBodyWriteCount[key], baseline.RouteBodyWriteCount[key]))
		bodyWriteSum := deltaFloat64(current.RouteBodyWriteSum[key], baseline.RouteBodyWriteSum[key])
		bodyThroughputCount := int(deltaUint64(current.RouteBodyThroughputCount[key], baseline.RouteBodyThroughputCount[key]))
		bodyThroughputSum := deltaFloat64(current.RouteBodyThroughputSum[key], baseline.RouteBodyThroughputSum[key])
		bodyMinThroughputCount := int(deltaUint64(current.RouteBodyMinThroughputCount[key], baseline.RouteBodyMinThroughputCount[key]))
		bodyMinThroughputSum := deltaFloat64(current.RouteBodyMinThroughputSum[key], baseline.RouteBodyMinThroughputSum[key])
		bodyMaxReadGapCount := int(deltaUint64(current.RouteBodyMaxReadGapCount[key], baseline.RouteBodyMaxReadGapCount[key]))
		bodyMaxReadGapSum := deltaFloat64(current.RouteBodyMaxReadGapSum[key], baseline.RouteBodyMaxReadGapSum[key])
		bodyRequestBytes := deltaUint64(current.RouteBodyRequestBytes[key], baseline.RouteBodyRequestBytes[key])
		bodyReadBytes := deltaUint64(current.RouteBodyReadBytes[key], baseline.RouteBodyReadBytes[key])
		bodyIncompleteCount := int(deltaUint64(current.RouteBodyIncompleteCount[key], baseline.RouteBodyIncompleteCount[key]))
		bodyReadErrorCount := int(deltaUint64(current.RouteBodyReadErrorCount[key], baseline.RouteBodyReadErrorCount[key]))
		uploadRequestCount := int(deltaUint64(current.RouteUploadRequests[key], baseline.RouteUploadRequests[key]))
		responseWriteCount := int(deltaUint64(current.RouteWriteCount[key], baseline.RouteWriteCount[key]))
		responseWriteSum := deltaFloat64(current.RouteWriteSum[key], baseline.RouteWriteSum[key])
		responseBytes := deltaUint64(current.RouteResponseBytes[key], baseline.RouteResponseBytes[key])
		clientCancelCount := int(deltaUint64(current.RouteClientCancelCount[key], baseline.RouteClientCancelCount[key]))
		streamingRequestCount := edgePerformanceRouteResultCount(current.RouteStreamingResults, baseline.RouteStreamingResults, key)
		webSocketRequestCount := edgePerformanceRouteResultCount(current.RouteWebSocketResults, baseline.RouteWebSocketResults, key)
		sseRequestCount := edgePerformanceRouteResultCount(current.RouteSSEResults, baseline.RouteSSEResults, key)

		if totalCount <= 0 {
			totalCount = requestCount
		}
		totalAvg := edgePerformanceAverageMilliseconds(totalSum, totalCount)
		ttfbAvg := edgePerformanceAverageMilliseconds(ttfbSum, ttfbCount)
		upstreamAvg := edgePerformanceAverageMilliseconds(upstreamSum, upstreamCount)
		if ttfbCount == 0 {
			ttfbAvg = totalAvg
		}
		if upstreamCount == 0 {
			upstreamAvg = 0
		}
		if totalAvg < ttfbAvg {
			totalAvg = ttfbAvg
		}

		cacheHitCount, cacheObservationCount, dominantCacheStatus := edgePerformanceCacheSummary(current.RouteCacheStatus, baseline.RouteCacheStatus, key)
		errorCount, dominantStatusCode := edgePerformanceStatusSummary(current.RouteStatuses, baseline.RouteStatuses, current.RouteUpstreamErrors, baseline.RouteUpstreamErrors, key)
		route := current.performanceRoutes[key]
		previous := baseline.RouteRequests[key]
		trafficClass := edgePerformanceTrafficClass(key, uploadRequestCount, bodyReadCount, bodyRequestBytes, cacheObservationCount, streamingRequestCount, webSocketRequestCount, sseRequestCount)
		sample := model.EdgePerformanceSample{
			ID:                    edgePerformanceSampleID(edgeID, edgeGroupID, key, sampledAt),
			EdgeID:                edgeID,
			EdgeGroupID:           edgeGroupID,
			Hostname:              key.Hostname,
			PathPrefix:            model.NormalizeAppRoutePathPrefix(key.PathPrefix),
			Method:                key.Method,
			TrafficClass:          trafficClass,
			ClientCountry:         key.ClientCountry,
			ClientRegion:          key.ClientRegion,
			ClientASN:             key.ClientASN,
			RuntimeRegion:         route.region.forDelta(previous),
			RouteGeneration:       route.generation.forDelta(previous),
			CacheStatus:           dominantCacheStatus,
			DNSPolicy:             edgePerformanceSampleDNSPolicy(key),
			TTFBMS:                ttfbAvg,
			UpstreamMS:            upstreamAvg,
			TotalMS:               totalAvg,
			StatusCode:            dominantStatusCode,
			SampleCount:           requestCount,
			CacheHitCount:         cacheHitCount,
			CacheObservationCount: cacheObservationCount,
			ErrorCount:            errorCount,
			UploadRequestCount:    uploadRequestCount,
			BodyBufferCount:       bodyReadCount,
			BodyReadBlockMS:       edgePerformanceAverageMilliseconds(bodyReadSum, bodyReadCount),
			FileWriteMS:           edgePerformanceAverageMilliseconds(bodyWriteSum, bodyWriteCount),
			UploadEffectiveBPS:    edgePerformanceAverageInt64(bodyThroughputSum, bodyThroughputCount),
			MinWindowBPS:          edgePerformanceAverageInt64(bodyMinThroughputSum, bodyMinThroughputCount),
			MaxReadGapMS:          edgePerformanceAverageMilliseconds(bodyMaxReadGapSum, bodyMaxReadGapCount),
			RequestBodyBytes:      int64(bodyRequestBytes),
			RequestBodyReadBytes:  int64(bodyReadBytes),
			BodyIncompleteCount:   bodyIncompleteCount,
			BodyReadErrorCount:    bodyReadErrorCount,
			ResponseWriteMS:       edgePerformanceAverageMilliseconds(responseWriteSum, responseWriteCount),
			ResponseBytes:         int64(responseBytes),
			ResponseEgressBPS:     edgePerformanceBytesPerSecond(responseBytes, responseWriteSum),
			OriginDNSMS:           edgePerformanceAverageMilliseconds(originDNSSum, originDNSCount),
			OriginConnectMS:       edgePerformanceAverageMilliseconds(originConnectSum, originConnectCount),
			OriginRequestWriteMS:  edgePerformanceAverageMilliseconds(originWriteSum, originWriteCount),
			OriginResponseWaitMS:  edgePerformanceAverageMilliseconds(originWaitSum, originWaitCount),
			OriginTTFBMS:          edgePerformanceAverageMilliseconds(originTTFBSum, originTTFBCount),
			OriginTotalMS:         edgePerformanceAverageMilliseconds(originTotalSum, originTotalCount),
			OriginFailureClass:    edgePerformanceOriginFailureClass(dominantStatusCode, errorCount, originDNSCount, originConnectCount, originWriteCount, originWaitCount, originTTFBCount),
			StreamingRequestCount: streamingRequestCount,
			WebSocketRequestCount: webSocketRequestCount,
			SSERequestCount:       sseRequestCount,
			ClientCancelCount:     clientCancelCount,
			ActiveRequests:        saturation.ActiveRequests,
			ActiveBodyBuffers:     saturation.ActiveBodyBuffers,
			GoroutineCount:        saturation.GoroutineCount,
			MemoryAllocBytes:      saturation.MemoryAllocBytes,
			SampledAt:             sampledAt,
		}
		samples = append(samples, sample)
	}
	return samples
}

func edgePerformanceSampleDNSPolicy(key routeMetricKey) string {
	if strings.TrimSpace(key.ClientCountry) != "" || strings.TrimSpace(key.ClientRegion) != "" || strings.TrimSpace(key.ClientASN) != "" {
		return "client_scope_header"
	}
	return "global"
}

func edgePerformanceTrafficClass(key routeMetricKey, uploadRequests, bodyBufferCount int, bodyBytes uint64, cacheObservations, streamingRequests, websocketRequests, sseRequests int) string {
	if streamingRequests > 0 || websocketRequests > 0 || sseRequests > 0 {
		return "streaming"
	}
	method := strings.ToUpper(strings.TrimSpace(key.Method))
	if method == "" {
		method = http.MethodGet
	}
	if bodyBufferCount > 0 || uploadRequests > 0 {
		if bodyBytes >= 256*1024 || bodyBufferCount > 0 {
			return "large_body_api"
		}
		return "small_api"
	}
	if method != http.MethodGet && method != http.MethodHead {
		return "small_api"
	}
	if cacheObservations > 0 {
		return "static_cacheable"
	}
	if strings.Contains(strings.ToLower(key.RouteKind), "api") {
		return "small_api"
	}
	return "html_dynamic"
}

func edgePerformanceRouteResultCount(current, baseline map[routeResultMetricKey]uint64, key routeMetricKey) int {
	count := uint64(0)
	for resultKey, value := range current {
		if resultKey.RouteMetricKey != key {
			continue
		}
		count += deltaUint64(value, baseline[resultKey])
	}
	if count > uint64(^uint(0)>>1) {
		return int(^uint(0) >> 1)
	}
	return int(count)
}

func edgePerformanceSampleID(edgeID, edgeGroupID string, key routeMetricKey, sampledAt time.Time) string {
	payload := fmt.Sprintf("%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%d", strings.TrimSpace(edgeID), strings.TrimSpace(edgeGroupID), key.Hostname, key.PathPrefix, key.Method, key.AppID, key.RouteKind, key.ClientCountry, key.ClientRegion, key.ClientASN, sampledAt.UnixNano())
	sum := sha256.Sum256([]byte(payload))
	return "edge_perf_" + hex.EncodeToString(sum[:])[:16]
}

func edgePerformanceAverageMilliseconds(sum float64, count int) int64 {
	if count <= 0 || sum <= 0 {
		return 0
	}
	return int64((sum * 1000) / float64(count))
}

func edgePerformanceAverageInt64(sum float64, count int) int64 {
	if count <= 0 || sum <= 0 {
		return 0
	}
	return int64(sum / float64(count))
}

func edgePerformanceBytesPerSecond(bytes uint64, seconds float64) int64 {
	if bytes == 0 || seconds <= 0 {
		return 0
	}
	return int64(float64(bytes) / seconds)
}

func edgePerformanceOriginFailureClass(statusCode, errorCount, originDNSCount, originConnectCount, originWriteCount, originWaitCount, originTTFBCount int) string {
	if errorCount <= 0 && statusCode < 500 {
		return ""
	}
	switch {
	case originDNSCount > 0 && originConnectCount == 0 && originTTFBCount == 0:
		return "origin_dns_failed"
	case originConnectCount > 0 && originTTFBCount == 0:
		return "origin_connect_failed"
	case originWriteCount > 0 && originWaitCount == 0 && originTTFBCount == 0:
		return "origin_request_write_failed"
	case originWaitCount > 0 && originTTFBCount == 0:
		return "origin_ttfb_timeout"
	case originTTFBCount > 0:
		return "origin_5xx_or_slow"
	default:
		return "origin_unavailable"
	}
}

func deltaUint64(current, baseline uint64) uint64 {
	if current < baseline {
		return current
	}
	if current == baseline {
		return 0
	}
	return current - baseline
}

func deltaFloat64(current, baseline float64) float64 {
	if current < baseline {
		return current
	}
	if current == baseline {
		return 0
	}
	return current - baseline
}

func edgePerformanceCacheSummary(current, baseline map[routeCacheMetricKey]uint64, key routeMetricKey) (int, int, string) {
	counts := make(map[string]int)
	merged := deltaCacheStatusCounts(current, baseline, key)
	order := make([]string, 0, len(merged))
	for status := range merged {
		order = append(order, status)
	}
	sort.Strings(order)
	cacheHitCount := 0
	cacheObservationCount := 0
	for _, status := range order {
		count := merged[status]
		cacheObservationCount += count
		counts[status] = count
		if status == edgeCacheStatusHit || status == edgeCacheStatusRevalidated {
			cacheHitCount += count
		}
	}
	return cacheHitCount, cacheObservationCount, dominantStringCount(counts, "bypass")
}

func deltaCacheStatusCounts(current, baseline map[routeCacheMetricKey]uint64, key routeMetricKey) map[string]int {
	out := make(map[string]int)
	for metricKey, currentValue := range current {
		if metricKey.RouteMetricKey != key {
			continue
		}
		baselineValue := baseline[metricKey]
		delta := int(deltaUint64(currentValue, baselineValue))
		if delta <= 0 {
			continue
		}
		status := strings.TrimSpace(metricKey.CacheStatus)
		if status == "" {
			status = edgeCacheStatusBypass
		}
		out[status] += delta
	}
	return out
}

func edgePerformanceStatusSummary(current, baseline map[routeStatusMetricKey]uint64, upstreamCurrent, upstreamBaseline map[routeMetricKey]uint64, key routeMetricKey) (int, int) {
	statusCounts := make(map[int]int)
	errorCount := 0
	for metricKey, currentValue := range current {
		if metricKey.RouteMetricKey != key {
			continue
		}
		delta := int(deltaUint64(currentValue, baseline[metricKey]))
		if delta <= 0 {
			continue
		}
		statusCounts[metricKey.StatusCode] += delta
		if metricKey.StatusCode >= 400 {
			errorCount += delta
		}
	}
	return errorCount, dominantStatusCodeCount(statusCounts)
}

func dominantStringCount(counts map[string]int, fallback string) string {
	bestKey := strings.TrimSpace(fallback)
	bestCount := -1
	for key, count := range counts {
		if count > bestCount || (count == bestCount && key < bestKey) {
			bestKey = key
			bestCount = count
		}
	}
	if bestKey == "" {
		return fallback
	}
	return bestKey
}

func dominantStatusCodeCount(counts map[int]int) int {
	bestCode := 0
	bestCount := -1
	for code, count := range counts {
		if count > bestCount || (count == bestCount && code < bestCode) {
			bestCode = code
			bestCount = count
		}
	}
	return bestCode
}

const edgePerformanceSampleHeartbeatLimit = 128

func (s *Service) edgeTLSHeartbeatStatus(status Status) (string, string, *time.Time) {
	if !status.CaddyEnabled {
		return "", "", nil
	}
	if lastError := strings.TrimSpace(status.CaddyLastError); lastError != "" {
		return model.EdgeTLSStatusError, lastError, nil
	}
	if strings.TrimSpace(s.Config.CaddyStaticTLSCertFile) != "" && strings.TrimSpace(s.Config.CaddyStaticTLSKeyFile) != "" {
		now := time.Now().UTC()
		return model.EdgeTLSStatusReady, "static platform certificate loaded", &now
	}
	switch s.normalizedCaddyTLSMode() {
	case caddyTLSModeInternal:
		now := time.Now().UTC()
		return model.EdgeTLSStatusReady, "caddy internal certificate cache", &now
	case caddyTLSModePublicOnDemand:
		now := time.Now().UTC()
		return model.EdgeTLSStatusReady, "public on-demand TLS serving is configured", &now
	case caddyTLSModeSharedOnly:
		return model.EdgeTLSStatusPending, "shared TLS requires per-host runtime proof", nil
	case caddyTLSModeOff:
		return model.EdgeTLSStatusPending, "TLS is disabled", nil
	default:
		return model.EdgeTLSStatusError, "unknown Caddy TLS mode", nil
	}
}

func (s *Service) heartbeatEnabled() bool {
	return !s.Config.EdgeHeartbeatFenced &&
		strings.TrimSpace(s.Config.APIURL) != "" &&
		strings.TrimSpace(s.Config.EdgeToken) != "" &&
		strings.TrimSpace(s.Config.EdgeID) != "" &&
		strings.TrimSpace(s.Config.EdgeGroupID) != "" &&
		strings.TrimSpace(s.Config.EdgeSlot) != "" &&
		strings.TrimSpace(s.Config.EdgeInstanceUID) != "" &&
		strings.TrimSpace(s.Config.EdgeReleaseEpoch) != "" &&
		s.heartbeatInterval() > 0
}

func (s *Service) heartbeatInterval() time.Duration {
	if s.Config.HeartbeatInterval > 0 {
		return s.Config.HeartbeatInterval
	}
	return 30 * time.Second
}

func edgeHealthStatus(status Status) string {
	switch {
	case status.Healthy && !status.StaleCache && strings.TrimSpace(status.CaddyLastError) == "":
		return model.EdgeHealthHealthy
	case status.Healthy:
		return model.EdgeHealthDegraded
	default:
		return model.EdgeHealthUnhealthy
	}
}

func (s *Service) currentETag() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.etag
}

func (s *Service) validateConfig() error {
	if err := platformcontrol.ValidateConsumerScope(s.Config.PlatformScopeKey, s.Config.EdgeGroupID); err != nil {
		return err
	}
	if strings.TrimSpace(s.Config.APIURL) == "" {
		return fmt.Errorf("FUGUE_API_URL is required")
	}
	if strings.TrimSpace(s.Config.EdgeToken) == "" && !s.hasIndependentCellIdentity() {
		return fmt.Errorf("FUGUE_EDGE_TOKEN is required")
	}
	if err := validateEdgeControlRouteSourceConfig(s.edgeRouteSourceConfig()); err != nil {
		return err
	}
	if s.RouteBundleSource.RequireListenerPreparation &&
		(!s.Config.CaddyEnabled || s.physicalImageDigest() == "" || s.Config.EdgeInstanceUID == "" ||
			!physicalSource.MatchString(s.Config.EdgeReleaseEpoch) || s.RouteBundleSource.CandidateURL == "" ||
			s.RouteBundleSource.PrewarmPredecessor != nil) {
		return errors.New("Worker listener preparation requires a pinned physical Caddy, slot and activation")
	}
	switch s.RouteBundleSource.OriginBindingMode {
	case "":
	case edgeOriginBindingShadow, edgeOriginBindingDirect:
		if !s.edgeControlRouteSourceEnabled() || s.RouteBundleSource.OriginClusterID == "" {
			return errors.New("origin service bindings require a signed group route source and FUGUE_EDGE_ORIGIN_CLUSTER_ID")
		}
	default:
		return errors.New("FUGUE_EDGE_ORIGIN_BINDING_MODE must be shadow or direct")
	}
	if err := validateOriginDirectTargets(s.RouteBundleSource.OriginBindingMode, s.RouteBundleSource.OriginDirectTargets); err != nil {
		return err
	}
	if s.RouteBundleSource.OriginBindingMode == edgeOriginBindingDirect && len(s.RouteBundleSource.OriginDispatchProofKey) < 32 {
		return errors.New("direct origin mode requires FUGUE_EDGE_ORIGIN_DISPATCH_PROOF_KEY (at least 32 bytes)")
	}
	if s.requireEdgeControlRouteSource && !s.edgeControlRouteSourceEnabled() {
		return errors.New("production edge worker requires the Edge Control route bundle source")
	}
	if err := validateInventoryProducerConfig(s.InventoryProducer, s.Config); err != nil {
		return err
	}
	if s.edgeControlRouteSourceEnabled() && strings.TrimSpace(s.Config.EdgeGroupID) == "" {
		return fmt.Errorf("edge-control route source requires a projected edge group identity")
	}
	staticTLSCertFile := strings.TrimSpace(s.Config.CaddyStaticTLSCertFile)
	staticTLSKeyFile := strings.TrimSpace(s.Config.CaddyStaticTLSKeyFile)
	if (staticTLSCertFile == "") != (staticTLSKeyFile == "") {
		return fmt.Errorf("FUGUE_EDGE_CADDY_STATIC_TLS_CERT_FILE and FUGUE_EDGE_CADDY_STATIC_TLS_KEY_FILE must be configured together")
	}
	if err := s.validateHTTP3(); err != nil {
		return err
	}
	if s.Config.CaddyEnabled {
		if strings.TrimSpace(s.Config.EdgeGroupID) == "" {
			return fmt.Errorf("FUGUE_EDGE_GROUP_ID is required when caddy mode is enabled")
		}
		if strings.TrimSpace(s.Config.CaddyListenAddr) == "" {
			return fmt.Errorf("FUGUE_EDGE_CADDY_LISTEN_ADDR is required when caddy mode is enabled")
		}
		if strings.TrimSpace(s.Config.CaddyProxyListenAddr) == "" {
			return fmt.Errorf("FUGUE_EDGE_PROXY_LISTEN_ADDR is required when caddy mode is enabled")
		}
		if !edgeProxyListenAddrIsLoopback(s.Config.CaddyProxyListenAddr) {
			return fmt.Errorf("FUGUE_EDGE_PROXY_LISTEN_ADDR must bind an explicit loopback IP when caddy mode is enabled")
		}
		switch s.normalizedCaddyTLSMode() {
		case caddyTLSModeOff, caddyTLSModeInternal:
		case caddyTLSModePublicOnDemand:
			if _, err := s.normalizedCaddyTLSAskURL(); err != nil {
				return err
			}
		case caddyTLSModeSharedOnly:
			if !s.caddySharedTLSEnabled() {
				return fmt.Errorf("shared-only TLS requires shared certificate synchronization and a data directory")
			}
		default:
			return fmt.Errorf("FUGUE_EDGE_CADDY_TLS_MODE must be off, internal, public-on-demand, or shared-only")
		}
		if staticTLSCertFile != "" && s.normalizedCaddyTLSMode() == caddyTLSModeOff {
			return fmt.Errorf("FUGUE_EDGE_CADDY_STATIC_TLS_CERT_FILE requires FUGUE_EDGE_CADDY_TLS_MODE to be internal or public-on-demand")
		}
		if _, err := s.caddyAdminEndpoint("/load"); err != nil {
			return err
		}
	} else if staticTLSCertFile != "" {
		return fmt.Errorf("FUGUE_EDGE_CADDY_STATIC_TLS_CERT_FILE requires FUGUE_EDGE_CADDY_ENABLED=true")
	}
	return nil
}

// An explicitly fenced neutral worker reports through its cell inventory and
// Pod-bound platform consumer identity. It must not acquire the legacy Edge's
// token or overwrite that physical Edge's current serving projection.
func (s *Service) hasIndependentCellIdentity() bool {
	return s.Config.EdgeHeartbeatFenced &&
		platformcontrol.ConsumerAuthorityID(s.Config.EdgeGroupID) == s.Config.EdgeGroupID && s.Config.EdgeGroupID != "" &&
		s.edgeControlRouteSourceEnabled() && s.InventoryProducer.enabled() &&
		filepath.IsAbs(s.PlatformTokenFile) && filepath.Clean(s.PlatformTokenFile) == s.PlatformTokenFile &&
		strings.TrimSpace(s.Config.EdgeDesiredStateURL) == "" &&
		!strings.EqualFold(strings.TrimSpace(s.Config.WorkloadMode), model.EdgeWorkloadModeDynamic)
}

func edgeProxyListenAddrIsLoopback(raw string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(raw))
	if err != nil {
		return false
	}
	ip := net.ParseIP(strings.TrimSpace(host))
	return ip != nil && ip.IsLoopback()
}

func (s *Service) routeAllowedForThisEdge(route model.EdgeRouteBinding) bool {
	// Edge group IDs steer DNS and telemetry. They are not a data-plane
	// authorization boundary; every edge should be able to serve every
	// edge-enabled public route when traffic lands there.
	return model.EdgeRoutePolicyAllowsTraffic(route.RoutePolicy)
}

// routeWarmupAllowedForThisEdge limits active TLS/cache warmup to routes that
// this edge can actually receive from the current DNS answer set. Serving
// routes remain intentionally broader (see routeAllowedForThisEdge), but an
// on-demand ACME handshake started on an edge that is absent from DNS cannot
// complete: the CA reaches a different edge which has no pending challenge.
func (s *Service) routeWarmupAllowedForThisEdge(route model.EdgeRouteBinding) bool {
	if s == nil || !s.routeAllowedForThisEdge(route) {
		return false
	}
	currentEdgeGroup := strings.TrimSpace(s.Config.EdgeGroupID)
	if currentEdgeGroup == "" {
		return true
	}
	// Legacy/global bindings without an edge-group are answerable everywhere.
	if strings.TrimSpace(route.EdgeGroupID) == "" && strings.TrimSpace(route.FallbackEdgeGroupID) == "" {
		return true
	}
	return routeMatchesCurrentEdgeGroup(route, currentEdgeGroup)
}

func routeMatchesCurrentEdgeGroup(route model.EdgeRouteBinding, edgeGroupID string) bool {
	edgeGroupID = strings.TrimSpace(edgeGroupID)
	if edgeGroupID == "" {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(route.EdgeGroupID), edgeGroupID) ||
		strings.EqualFold(strings.TrimSpace(route.FallbackEdgeGroupID), edgeGroupID)
}

func (s *Service) writeCache(cached cacheFile) error {
	path := strings.TrimSpace(s.Config.CachePath)
	if path == "" {
		return nil
	}
	data, err := json.Marshal(cached)
	if err != nil {
		s.recordCacheWrite("error")
		return fmt.Errorf("marshal edge route cache: %w", err)
	}
	s.preservePreviousCache(path)
	if err := lkgcache.WriteCurrent(path, edgeCacheGeneration(cached.Bundle), data, s.cacheArchiveLimit()); err != nil {
		s.recordCacheWrite("error")
		return fmt.Errorf("replace edge route cache: %w", err)
	}
	s.recordCacheWrite("success")
	s.recordEdgeLKGWriteWAL(cached)
	return nil
}

func (s *Service) LoadPreviousCache() error {
	cachePath := strings.TrimSpace(s.Config.CachePath)
	if cachePath == "" {
		return fmt.Errorf("previous edge route cache path is not configured")
	}
	candidates := lkgcache.FallbackCandidates(cachePath)
	if len(candidates) == 0 {
		s.recordCacheLoad("miss")
		return os.ErrNotExist
	}
	var lastErr error
	for _, candidate := range candidates {
		var cached cacheFile
		if err := json.Unmarshal(candidate.Data, &cached); err != nil {
			lastErr = fmt.Errorf("decode previous edge route cache %s: %w", candidate.Path, err)
			s.recordCacheLoad("error")
			continue
		}
		if cached.Bundle.Version == "" {
			lastErr = fmt.Errorf("previous edge route cache %s missing bundle version", candidate.Path)
			s.recordCacheLoad("error")
			continue
		}
		now := time.Now().UTC()
		if err := s.verifyCachedBundle(cached, now); err != nil {
			if fallbackErr := s.verifyCachedBundleForServing(cached, now); fallbackErr != nil {
				lastErr = fmt.Errorf("verify previous edge route cache %s: %w", candidate.Path, err)
				s.recordCacheLoad("error")
				continue
			}
		}
		if err := s.validateCachedRouteSource(cached); err != nil {
			lastErr = fmt.Errorf("verify previous edge route cache source %s: %w", candidate.Path, err)
			s.recordCacheLoad("error")
			continue
		}
		s.recordCacheLoaded(cached)
		s.recordCacheLoad("success")
		s.recordEdgeServeLKGWAL("load_previous_cache", nil)
		if s.Logger != nil {
			s.Logger.Printf("edge route previous cache loaded; version=%s etag=%s path=%s", cached.Bundle.Version, cached.ETag, candidate.Path)
		}
		return nil
	}
	if lastErr == nil {
		lastErr = os.ErrNotExist
	}
	return lastErr
}

func (s *Service) preservePreviousCache(path string) {
	err := lkgcache.PreservePrevious(path, func(data []byte) bool {
		var cached cacheFile
		if err := json.Unmarshal(data, &cached); err != nil || cached.Bundle.Version == "" {
			return false
		}
		return s.verifyCachedBundle(cached, time.Now().UTC()) == nil && s.validateCachedRouteSource(cached) == nil
	})
	if err != nil && !os.IsNotExist(err) && s.Logger != nil {
		s.Logger.Printf("preserve previous edge route cache failed: %v", err)
	}
}

func (s *Service) verifyBundle(bundle model.EdgeRouteBundle, now time.Time) error {
	scope := platformcontrol.ConfiguredConsumerScope(s.Config.PlatformScopeKey)
	if platformcontrol.ValidateConsumerScope(scope, s.Config.EdgeGroupID) != nil ||
		(bundle.TrafficRelease != nil && bundle.TrafficRelease.ScopeKey != scope) ||
		(scope != "global" && bundle.TrafficRelease == nil) {
		return fmt.Errorf("edge route bundle belongs to another configured scope")
	}
	keyring := bundleauth.NewKeyring(
		s.Config.BundleSigningKey,
		s.Config.BundleSigningKeyID,
		s.Config.BundleSigningPreviousKey,
		s.Config.BundleSigningPreviousKeyID,
		s.Config.BundleRevokedKeyIDs,
	)
	if s.edgeControlRouteSourceEnabled() {
		if strings.TrimSpace(bundle.EdgeGroupID) != strings.TrimSpace(s.Config.EdgeGroupID) || bundle.Issuer != "fugue-edge-control" {
			return fmt.Errorf("edge-control route bundle group or issuer is invalid")
		}
		if s.gateway != nil && s.gateway.projection != nil {
			return s.gateway.projection.verify(bundle, s.Config.EdgeID, now)
		}
		var err error
		keyring, err = loadEdgeRouteVerifierKeyring(s.RouteBundleSource.VerifierKeyringFile, s.Config.EdgeGroupID)
		if err != nil {
			return err
		}
		defer func() {
			zeroString(&keyring.PrimaryKey)
			zeroString(&keyring.PreviousKey)
		}()
	}
	if err := bundleauth.VerifyEdgeRouteBundleWithKeyring(bundle, keyring, now); err != nil {
		return err
	}
	if strings.TrimSpace(bundle.Version) == "" {
		return fmt.Errorf("edge route bundle version is required")
	}
	return nil
}

func (s *Service) verifyCachedBundle(cached cacheFile, now time.Time) error {
	verifyAt, err := staleBundleVerificationTime(cached.Bundle.ValidUntil, now, s.Config.MaxStale)
	if err != nil {
		return err
	}
	return s.verifyBundle(cached.Bundle, verifyAt)
}

func staleBundleVerificationTime(validUntil, now time.Time, maxStale time.Duration) (time.Time, error) {
	if validUntil.IsZero() || now.IsZero() || !now.After(validUntil) {
		return now, nil
	}
	if maxStale <= 0 || now.Sub(validUntil) > maxStale {
		return now, bundleauth.ErrExpiredBundle
	}
	return validUntil.Add(-time.Nanosecond), nil
}

func (s *Service) cacheArchiveLimit() int {
	if s.Config.CacheArchiveLimit <= 0 {
		return 5
	}
	return s.Config.CacheArchiveLimit
}

func edgeCacheGeneration(bundle model.EdgeRouteBundle) string {
	return firstNonEmpty(bundle.Generation, bundle.Version)
}

func (s *Service) recordCacheLoaded(cached cacheFile) {
	bundle := cached.Bundle
	publication := routePublicationFromCache(cached)
	index := buildEdgeRouteIndex(bundle, s.Config.EdgeGroupID, publication)
	s.mu.Lock()
	s.bundle = &bundle
	s.attachHostedRoutes(index, bundle)
	s.routeIndex.Store(index)
	s.routeHealthMode = edgeRouteHealthCurrent
	s.routePublication = publication
	s.etag = strings.TrimSpace(cached.ETag)
	if s.etag == "" {
		s.etag = quoteETag(bundle.Version)
	}
	s.snapshot = s.statusForBundleLocked(bundle, cached.CachedAt, nil, true)
	s.mu.Unlock()
	s.reconcileEdgeProxyTransports(bundle)
}

func (s *Service) recordCacheCorruptGeneration(generation string) {
	generation = strings.TrimSpace(generation)
	if generation == "" {
		generation = "unknown"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot.CacheCorruptGeneration = generation
}

func (s *Service) recordSyncSuccess(bundle model.EdgeRouteBundle, etag string, now time.Time, stale bool) {
	s.recordSyncSuccessWithPublication(bundle, etag, now, stale, routePublicationMetadata{})
}

func (s *Service) recordSyncSuccessWithPublication(bundle model.EdgeRouteBundle, etag string, now time.Time, stale bool, publication routePublicationMetadata) {
	index := buildEdgeRouteIndex(bundle, s.Config.EdgeGroupID, publication)
	s.mu.Lock()
	if s.gateway != nil && s.gateway.projection != nil {
		index.gatewayPredecessor = gatewayPredecessor(s.routePublication, s.bundle, publication, bundle)
	}
	s.bundle = &bundle
	s.attachHostedRoutes(index, bundle)
	s.routeIndex.Store(index)
	s.routeHealthMode = edgeRouteHealthCurrent
	s.routePublication = publication
	s.etag = strings.TrimSpace(etag)
	s.snapshot = s.statusForBundleLocked(bundle, now, &now, stale)
	s.mu.Unlock()
	s.reconcileEdgeProxyTransports(bundle)
}

func (s *Service) recordNotModified(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bundle == nil {
		err := fmt.Errorf("edge routes returned 304 without a cached bundle")
		s.snapshot.LastSyncAt = &now
		s.snapshot.LastError = err.Error()
		s.snapshot.Status = "unhealthy"
		s.snapshot.Healthy = false
		return
	}
	bundle := *s.bundle
	s.routeHealthMode = edgeRouteHealthCurrent
	s.snapshot = s.statusForBundleLocked(bundle, now, &now, false)
}

func (s *Service) recordNoCandidate(now time.Time) {
	s.mu.Lock()
	standby := s.routeHealthMode != edgeRouteHealthStandbyWithoutCandidate
	defer func() {
		s.mu.Unlock()
		if standby {
			// Keep the signed bundle, TLS state and in-flight connections.
			// Retired origins need no idle connection pool until reactivation.
			s.closeEdgeProxyTransports()
		}
	}()
	if s.bundle == nil {
		// An empty candidate before the first successful sync is benign, but it
		// must not make the slot ready because there is no LKG to serve yet.
		s.snapshot.LastSyncAt = &now
		s.snapshot.LastError = ""
		s.snapshot.Status = "unhealthy"
		s.snapshot.Healthy = false
		s.routeHealthMode = edgeRouteHealthStandbyWithoutCandidate
		return
	}
	bundle := *s.bundle
	s.routeHealthMode = edgeRouteHealthStandbyWithoutCandidate
	s.snapshot = s.statusForBundleAtLocked(bundle, now, &now, false, now)
}

func (s *Service) recordSyncError(err error) {
	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	message := s.redact(err.Error())
	if s.bundle != nil {
		lastSuccessAt := s.snapshot.LastSuccessAt
		failureClass := s.snapshot.FailureClass
		s.routeHealthMode = edgeRouteHealthSyncFailed
		s.snapshot = s.statusForBundleAtLocked(*s.bundle, now, lastSuccessAt, true, now)
		s.snapshot.LastError = message
		if errors.Is(err, bundleauth.ErrInvalidSignature) || errors.Is(err, bundleauth.ErrMissingSignature) {
			s.snapshot.FailureClass = model.EdgeInstanceFailureSignatureInvalid
		} else {
			s.snapshot.FailureClass = failureClass
		}
		return
	}
	s.snapshot.LastSyncAt = &now
	s.snapshot.LastError = message
	s.snapshot.Status = "unhealthy"
	s.snapshot.Healthy = false
	if errors.Is(err, bundleauth.ErrInvalidSignature) || errors.Is(err, bundleauth.ErrMissingSignature) {
		s.snapshot.FailureClass = model.EdgeInstanceFailureSignatureInvalid
	}
	s.decorateCaddyStatusLocked(&s.snapshot)
}

func (s *Service) recordSyncAttempt(result string, duration time.Duration) {
	if duration < 0 {
		duration = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch result {
	case "success":
		s.metrics.BundleSyncSuccess++
	case "not_modified":
		s.metrics.BundleSyncNotModified++
	default:
		s.metrics.BundleSyncError++
	}
	s.metrics.LastSyncDuration = duration
}

func (s *Service) recordCacheWrite(result string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch result {
	case "success":
		s.metrics.CacheWriteSuccess++
	default:
		s.metrics.CacheWriteError++
	}
}

func (s *Service) recordCacheLoad(result string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch result {
	case "success":
		s.metrics.CacheLoadSuccess++
	case "miss":
		s.metrics.CacheLoadMiss++
	default:
		s.metrics.CacheLoadError++
	}
}

func (s *Service) recordCaddyApply(bundleVersion string, routeCount int, configSignature string, err error) {
	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.metrics.CaddyConfigError++
		s.metrics.CaddyLastError = s.redact(err.Error())
		s.snapshot.CaddyLastError = s.metrics.CaddyLastError
		s.snapshot.Status = "caddy-error"
		s.snapshot.Healthy = false
		return
	}
	s.metrics.CaddyConfigSuccess++
	s.metrics.CaddyAppliedVersion = strings.TrimSpace(bundleVersion)
	s.metrics.CaddyAppliedSignature = strings.TrimSpace(configSignature)
	s.metrics.CaddyRouteCount = routeCount
	s.metrics.CaddyLastApplyAt = &now
	s.metrics.CaddyLastError = ""
	s.snapshot.CaddyEnabled = s.Config.CaddyEnabled
	s.snapshot.CaddyListenAddr = strings.TrimSpace(s.Config.CaddyListenAddr)
	s.snapshot.CaddyTLSMode = s.normalizedCaddyTLSMode()
	s.snapshot.CaddyAppliedVersion = s.metrics.CaddyAppliedVersion
	s.snapshot.CaddyLastApplyAt = &now
	s.snapshot.CaddyLastError = ""
	if s.snapshot.Status == "caddy-error" {
		if s.bundle == nil {
			s.snapshot.Status = "unhealthy"
			s.snapshot.Healthy = false
		} else {
			lastSyncAt := now
			if s.snapshot.LastSyncAt != nil {
				lastSyncAt = *s.snapshot.LastSyncAt
			}
			lastSuccessAt := s.snapshot.LastSuccessAt
			lastError := s.snapshot.LastError
			failureClass := s.snapshot.FailureClass
			s.snapshot = s.statusForBundleAtLocked(*s.bundle, lastSyncAt, lastSuccessAt, s.snapshot.StaleCache, now)
			s.snapshot.LastError = lastError
			s.snapshot.FailureClass = failureClass
		}
	}
}

func (s *Service) needsCaddyWarmup(signature string) bool {
	signature = strings.TrimSpace(signature)
	if signature == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.TrimSpace(s.metrics.CaddyWarmupSignature) != signature {
		return true
	}
	if strings.TrimSpace(s.metrics.CaddyWarmupLastError) != "" {
		return true
	}
	if s.metrics.CaddyWarmupAt == nil {
		return true
	}
	return s.caddySharedTLSEnabled() && time.Since(*s.metrics.CaddyWarmupAt) >= caddySharedTLSRefreshInterval
}

func (s *Service) recordCaddyWarmup(signature, host string, duration time.Duration, err error) {
	if duration < 0 {
		duration = 0
	}
	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.metrics.CaddyWarmupSignature = strings.TrimSpace(signature)
	s.metrics.CaddyWarmupHost = strings.TrimSpace(host)
	s.metrics.CaddyWarmupDuration = duration
	s.metrics.CaddyWarmupAt = &now
	if err != nil {
		s.metrics.CaddyWarmupError++
		s.metrics.CaddyWarmupLastError = s.redact(err.Error())
		return
	}
	s.metrics.CaddyWarmupSuccess++
	s.metrics.CaddyWarmupLastError = ""
}

func (s *Service) recordCaddyEquivalentVersion(bundleVersion, configSignature string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.TrimSpace(s.metrics.CaddyAppliedSignature) != strings.TrimSpace(configSignature) || strings.TrimSpace(s.metrics.CaddyLastError) != "" {
		return
	}
	s.metrics.CaddyAppliedVersion = strings.TrimSpace(bundleVersion)
	s.snapshot.CaddyAppliedVersion = s.metrics.CaddyAppliedVersion
}

func businessHTTPSRequest(r *http.Request) bool {
	if r.Header.Get("X-Fugue-Route-Probe") != "" || r.Header.Get("X-Fugue-Route-Probe-Nonce") != "" {
		return false
	}
	if r.TLS != nil {
		return true
	}
	// The local reverse proxy terminates TLS before forwarding to the worker.
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	return err == nil && net.ParseIP(host).IsLoopback() && r.Header.Get("X-Forwarded-Proto") == "https"
}

func (s *Service) recordBusinessSuccess(obs edgeProxyObservation, started time.Time) {
	if !obs.Proxied || obs.StatusCode < 200 || obs.StatusCode >= 300 || obs.HealthProbe || obs.InternalWarmup ||
		obs.HealthProbeID != "" || obs.HealthProbeSource != "" || obs.HealthProbeTargetIP != "" || obs.CacheWarmupID != "" || obs.ClientCanceled ||
		obs.OriginResponseBodyErrorKind != "" || obs.ResponseWriteErrorKind != "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if started.After(s.lastBusinessSuccess) {
		s.lastBusinessSuccess = started.UTC()
	}
}

func (s *Service) recordProxyObservation(observed edgeProxyObservation) {
	if observed.StatusCode == 0 {
		observed.StatusCode = http.StatusOK
	}
	if observed.TTFB <= 0 {
		observed.TTFB = observed.Duration
	}
	if observed.Upstream <= 0 && observed.Proxied {
		observed.Upstream = observed.Duration
	}
	key := routeMetricKey{
		Hostname:      firstNonEmpty(strings.TrimSpace(observed.Route.Hostname), observed.Host),
		PathPrefix:    model.NormalizeAppRoutePathPrefix(observed.Route.PathPrefix),
		Method:        strings.ToUpper(strings.TrimSpace(observed.Method)),
		AppID:         strings.TrimSpace(observed.Route.AppID),
		RouteKind:     strings.TrimSpace(observed.Route.RouteKind),
		ClientCountry: strings.ToLower(strings.TrimSpace(observed.ClientCountry)),
		ClientRegion:  strings.TrimSpace(observed.ClientRegion),
		ClientASN:     strings.TrimSpace(observed.ClientASN),
	}
	statusKey := routeStatusMetricKey{RouteMetricKey: key, StatusCode: observed.StatusCode}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.metrics.RouteRequests == nil {
		s.metrics.RouteRequests = make(map[routeMetricKey]uint64)
	}
	if s.metrics.RouteStatuses == nil {
		s.metrics.RouteStatuses = make(map[routeStatusMetricKey]uint64)
	}
	if s.metrics.performanceRoutes == nil {
		s.metrics.performanceRoutes = make(map[routeMetricKey]performanceRoute)
	}
	count := s.metrics.RouteRequests[key]
	route := s.metrics.performanceRoutes[key]
	route.generation.observe(strings.TrimSpace(observed.Route.RouteGeneration), count)
	runtimeGroup := firstNonEmpty(observed.Route.RuntimeEdgeGroupID, observed.Route.RuntimeEdgeGroup, observed.Route.EdgeGroupID)
	route.region.observe(edgeGroupRegion(runtimeGroup), count)
	s.metrics.performanceRoutes[key] = route
	s.metrics.proxyObservations++
	s.metrics.RouteRequests[key]++
	s.metrics.RouteStatuses[statusKey]++
	if s.metrics.PlatformReleaseRequests == nil {
		s.metrics.PlatformReleaseRequests = make(map[platformReleaseMetricKey]uint64)
	}
	platformKey := platformReleaseMetricKey{
		Group:              firstNonEmpty(strings.TrimSpace(observed.Route.EdgeGroupID), strings.TrimSpace(s.Config.EdgeGroupID)),
		Slot:               strings.TrimSpace(s.Config.EdgeSlot),
		ReleaseEpoch:       strings.TrimSpace(s.Config.EdgeReleaseEpoch),
		StatusClass:        edgeStatusClass(observed.StatusCode),
		PlatformErrorClass: edgePlatformErrorClass(observed),
	}
	s.metrics.PlatformReleaseRequests[platformKey]++
	if observed.FallbackHit {
		if s.metrics.RouteFallbackHits == nil {
			s.metrics.RouteFallbackHits = make(map[routeMetricKey]uint64)
		}
		s.metrics.RouteFallbackHits[key]++
	}
	if strings.TrimSpace(observed.UpstreamError) != "" && !observed.ClientCanceled {
		if s.metrics.RouteUpstreamErrors == nil {
			s.metrics.RouteUpstreamErrors = make(map[routeMetricKey]uint64)
		}
		s.metrics.RouteUpstreamErrors[key]++
	}
	if observed.ClientCanceled {
		if s.metrics.RouteClientCancelCount == nil {
			s.metrics.RouteClientCancelCount = make(map[routeMetricKey]uint64)
		}
		s.metrics.RouteClientCancelCount[key]++
	}
	result := edgeProxyObservationResult(observed)
	if observed.WebSocket {
		if s.metrics.RouteWebSocketResults == nil {
			s.metrics.RouteWebSocketResults = make(map[routeResultMetricKey]uint64)
		}
		s.metrics.RouteWebSocketResults[routeResultMetricKey{RouteMetricKey: key, Result: result}]++
	}
	if observed.SSE {
		if s.metrics.RouteSSEResults == nil {
			s.metrics.RouteSSEResults = make(map[routeResultMetricKey]uint64)
		}
		s.metrics.RouteSSEResults[routeResultMetricKey{RouteMetricKey: key, Result: result}]++
	}
	if observed.Streaming {
		if s.metrics.RouteStreamingResults == nil {
			s.metrics.RouteStreamingResults = make(map[routeResultMetricKey]uint64)
		}
		s.metrics.RouteStreamingResults[routeResultMetricKey{RouteMetricKey: key, Result: result}]++
	}
	if observed.Upload {
		if s.metrics.RouteUploadRequests == nil {
			s.metrics.RouteUploadRequests = make(map[routeMetricKey]uint64)
		}
		s.metrics.RouteUploadRequests[key]++
	}
	if observed.RequestBodyBuffered {
		if s.metrics.RouteBodyRequestBytes == nil {
			s.metrics.RouteBodyRequestBytes = make(map[routeMetricKey]uint64)
		}
		if s.metrics.RouteBodyReadBytes == nil {
			s.metrics.RouteBodyReadBytes = make(map[routeMetricKey]uint64)
		}
		if observed.RequestBytes > 0 {
			s.metrics.RouteBodyRequestBytes[key] += uint64(observed.RequestBytes)
		}
		if observed.RequestBodyReadBytes > 0 {
			s.metrics.RouteBodyReadBytes[key] += uint64(observed.RequestBodyReadBytes)
		}
		if observed.RequestBytes > 0 && observed.RequestBodyReadBytes < observed.RequestBytes {
			if s.metrics.RouteBodyIncompleteCount == nil {
				s.metrics.RouteBodyIncompleteCount = make(map[routeMetricKey]uint64)
			}
			s.metrics.RouteBodyIncompleteCount[key]++
		}
		if strings.TrimSpace(observed.RequestBodyReadError) != "" || strings.TrimSpace(observed.RequestBodyBufferError) != "" {
			if s.metrics.RouteBodyReadErrorCount == nil {
				s.metrics.RouteBodyReadErrorCount = make(map[routeMetricKey]uint64)
			}
			s.metrics.RouteBodyReadErrorCount[key]++
		}
		if s.metrics.RouteBodyReadCount == nil {
			s.metrics.RouteBodyReadCount = make(map[routeMetricKey]uint64)
		}
		if s.metrics.RouteBodyReadSum == nil {
			s.metrics.RouteBodyReadSum = make(map[routeMetricKey]float64)
		}
		s.metrics.RouteBodyReadCount[key]++
		s.metrics.RouteBodyReadSum[key] += durationSeconds(observed.BodyReadBlock)
		if s.metrics.RouteBodyWriteCount == nil {
			s.metrics.RouteBodyWriteCount = make(map[routeMetricKey]uint64)
		}
		if s.metrics.RouteBodyWriteSum == nil {
			s.metrics.RouteBodyWriteSum = make(map[routeMetricKey]float64)
		}
		s.metrics.RouteBodyWriteCount[key]++
		s.metrics.RouteBodyWriteSum[key] += durationSeconds(observed.FileWrite)
		if observed.AvgBPS > 0 {
			if s.metrics.RouteBodyThroughputCount == nil {
				s.metrics.RouteBodyThroughputCount = make(map[routeMetricKey]uint64)
			}
			if s.metrics.RouteBodyThroughputSum == nil {
				s.metrics.RouteBodyThroughputSum = make(map[routeMetricKey]float64)
			}
			s.metrics.RouteBodyThroughputCount[key]++
			s.metrics.RouteBodyThroughputSum[key] += float64(observed.AvgBPS)
		}
		if observed.MinWindowBPS > 0 {
			if s.metrics.RouteBodyMinThroughputCount == nil {
				s.metrics.RouteBodyMinThroughputCount = make(map[routeMetricKey]uint64)
			}
			if s.metrics.RouteBodyMinThroughputSum == nil {
				s.metrics.RouteBodyMinThroughputSum = make(map[routeMetricKey]float64)
			}
			s.metrics.RouteBodyMinThroughputCount[key]++
			s.metrics.RouteBodyMinThroughputSum[key] += float64(observed.MinWindowBPS)
		}
		if observed.MaxReadGap > 0 {
			if s.metrics.RouteBodyMaxReadGapCount == nil {
				s.metrics.RouteBodyMaxReadGapCount = make(map[routeMetricKey]uint64)
			}
			if s.metrics.RouteBodyMaxReadGapSum == nil {
				s.metrics.RouteBodyMaxReadGapSum = make(map[routeMetricKey]float64)
			}
			s.metrics.RouteBodyMaxReadGapCount[key]++
			s.metrics.RouteBodyMaxReadGapSum[key] += durationSeconds(observed.MaxReadGap)
		}
	}
	if s.metrics.RouteDurationCount == nil {
		s.metrics.RouteDurationCount = make(map[routeMetricKey]uint64)
	}
	if s.metrics.RouteDurationSum == nil {
		s.metrics.RouteDurationSum = make(map[routeMetricKey]float64)
	}
	s.metrics.RouteDurationCount[key]++
	s.metrics.RouteDurationSum[key] += durationSeconds(observed.Duration)
	if observed.CacheLookup > 0 {
		if s.metrics.RouteCacheLookupCount == nil {
			s.metrics.RouteCacheLookupCount = make(map[routeMetricKey]uint64)
		}
		if s.metrics.RouteCacheLookupSum == nil {
			s.metrics.RouteCacheLookupSum = make(map[routeMetricKey]float64)
		}
		s.metrics.RouteCacheLookupCount[key]++
		s.metrics.RouteCacheLookupSum[key] += durationSeconds(observed.CacheLookup)
	}
	if observed.OriginDNS > 0 {
		if s.metrics.RouteOriginDNSCount == nil {
			s.metrics.RouteOriginDNSCount = make(map[routeMetricKey]uint64)
		}
		if s.metrics.RouteOriginDNSSum == nil {
			s.metrics.RouteOriginDNSSum = make(map[routeMetricKey]float64)
		}
		s.metrics.RouteOriginDNSCount[key]++
		s.metrics.RouteOriginDNSSum[key] += durationSeconds(observed.OriginDNS)
	}
	if observed.Proxied {
		if s.metrics.RouteLatencyCount == nil {
			s.metrics.RouteLatencyCount = make(map[routeMetricKey]uint64)
		}
		if s.metrics.RouteLatencySum == nil {
			s.metrics.RouteLatencySum = make(map[routeMetricKey]float64)
		}
		s.metrics.RouteLatencyCount[key]++
		s.metrics.RouteLatencySum[key] += durationSeconds(observed.Upstream)
		if s.metrics.RouteTTFBCount == nil {
			s.metrics.RouteTTFBCount = make(map[routeMetricKey]uint64)
		}
		if s.metrics.RouteTTFBSum == nil {
			s.metrics.RouteTTFBSum = make(map[routeMetricKey]float64)
		}
		s.metrics.RouteTTFBCount[key]++
		s.metrics.RouteTTFBSum[key] += durationSeconds(observed.TTFB)
	}
	if observed.OriginConnect > 0 {
		if s.metrics.RouteOriginConnCount == nil {
			s.metrics.RouteOriginConnCount = make(map[routeMetricKey]uint64)
		}
		if s.metrics.RouteOriginConnSum == nil {
			s.metrics.RouteOriginConnSum = make(map[routeMetricKey]float64)
		}
		s.metrics.RouteOriginConnCount[key]++
		s.metrics.RouteOriginConnSum[key] += durationSeconds(observed.OriginConnect)
	}
	if observed.OriginRequestWrite > 0 {
		if s.metrics.RouteOriginWriteCount == nil {
			s.metrics.RouteOriginWriteCount = make(map[routeMetricKey]uint64)
		}
		if s.metrics.RouteOriginWriteSum == nil {
			s.metrics.RouteOriginWriteSum = make(map[routeMetricKey]float64)
		}
		s.metrics.RouteOriginWriteCount[key]++
		s.metrics.RouteOriginWriteSum[key] += durationSeconds(observed.OriginRequestWrite)
	}
	if wait := originResponseHeaderWait(observed); wait > 0 {
		if s.metrics.RouteOriginWaitCount == nil {
			s.metrics.RouteOriginWaitCount = make(map[routeMetricKey]uint64)
		}
		if s.metrics.RouteOriginWaitSum == nil {
			s.metrics.RouteOriginWaitSum = make(map[routeMetricKey]float64)
		}
		s.metrics.RouteOriginWaitCount[key]++
		s.metrics.RouteOriginWaitSum[key] += durationSeconds(wait)
	}
	if observed.OriginTTFB > 0 {
		if s.metrics.RouteOriginTTFBCount == nil {
			s.metrics.RouteOriginTTFBCount = make(map[routeMetricKey]uint64)
		}
		if s.metrics.RouteOriginTTFBSum == nil {
			s.metrics.RouteOriginTTFBSum = make(map[routeMetricKey]float64)
		}
		s.metrics.RouteOriginTTFBCount[key]++
		s.metrics.RouteOriginTTFBSum[key] += durationSeconds(observed.OriginTTFB)
	}
	if observed.OriginTotal > 0 {
		if s.metrics.RouteOriginTotalCount == nil {
			s.metrics.RouteOriginTotalCount = make(map[routeMetricKey]uint64)
		}
		if s.metrics.RouteOriginTotalSum == nil {
			s.metrics.RouteOriginTotalSum = make(map[routeMetricKey]float64)
		}
		s.metrics.RouteOriginTotalCount[key]++
		s.metrics.RouteOriginTotalSum[key] += durationSeconds(observed.OriginTotal)
	}
	if observed.ResponseWrite > 0 {
		if s.metrics.RouteWriteCount == nil {
			s.metrics.RouteWriteCount = make(map[routeMetricKey]uint64)
		}
		if s.metrics.RouteWriteSum == nil {
			s.metrics.RouteWriteSum = make(map[routeMetricKey]float64)
		}
		s.metrics.RouteWriteCount[key]++
		s.metrics.RouteWriteSum[key] += durationSeconds(observed.ResponseWrite)
	}
	if observed.ResponseBytes > 0 {
		if s.metrics.RouteResponseBytes == nil {
			s.metrics.RouteResponseBytes = make(map[routeMetricKey]uint64)
		}
		s.metrics.RouteResponseBytes[key] += uint64(observed.ResponseBytes)
	}
	if s.metrics.RouteCacheStatus == nil {
		s.metrics.RouteCacheStatus = make(map[routeCacheMetricKey]uint64)
	}
	s.metrics.RouteCacheStatus[routeCacheMetricKey{
		RouteMetricKey: key,
		CacheStatus:    firstNonEmpty(strings.TrimSpace(observed.CacheStatus), "bypass"),
		CachePolicyID:  strings.TrimSpace(observed.CachePolicyID),
		AssetClass:     strings.TrimSpace(observed.AssetClass),
	}]++
}

func edgeProxyObservationResult(observed edgeProxyObservation) string {
	if observed.ClientCanceled {
		return "client_closed"
	}
	if observed.ResponseWriteErrorKind != "" {
		return "error"
	}
	if strings.TrimSpace(observed.UpstreamError) != "" {
		return "error"
	}
	if observed.StatusCode >= 200 && observed.StatusCode < 400 {
		return "success"
	}
	if observed.WebSocket && observed.StatusCode == http.StatusSwitchingProtocols {
		return "success"
	}
	return "error"
}

func (s *Service) statusForBundleLocked(bundle model.EdgeRouteBundle, syncAt time.Time, successAt *time.Time, stale bool) Status {
	return s.statusForBundleAtLocked(bundle, syncAt, successAt, stale, time.Now().UTC())
}

func (s *Service) statusForBundleAtLocked(bundle model.EdgeRouteBundle, syncAt time.Time, successAt *time.Time, stale bool, now time.Time) Status {
	// Inventory producer evidence is updated by its independent heartbeat loop.
	// Route syncs also rebuild the status snapshot, so carry that evidence across
	// a sync instead of making the declarative release health window observe a
	// false heartbeat gap between the two intervals.
	previousInventoryActive := s.snapshot.InventoryProducerActive
	previousInventoryAt := s.snapshot.InventoryHeartbeatAt
	previousInventoryGeneration := s.snapshot.InventoryHeartbeatGeneration
	previousInventoryError := s.snapshot.InventoryHeartbeatError
	validUntil := bundle.ValidUntil
	decision := evaluateEdgeRouteHealth(edgeRouteHealthInput{
		BundlePresent: true,
		ValidUntil:    validUntil,
		Now:           now,
		MaxStale:      s.Config.MaxStale,
		Stale:         stale,
		Mode:          s.routeHealthMode,
	})
	generation := edgeCacheGeneration(bundle)
	out := Status{
		Status:                       decision.Status,
		Healthy:                      decision.Ready,
		EdgeID:                       strings.TrimSpace(s.Config.EdgeID),
		EdgeGroupID:                  strings.TrimSpace(s.Config.EdgeGroupID),
		BundleVersion:                bundle.Version,
		RouteBundleSource:            s.routePublication.Source,
		PublicationSequence:          s.routePublication.PublicationSequence,
		RecoveryEpoch:                s.routePublication.RecoveryEpoch,
		CandidateBundleLoaded:        s.routePublication.Candidate,
		CandidateRecordDigest:        s.routePublication.CandidateRecord,
		CandidateReleaseRecordDigest: s.routePublication.ReleaseRecord,
		CandidateWorkerSlot:          s.routePublication.WorkerSlot,
		ServingGeneration:            generation,
		LKGGeneration:                generation,
		LastGoodGeneration:           generation,
		RouteCount:                   len(bundle.Routes),
		TLSAllowlistCount:            len(bundle.TLSAllowlist),
		LastSyncAt:                   &syncAt,
		LastSuccessAt:                successAt,
		DegradedReason:               decision.DegradedReason,
		StaleCache:                   decision.Stale,
		MaxStaleExceeded:             decision.MaxStaleExceeded,
		CachePath:                    strings.TrimSpace(s.Config.CachePath),
	}
	if !validUntil.IsZero() {
		out.BundleValidUntil = &validUntil
	}
	out.InventoryProducerActive = previousInventoryActive
	out.InventoryHeartbeatAt = previousInventoryAt
	out.InventoryHeartbeatGeneration = previousInventoryGeneration
	out.InventoryHeartbeatError = previousInventoryError
	s.decorateCaddyStatusLocked(&out)
	return out
}

func (s *Service) decorateCaddyStatusLocked(out *Status) {
	out.CaddyEnabled = s.Config.CaddyEnabled
	if !s.Config.CaddyEnabled {
		return
	}
	out.CaddyListenAddr = strings.TrimSpace(s.Config.CaddyListenAddr)
	out.CaddyTLSMode = s.normalizedCaddyTLSMode()
	out.CaddyAppliedVersion = strings.TrimSpace(s.metrics.CaddyAppliedVersion)
	out.CaddyLastApplyAt = s.metrics.CaddyLastApplyAt
	out.CaddyLastError = strings.TrimSpace(s.metrics.CaddyLastError)
	if out.CaddyLastError != "" {
		if strings.TrimSpace(out.CaddyAppliedVersion) != "" {
			out.Status = "caddy-degraded"
			out.DegradedReason = "caddy reload failed; last applied config retained"
			return
		}
		out.Status = "caddy-error"
		out.Healthy = false
	}
}

func (s *Service) metricSnapshot() metricSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.metricSnapshotLocked()
}

// A heartbeat with no new observations still reports current health,
// certificates and Caddy readiness, without cloning every per-route counter.
func (s *Service) heartbeatSnapshot() metricSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.metrics.proxyObservations != s.performanceBaseline.proxyObservations {
		return s.metricSnapshotLocked()
	}
	previous := s.performanceBaseline
	previous.CaddyRouteCount = s.metrics.CaddyRouteCount
	return metricSnapshot{Status: s.snapshot, Metrics: previous}
}

func (s *Service) metricSnapshotLocked() metricSnapshot {
	out := metricSnapshot{
		Status:  s.snapshot,
		Metrics: s.metrics,
	}
	out.Metrics.RouteRequests = cloneRouteCounterMap(s.metrics.RouteRequests)
	out.Metrics.performanceRoutes = maps.Clone(s.metrics.performanceRoutes)
	out.Metrics.RouteStatuses = cloneRouteStatusCounterMap(s.metrics.RouteStatuses)
	out.Metrics.RouteUpstreamErrors = cloneRouteCounterMap(s.metrics.RouteUpstreamErrors)
	out.Metrics.RouteFallbackHits = cloneRouteCounterMap(s.metrics.RouteFallbackHits)
	out.Metrics.RouteWebSocketResults = cloneRouteResultCounterMap(s.metrics.RouteWebSocketResults)
	out.Metrics.RouteSSEResults = cloneRouteResultCounterMap(s.metrics.RouteSSEResults)
	out.Metrics.RouteStreamingResults = cloneRouteResultCounterMap(s.metrics.RouteStreamingResults)
	out.Metrics.RouteUploadRequests = cloneRouteCounterMap(s.metrics.RouteUploadRequests)
	out.Metrics.RouteDurationCount = cloneRouteCounterMap(s.metrics.RouteDurationCount)
	out.Metrics.RouteDurationSum = cloneRouteFloatMap(s.metrics.RouteDurationSum)
	out.Metrics.RouteLatencyCount = cloneRouteCounterMap(s.metrics.RouteLatencyCount)
	out.Metrics.RouteLatencySum = cloneRouteFloatMap(s.metrics.RouteLatencySum)
	out.Metrics.RouteTTFBCount = cloneRouteCounterMap(s.metrics.RouteTTFBCount)
	out.Metrics.RouteTTFBSum = cloneRouteFloatMap(s.metrics.RouteTTFBSum)
	out.Metrics.RouteCacheLookupCount = cloneRouteCounterMap(s.metrics.RouteCacheLookupCount)
	out.Metrics.RouteCacheLookupSum = cloneRouteFloatMap(s.metrics.RouteCacheLookupSum)
	out.Metrics.RouteOriginConnCount = cloneRouteCounterMap(s.metrics.RouteOriginConnCount)
	out.Metrics.RouteOriginConnSum = cloneRouteFloatMap(s.metrics.RouteOriginConnSum)
	out.Metrics.RouteOriginTTFBCount = cloneRouteCounterMap(s.metrics.RouteOriginTTFBCount)
	out.Metrics.RouteOriginTTFBSum = cloneRouteFloatMap(s.metrics.RouteOriginTTFBSum)
	out.Metrics.RouteOriginTotalCount = cloneRouteCounterMap(s.metrics.RouteOriginTotalCount)
	out.Metrics.RouteOriginTotalSum = cloneRouteFloatMap(s.metrics.RouteOriginTotalSum)
	out.Metrics.RouteOriginDNSCount = cloneRouteCounterMap(s.metrics.RouteOriginDNSCount)
	out.Metrics.RouteOriginDNSSum = cloneRouteFloatMap(s.metrics.RouteOriginDNSSum)
	out.Metrics.RouteOriginWriteCount = cloneRouteCounterMap(s.metrics.RouteOriginWriteCount)
	out.Metrics.RouteOriginWriteSum = cloneRouteFloatMap(s.metrics.RouteOriginWriteSum)
	out.Metrics.RouteOriginWaitCount = cloneRouteCounterMap(s.metrics.RouteOriginWaitCount)
	out.Metrics.RouteOriginWaitSum = cloneRouteFloatMap(s.metrics.RouteOriginWaitSum)
	out.Metrics.RouteBodyReadCount = cloneRouteCounterMap(s.metrics.RouteBodyReadCount)
	out.Metrics.RouteBodyReadSum = cloneRouteFloatMap(s.metrics.RouteBodyReadSum)
	out.Metrics.RouteBodyWriteCount = cloneRouteCounterMap(s.metrics.RouteBodyWriteCount)
	out.Metrics.RouteBodyWriteSum = cloneRouteFloatMap(s.metrics.RouteBodyWriteSum)
	out.Metrics.RouteBodyThroughputCount = cloneRouteCounterMap(s.metrics.RouteBodyThroughputCount)
	out.Metrics.RouteBodyThroughputSum = cloneRouteFloatMap(s.metrics.RouteBodyThroughputSum)
	out.Metrics.RouteBodyMinThroughputCount = cloneRouteCounterMap(s.metrics.RouteBodyMinThroughputCount)
	out.Metrics.RouteBodyMinThroughputSum = cloneRouteFloatMap(s.metrics.RouteBodyMinThroughputSum)
	out.Metrics.RouteBodyMaxReadGapCount = cloneRouteCounterMap(s.metrics.RouteBodyMaxReadGapCount)
	out.Metrics.RouteBodyMaxReadGapSum = cloneRouteFloatMap(s.metrics.RouteBodyMaxReadGapSum)
	out.Metrics.RouteBodyRequestBytes = cloneRouteCounterMap(s.metrics.RouteBodyRequestBytes)
	out.Metrics.RouteBodyReadBytes = cloneRouteCounterMap(s.metrics.RouteBodyReadBytes)
	out.Metrics.RouteBodyIncompleteCount = cloneRouteCounterMap(s.metrics.RouteBodyIncompleteCount)
	out.Metrics.RouteBodyReadErrorCount = cloneRouteCounterMap(s.metrics.RouteBodyReadErrorCount)
	out.Metrics.RouteResponseBytes = cloneRouteCounterMap(s.metrics.RouteResponseBytes)
	out.Metrics.RouteClientCancelCount = cloneRouteCounterMap(s.metrics.RouteClientCancelCount)
	out.Metrics.RouteWriteCount = cloneRouteCounterMap(s.metrics.RouteWriteCount)
	out.Metrics.RouteWriteSum = cloneRouteFloatMap(s.metrics.RouteWriteSum)
	out.Metrics.RouteCacheStatus = cloneRouteCacheCounterMap(s.metrics.RouteCacheStatus)
	out.Metrics.PlatformReleaseRequests = clonePlatformReleaseCounterMap(s.metrics.PlatformReleaseRequests)
	if s.bundle != nil && !s.bundle.GeneratedAt.IsZero() {
		generatedAt := s.bundle.GeneratedAt
		out.BundleGeneratedAt = &generatedAt
	}
	return out
}

func (s *Service) logCacheLoaded(cached cacheFile) {
	if s.Logger == nil {
		return
	}
	s.Logger.Printf("edge route cache loaded; version=%s etag=%s cached_at=%s routes=%d tls_allowlist=%d path=%s", cached.Bundle.Version, cached.ETag, cached.CachedAt.Format(time.RFC3339Nano), len(cached.Bundle.Routes), len(cached.Bundle.TLSAllowlist), strings.TrimSpace(s.Config.CachePath))
}

func (s *Service) logCacheMiss(path string) {
	if s.Logger == nil {
		return
	}
	s.Logger.Printf("edge route cache miss; path=%s", path)
}

func (s *Service) logSyncSuccess(bundleVersion string, routes int, tlsAllowlist int, duration time.Duration) {
	if s.Logger == nil {
		return
	}
	s.Logger.Printf("edge route bundle sync success; version=%s routes=%d tls_allowlist=%d duration_ms=%d", bundleVersion, routes, tlsAllowlist, duration.Milliseconds())
}

func (s *Service) logSyncNotModified(bundleVersion string, duration time.Duration) {
	if s.Logger == nil {
		return
	}
	s.Logger.Printf("edge route bundle sync not_modified; version=%s duration_ms=%d", bundleVersion, duration.Milliseconds())
}

func (s *Service) logSyncFailure(err error) {
	if s.Logger == nil || err == nil {
		return
	}
	status := s.Status()
	if status.Healthy && status.StaleCache {
		s.Logger.Printf("edge route bundle sync failed; using stale cache; version=%s error=%s", status.BundleVersion, s.redact(err.Error()))
		return
	}
	s.Logger.Printf("edge route bundle sync failed; error=%s", s.redact(err.Error()))
}

func (s *Service) logHeartbeatFailure(err error) {
	if s.Logger == nil || err == nil {
		return
	}
	s.Logger.Printf("edge heartbeat failed; error=%s", s.redact(err.Error()))
}

func (s *Service) logProxyObservation(observed edgeProxyObservation) {
	if s.Logger == nil {
		return
	}
	if observed.StatusCode == 0 {
		observed.StatusCode = http.StatusOK
	}
	edgeGroupID := firstNonEmpty(observed.Route.EdgeGroupID, s.Config.EdgeGroupID)
	runtimeEdgeGroupID := firstNonEmpty(observed.Route.RuntimeEdgeGroupID, observed.Route.RuntimeEdgeGroup)
	upstreamError := strings.TrimSpace(observed.UpstreamError) != "" && !observed.ClientCanceled
	originWait := originResponseHeaderWait(observed)
	requestBodyComplete := true
	requestBodyMissing := int64(0)
	if observed.RequestBytes > 0 && observed.RequestBodyReadBytes < observed.RequestBytes {
		requestBodyComplete = false
		requestBodyMissing = observed.RequestBytes - observed.RequestBodyReadBytes
	}
	s.Logger.Printf(
		"edge_proxy_request received_at=%s edge_request_id=%s trace_id=%s request_id=%s host=%s app=%s tenant=%s runtime=%s route_kind=%s edge_group_id=%s runtime_region=%s runtime_edge_group_id=%s route_generation=%s decision_id=%s bundle_version=%s status_reason=%s fallback_reason=%s client_ip=%s client_remote_addr=%s protocol=%s method=%s path=%s status=%d duration_ms=%d request_bytes=%d request_body_read_bytes=%d request_body_missing_bytes=%d request_body_complete=%t request_body_eof=%t request_body_read_error=%s request_body_buffered=%t request_body_buffer_bytes=%d request_body_buffer_ms=%d request_body_buffer_error=%s request_body_buffer_budget_bytes=%d request_body_buffer_used_bytes=%d request_body_buffer_active_requests=%d body_read_block_ms=%d file_write_ms=%d first_body_byte_ms=%d last_body_byte_ms=%d max_read_gap_ms=%d read_calls=%d avg_bps=%d min_window_bps=%d response_bytes=%d cache_status=%s cache_policy_id=%s cache_key_hash=%s asset_class=%s cache_lookup_ms=%d origin_dns_ms=%d origin_dns_error=%s origin_connect_ms=%d origin_connect_error=%s origin_got_conn=%t origin_conn_reused=%t origin_conn_was_idle=%t origin_conn_idle_ms=%d origin_transport_error_kind=%s origin_remote_addr=%s origin_local_addr=%s origin_wrote_headers=%t origin_wrote_request=%t origin_request_write_ms=%d origin_request_write_error=%s origin_response_wait_ms=%d origin_ttfb_ms=%d origin_total_ms=%d response_write_ms=%d upstream=%s upstream_error=%t fallback_hit=%t websocket=%t sse=%t streaming=%t upload=%t client_canceled=%t request_source=%s proxy_protocol=%s dispatch_wait_ms=%d edge_capacity_rejected=%t before_origin_ms=%d origin_acquire_ms=%d max_response_write_ms=%d slow_writes=%d",
		observed.ReceivedAt.Format(time.RFC3339Nano),
		logSafeValue(observed.EdgeRequestID),
		logSafeValue(observed.TraceID),
		logSafeValue(observed.RequestID),
		observed.Host,
		strings.TrimSpace(observed.Route.AppID),
		strings.TrimSpace(observed.Route.TenantID),
		strings.TrimSpace(observed.Route.RuntimeID),
		strings.TrimSpace(observed.Route.RouteKind),
		edgeGroupID,
		edgeGroupRegion(runtimeEdgeGroupID),
		runtimeEdgeGroupID,
		strings.TrimSpace(observed.Route.RouteGeneration),
		strings.TrimSpace(observed.Route.DecisionID),
		strings.TrimSpace(observed.BundleVersion),
		logSafeValue(observed.Route.StatusReason),
		strings.TrimSpace(observed.Route.FallbackReason),
		logSafeValue(observed.ClientIP),
		logSafeValue(observed.ClientRemoteAddr),
		logSafeValue(observed.Protocol),
		observed.Method,
		observed.Path,
		observed.StatusCode,
		observed.Duration.Milliseconds(),
		observed.RequestBytes,
		observed.RequestBodyReadBytes,
		requestBodyMissing,
		requestBodyComplete,
		observed.RequestBodyEOF,
		logSafeValue(observed.RequestBodyReadError),
		observed.RequestBodyBuffered,
		observed.RequestBodyBufferBytes,
		observed.RequestBodyBuffer.Milliseconds(),
		logSafeValue(observed.RequestBodyBufferError),
		observed.RequestBodyBufferBudget,
		observed.RequestBodyBufferUsed,
		observed.RequestBodyBufferActive,
		observed.BodyReadBlock.Milliseconds(),
		observed.FileWrite.Milliseconds(),
		observed.FirstBodyByte.Milliseconds(),
		observed.LastBodyByte.Milliseconds(),
		observed.MaxReadGap.Milliseconds(),
		observed.ReadCalls,
		observed.AvgBPS,
		observed.MinWindowBPS,
		observed.ResponseBytes,
		strings.TrimSpace(observed.CacheStatus),
		strings.TrimSpace(observed.CachePolicyID),
		strings.TrimSpace(observed.CacheKeyHash),
		strings.TrimSpace(observed.AssetClass),
		observed.CacheLookup.Milliseconds(),
		observed.OriginDNS.Milliseconds(),
		logSafeValue(observed.OriginDNSError),
		observed.OriginConnect.Milliseconds(),
		logSafeValue(observed.OriginConnectError),
		observed.OriginGotConn,
		observed.OriginConnectionReused,
		observed.OriginConnectionWasIdle,
		observed.OriginConnectionIdle.Milliseconds(),
		logSafeValue(observed.OriginTransportErrorKind),
		logSafeValue(observed.OriginRemoteAddr),
		logSafeValue(observed.OriginLocalAddr),
		observed.OriginWroteHeaders,
		observed.OriginWroteRequest,
		observed.OriginRequestWrite.Milliseconds(),
		logSafeValue(errString(observed.OriginRequestWriteErr)),
		originWait.Milliseconds(),
		observed.OriginTTFB.Milliseconds(),
		observed.OriginTotal.Milliseconds(),
		observed.ResponseWrite.Milliseconds(),
		strings.TrimSpace(observed.Route.UpstreamURL),
		upstreamError,
		observed.FallbackHit,
		observed.WebSocket,
		observed.SSE,
		observed.Streaming,
		observed.Upload,
		observed.ClientCanceled,
		edgeRequestSourceForObservation(observed),
		logSafeValue(observed.ProxyProtocol),
		observed.DispatchWait.Milliseconds(), observed.FlowRejected,
		observed.BeforeOrigin.Milliseconds(), observed.OriginAcquire.Milliseconds(),
		observed.MaxResponseWrite.Milliseconds(), observed.SlowWrites,
	)
	if !observed.InternalWarmup {
		s.logProxyObservationFact(observed)
	}
}

func (s *Service) syncInterval() time.Duration {
	if s.Config.SyncInterval > 0 {
		return s.Config.SyncInterval
	}
	return 15 * time.Second
}

func (s *Service) redact(value string) string {
	token := strings.TrimSpace(s.Config.EdgeToken)
	if token != "" {
		value = strings.ReplaceAll(value, token, "[redacted]")
	}
	return value
}

func safeBaseURL(raw string) string {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return strings.TrimSpace(raw)
	}
	parsed.RawQuery = ""
	parsed.Fragment = ""
	parsed.User = nil
	return parsed.String()
}

func quoteETag(version string) string {
	version = strings.TrimSpace(version)
	if version == "" {
		return ""
	}
	if strings.HasPrefix(version, `"`) && strings.HasSuffix(version, `"`) {
		return version
	}
	return fmt.Sprintf("%q", version)
}

func boolGauge(value bool) int {
	if value {
		return 1
	}
	return 0
}

func unixSeconds(value *time.Time) float64 {
	if value == nil || value.IsZero() {
		return 0
	}
	return float64(value.Unix())
}

func durationSeconds(value time.Duration) float64 {
	if value <= 0 {
		return 0
	}
	return value.Seconds()
}

func originResponseHeaderWait(observed edgeProxyObservation) time.Duration {
	end := observed.OriginTTFB
	if end <= 0 {
		end = observed.Upstream
	}
	return originHeaderInterval(observed.OriginWroteRequest, observed.OriginRequestWrite, end)
}

func originHeaderInterval(wrote bool, start, end time.Duration) time.Duration {
	if !wrote || start <= 0 || end <= start {
		return 0
	}
	return end - start
}

func logSafeValue(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "-"
	}
	value = strings.Map(func(r rune) rune {
		switch r {
		case '\n', '\r', '\t':
			return ' '
		default:
			return r
		}
	}, value)
	const maxLogValueLength = 256
	if len(value) > maxLogValueLength {
		return value[:maxLogValueLength] + "..."
	}
	return value
}

// Only the completed timing fields belong in response headers. Retain no
// route, body or trace snapshot on the stack while proxying a long stream.
func (o *edgeProxyObservation) serverTiming(proxied bool) string {
	if o.originTraceMu != nil {
		o.originTraceMu.RLock()
	}
	queue, lookup := o.DispatchWait, o.CacheLookup
	origin := [...]struct {
		name     string
		duration time.Duration
	}{
		{"fugue_before_origin", o.BeforeOrigin},
		{"fugue_origin_dns", o.OriginDNS},
		{"fugue_origin_acquire", o.OriginAcquire},
		{"fugue_origin_wait", originHeaderInterval(o.OriginWroteRequest, o.OriginRequestWrite, o.OriginTTFB)},
		{"fugue_origin_connect", o.OriginConnect},
		{"fugue_origin_ttfb", o.OriginTTFB},
	}
	if o.originTraceMu != nil {
		o.originTraceMu.RUnlock()
	}
	parts := make([]string, 0, 2+len(origin))
	if queue > 0 {
		parts = append(parts, edgeServerTimingMetric("fugue_queue", queue))
	}
	if lookup > 0 {
		parts = append(parts, edgeServerTimingMetric("fugue_cache_lookup", lookup))
	}
	if proxied {
		for _, metric := range origin {
			if metric.duration > 0 {
				parts = append(parts, edgeServerTimingMetric(metric.name, metric.duration))
			}
		}
	}
	return strings.Join(parts, ", ")
}

func edgeServerTimingMetric(name string, duration time.Duration) string {
	if duration < 0 {
		duration = 0
	}
	return fmt.Sprintf("%s;dur=%.3f", name, duration.Seconds()*1000)
}

func addEdgeServerTiming(header http.Header, value string) {
	if header == nil || strings.TrimSpace(value) == "" {
		return
	}
	header.Add("Server-Timing", value)
}

func bundleAgeSeconds(generatedAt *time.Time, now time.Time) float64 {
	if generatedAt == nil || generatedAt.IsZero() || now.IsZero() {
		return 0
	}
	age := now.Sub(*generatedAt)
	if age < 0 {
		return 0
	}
	return age.Seconds()
}

func staleAgeSeconds(stale bool, lastSuccessAt *time.Time, now time.Time) float64 {
	if !stale || lastSuccessAt == nil || lastSuccessAt.IsZero() || now.IsZero() {
		return 0
	}
	age := now.Sub(*lastSuccessAt)
	if age < 0 {
		return 0
	}
	return age.Seconds()
}

type edgeProxyObservationResponseWriter struct {
	http3Discovery *Service
	http.ResponseWriter
	flow           *edgeFlow
	startedAt      time.Time
	observation    *edgeProxyObservation
	wroteHeader    bool
	status         int
	headerSnapshot http.Header
	body           []byte
	bytesWritten   int64
	maxBytes       int64
	overflow       bool
	cacheDecision  *edgeHTTPCacheDecision
}

type edgeCacheRevalidationResponseWriter struct {
	header http.Header
}

func newEdgeCacheRevalidationResponseWriter() *edgeCacheRevalidationResponseWriter {
	return &edgeCacheRevalidationResponseWriter{header: make(http.Header)}
}

func (w *edgeCacheRevalidationResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *edgeCacheRevalidationResponseWriter) WriteHeader(int) {}

func (w *edgeCacheRevalidationResponseWriter) Write(data []byte) (int, error) {
	return len(data), nil
}

func newEdgeProxyObservationResponseWriter(w http.ResponseWriter, startedAt time.Time, observation *edgeProxyObservation) *edgeProxyObservationResponseWriter {
	return &edgeProxyObservationResponseWriter{
		ResponseWriter: w,
		startedAt:      startedAt,
		observation:    observation,
	}
}

func (w *edgeProxyObservationResponseWriter) Header() http.Header {
	return w.ResponseWriter.Header()
}

func (w *edgeProxyObservationResponseWriter) WriteHeader(statusCode int) {
	if w.wroteHeader {
		return
	}
	// Only the public listener can authorize discovery. This applies to
	// cache hits and informational responses even without a Caddy hop.
	w.Header().Del("Alt-Svc")
	// Informational responses are forwarded without committing final state.
	// 101 is terminal because it upgrades the connection.
	if statusCode >= 100 && statusCode < 200 && statusCode != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(statusCode)
		return
	}

	w.flow.headers()
	w.flow.beginWrite()
	writeStarted := time.Now()
	w.wroteHeader = true
	w.status = statusCode
	if !w.startedAt.IsZero() && w.observation != nil && w.observation.Proxied {
		addEdgeServerTiming(w.Header(), edgeServerTimingMetric("fugue_worker_headers", writeStarted.Sub(w.startedAt)))
	}
	if w.observation != nil {
		w.observation.withOriginTraceUpdate(func(observed *edgeProxyObservation) {
			observed.StatusCode = statusCode
		})
	}
	if w.cacheDecision != nil {
		w.headerSnapshot = cloneHTTPHeader(w.ResponseWriter.Header())
	}
	if w.http3Discovery != nil {
		w.http3Discovery.advertiseHTTP3Response(w.Header(), w.observation, writeStarted)
	}
	if w.observation != nil && w.observation.TTFB == 0 && !w.startedAt.IsZero() {
		w.observation.TTFB = time.Since(w.startedAt)
	}
	w.ResponseWriter.WriteHeader(statusCode)
	w.addResponseWriteDuration(time.Since(writeStarted))
}

func (w *edgeProxyObservationResponseWriter) Write(data []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	if w.maxBytes > 0 && !w.overflow && w.cacheDecision != nil && w.cacheDecision.Cacheable {
		remaining := w.maxBytes - int64(len(w.body))
		if remaining > 0 {
			chunk := data
			if int64(len(chunk)) > remaining {
				chunk = chunk[:remaining]
				w.overflow = true
			}
			// A missed reservation disables only the cache copy. The
			// downstream still receives this chunk and every following one.
			size := int64(len(w.body) + len(chunk))
			if w.flow.reserveCache(5 * size) {
				w.body = append(w.body, chunk...)
			} else {
				w.overflow = true
				w.body = nil
			}
		} else {
			w.overflow = true
		}
	}
	w.flow.beginDataWrite(len(data))
	writeStarted := time.Now()
	n, err := w.ResponseWriter.Write(data)
	w.bytesWritten += int64(n)
	if w.observation != nil {
		w.observation.withOriginTraceUpdate(func(observed *edgeProxyObservation) {
			observed.ResponseBytes = w.bytesWritten
			if err != nil {
				observed.ResponseWriteErrorKind = originTransportErrorKind(err)
			} else if n != len(data) {
				observed.ResponseWriteErrorKind = "short_write"
			}
		})
	}
	if err != nil || n != len(data) {
		// A partial response can never be used to populate the HTTP cache.
		w.overflow = true
	}
	w.addResponseWriteDuration(time.Since(writeStarted))
	return n, err
}

func (w *edgeProxyObservationResponseWriter) Flush() {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		w.flow.beginWrite()
		start := time.Now()
		flusher.Flush()
		w.addResponseWriteDuration(time.Since(start))
	}
}

func (w *edgeProxyObservationResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hijacker, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("response writer does not support hijacking")
	}
	conn, rw, err := hijacker.Hijack()
	if err == nil {
		w.flow.headers()
	}
	return conn, rw, err
}

func (w *edgeProxyObservationResponseWriter) statusCode() int {
	if w.status != 0 {
		return w.status
	}
	return http.StatusOK
}

func (w *edgeProxyObservationResponseWriter) addResponseWriteDuration(duration time.Duration) {
	if w == nil {
		return
	}
	w.flow.recordWrite(duration)
	if w.observation == nil || duration <= 0 {
		return
	}
	w.observation.withOriginTraceUpdate(func(o *edgeProxyObservation) {
		o.ResponseWrite += duration
		o.MaxResponseWrite = max(o.MaxResponseWrite, duration)
		if duration >= edgeSlowWrite {
			o.SlowWrites++
		}
	})
}

func normalizeRouteHost(host string) string {
	host = strings.TrimSpace(strings.ToLower(host))
	if host == "" {
		return ""
	}
	if splitHost, _, err := net.SplitHostPort(host); err == nil {
		host = splitHost
	} else if idx := strings.Index(host, ":"); idx >= 0 {
		host = host[:idx]
	}
	return strings.Trim(host, "[]")
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func firstNonEmptyInt(values ...int) int {
	for _, value := range values {
		if value > 0 {
			return value
		}
	}
	return 0
}

func edgeGroupRegion(edgeGroupID string) string {
	edgeGroupID = strings.TrimSpace(edgeGroupID)
	if edgeGroupID == "" {
		return ""
	}
	if strings.HasPrefix(edgeGroupID, "edge-group-country-") {
		return strings.TrimPrefix(edgeGroupID, "edge-group-country-")
	}
	if strings.HasPrefix(edgeGroupID, "edge-group-") {
		return strings.TrimPrefix(edgeGroupID, "edge-group-")
	}
	return edgeGroupID
}

func firstNonEmptyHeader(r *http.Request, header string, fallback string) string {
	if r == nil {
		return fallback
	}
	if value := strings.TrimSpace(r.Header.Get(header)); value != "" {
		return value
	}
	return fallback
}

func firstNonEmptyHeaders(r *http.Request, headers ...string) string {
	if r == nil {
		return ""
	}
	for _, header := range headers {
		if value := strings.TrimSpace(r.Header.Get(header)); value != "" {
			return value
		}
	}
	return ""
}

func edgeRequestIsWebSocket(r *http.Request) bool {
	if r == nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket")
}

func edgeRequestWantsSSE(r *http.Request) bool {
	if r == nil {
		return false
	}
	for _, part := range strings.Split(r.Header.Get("Accept"), ",") {
		if strings.EqualFold(strings.TrimSpace(strings.Split(part, ";")[0]), "text/event-stream") {
			return true
		}
	}
	return false
}

func edgeRequestHasUpload(r *http.Request) bool {
	if r == nil {
		return false
	}
	switch strings.ToUpper(strings.TrimSpace(r.Method)) {
	case http.MethodPost, http.MethodPut, http.MethodPatch:
	default:
		return false
	}
	return r.ContentLength != 0 || len(r.TransferEncoding) > 0
}

func safeProxyLogPath(r *http.Request) string {
	if r == nil || r.URL == nil {
		return ""
	}
	path := r.URL.EscapedPath()
	if path == "" {
		path = "/"
	}
	if r.URL.RawQuery != "" {
		return path + "?..."
	}
	return path
}

func cloneRouteCounterMap(in map[routeMetricKey]uint64) map[routeMetricKey]uint64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[routeMetricKey]uint64, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func cloneRouteStatusCounterMap(in map[routeStatusMetricKey]uint64) map[routeStatusMetricKey]uint64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[routeStatusMetricKey]uint64, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func cloneRouteResultCounterMap(in map[routeResultMetricKey]uint64) map[routeResultMetricKey]uint64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[routeResultMetricKey]uint64, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func cloneRouteFloatMap(in map[routeMetricKey]float64) map[routeMetricKey]float64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[routeMetricKey]float64, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func cloneRouteCacheCounterMap(in map[routeCacheMetricKey]uint64) map[routeCacheMetricKey]uint64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[routeCacheMetricKey]uint64, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func clonePlatformReleaseCounterMap(in map[platformReleaseMetricKey]uint64) map[platformReleaseMetricKey]uint64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[platformReleaseMetricKey]uint64, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func sumRouteCounter(values map[routeMetricKey]uint64) uint64 {
	var total uint64
	for _, value := range values {
		total += value
	}
	return total
}

func sumRouteResultCounter(values map[routeResultMetricKey]uint64) uint64 {
	var total uint64
	for _, value := range values {
		total += value
	}
	return total
}

func sumRouteCacheCounter(values map[routeCacheMetricKey]uint64) uint64 {
	var total uint64
	for _, value := range values {
		total += value
	}
	return total
}

func sumRouteFloat(values map[routeMetricKey]float64) float64 {
	var total float64
	for _, value := range values {
		total += value
	}
	return total
}

func writeAggregateRouteSummary(w io.Writer, name, help string, sums map[routeMetricKey]float64, counts map[routeMetricKey]uint64) {
	fmt.Fprintf(w, "# HELP %s %s\n", name, help)
	fmt.Fprintf(w, "# TYPE %s summary\n", name)
	fmt.Fprintf(w, "%s_sum %.6f\n", name, sumRouteFloat(sums))
	fmt.Fprintf(w, "%s_count %d\n", name, sumRouteCounter(counts))
}

func sortedPlatformReleaseMetricKeys(values map[platformReleaseMetricKey]uint64) []platformReleaseMetricKey {
	keys := make([]platformReleaseMetricKey, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		left, right := keys[i], keys[j]
		if left.Group != right.Group {
			return left.Group < right.Group
		}
		if left.Slot != right.Slot {
			return left.Slot < right.Slot
		}
		if left.ReleaseEpoch != right.ReleaseEpoch {
			return left.ReleaseEpoch < right.ReleaseEpoch
		}
		if left.StatusClass != right.StatusClass {
			return left.StatusClass < right.StatusClass
		}
		return left.PlatformErrorClass < right.PlatformErrorClass
	})
	return keys
}

func sortedRouteMetricKeys[V any](values map[routeMetricKey]V) []routeMetricKey {
	keys := make([]routeMetricKey, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Hostname != keys[j].Hostname {
			return keys[i].Hostname < keys[j].Hostname
		}
		if keys[i].PathPrefix != keys[j].PathPrefix {
			return keys[i].PathPrefix < keys[j].PathPrefix
		}
		if keys[i].Method != keys[j].Method {
			return keys[i].Method < keys[j].Method
		}
		if keys[i].AppID != keys[j].AppID {
			return keys[i].AppID < keys[j].AppID
		}
		if keys[i].RouteKind != keys[j].RouteKind {
			return keys[i].RouteKind < keys[j].RouteKind
		}
		if keys[i].ClientCountry != keys[j].ClientCountry {
			return keys[i].ClientCountry < keys[j].ClientCountry
		}
		if keys[i].ClientRegion != keys[j].ClientRegion {
			return keys[i].ClientRegion < keys[j].ClientRegion
		}
		return keys[i].ClientASN < keys[j].ClientASN
	})
	return keys
}

func prometheusLabelValue(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, "\n", `\n`)
	return strings.ReplaceAll(value, `"`, `\"`)
}
