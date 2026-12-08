package api

import (
	"os"
	"strconv"
	"strings"
	"time"

	"fugue/internal/backupworker"
	"fugue/internal/bundleauth"
	"fugue/internal/observability"
	"fugue/internal/platformconfig"
)

func imageStoreMinimumReplicasFromEnv() int {
	value, err := strconv.Atoi(strings.TrimSpace(os.Getenv("FUGUE_IMAGE_STORE_MIN_REPLICAS")))
	if err != nil || value <= 0 {
		return 1
	}
	return value
}

type ServerConfig struct {
	WorkerFrontBindings                    WorkerFrontBindings
	HostedDeclarationRestore               *platformconfig.HostedDeclarationRestorePlan
	CompilerInputOmitOriginal              bool
	BackupInventory                        BackupInventoryConfig
	EmbeddedBackupExecution                bool
	ExternalBackupMaintenance              bool
	DatabaseURL                            string
	ObjectStorageUsageTimeout              time.Duration
	ControlPlaneNamespace                  string
	ControlPlaneReleaseInstance            string
	ControlPlanePostgresClusterName        string
	BackupCoordination                     BackupCoordinationConfig
	ControlPlaneCNPGBackupEnabled          bool
	ControlPlaneCNPGBackupName             string
	RegistryGCLeaseName                    string
	ControlPlaneGitHubRepository           string
	ControlPlaneGitHubWorkflow             string
	ControlPlaneGitHubAPIURL               string
	ControlPlaneGitHubToken                string
	AppBaseDomain                          string
	APIPublicDomain                        string
	SSHPublicHost                          string
	SSHPublicPortStart                     int
	SSHPublicPortEnd                       int
	DNSStaticRecordsJSON                   string
	DNSNameservers                         []string
	DNSRouteAAnswerIPs                     []string
	DNSBundleTTL                           int
	EdgeAuthorityServicesJSON              string
	PlatformRoutesJSON                     string
	EdgeQualityRankingMode                 string
	AppSafeZeroDowntimePublicEnabled       bool
	ImageStoreMode                         string
	ImageStoreMinReplicas                  int
	RegistryPushBase                       string
	RegistryPullBase                       string
	ClusterJoinRegistryEndpoint            string
	MovableRWOStorageClass                 string
	ManagedPostgresStorageClass            string
	ClusterJoinServer                      string
	ClusterJoinServerFallbacks             string
	ClusterJoinCAHash                      string
	ClusterJoinBootstrapTokenTTL           time.Duration
	ClusterJoinK3SVersion                  string
	ClusterJoinMeshProvider                string
	ClusterJoinMeshLoginServer             string
	ClusterJoinMeshAuthKey                 string
	BundleSigningKey                       string
	BundleSigningKeyID                     string
	BundleSigningPreviousKey               string
	BundleSigningPreviousKeyID             string
	BundleRevokedKeyIDs                    []string
	HeartbeatAuditKeyring                  bundleauth.Keyring
	BundleValidFor                         time.Duration
	EdgeActivationPlanSigningKey           string
	EdgeActivationPlanSigningKeyID         string
	EdgeActivationPlanSigningKeyGeneration string
	EdgeActivationPlanSigningProjectionDir string
	AgentEdgeSigningKeyFile                string
	ImportWorkDir                          string
	AutomationShadowLoop                   AutomationShadowLoopConfig
	Observability                          observability.Config
	IsolatedFilesystemExecutor             isolatedFilesystemExecutor
}

func LoadIsolatedFilesystemExecutor(binaryPath string) (isolatedFilesystemExecutor, error) {
	return loadIsolatedFilesystemExecutor(binaryPath)
}

type BackupCoordinationConfig = backupworker.CoordinationConfig
