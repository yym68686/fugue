package cli

import (
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"

	"github.com/spf13/cobra"
)

const (
	dataConfigPath                            = ".fugue/data.yaml"
	dataHashCachePath                         = ".fugue/data-hash-cache.yaml"
	dataHashCachePerm                         = 0o600
	dataHashCacheVersion                      = 1
	dataTransferStateDir                      = ".fugue/transfers"
	dataTransferStatePerm                     = 0o600
	dataDownloadPartSize                      = 64 * 1024 * 1024
	defaultUntrackedLargeDirThreshold   int64 = 1 << 30
	dataControlPlaneRequestTimeout            = 10 * time.Minute
	defaultDataTransferBlobPageLimit          = 1024
	defaultDataTransferConcurrency            = 32
	defaultDataHashConcurrency                = 4
	dataCheckpointBlobThreshold               = 1024
	dataCheckpointByteThreshold         int64 = 1 << 30
	dataObjectTransferMaxAttempts             = 5
	dataControlPlaneTransferMaxAttempts       = 8
	dataObjectDialTimeout                     = 30 * time.Second
	dataObjectTLSHandshakeTimeout             = 30 * time.Second
	dataObjectResponseHeaderTimeout           = 2 * time.Minute
)

var dataTransferBlobPageLimit = configuredDataTransferBlobPageLimit()

var defaultDataIgnore = []string{
	".fugue",
	".git",
	".venv",
	"__pycache__",
	"*.tmp",
	"*.lock",
	".DS_Store",
}

func configuredDataTransferBlobPageLimit() int {
	raw := strings.TrimSpace(os.Getenv("FUGUE_DATA_BLOB_PAGE_LIMIT"))
	if raw == "" {
		return defaultDataTransferBlobPageLimit
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit <= 0 {
		return defaultDataTransferBlobPageLimit
	}
	return limit
}

var dataHashCacheNow = time.Now
var dataControlPlaneRetrySleep = time.Sleep
var dataTransferStateMu sync.Mutex

func defaultDataHashWorkerCount() int {
	cpus := runtime.NumCPU()
	if cpus <= 0 {
		return defaultDataHashConcurrency
	}
	if cpus < defaultDataHashConcurrency {
		return cpus
	}
	return defaultDataHashConcurrency
}

func normalizeDataConcurrency(value, fallback, max int) int {
	if value <= 0 {
		value = fallback
	}
	if value <= 0 {
		value = 1
	}
	if max > 0 && value > max {
		value = max
	}
	return value
}

type dataConfig struct {
	Version   int               `json:"version" yaml:"version"`
	Workspace string            `json:"workspace" yaml:"workspace"`
	Project   string            `json:"project,omitempty" yaml:"project,omitempty"`
	Assets    []model.DataAsset `json:"assets" yaml:"assets"`
	Ignore    []string          `json:"ignore,omitempty" yaml:"ignore,omitempty"`
}

type dataBlobPlan = model.DataTransferPlanBlob

type dataUploadPlanResponse struct {
	Workspace       model.DataWorkspace `json:"workspace"`
	Transfer        model.DataTransfer  `json:"transfer"`
	Manifest        model.DataManifest  `json:"manifest"`
	Blobs           []dataBlobPlan      `json:"blobs"`
	BlobsTotal      int                 `json:"blobs_total"`
	BlobsOffset     int                 `json:"blobs_offset"`
	BlobsLimit      int                 `json:"blobs_limit"`
	BlobsNextOffset *int                `json:"blobs_next_offset"`
}

type dataDownloadPlanResponse struct {
	Workspace       model.DataWorkspace `json:"workspace"`
	Snapshot        model.DataSnapshot  `json:"snapshot"`
	Transfer        model.DataTransfer  `json:"transfer"`
	Manifest        model.DataManifest  `json:"manifest"`
	Blobs           []dataBlobPlan      `json:"blobs"`
	BlobsTotal      int                 `json:"blobs_total"`
	BlobsOffset     int                 `json:"blobs_offset"`
	BlobsLimit      int                 `json:"blobs_limit"`
	BlobsNextOffset *int                `json:"blobs_next_offset"`
}

type dataWorkspaceEnvelope struct {
	Workspace      model.DataWorkspace `json:"workspace"`
	LatestSnapshot model.DataSnapshot  `json:"latest_snapshot"`
}

type dataSnapshotEnvelope struct {
	Workspace model.DataWorkspace `json:"workspace"`
	Snapshot  model.DataSnapshot  `json:"snapshot"`
}

type dataTransferCompleteResponse struct {
	Workspace model.DataWorkspace `json:"workspace"`
	Transfer  model.DataTransfer  `json:"transfer"`
	Snapshot  model.DataSnapshot  `json:"snapshot"`
}

type dataTransferAuthorizationResponse struct {
	Workspace       model.DataWorkspace `json:"workspace"`
	Transfer        model.DataTransfer  `json:"transfer"`
	Manifest        model.DataManifest  `json:"manifest"`
	Blobs           []dataBlobPlan      `json:"blobs"`
	BlobsTotal      int                 `json:"blobs_total"`
	BlobsOffset     int                 `json:"blobs_offset"`
	BlobsLimit      int                 `json:"blobs_limit"`
	BlobsNextOffset *int                `json:"blobs_next_offset"`
}

type dataGCSweepResponse struct {
	Workspace model.DataWorkspace     `json:"workspace"`
	GC        model.DataGCSweepResult `json:"gc"`
}

type dataBackendMigrationResponse struct {
	Workspace model.DataWorkspace `json:"workspace"`
	Transfer  model.DataTransfer  `json:"transfer"`
}

type dataProgressRenderer struct {
	w          io.Writer
	enabled    bool
	label      string
	total      int64
	done       int64
	start      time.Time
	last       time.Time
	lastWidth  int
	lineActive bool
	finished   bool
	mu         sync.Mutex
}

type dataTransferProgress func(delta int64)

type dataTableAlign string

const (
	dataTableAlignRight dataTableAlign = "right"
)

type dataTableColumn struct {
	Title string
	Align dataTableAlign
}

type dataScanEstimate struct {
	Files int64 `json:"files"`
	Bytes int64 `json:"bytes"`
}

type dataLocalFileIdentity struct {
	Device uint64 `json:"device" yaml:"device"`
	Inode  uint64 `json:"inode" yaml:"inode"`
}

type dataHashCache struct {
	Version int                  `json:"version" yaml:"version"`
	Entries []dataHashCacheEntry `json:"entries,omitempty" yaml:"entries,omitempty"`
}

type dataHashCacheEntry struct {
	Path          string `json:"path" yaml:"path"`
	Size          int64  `json:"size" yaml:"size"`
	MTimeUnixNano int64  `json:"mtime_unix_nano" yaml:"mtime_unix_nano"`
	Device        uint64 `json:"device" yaml:"device"`
	Inode         uint64 `json:"inode" yaml:"inode"`
	SHA256        string `json:"sha256" yaml:"sha256"`
	ComputedAt    string `json:"computed_at" yaml:"computed_at"`
}

type dataHashCacheLookup struct {
	byPath     map[string]dataHashCacheEntry
	byIdentity map[string]dataHashCacheEntry
}

type dataTransferState struct {
	TransferID     string         `json:"transfer_id"`
	Direction      string         `json:"direction"`
	WorkspaceID    string         `json:"workspace_id"`
	SnapshotID     string         `json:"snapshot_id,omitempty"`
	Version        string         `json:"version,omitempty"`
	ManifestDigest string         `json:"manifest_digest,omitempty"`
	Blobs          []dataBlobPlan `json:"blobs,omitempty"`
	CreatedAt      time.Time      `json:"created_at"`
	UpdatedAt      time.Time      `json:"updated_at"`
}

type pullConflict struct {
	Kind   string `json:"kind"`
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

type untrackedDataDirectory struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
}

type pullPlan struct {
	Download  []model.DataManifestEntry `json:"download"`
	Skip      []model.DataManifestEntry `json:"skip"`
	Conflicts []pullConflict            `json:"conflicts"`
	Warnings  []pullConflict            `json:"warnings"`
	Prune     []string                  `json:"prune"`
}

type dataEvictPlan struct {
	Evict   []dataEvictPlanAsset `json:"evict"`
	Skip    []dataEvictPlanAsset `json:"skip"`
	Blocked []dataEvictPlanAsset `json:"blocked"`
}

type dataEvictPlanAsset struct {
	Name   string `json:"name"`
	Path   string `json:"path"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
	Files  int    `json:"files"`
	Bytes  int64  `json:"bytes"`
}

func (c *CLI) newDataCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "data",
		Short: "Manage Fugue Data Workspaces for GPU training datasets and artifacts",
		Long: strings.TrimSpace(`
Manage project-level data workspaces. A data workspace tracks datasets, checkpoints,
outputs, and other training artifacts as versioned manifests so they can be pushed
from one GPU server and pulled on another without using the user's laptop as a
storage relay.
`),
		Example: strings.TrimSpace(`
  # Minimal provider-to-provider migration flow
  fugue data track ./data ./checkpoints ./outputs
  fugue data push --version before-provider-move

  # On the target GPU server, attach the project and pull the latest version
  fugue data workspace use my-training-project
  fugue data pull

  # Resume an interrupted upload or download
  fugue data transfer resume data_transfer_123

  # Configure a Cloudflare R2 backend
  fugue data backend create prod-r2 \
    --provider cloudflare-r2 \
    --bucket fugue-data-prod \
    --account-id "$FUGUE_DATA_R2_ACCOUNT_ID" \
    --access-key-id "$FUGUE_DATA_BACKEND_ACCESS_KEY_ID" \
    --secret-access-key "$FUGUE_DATA_BACKEND_SECRET_ACCESS_KEY"
`),
	}
	cmd.AddCommand(
		c.newDataInitCommand(),
		c.newDataTrackCommand(),
		c.newDataUntrackCommand(),
		c.newDataStatusCommand(),
		c.newDataPushCommand(),
		c.newDataPullCommand(),
		c.newDataPrewarmCommand(),
		c.newDataEvictCommand(),
		c.newDataCloneCommand(),
		c.newDataWorkspaceCommand(),
		c.newDataSnapshotCommand(),
		c.newDataGrantCommand(),
		c.newDataTransferCommand(),
		c.newDataBackendCommand(),
		c.newDataGCCommand(),
		c.newDataDoctorCommand(),
	)
	return cmd
}

func (c *CLI) newDataInitCommand() *cobra.Command {
	var workspaceName, projectName, region string
	var noDetect bool
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Initialize .fugue/data.yaml in the current project",
		Example: strings.TrimSpace(`
  fugue data init
  fugue data init --workspace my-training-project --project default
  fugue data init --no-detect
`),
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, created, err := ensureDataConfig(".", workspaceName, projectName, !noDetect)
			if err != nil {
				return err
			}
			if region != "" {
				_ = region
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"config": cfg, "created": created})
			}
			if created {
				fmt.Fprintln(c.stdout, "Created .fugue/data.yaml")
			} else {
				fmt.Fprintln(c.stdout, ".fugue/data.yaml already exists")
			}
			if len(cfg.Assets) > 0 {
				fmt.Fprintln(c.stdout, "\nTracked assets:")
				renderDataAssetsTable(c.stdout, cfg.Assets)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&workspaceName, "workspace", "", "Data workspace name. Defaults to the current directory name")
	cmd.Flags().StringVar(&projectName, "project", "", "Fugue project name to record in .fugue/data.yaml")
	cmd.Flags().StringVar(&region, "region", "", "Default data region hint")
	cmd.Flags().BoolVar(&noDetect, "no-detect", false, "Do not auto-detect common data directories")
	return cmd
}

func (c *CLI) newDataTrackCommand() *cobra.Command {
	var asName, mode string
	var optional bool
	cmd := &cobra.Command{
		Use:   "track <path> [path...]",
		Short: "Track one or more local data assets",
		Example: strings.TrimSpace(`
  fugue data track ./data ./checkpoints ./outputs
  fugue data track ./dataset.zip --as dataset
  fugue data track ./outputs --mode append --optional
`),
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, created, err := ensureDataConfig(".", "", "", false)
			if err != nil {
				return err
			}
			for _, rawPath := range args {
				clean, err := cleanConfigPath(rawPath)
				if err != nil {
					return err
				}
				name := strings.TrimSpace(asName)
				if name == "" {
					name = assetNameFromPath(clean)
				}
				if len(args) > 1 && asName != "" {
					return fmt.Errorf("--as can only be used when tracking one path")
				}
				if dataConfigAssetIndex(cfg, name) >= 0 {
					return fmt.Errorf("asset %q already exists; use --as to choose another name", name)
				}
				cfg.Assets = append(cfg.Assets, model.NormalizeDataAsset(model.DataAsset{
					Name:     name,
					Path:     clean,
					Required: !optional,
					Mode:     mode,
				}))
			}
			sortDataConfigAssets(&cfg)
			if err := writeDataConfig(".", cfg); err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"config": cfg, "created": created})
			}
			if created {
				fmt.Fprintln(c.stdout, "Created .fugue/data.yaml")
			}
			renderDataKeyValueTable(c.stdout, [][]string{{"Data workspace", cfg.Workspace}})
			fmt.Fprintln(c.stdout)
			fmt.Fprintln(c.stdout, "Tracked assets:")
			renderDataAssetsTable(c.stdout, cfg.Assets)
			return nil
		},
	}
	cmd.Flags().StringVar(&asName, "as", "", "Asset name")
	cmd.Flags().StringVar(&mode, "mode", model.DataAssetModeReadMostly, "Asset mode: read-mostly or append")
	cmd.Flags().BoolVar(&optional, "optional", false, "Mark the asset as optional")
	return cmd
}

func (c *CLI) newDataUntrackCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "untrack <asset-or-path>",
		Short: "Stop tracking a data asset without deleting local or remote data",
		Example: strings.TrimSpace(`
  fugue data untrack outputs
  fugue data untrack ./outputs
`),
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := readDataConfig(".")
			if err != nil {
				return err
			}
			value := strings.TrimSpace(args[0])
			next := cfg.Assets[:0]
			removed := false
			for _, asset := range cfg.Assets {
				if asset.Name == value || asset.Path == value {
					removed = true
					continue
				}
				next = append(next, asset)
			}
			if !removed {
				return fmt.Errorf("asset %q is not tracked", value)
			}
			cfg.Assets = next
			if err := writeDataConfig(".", cfg); err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"config": cfg, "removed": value})
			}
			fmt.Fprintf(c.stdout, "Untracked %s\n", value)
			return nil
		},
	}
	return cmd
}

func (c *CLI) newDataStatusCommand() *cobra.Command {
	var noProgress bool
	hashConcurrency := defaultDataHashWorkerCount()
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show local or account-level data workspace status",
		Example: strings.TrimSpace(`
  fugue data status
  fugue data status --json
`),
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := readDataConfig(".")
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					client, clientErr := c.newClient()
					if clientErr != nil {
						return clientErr
					}
					return c.renderAccountDataStatus(client)
				}
				return err
			}
			estimate, err := estimateDataManifestScanAllowMissing(".", cfg, "")
			if err != nil {
				return err
			}
			scanProgress := newDataProgressRenderer(c.stdout, !noProgress && !c.wantsJSON(), "Hashing local data", estimate.Bytes)
			manifest, pathsByDigest, _, err := scanDataManifestWithConcurrencyAllowMissing(".", cfg, "", scanProgress.advance, hashConcurrency)
			if err != nil {
				return err
			}
			scanProgress.finish()
			_ = pathsByDigest
			client, err := c.newClient()
			if err != nil {
				return err
			}
			workspace, err := c.ensureRemoteDataWorkspace(client, cfg)
			if err != nil {
				return err
			}
			var latest model.DataSnapshot
			latestResp, err := client.GetDataWorkspace(workspace.ID)
			if err == nil {
				latest = latestResp.LatestSnapshot
				if latest.ID != "" {
					if fullLatest, fullErr := client.GetDataSnapshot(workspace.ID, latest.ID); fullErr == nil {
						latest = fullLatest.Snapshot
					}
				}
			}
			untrackedLargeDirs, err := findUntrackedLargeDataDirectories(".", cfg, dataUntrackedLargeDirThreshold())
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"workspace": workspace, "local_manifest": manifest, "latest_snapshot": latest, "untracked_large_directories": untrackedLargeDirs})
			}
			summaryRows := [][]string{{"Data workspace", workspace.Name}}
			if cfg.Project != "" {
				summaryRows = append(summaryRows, []string{"Project", cfg.Project})
			}
			if latest.ID != "" {
				summaryRows = append(summaryRows, []string{"Latest version", latest.Version})
			} else {
				summaryRows = append(summaryRows, []string{"Latest version", "none"})
			}
			renderDataKeyValueTable(c.stdout, summaryRows)
			fmt.Fprintln(c.stdout)
			localByAsset := manifestStatsByAsset(manifest)
			remoteByAsset := manifestStatsByAsset(latest.Manifest)
			rows := make([][]string, 0, len(cfg.Assets))
			for _, asset := range cfg.Assets {
				stats := localByAsset[asset.Name]
				status := "new"
				if _, err := os.Stat(asset.Path); os.IsNotExist(err) {
					status = "missing"
					if latest.ID != "" {
						if remoteStats, ok := remoteByAsset[asset.Name]; ok {
							status = "evicted"
							stats = remoteStats
						}
					}
				} else if latest.ID != "" {
					if manifestAssetDigest(manifest, asset.Name) == manifestAssetDigest(latest.Manifest, asset.Name) {
						status = "unchanged"
					} else if _, ok := remoteByAsset[asset.Name]; ok {
						status = "changed"
					}
				}
				rows = append(rows, []string{asset.Name, asset.Path, status, strconv.Itoa(stats.Files), formatBytes(stats.Bytes)})
			}
			renderDataTable(c.stdout, []dataTableColumn{
				{Title: "Asset"},
				{Title: "Local path"},
				{Title: "Status"},
				{Title: "Files", Align: dataTableAlignRight},
				{Title: "Size", Align: dataTableAlignRight},
			}, rows)
			if len(untrackedLargeDirs) > 0 {
				fmt.Fprintln(c.stdout, "\nUntracked large directories:")
				untrackedRows := make([][]string, 0, len(untrackedLargeDirs))
				for _, dir := range untrackedLargeDirs {
					untrackedRows = append(untrackedRows, []string{dir.Path, formatBytes(dir.Bytes)})
				}
				renderDataTable(c.stdout, []dataTableColumn{
					{Title: "Path"},
					{Title: "Size", Align: dataTableAlignRight},
				}, untrackedRows)
				fmt.Fprintln(c.stdout, "Run `fugue data track <path>` if this directory is part of the training workspace.")
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&noProgress, "no-progress", false, "Disable progress rendering")
	cmd.Flags().IntVar(&hashConcurrency, "hash-concurrency", hashConcurrency, "Local file hashing concurrency")
	return cmd
}

func (c *CLI) renderAccountDataStatus(client *Client) error {
	workspaces, err := client.ListDataWorkspaces()
	if err != nil {
		return err
	}
	if c.wantsJSON() {
		return c.writeJSON(map[string]any{"local_bound": false, "workspaces": workspaces})
	}
	fmt.Fprintln(c.stdout, "No local data workspace is bound in this directory.")
	fmt.Fprintln(c.stdout)
	if len(workspaces) == 0 {
		fmt.Fprintln(c.stdout, "No data workspaces found.")
		fmt.Fprintln(c.stdout)
		fmt.Fprintln(c.stdout, "Use:")
		fmt.Fprintln(c.stdout, "  fugue data track <path>")
		return nil
	}
	fmt.Fprintln(c.stdout, "Your data workspaces:")
	backendNames := map[string]string{}
	if backends, err := client.ListDataBackends(); err == nil {
		for _, b := range backends {
			backendNames[b.ID] = b.Name
		}
	}
	rows := make([][]string, 0, len(workspaces))
	for _, workspace := range workspaces {
		backend := strings.TrimSpace(workspace.StorageBackendID)
		if name := backendNames[backend]; name != "" {
			backend = name
		}
		if backend == "" {
			backend = "default"
		}
		rows = append(rows, []string{
			workspace.Name,
			backend,
			strconv.Itoa(len(workspace.Assets)),
			formatBytes(workspace.UsedBytes),
			formatTime(workspace.UpdatedAt),
		})
	}
	renderDataTable(c.stdout, []dataTableColumn{
		{Title: "Workspace"},
		{Title: "Backend"},
		{Title: "Assets", Align: dataTableAlignRight},
		{Title: "Used", Align: dataTableAlignRight},
		{Title: "Updated"},
	}, rows)
	fmt.Fprintln(c.stdout)
	fmt.Fprintln(c.stdout, "Use:")
	fmt.Fprintln(c.stdout, "  fugue data workspace use <workspace>")
	fmt.Fprintln(c.stdout, "  fugue data clone <workspace>")
	fmt.Fprintln(c.stdout, "  fugue data track <path>")
	return nil
}

func (c *CLI) newDataPushCommand() *cobra.Command {
	var version, message, assetName string
	var dryRun, noResume, noProgress bool
	var concurrency int
	hashConcurrency := defaultDataHashWorkerCount()
	cmd := &cobra.Command{
		Use:   "push",
		Short: "Upload changed data assets and create a new data version",
		Example: strings.TrimSpace(`
  fugue data push
  fugue data push --version before-provider-move
  fugue data push --asset checkpoints --version checkpoint-step-8000
  fugue data push --dry-run
  fugue data push --no-resume
`),
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := readDataConfig(".")
			if err != nil {
				return err
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			workspace, err := c.ensureRemoteDataWorkspace(client, cfg)
			if err != nil {
				return err
			}
			estimate, err := estimateDataManifestScan(".", cfg, assetName)
			if err != nil {
				return err
			}
			scanProgress := newDataProgressRenderer(c.stdout, !noProgress && !c.wantsJSON(), "Hashing local data", estimate.Bytes)
			manifest, pathsByDigest, err := scanDataManifestWithConcurrency(".", cfg, assetName, scanProgress.advance, hashConcurrency)
			if err != nil {
				return err
			}
			scanProgress.finish()
			if dryRun {
				if c.wantsJSON() {
					return c.writeJSON(map[string]any{"workspace": workspace, "manifest": manifest, "dry_run": true})
				}
				renderDataKeyValueTable(c.stdout, [][]string{
					{"Data workspace", workspace.Name},
					{"Plan", "upload"},
					{"Assets", strconv.Itoa(len(cfg.Assets))},
					{"Files", strconv.Itoa(manifest.FileCount)},
					{"Upload size", formatBytes(manifest.TotalBytes)},
				})
				return nil
			}
			manifestDigest := digestDataManifest(manifest)
			var plan dataUploadPlanResponse
			var resumed bool
			if !noResume {
				if state, ok, err := findDataTransferState(".", model.DataTransferDirectionUpload, workspace.ID, "", manifestDigest); err != nil {
					return err
				} else if ok {
					refresh, err := client.RefreshDataTransferAuthorizationPage(state.TransferID, 0, dataTransferBlobPageLimit)
					if err == nil {
						plan = dataUploadPlanResponse{
							Workspace:       refresh.Workspace,
							Transfer:        refresh.Transfer,
							Manifest:        manifest,
							Blobs:           mergeDataPlanBlobsWithState(refresh.Blobs, state),
							BlobsTotal:      refresh.BlobsTotal,
							BlobsOffset:     refresh.BlobsOffset,
							BlobsLimit:      refresh.BlobsLimit,
							BlobsNextOffset: refresh.BlobsNextOffset,
						}
						resumed = true
					}
				}
			}
			if !resumed {
				plan, err = client.PlanDataUpload(workspace.ID, version, message, manifest)
				if err != nil {
					return err
				}
			}
			if manifest.FileCount > 0 && len(plan.Blobs) == 0 {
				return fmt.Errorf("upload plan returned no blob entries for %d files", manifest.FileCount)
			}
			if !c.wantsJSON() {
				action := "Planning upload"
				if resumed {
					action = "Resuming upload"
				}
				renderDataKeyValueTable(c.stdout, [][]string{
					{"Data workspace", workspace.Name},
					{"Action", action},
					{"Transfer", plan.Transfer.ID},
					{"Files", strconv.Itoa(manifest.FileCount)},
					{"Upload size", formatBytes(manifest.TotalBytes)},
				})
				fmt.Fprintln(c.stdout)
			}
			state := dataTransferState{
				TransferID:     plan.Transfer.ID,
				Direction:      model.DataTransferDirectionUpload,
				WorkspaceID:    workspace.ID,
				Version:        strings.TrimSpace(version),
				ManifestDigest: manifestDigest,
				Blobs:          plan.Blobs,
			}
			if !noResume {
				if err := saveDataTransferState(".", state); err != nil {
					return err
				}
			}
			if err := c.uploadDataPlanBlobs(client, workspace.ID, plan.Transfer.ID, manifestDigest, plan.Blobs, pathsByDigest, !noResume, noProgress, concurrency, manifest.TotalBytes, plan.BlobsOffset, plan.BlobsLimit, plan.BlobsNextOffset); err != nil {
				_, _ = client.CompleteDataTransfer(plan.Transfer.ID, map[string]any{"error_code": "upload_failed", "error_message": err.Error()})
				return err
			}
			complete, err := client.CompleteDataTransfer(plan.Transfer.ID, map[string]any{
				"version":    strings.TrimSpace(version),
				"message":    message,
				"manifest":   manifest,
				"bytes_done": manifest.TotalBytes,
				"files_done": manifest.FileCount,
			})
			if err != nil {
				return err
			}
			_ = removeDataTransferState(".", plan.Transfer.ID)
			if c.wantsJSON() {
				return c.writeJSON(complete)
			}
			renderDataKeyValueTable(c.stdout, [][]string{
				{"Created version", complete.Snapshot.Version},
				{"ID", complete.Snapshot.ID},
				{"Files", strconv.Itoa(complete.Snapshot.FileCount)},
				{"Size", formatBytes(complete.Snapshot.TotalBytes)},
			})
			return nil
		},
	}
	cmd.Flags().StringVar(&version, "version", "", "Version label. Defaults to latest")
	cmd.Flags().StringVar(&message, "message", "", "Version message")
	cmd.Flags().StringVar(&assetName, "asset", "", "Only push one asset")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Show upload plan without uploading")
	cmd.Flags().IntVar(&concurrency, "concurrency", defaultDataTransferConcurrency, "Transfer concurrency")
	cmd.Flags().IntVar(&hashConcurrency, "hash-concurrency", hashConcurrency, "Local file hashing concurrency")
	cmd.Flags().BoolVar(&noResume, "no-resume", false, "Ignore local transfer resume state")
	cmd.Flags().BoolVar(&noProgress, "no-progress", false, "Disable progress rendering")
	return cmd
}

func (c *CLI) newDataPullCommand() *cobra.Command {
	var version, assetName, toPath string
	var verify, dryRun, keepLocal, overwrite, prune, confirm, noResume, noProgress bool
	var concurrency int
	hashConcurrency := defaultDataHashWorkerCount()
	cmd := &cobra.Command{
		Use:   "pull [asset-or-path...]",
		Short: "Download a data workspace version into the current project",
		Example: strings.TrimSpace(`
  fugue data pull
  fugue data pull kernel.pt
  fugue data pull kernel-pt
  fugue data pull ./models/kernel.pt
  fugue data pull --version before-provider-move
  fugue data pull --asset dataset
  fugue data pull --asset checkpoints --to /mnt/nvme/checkpoints
  fugue data pull --dry-run
  fugue data pull --overwrite
  fugue data pull --prune --confirm
`),
		Args: cobra.ArbitraryArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := readDataConfig(".")
			if err != nil {
				return err
			}
			selectedAssets, err := selectDataPullAssets(cfg, assetName, args)
			if err != nil {
				return err
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			workspace, err := c.ensureRemoteDataWorkspace(client, cfg)
			if err != nil {
				return err
			}
			assets := []string{}
			for _, asset := range selectedAssets {
				assets = append(assets, asset.Name)
			}
			planResp, err := client.PlanDataDownload(workspace.ID, version, assets)
			if err != nil {
				return err
			}
			targetCfg := cfg
			if toPath != "" {
				if len(selectedAssets) != 1 {
					return fmt.Errorf("--to requires exactly one asset selector")
				}
				for idx := range targetCfg.Assets {
					if targetCfg.Assets[idx].Name == selectedAssets[0].Name {
						targetCfg.Assets[idx].Path = toPath
					}
				}
			}
			preflightBytes, err := estimatePullPreflightHashBytes(".", targetCfg, planResp.Manifest)
			if err != nil {
				return err
			}
			preflightProgress := newDataProgressRenderer(c.stdout, !noProgress && !c.wantsJSON(), "Checking local files", preflightBytes)
			pullPlan, err := buildPullPlanWithConcurrency(".", targetCfg, planResp.Manifest, overwrite, keepLocal, prune, preflightProgress.advance, hashConcurrency)
			if err != nil {
				return err
			}
			preflightProgress.finish()
			if dryRun || len(pullPlan.Conflicts) > 0 {
				if c.wantsJSON() {
					return c.writeJSON(map[string]any{"workspace": workspace, "snapshot": planResp.Snapshot, "plan": pullPlan, "dry_run": dryRun})
				}
				renderPullPreflight(c.stdout, workspace, planResp.Snapshot, pullPlan)
				if len(pullPlan.Conflicts) > 0 && !dryRun {
					return fmt.Errorf("pull preflight found conflicts")
				}
				return nil
			}
			if prune && !confirm && len(pullPlan.Prune) > 0 {
				return fmt.Errorf("--prune requires --confirm before deleting %d local files", len(pullPlan.Prune))
			}
			progress := newDataProgressRenderer(c.stdout, !noProgress && !c.wantsJSON(), "Download", totalManifestFileBytes(pullPlan.Download))
			for _, removePath := range pullPlan.Prune {
				if prune && confirm {
					if err := os.Remove(removePath); err != nil && !os.IsNotExist(err) {
						return err
					}
				}
			}
			if !noResume {
				if err := saveDataTransferState(".", dataTransferState{
					TransferID:     planResp.Transfer.ID,
					Direction:      model.DataTransferDirectionDownload,
					WorkspaceID:    workspace.ID,
					SnapshotID:     planResp.Snapshot.ID,
					Version:        planResp.Snapshot.Version,
					ManifestDigest: planResp.Snapshot.ManifestDigest,
					Blobs:          planResp.Blobs,
				}); err != nil {
					return err
				}
			}
			if _, _, err := c.downloadDataManifestEntriesPaged(client, planResp.Transfer.ID, ".", targetCfg, pullPlan.Download, planResp.Blobs, planResp.BlobsOffset, planResp.BlobsLimit, planResp.BlobsNextOffset, !noResume, overwrite, noProgress, concurrency, progress); err != nil {
				return err
			}
			progress.finish()
			if verify {
				verifyProgress := newDataProgressRenderer(c.stdout, !noProgress && !c.wantsJSON(), "Verifying local data", totalManifestFileBytes(planResp.Manifest.Entries))
				if err := verifyPulledManifestWithConcurrency(".", targetCfg, planResp.Manifest, verifyProgress.advance, hashConcurrency); err != nil {
					return err
				}
				verifyProgress.finish()
			}
			complete, err := client.CompleteDataTransfer(planResp.Transfer.ID, map[string]any{
				"snapshot_id": planResp.Snapshot.ID,
				"bytes_done":  planResp.Manifest.TotalBytes,
				"files_done":  planResp.Manifest.FileCount,
			})
			if err != nil {
				return err
			}
			_ = removeDataTransferState(".", planResp.Transfer.ID)
			if c.wantsJSON() {
				return c.writeJSON(complete)
			}
			renderDataKeyValueTable(c.stdout, [][]string{
				{"Restored version", planResp.Snapshot.Version},
				{"Files", strconv.Itoa(planResp.Snapshot.FileCount)},
				{"Size", formatBytes(planResp.Snapshot.TotalBytes)},
			})
			return nil
		},
	}
	cmd.Flags().StringVar(&version, "version", "", "Version to pull. Defaults to latest")
	cmd.Flags().StringVar(&assetName, "asset", "", "Only pull one asset selector")
	cmd.Flags().StringVar(&toPath, "to", "", "Override target path for a single asset")
	cmd.Flags().BoolVar(&verify, "verify", false, "Verify restored files after download")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Show pull plan without downloading")
	cmd.Flags().BoolVar(&keepLocal, "keep-local", false, "Skip conflicting local files")
	cmd.Flags().BoolVar(&overwrite, "overwrite", false, "Overwrite conflicting local files")
	cmd.Flags().BoolVar(&prune, "prune", false, "Delete local files absent from the version manifest")
	cmd.Flags().BoolVar(&confirm, "confirm", false, "Required with --prune to delete extra local files")
	cmd.Flags().BoolVar(&noResume, "no-resume", false, "Ignore local transfer resume state")
	cmd.Flags().BoolVar(&noProgress, "no-progress", false, "Disable progress rendering")
	cmd.Flags().IntVar(&concurrency, "concurrency", 8, "Transfer concurrency")
	cmd.Flags().IntVar(&hashConcurrency, "hash-concurrency", hashConcurrency, "Local file hashing concurrency")
	return cmd
}

func (c *CLI) newDataEvictCommand() *cobra.Command {
	var confirm, dryRun, noProgress bool
	hashConcurrency := defaultDataHashWorkerCount()
	cmd := &cobra.Command{
		Use:   "evict [asset...]",
		Short: "Free local space for data assets already saved in the latest version",
		Example: strings.TrimSpace(`
  fugue data evict
  fugue data evict checkpoints
  fugue data evict checkpoints outputs --confirm
  fugue data pull
`),
		Args: cobra.ArbitraryArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := readDataConfig(".")
			if err != nil {
				return err
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			workspace, err := c.ensureRemoteDataWorkspace(client, cfg)
			if err != nil {
				return err
			}
			workspaceResp, err := client.GetDataWorkspace(workspace.ID)
			if err != nil {
				return err
			}
			latest := workspaceResp.LatestSnapshot
			if latest.ID == "" {
				return fmt.Errorf("no remote data version exists for workspace %s; run fugue data push first", workspace.Name)
			}
			fullLatest, err := client.GetDataSnapshot(workspace.ID, latest.ID)
			if err != nil {
				return err
			}
			latest = fullLatest.Snapshot
			selected, err := selectDataEvictAssets(cfg, args)
			if err != nil {
				return err
			}
			selectedCfg := cfg
			selectedCfg.Assets = selected
			estimate, err := estimateDataManifestScanAllowMissing(".", selectedCfg, "")
			if err != nil {
				return err
			}
			scanProgress := newDataProgressRenderer(c.stdout, !noProgress && !c.wantsJSON(), "Checking local data", estimate.Bytes)
			localManifest, _, _, err := scanDataManifestWithConcurrencyAllowMissing(".", selectedCfg, "", scanProgress.advance, hashConcurrency)
			if err != nil {
				return err
			}
			scanProgress.finish()
			plan, err := buildDataEvictPlan(".", selected, localManifest, latest.Manifest)
			if err != nil {
				return err
			}
			if c.wantsJSON() && (dryRun || !confirm || len(plan.Blocked) > 0) {
				if err := c.writeJSON(map[string]any{"workspace": workspace, "latest_snapshot": latest, "plan": plan, "dry_run": dryRun || !confirm}); err != nil {
					return err
				}
			} else if !c.wantsJSON() {
				renderDataEvictPlan(c.stdout, workspace, latest, plan, !confirm || dryRun)
			}
			if len(plan.Blocked) > 0 {
				return fmt.Errorf("evict blocked for %d asset(s)", len(plan.Blocked))
			}
			if dryRun || !confirm {
				return nil
			}
			selectedByName := map[string]model.DataAsset{}
			for _, asset := range selected {
				selectedByName[asset.Name] = asset
			}
			for _, item := range plan.Evict {
				asset, ok := selectedByName[item.Name]
				if !ok {
					return fmt.Errorf("asset %q is not tracked", item.Name)
				}
				if err := removeDataAssetPath(".", asset); err != nil {
					return err
				}
			}
			if len(plan.Evict) == 0 {
				if c.wantsJSON() {
					return c.writeJSON(map[string]any{"workspace": workspace, "latest_snapshot": latest, "plan": plan, "evicted": plan.Evict, "dry_run": false})
				}
				return nil
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"workspace": workspace, "latest_snapshot": latest, "plan": plan, "evicted": plan.Evict, "dry_run": false})
			}
			fmt.Fprintln(c.stdout)
			renderDataKeyValueTable(c.stdout, [][]string{
				{"Evicted assets", strconv.Itoa(len(plan.Evict))},
				{"Freed", formatBytes(totalDataEvictPlanBytes(plan.Evict))},
			})
			return nil
		},
	}
	cmd.Flags().BoolVar(&confirm, "confirm", false, "Delete safe local asset paths after verification")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Show evict plan without deleting local files")
	cmd.Flags().BoolVar(&noProgress, "no-progress", false, "Disable progress rendering")
	cmd.Flags().IntVar(&hashConcurrency, "hash-concurrency", hashConcurrency, "Local file hashing concurrency")
	return cmd
}

func (c *CLI) newDataCloneCommand() *cobra.Command {
	var toPath, version, assetName, grant string
	var noProgress bool
	var concurrency int
	hashConcurrency := defaultDataHashWorkerCount()
	cmd := &cobra.Command{
		Use:   "clone <workspace>",
		Short: "Clone a data workspace into a target directory",
		Example: strings.TrimSpace(`
  fugue data clone my-training-project
  fugue data clone my-training-project --to /workspace/my-training-project
  fugue data clone my-training-project --version before-provider-move --asset dataset
`),
		Args: cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			workspaceName := strings.TrimSpace(args[0])
			workspaceResp, err := client.GetDataWorkspace(workspaceName)
			if err != nil {
				return err
			}
			target := strings.TrimSpace(toPath)
			if target == "" {
				target = workspaceResp.Workspace.Slug
			}
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
			cfg := dataConfig{
				Version:   1,
				Workspace: workspaceResp.Workspace.Name,
				Assets:    workspaceResp.Workspace.Assets,
				Ignore:    defaultDataIgnore,
			}
			if err := writeDataConfig(target, cfg); err != nil {
				return err
			}
			_ = grant
			planResp, err := client.PlanDataDownload(workspaceResp.Workspace.ID, version, compactStrings([]string{assetName}))
			if err == nil {
				preflightBytes, err := estimatePullPreflightHashBytes(target, cfg, planResp.Manifest)
				if err != nil {
					return err
				}
				preflightProgress := newDataProgressRenderer(c.stdout, !noProgress && !c.wantsJSON(), "Checking local files", preflightBytes)
				pullPlan, err := buildPullPlanWithConcurrency(target, cfg, planResp.Manifest, false, false, false, preflightProgress.advance, hashConcurrency)
				if err != nil {
					return err
				}
				preflightProgress.finish()
				if len(pullPlan.Conflicts) > 0 {
					renderPullPreflight(c.stdout, workspaceResp.Workspace, planResp.Snapshot, pullPlan)
					return fmt.Errorf("pull preflight found conflicts")
				}
				progress := newDataProgressRenderer(c.stdout, !noProgress && !c.wantsJSON(), "Download", totalManifestFileBytes(pullPlan.Download))
				if _, _, err := c.downloadDataManifestEntriesPaged(client, planResp.Transfer.ID, target, cfg, pullPlan.Download, planResp.Blobs, planResp.BlobsOffset, planResp.BlobsLimit, planResp.BlobsNextOffset, true, false, noProgress, concurrency, progress); err != nil {
					return err
				}
				progress.finish()
				if _, err := client.CompleteDataTransfer(planResp.Transfer.ID, map[string]any{"snapshot_id": planResp.Snapshot.ID, "bytes_done": planResp.Manifest.TotalBytes, "files_done": planResp.Manifest.FileCount}); err != nil {
					return err
				}
			} else if version != "" || assetName != "" {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"workspace": workspaceResp.Workspace, "path": target})
			}
			renderDataKeyValueTable(c.stdout, [][]string{
				{"Data workspace", workspaceResp.Workspace.Name},
				{"Path", target},
			})
			return nil
		}),
	}
	cmd.Flags().StringVar(&toPath, "to", "", "Target directory")
	cmd.Flags().StringVar(&version, "version", "", "Version to pull after cloning")
	cmd.Flags().StringVar(&assetName, "asset", "", "Only pull one asset after cloning")
	cmd.Flags().StringVar(&grant, "grant", "", "Data grant secret")
	cmd.Flags().BoolVar(&noProgress, "no-progress", false, "Disable progress rendering")
	cmd.Flags().IntVar(&concurrency, "concurrency", 8, "Transfer concurrency")
	cmd.Flags().IntVar(&hashConcurrency, "hash-concurrency", hashConcurrency, "Local file hashing concurrency")
	return cmd
}

func (c *CLI) newDataGCCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "gc",
		Short: "Inspect and sweep unreferenced data objects",
		Example: strings.TrimSpace(`
  fugue data gc sweep
  fugue data gc sweep my-training-project --retention-days 14
  fugue data gc sweep my-training-project --retention-days 14 --confirm
`),
	}
	var retentionDays int
	var confirm bool
	sweep := &cobra.Command{
		Use:   "sweep [workspace]",
		Short: "Sweep unreferenced data objects after the retention window",
		Example: strings.TrimSpace(`
  fugue data gc sweep
  fugue data gc sweep my-training-project --retention-days 14
  fugue data gc sweep my-training-project --retention-days 14 --confirm
`),
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			workspaceID := ""
			if len(args) > 0 {
				workspaceID = args[0]
			} else {
				cfg, err := readDataConfig(".")
				if err != nil {
					return err
				}
				workspaceID = cfg.Workspace
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			resp, err := client.SweepDataWorkspaceGC(workspaceID, retentionDays, !confirm, confirm)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(resp)
			}
			mode := "delete"
			if resp.GC.DryRun {
				mode = "dry-run"
			}
			renderDataKeyValueTable(c.stdout, [][]string{
				{"GC sweep", resp.Workspace.Name},
				{"Mode", mode},
				{"Candidates", strconv.Itoa(len(resp.GC.Candidates))},
				{"Deleted", strconv.Itoa(resp.GC.Deleted)},
				{"Deleted bytes", formatBytes(resp.GC.DeletedBytes)},
			})
			return nil
		},
	}
	sweep.Flags().IntVar(&retentionDays, "retention-days", 7, "Only sweep objects older than this many days")
	sweep.Flags().BoolVar(&confirm, "confirm", false, "Actually delete unreferenced objects. Without this, sweep is dry-run")
	cmd.AddCommand(sweep)
	return cmd
}

func (c *CLI) newDataDoctorCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "doctor",
		Short: "Diagnose local data workspace configuration",
		Example: strings.TrimSpace(`
  fugue data doctor
  fugue data doctor --json
`),
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := readDataConfig(".")
			if err != nil {
				return err
			}
			var warnings []string
			for _, asset := range cfg.Assets {
				if _, err := os.Lstat(asset.Path); err != nil {
					warnings = append(warnings, fmt.Sprintf("%s: %v", asset.Path, err))
				}
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"config": cfg, "warnings": warnings})
			}
			rows := [][]string{{"Data workspace", cfg.Workspace}}
			if len(warnings) == 0 {
				rows = append(rows, []string{"Status", "ok"})
			} else {
				rows = append(rows, []string{"Status", "warning"})
				renderDataKeyValueTable(c.stdout, rows)
				fmt.Fprintln(c.stdout, "\nWarnings:")
				warningRows := make([][]string, 0, len(warnings))
				for _, warning := range warnings {
					warningRows = append(warningRows, []string{warning})
				}
				renderDataTable(c.stdout, []dataTableColumn{{Title: "Warning"}}, warningRows)
				return nil
			}
			renderDataKeyValueTable(c.stdout, rows)
			return nil
		},
	}
}
