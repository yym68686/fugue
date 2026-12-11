package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"os"
	"strconv"
	"strings"
	"time"
)

func (c *CLI) newDataWorkspaceCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "workspace",
		Short: "List, show, and bind data workspaces",
		Example: strings.TrimSpace(`
  fugue data workspace ls
  fugue data workspace show
  fugue data workspace use my-training-project
  fugue data workspace set-backend my-training-project prod-r2
`),
	}
	cmd.AddCommand(
		c.newDataWorkspaceListCommand(),
		c.newDataWorkspaceDeleteCommand(),
		c.newDataWorkspaceRetireCommand(),
		c.newDataWorkspaceRetirementCommand(),
		c.newDataWorkspaceShowCommand(),
		c.newDataWorkspaceUseCommand(),
		c.newDataWorkspaceSetBackendCommand(),
		c.newDataWorkspaceAccessCommand(),
		c.newDataWorkspaceShareCommand(),
		c.newDataWorkspaceUnshareCommand(),
	)
	return cmd
}

func (c *CLI) newDataWorkspaceListCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "ls",
		Short: "List data workspaces",
		Example: strings.TrimSpace(`
  fugue data workspace ls
  fugue data workspace ls --json
`),
		Args: cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			workspaces, err := client.ListDataWorkspaces()
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"workspaces": workspaces})
			}
			rows := make([][]string, 0, len(workspaces))
			for _, workspace := range workspaces {
				rows = append(rows, []string{workspace.Name, workspace.StorageBackendID, formatBytes(workspace.UsedBytes)})
			}
			renderDataTable(c.stdout, []dataTableColumn{
				{Title: "Workspace"},
				{Title: "Backend"},
				{Title: "Used", Align: dataTableAlignRight},
			}, rows)
			return nil
		}),
	}
}

func (c *CLI) newDataWorkspaceShowCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "show [workspace]",
		Short: "Show a data workspace",
		Example: strings.TrimSpace(`
  fugue data workspace show
  fugue data workspace show my-training-project
`),
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := ""
			if len(args) > 0 {
				name = args[0]
			} else {
				cfg, err := readDataConfig(".")
				if err != nil {
					return err
				}
				name = cfg.Workspace
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			resp, err := client.GetDataWorkspace(name)
			if err != nil {
				return err
			}
			latest := resp.LatestSnapshot
			if !c.wantsJSON() && latest.ID != "" && len(latest.Manifest.Entries) == 0 {
				if fullLatest, fullErr := client.GetDataSnapshot(resp.Workspace.ID, latest.ID); fullErr == nil {
					latest = fullLatest.Snapshot
				}
			}
			if c.wantsJSON() {
				return c.writeJSON(resp)
			}
			summaryRows := [][]string{
				{"Data workspace", resp.Workspace.Name},
				{"Backend", resp.Workspace.StorageBackendID},
				{"Used", formatBytes(resp.Workspace.UsedBytes)},
			}
			if latest.ID != "" {
				summaryRows = append(summaryRows, []string{"Latest version", latest.Version})
				summaryRows = append(summaryRows, []string{"Latest files", fmt.Sprintf("%d", dataSnapshotFileCount(latest))})
				summaryRows = append(summaryRows, []string{"Latest size", formatBytes(dataSnapshotTotalBytes(latest))})
			}
			renderDataKeyValueTable(c.stdout, summaryRows)
			if len(resp.Workspace.Assets) > 0 {
				fmt.Fprintln(c.stdout, "\nAssets:")
				if latest.ID != "" {
					renderDataWorkspaceAssetsTable(c.stdout, resp.Workspace.Assets, latest.Manifest)
				} else {
					renderDataAssetsTable(c.stdout, resp.Workspace.Assets)
				}
			}
			return nil
		},
	}
}

func (c *CLI) newDataWorkspaceUseCommand() *cobra.Command {
	var replace bool
	cmd := &cobra.Command{
		Use:   "use <workspace>",
		Short: "Bind the current directory to an existing data workspace",
		Example: strings.TrimSpace(`
  fugue data workspace use my-training-project
  fugue data workspace use my-training-project --replace
  fugue data pull
`),
		Args: cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			resp, err := client.GetDataWorkspace(args[0])
			if err != nil {
				return err
			}
			if _, err := os.Stat(dataConfigPath); err == nil && !replace {
				return fmt.Errorf(".fugue/data.yaml already exists; pass --replace to overwrite the binding")
			}
			cfg := dataConfig{Version: 1, Workspace: resp.Workspace.Name, Assets: resp.Workspace.Assets, Ignore: defaultDataIgnore}
			if err := writeDataConfig(".", cfg); err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"workspace": resp.Workspace, "config": cfg})
			}
			renderDataKeyValueTable(c.stdout, [][]string{
				{"Data workspace", resp.Workspace.Name},
				{"Binding", ".fugue/data.yaml"},
			})
			fmt.Fprintln(c.stdout, "Run: fugue data pull")
			return nil
		}),
	}
	cmd.Flags().BoolVar(&replace, "replace", false, "Replace an existing .fugue/data.yaml binding")
	return cmd
}

func (c *CLI) newDataWorkspaceSetBackendCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "set-backend <workspace> <backend>",
		Short: "Set a workspace storage backend",
		Example: strings.TrimSpace(`
  fugue data workspace set-backend my-training-project prod-r2
`),
		Args: cobra.ExactArgs(2),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			workspace, err := client.PatchDataWorkspace(args[0], map[string]any{"storage_backend_id": args[1]})
			if err != nil {
				return err
			}
			return renderDataWorkspace(c, workspace.Workspace)
		}),
	}
}

type dataWorkspaceAccessTargetOptions struct {
	User   string
	Tenant string
	APIKey string
	Role   string
}

func (c *CLI) newDataWorkspaceAccessCommand() *cobra.Command {
	return newGroupCmd("access",
		"List persistent data workspace access", nil, &cobra.Command{
			Use:   "ls <workspace>",
			Short: "List persistent access grants for a data workspace",
			Example: strings.TrimSpace(`
  fugue data workspace access ls saebench-eval-weights
`),
			Args: cobra.ExactArgs(1),
			RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
				resp, err := client.GetDataWorkspace(args[0])
				if err != nil {
					return err
				}
				grants, err := doOpenAPIQueryField[[]model.DataWorkspaceAccessGrant](client, opListDataWorkspaceAccess, nil, nil, "grants", resp.Workspace.ID)
				if err != nil {
					return err
				}
				if c.wantsJSON() {
					return c.writeJSON(map[string]any{"workspace": resp.Workspace, "grants": grants})
				}
				renderDataKeyValueTable(c.stdout, [][]string{
					{"Data workspace", resp.Workspace.Name},
					{"Access grants", strconv.Itoa(len(grants))},
				})
				if len(grants) == 0 {
					return nil
				}
				rows := make([][]string, 0, len(grants))
				for _, grant := range grants {
					rows = append(rows, []string{grant.SubjectType, grant.SubjectID, grant.Role, formatTime(grant.UpdatedAt)})
				}
				renderDataTable(c.stdout, []dataTableColumn{
					{Title: "Subject"},
					{Title: "ID"},
					{Title: "Role"},
					{Title: "Updated"},
				}, rows)
				return nil
			}),
		})
}

func (c *CLI) newDataWorkspaceShareCommand() *cobra.Command {
	var opts dataWorkspaceAccessTargetOptions
	cmd := &cobra.Command{
		Use:   "share <workspace>",
		Short: "Grant persistent access to a data workspace",
		Example: strings.TrimSpace(`
  fugue data workspace share saebench-eval-weights --user user@example.com --role reader
  fugue data workspace share saebench-eval-weights --tenant my-workspace --role reader
  fugue data workspace share saebench-eval-weights --api-key apikey_123 --role reader
`),
		Args: cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			resp, err := client.GetDataWorkspace(args[0])
			if err != nil {
				return err
			}
			subjectType, subjectID, label, err := c.resolveDataWorkspaceAccessTarget(client, opts)
			if err != nil {
				return err
			}
			role := normalizeCLIDataWorkspaceAccessRole(opts.Role)
			if role == "" {
				return fmt.Errorf("invalid role %q; use reader, writer, or admin", opts.Role)
			}
			grant, err := client.GrantDataWorkspaceAccess(resp.Workspace.ID, subjectType, subjectID, role)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"workspace": resp.Workspace, "grant": grant}, func() error {
				return writeKVs(c.stdout, "data_workspace", resp.Workspace.Name, "subject", label, "role", grant.Role, "updated_at", formatTime(grant.UpdatedAt))
			})
		}),
	}
	addDataWorkspaceAccessTargetFlags(cmd, &opts, true)
	return cmd
}

func (c *CLI) newDataWorkspaceUnshareCommand() *cobra.Command {
	var opts dataWorkspaceAccessTargetOptions
	cmd := &cobra.Command{
		Use:     "unshare <workspace>",
		Aliases: []string{"revoke-access"},
		Short:   "Revoke persistent access to a data workspace",
		Example: strings.TrimSpace(`
  fugue data workspace unshare saebench-eval-weights --user user@example.com
  fugue data workspace unshare saebench-eval-weights --tenant my-workspace
  fugue data workspace unshare saebench-eval-weights --api-key apikey_123
`),
		Args: cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			resp, err := client.GetDataWorkspace(args[0])
			if err != nil {
				return err
			}
			subjectType, subjectID, label, err := c.resolveDataWorkspaceAccessTarget(client, opts)
			if err != nil {
				return err
			}
			removed, err := doOpenAPIQueryField[bool](client, opRevokeDataWorkspaceAccess, nil, nil, "removed", resp.Workspace.ID, subjectType, subjectID)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"workspace": resp.Workspace, "removed": removed}, func() error {
				return writeKVs(c.stdout, "data_workspace", resp.Workspace.Name, "subject", label, "removed", fmt.Sprintf("%t", removed))
			})
		}),
	}
	addDataWorkspaceAccessTargetFlags(cmd, &opts, false)
	return cmd
}

func addDataWorkspaceAccessTargetFlags(cmd *cobra.Command, opts *dataWorkspaceAccessTargetOptions, includeRole bool) {
	cmd.Flags().StringVar(&opts.User, "user", "", "Fugue user email for a tenant-level subject")
	cmd.Flags().StringVar(&opts.Tenant, "tenant", "", "Tenant/workspace name or id for a tenant-level subject")
	cmd.Flags().StringVar(&opts.APIKey, "api-key", "", "API key id or label for a token-level subject")
	if includeRole {
		cmd.Flags().StringVar(&opts.Role, "role", model.DataWorkspaceAccessRoleReader, "Access role: reader, writer, or admin")
	}
}

func (c *CLI) resolveDataWorkspaceAccessTarget(client *Client, opts dataWorkspaceAccessTargetOptions) (string, string, string, error) {
	count := 0
	if strings.TrimSpace(opts.User) != "" {
		count++
	}
	if strings.TrimSpace(opts.Tenant) != "" {
		count++
	}
	if strings.TrimSpace(opts.APIKey) != "" {
		count++
	}
	if count != 1 {
		return "", "", "", fmt.Errorf("pass exactly one of --user, --tenant, or --api-key")
	}
	if email := strings.TrimSpace(opts.User); email != "" {
		context, err := client.GetAuthContext()
		if err != nil {
			return "", "", "", fmt.Errorf("verify admin user targeting: %w", err)
		}
		if !context.Principal.PlatformAdmin {
			return "", "", "", fmt.Errorf("--user requires a platform-admin or bootstrap key; use --tenant when you already know the tenant id")
		}
		webClient, err := c.newWebClient("")
		if err != nil {
			return "", "", "", err
		}
		resolved, err := webClient.ResolveAdminWorkspace(email)
		if err != nil {
			return "", "", "", fmt.Errorf("resolve account workspace: %w", err)
		}
		tenantID := strings.TrimSpace(resolved.Workspace.TenantID)
		if tenantID == "" {
			return "", "", "", fmt.Errorf("account %s resolved without a tenant id", email)
		}
		return model.DataWorkspaceAccessSubjectTenant, tenantID, email, nil
	}
	if tenantRef := strings.TrimSpace(opts.Tenant); tenantRef != "" {
		tenant, err := c.resolveNamedTenant(client, tenantRef)
		if err != nil {
			return "", "", "", err
		}
		label := formatDisplayName(firstNonEmptyTrimmed(tenant.Name, tenant.Slug, tenant.ID), tenant.ID, c.showIDs())
		return model.DataWorkspaceAccessSubjectTenant, tenant.ID, label, nil
	}
	key, err := c.resolveNamedAPIKey(client, strings.TrimSpace(opts.APIKey))
	if err != nil {
		return "", "", "", err
	}
	label := formatDisplayName(firstNonEmptyTrimmed(key.Label, key.ID), key.ID, c.showIDs())
	return model.DataWorkspaceAccessSubjectAPIKey, key.ID, label, nil
}

func normalizeCLIDataWorkspaceAccessRole(raw string) string {
	switch strings.TrimSpace(strings.ToLower(raw)) {
	case "", model.DataWorkspaceAccessRoleReader, "read", "read-only", "readonly":
		return model.DataWorkspaceAccessRoleReader
	case model.DataWorkspaceAccessRoleWriter, "write", "read-write", "readwrite":
		return model.DataWorkspaceAccessRoleWriter
	case model.DataWorkspaceAccessRoleAdmin:
		return model.DataWorkspaceAccessRoleAdmin
	default:
		return ""
	}
}

func (c *CLI) newDataSnapshotCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "snapshot",
		Short: "List and inspect data versions",
		Example: strings.TrimSpace(`
  fugue data snapshot ls
  fugue data snapshot show before-provider-move
  fugue data snapshot diff before-provider-move latest
`),
	}
	cmd.AddCommand(c.newDataSnapshotDeleteCommand(),
		&cobra.Command{
			Use:   "ls",
			Short: "List data versions",
			Example: strings.TrimSpace(`
  fugue data snapshot ls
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
				snapshots, err := doOpenAPIQueryField[[]model.DataSnapshot](client, opListDataSnapshots, nil, nil, "snapshots", workspace.ID)
				if err != nil {
					return err
				}
				if c.wantsJSON() {
					return c.writeJSON(map[string]any{"snapshots": snapshots})
				}
				rows := make([][]string, 0, len(snapshots))
				for _, snapshot := range snapshots {
					rows = append(rows, []string{snapshot.Version, strconv.Itoa(snapshot.FileCount), formatBytes(snapshot.TotalBytes), snapshot.Message})
				}
				renderDataTable(c.stdout, []dataTableColumn{
					{Title: "Version"},
					{Title: "Files", Align: dataTableAlignRight},
					{Title: "Size", Align: dataTableAlignRight},
					{Title: "Message"},
				}, rows)
				return nil
			},
		},
		&cobra.Command{
			Use:   "show <version>",
			Short: "Show a data version",
			Example: strings.TrimSpace(`
  fugue data snapshot show before-provider-move
  fugue data snapshot show latest
`),
			Args: cobra.ExactArgs(1),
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
				snapshot, err := client.GetDataSnapshot(workspace.ID, args[0])
				if err != nil {
					return err
				}
				if c.wantsJSON() {
					return c.writeJSON(snapshot)
				}
				renderDataKeyValueTable(c.stdout, [][]string{
					{"Version", snapshot.Snapshot.Version},
					{"Files", strconv.Itoa(snapshot.Snapshot.FileCount)},
					{"Size", formatBytes(snapshot.Snapshot.TotalBytes)},
					{"Digest", snapshot.Snapshot.ManifestDigest},
				})
				return nil
			},
		},
	)
	cmd.AddCommand(&cobra.Command{
		Use:   "diff <from-version> <to-version>",
		Short: "Diff two data versions",
		Example: strings.TrimSpace(`
  fugue data snapshot diff before-provider-move latest
`),
		Args: cobra.ExactArgs(2),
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
			from, err := client.GetDataSnapshot(workspace.ID, args[0])
			if err != nil {
				return err
			}
			to, err := client.GetDataSnapshot(workspace.ID, args[1])
			if err != nil {
				return err
			}
			diff := diffDataManifests(from.Snapshot.Manifest, to.Snapshot.Manifest)
			if c.wantsJSON() {
				return c.writeJSON(diff)
			}
			renderDataKeyValueTable(c.stdout, [][]string{
				{"Added", strconv.Itoa(len(diff["added"]))},
				{"Removed", strconv.Itoa(len(diff["removed"]))},
				{"Changed", strconv.Itoa(len(diff["changed"]))},
			})
			return nil
		},
	})
	return cmd
}

func (c *CLI) newDataGrantCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "grant",
		Short: "Create and revoke data grants",
		Example: strings.TrimSpace(`
  fugue data grant create --version dataset-v3 --read-only --ttl 24h
  fugue data grant create my-training-project --version before-provider-move --read-only --ttl 6h
  fugue data grant revoke grant_123
`),
	}
	var version string
	var ttl time.Duration
	var readOnly bool
	create := &cobra.Command{
		Use:   "create [workspace]",
		Short: "Create a data grant",
		Example: strings.TrimSpace(`
  fugue data grant create --version dataset-v3 --read-only --ttl 24h
  fugue data grant create my-training-project --version before-provider-move --read-only --ttl 6h
`),
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := readDataConfig(".")
			if err != nil && len(args) == 0 {
				return err
			}
			workspaceName := cfg.Workspace
			if len(args) > 0 {
				workspaceName = args[0]
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			resp, err := client.GetDataWorkspace(workspaceName)
			if err != nil {
				return err
			}
			mode := "read-write"
			if readOnly {
				mode = "read-only"
			}
			grant, err := client.CreateDataGrant(resp.Workspace.ID, version, mode, int(ttl.Minutes()))
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(grant)
			}
			renderDataKeyValueTable(c.stdout, [][]string{
				{"Grant", "created"},
				{"Secret", fmt.Sprint(grant["secret"])},
			})
			return nil
		},
	}
	create.Flags().StringVar(&version, "version", "", "Version to grant")
	create.Flags().DurationVar(&ttl, "ttl", 24*time.Hour, "Grant TTL")
	create.Flags().BoolVar(&readOnly, "read-only", false, "Create a read-only grant")
	cmd.AddCommand(create, c.newDataGrantListCommand())
	cmd.AddCommand(&cobra.Command{
		Use:   "revoke <grant-id>",
		Short: "Revoke a data grant",
		Example: strings.TrimSpace(`
  fugue data grant revoke grant_123
`),
		Args: cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			resp, err := doOpenAPI[map[string]any](client, opRevokeDataGrant, nil, args[0])
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(resp)
			}
			renderDataKeyValueTable(c.stdout, [][]string{
				{"Grant", args[0]},
				{"Status", "revoked"},
			})
			return nil
		}),
	})
	return cmd
}

func (c *CLI) newDataTransferCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "transfer",
		Short: "Inspect and control data transfers",
		Example: strings.TrimSpace(`
  fugue data transfer ls
  fugue data transfer show data_transfer_123
  fugue data transfer watch data_transfer_123
  fugue data transfer resume data_transfer_123
  fugue data transfer cancel data_transfer_123
`),
	}
	cmd.AddCommand(c.newDataTransferWaitCommand(),
		&cobra.Command{
			Use:   "ls",
			Short: "List data transfers",
			Example: strings.TrimSpace(`
  fugue data transfer ls
`),
			Args: cobra.NoArgs,
			RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
				transfers, err := doOpenAPI[[]model.DataTransfer](client, opListDataTransfers, nil)
				if err != nil {
					return err
				}
				if c.wantsJSON() {
					return c.writeJSON(map[string]any{"transfers": transfers})
				}
				rows := make([][]string, 0, len(transfers))
				for _, transfer := range transfers {
					rows = append(rows, []string{transfer.ID, transfer.Direction, transfer.Status, transfer.WorkspaceID})
				}
				renderDataTable(c.stdout, []dataTableColumn{
					{Title: "Transfer"},
					{Title: "Direction"},
					{Title: "Status"},
					{Title: "Workspace"},
				}, rows)
				return nil
			}),
		},
		&cobra.Command{
			Use:   "show <transfer-id>",
			Short: "Show a data transfer",
			Example: strings.TrimSpace(`
  fugue data transfer show data_transfer_123
`),
			Args: cobra.ExactArgs(1),
			RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
				transfer, err := doOpenAPIQuery[map[string]any](client, opGetDataTransfer, queryValues("summary", "true"), nil, args[0])
				if err != nil {
					return err
				}
				return c.writeJSON(transfer)
			}),
		},
		&cobra.Command{
			Use:   "cancel <transfer-id>",
			Short: "Cancel a data transfer",
			Example: strings.TrimSpace(`
  fugue data transfer cancel data_transfer_123
`),
			Args: cobra.ExactArgs(1),
			RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
				resp, err := doOpenAPI[map[string]any](client, opCancelDataTransfer, nil, args[0])
				if err != nil {
					return err
				}
				return c.writeJSON(resp)
			}),
		},
	)
	watch := &cobra.Command{Use: "watch <transfer-id>", Short: "Watch a data transfer", Example: strings.TrimSpace(`
  fugue data transfer watch data_transfer_123
`), Args: cobra.ExactArgs(1), RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		lastWidth := 0
		for {
			transfer, err := client.GetDataTransferModel(args[0])
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				if err := c.writeJSON(map[string]any{"transfer": transfer}); err != nil {
					return err
				}
			} else {
				percent := 0.0
				if transfer.BytesTotal > 0 {
					percent = float64(transfer.BytesDone) / float64(transfer.BytesTotal) * 100
				}
				line := fmt.Sprintf("%s  %s  %5.1f%%  %s/%s  files %d/%d", transfer.ID, dataProgressBar(percent, 20), percent, formatBytes(transfer.BytesDone), formatBytes(transfer.BytesTotal), transfer.FilesDone, transfer.FilesTotal)
				width := dataDisplayWidth(line)
				padding := ""
				if lastWidth > width {
					padding = strings.Repeat(" ", lastWidth-width)
				}
				fmt.Fprintf(c.stdout, "\r%s%s", line, padding)
				lastWidth = width
			}
			switch transfer.Status {
			case model.DataTransferStatusCompleted, model.DataTransferStatusFailed, model.DataTransferStatusCanceled:
				if !c.wantsJSON() {
					fmt.Fprintln(c.stdout)
				}
				return nil
			}
			<-ticker.C
		}
	})}
	cmd.AddCommand(watch)
	var resumeConcurrency int
	resumeHashConcurrency := defaultDataHashWorkerCount()
	resume := &cobra.Command{Use: "resume <transfer-id>", Short: "Resume a data transfer", Example: strings.TrimSpace(`
  fugue data transfer resume data_transfer_123
`), Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		cfg, err := readDataConfig(".")
		if err != nil {
			return err
		}
		client, err := c.newClient()
		if err != nil {
			return err
		}
		transfer, err := client.GetDataTransferModel(args[0])
		if err != nil {
			return err
		}
		switch transfer.Direction {
		case model.DataTransferDirectionUpload:
			refresh, err := client.RefreshDataTransferAuthorizationPage(args[0], 0, dataTransferBlobPageLimit)
			if err != nil {
				return err
			}
			estimate, err := estimateDataManifestScan(".", cfg, "")
			if err != nil {
				return err
			}
			scanProgress := newDataProgressRenderer(c.stdout, !c.wantsJSON(), "Hashing local data", estimate.Bytes)
			manifest, pathsByDigest, err := scanDataManifestWithConcurrency(".", cfg, "", scanProgress.advance, resumeHashConcurrency)
			if err != nil {
				return err
			}
			scanProgress.finish()
			manifestDigest := digestDataManifest(manifest)
			if len(refresh.Manifest.Entries) > 0 {
				manifestDigest = digestDataManifest(refresh.Manifest)
			} else if len(refresh.Transfer.Manifest.Entries) > 0 {
				manifestDigest = digestDataManifest(refresh.Transfer.Manifest)
			}
			loadedState, loadedOK, err := loadDataTransferState(".", refresh.Transfer.ID)
			if err != nil {
				return err
			}
			state := uploadResumeStateFromRefresh(refresh, manifestDigest, loadedState, loadedOK)
			if err := saveDataTransferState(".", state); err != nil {
				return err
			}
			if err := c.uploadDataPlanBlobs(client, refresh.Transfer.WorkspaceID, refresh.Transfer.ID, manifestDigest, refresh.Blobs, pathsByDigest, true, false, resumeConcurrency, manifest.TotalBytes, refresh.BlobsOffset, refresh.BlobsLimit, refresh.BlobsNextOffset); err != nil {
				return err
			}
			manifestToComplete := refresh.Manifest
			if len(manifestToComplete.Entries) == 0 {
				manifestToComplete = refresh.Transfer.Manifest
			}
			if len(manifestToComplete.Entries) == 0 {
				manifestToComplete = manifest
			}
			complete, err := client.CompleteDataTransfer(refresh.Transfer.ID, map[string]any{
				"version":    refresh.Transfer.Version,
				"message":    refresh.Transfer.Message,
				"manifest":   manifestToComplete,
				"bytes_done": manifestToComplete.TotalBytes,
				"files_done": manifestToComplete.FileCount,
			})
			if err != nil {
				return err
			}
			_ = removeDataTransferState(".", refresh.Transfer.ID)
			if c.wantsJSON() {
				return c.writeJSON(complete)
			}
			renderDataKeyValueTable(c.stdout, [][]string{
				{"Transfer", refresh.Transfer.ID},
				{"Direction", refresh.Transfer.Direction},
				{"Status", "completed"},
			})
			return nil
		case model.DataTransferDirectionDownload:
			refresh, err := client.RefreshDataTransferAuthorization(args[0])
			if err != nil {
				return err
			}
			manifest := refresh.Manifest
			if len(manifest.Entries) == 0 {
				manifest = refresh.Transfer.Manifest
			}
			if len(manifest.Entries) == 0 {
				return fmt.Errorf("transfer %s does not include a manifest to resume", refresh.Transfer.ID)
			}
			preflightBytes, err := estimatePullPreflightHashBytes(".", cfg, manifest)
			if err != nil {
				return err
			}
			preflightProgress := newDataProgressRenderer(c.stdout, !c.wantsJSON(), "Checking local files", preflightBytes)
			pullPlan, err := buildPullPlanWithConcurrency(".", cfg, manifest, false, false, false, preflightProgress.advance, resumeHashConcurrency)
			if err != nil {
				return err
			}
			preflightProgress.finish()
			if len(pullPlan.Conflicts) > 0 {
				renderPullPreflight(c.stdout, refresh.Workspace, model.DataSnapshot{Version: refresh.Transfer.Version, Manifest: manifest}, pullPlan)
				return fmt.Errorf("pull preflight found conflicts")
			}
			progress := newDataProgressRenderer(c.stdout, !c.wantsJSON(), "Download", totalManifestFileBytes(pullPlan.Download))
			if _, _, err := c.downloadDataManifestEntriesPaged(client, refresh.Transfer.ID, ".", cfg, pullPlan.Download, refresh.Blobs, refresh.BlobsOffset, refresh.BlobsLimit, refresh.BlobsNextOffset, true, false, false, resumeConcurrency, progress); err != nil {
				return err
			}
			progress.finish()
			complete, err := client.CompleteDataTransfer(refresh.Transfer.ID, map[string]any{"snapshot_id": refresh.Transfer.SnapshotID, "bytes_done": manifest.TotalBytes, "files_done": manifest.FileCount})
			if err != nil {
				return err
			}
			_ = removeDataTransferState(".", refresh.Transfer.ID)
			if c.wantsJSON() {
				return c.writeJSON(complete)
			}
			renderDataKeyValueTable(c.stdout, [][]string{
				{"Transfer", refresh.Transfer.ID},
				{"Direction", refresh.Transfer.Direction},
				{"Status", "completed"},
			})
			return nil
		default:
			return fmt.Errorf("transfer %s direction %q is not resumable", transfer.ID, transfer.Direction)
		}
	}}
	resume.Flags().IntVar(&resumeConcurrency, "concurrency", defaultDataTransferConcurrency, "Transfer concurrency")
	resume.Flags().IntVar(&resumeHashConcurrency, "hash-concurrency", resumeHashConcurrency, "Local file hashing concurrency")
	cmd.AddCommand(resume)
	return cmd
}

func (c *CLI) newDataBackendCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "backend",
		Short: "Manage data storage backends",
		Example: strings.TrimSpace(`
  fugue data backend ls
  fugue data backend create prod-r2 --provider cloudflare-r2 --bucket fugue-data --account-id "$FUGUE_DATA_R2_ACCOUNT_ID"
  fugue data backend migrate my-training-project prod-r2 --cutover --confirm
  fugue data backend rotate-credentials prod-r2
`),
	}
	cmd.AddCommand(
		&cobra.Command{
			Use:   "ls",
			Short: "List data backends",
			Example: strings.TrimSpace(`
  fugue data backend ls
`),
			Args: cobra.NoArgs,
			RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
				backends, err := client.ListDataBackends()
				if err != nil {
					return err
				}
				if c.wantsJSON() {
					return c.writeJSON(map[string]any{"backends": backends})
				}
				rows := make([][]string, 0, len(backends))
				for _, backend := range backends {
					rows = append(rows, []string{backend.Name, backend.Provider, backend.Bucket})
				}
				renderDataTable(c.stdout, []dataTableColumn{
					{Title: "Backend"},
					{Title: "Provider"},
					{Title: "Bucket"},
				}, rows)
				return nil
			}),
		},
		c.newDataBackendCreateCommand(),
		c.newDataBackendMigrateCommand(),
		c.newDataBackendRollbackCommand(),
		c.newDataBackendRotateCredentialsCommand(),
		&cobra.Command{
			Use:   "show <backend>",
			Short: "Show a data backend",
			Example: strings.TrimSpace(`
  fugue data backend show prod-r2
`),
			Args: cobra.ExactArgs(1),
			RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
				backend, err := doOpenAPIQueryField[model.DataBackend](client, opGetDataBackend, nil, nil, "backend", args[0])
				if err != nil {
					return err
				}
				return c.writeJSON(map[string]any{"backend": backend})
			}),
		},
		&cobra.Command{
			Use:   "delete <backend>",
			Short: "Delete a data backend",
			Example: strings.TrimSpace(`
  fugue data backend delete old-r2
`),
			Args: cobra.ExactArgs(1),
			RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
				resp, err := doOpenAPI[map[string]any](client, opDeleteDataBackend, nil, args[0])
				if err != nil {
					return err
				}
				return c.writeJSON(resp)
			}),
		},
	)
	return cmd
}

func (c *CLI) newDataBackendRotateCredentialsCommand() *cobra.Command {
	var accessKeyID, secretAccessKey, sessionToken string
	cmd := &cobra.Command{
		Use:   "rotate-credentials <backend>",
		Short: "Rotate credentials for a data storage backend",
		Example: strings.TrimSpace(`
  fugue data backend rotate-credentials prod-r2
  fugue data backend rotate-credentials prod-r2 \
    --access-key-id "$FUGUE_DATA_BACKEND_ACCESS_KEY_ID" \
    --secret-access-key "$FUGUE_DATA_BACKEND_SECRET_ACCESS_KEY"
`),
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(accessKeyID) == "" || strings.TrimSpace(secretAccessKey) == "" {
				return fmt.Errorf("--access-key-id and --secret-access-key are required")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			backend, err := client.RotateDataBackendCredentials(args[0], model.DataBackendCredentials{AccessKeyID: accessKeyID, SecretAccessKey: secretAccessKey, Token: sessionToken})
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"backend": backend, "rotated": true})
			}
			renderDataKeyValueTable(c.stdout, [][]string{
				{"Data backend", backend.Name},
				{"Provider", backend.Provider},
				{"Credentials", "rotated"},
			})
			return nil
		},
	}
	cmd.Flags().StringVar(&accessKeyID, "access-key-id", os.Getenv("FUGUE_DATA_BACKEND_ACCESS_KEY_ID"), "New backend access key id. Defaults to FUGUE_DATA_BACKEND_ACCESS_KEY_ID")
	cmd.Flags().StringVar(&secretAccessKey, "secret-access-key", os.Getenv("FUGUE_DATA_BACKEND_SECRET_ACCESS_KEY"), "New backend secret access key. Defaults to FUGUE_DATA_BACKEND_SECRET_ACCESS_KEY")
	cmd.Flags().StringVar(&sessionToken, "session-token", os.Getenv("FUGUE_DATA_BACKEND_SESSION_TOKEN"), "New backend session token. Defaults to FUGUE_DATA_BACKEND_SESSION_TOKEN")
	return cmd
}

func (c *CLI) newDataBackendCreateCommand() *cobra.Command {
	var provider, bucket, region, endpoint, accountID, prefix, accessKeyID, secretAccessKey, sessionToken string
	cmd := &cobra.Command{
		Use:   "create <name>",
		Short: "Create a data storage backend",
		Example: strings.TrimSpace(`
  fugue data backend create prod-r2 \
    --provider cloudflare-r2 \
    --bucket fugue-data \
    --account-id "$FUGUE_DATA_R2_ACCOUNT_ID"

  fugue data backend create my-minio \
    --provider minio \
    --bucket fugue-data \
    --endpoint https://minio.example.com
`),
		Args: cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			if provider == model.DataBackendProviderCloudflareR2 && endpoint == "" && accountID != "" {
				endpoint = "https://" + accountID + ".r2.cloudflarestorage.com"
			}
			credentials := map[string]string{}
			if accessKeyID != "" {
				credentials["access_key_id"] = accessKeyID
			}
			if secretAccessKey != "" {
				credentials["secret_access_key"] = secretAccessKey
			}
			if sessionToken != "" {
				credentials["token"] = sessionToken
			}
			req := map[string]any{"name": args[0], "provider": provider, "bucket": bucket, "region": region, "endpoint": endpoint, "prefix": prefix}
			if len(credentials) > 0 {
				req["credentials"] = credentials
			}
			backend, err := client.CreateDataBackend(req)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"backend": backend})
			}
			renderDataKeyValueTable(c.stdout, [][]string{
				{"Data backend", backend.Name},
				{"Provider", backend.Provider},
				{"Bucket", backend.Bucket},
			})
			return nil
		}),
	}
	cmd.Flags().StringVar(&provider, "provider", model.DataBackendProviderCloudflareR2, "Provider: cloudflare-r2, backblaze-b2, s3, hugging-face, minio")
	cmd.Flags().StringVar(&bucket, "bucket", "", "Storage bucket")
	cmd.Flags().StringVar(&region, "region", "", "Storage region")
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "S3-compatible endpoint")
	cmd.Flags().StringVar(&accountID, "account-id", "", "Cloudflare account ID for R2 endpoint derivation")
	cmd.Flags().StringVar(&prefix, "prefix", "", "Object key prefix inside the bucket")
	cmd.Flags().StringVar(&accessKeyID, "access-key-id", os.Getenv("FUGUE_DATA_BACKEND_ACCESS_KEY_ID"), "Backend access key id. Defaults to FUGUE_DATA_BACKEND_ACCESS_KEY_ID")
	cmd.Flags().StringVar(&secretAccessKey, "secret-access-key", os.Getenv("FUGUE_DATA_BACKEND_SECRET_ACCESS_KEY"), "Backend secret access key. Defaults to FUGUE_DATA_BACKEND_SECRET_ACCESS_KEY")
	cmd.Flags().StringVar(&sessionToken, "session-token", os.Getenv("FUGUE_DATA_BACKEND_SESSION_TOKEN"), "Backend session token. Defaults to FUGUE_DATA_BACKEND_SESSION_TOKEN")
	return cmd
}

func (c *CLI) newDataBackendMigrateCommand() *cobra.Command {
	var dryRun, cutover, confirm bool
	cmd := &cobra.Command{
		Use:   "migrate <workspace> <target-backend>",
		Short: "Copy live workspace objects to another backend and optionally cut over",
		Example: strings.TrimSpace(`
  fugue data backend migrate my-training-project prod-r2 --dry-run
  fugue data backend migrate my-training-project prod-r2 --cutover --confirm
`),
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if cutover && !confirm {
				return fmt.Errorf("--cutover requires --confirm")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			resp, err := client.CreateDataBackendMigration(args[0], args[1], dryRun, cutover)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(resp)
			}
			rows := [][]string{
				{"Backend migration", resp.Transfer.Source + " -> " + resp.Transfer.Target},
				{"Status", resp.Transfer.Status},
				{"Objects", fmt.Sprintf("%d/%d", resp.Transfer.FilesDone, resp.Transfer.FilesTotal)},
				{"Bytes", formatBytes(resp.Transfer.BytesDone) + "/" + formatBytes(resp.Transfer.BytesTotal)},
			}
			if cutover && resp.Workspace.StorageBackendID == args[1] {
				rows = append(rows, []string{"Workspace backend", resp.Workspace.StorageBackendID})
			}
			renderDataKeyValueTable(c.stdout, rows)
			return nil
		},
	}
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Plan migration without copying objects")
	cmd.Flags().BoolVar(&cutover, "cutover", false, "Switch the workspace to the target backend after a successful copy")
	cmd.Flags().BoolVar(&confirm, "confirm", false, "Required with --cutover")
	return cmd
}

func (c *CLI) newDataBackendRollbackCommand() *cobra.Command {
	var confirm bool
	cmd := &cobra.Command{
		Use:   "rollback <workspace> <migration-transfer-id>",
		Short: "Roll a workspace backend pointer back to the source backend of a migration",
		Example: strings.TrimSpace(`
  fugue data backend rollback my-training-project data_transfer_123 --confirm
`),
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !confirm {
				return fmt.Errorf("backend migration rollback requires --confirm")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			resp, err := doOpenAPI[dataBackendMigrationResponse](client, opRollbackDataBackendMigration, nil, args[0], args[1])
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(resp)
			}
			renderDataKeyValueTable(c.stdout, [][]string{
				{"Workspace backend", resp.Workspace.StorageBackendID},
				{"Rollback transfer", resp.Transfer.ID},
			})
			return nil
		},
	}
	cmd.Flags().BoolVar(&confirm, "confirm", false, "Required to roll back a backend migration")
	return cmd
}
