package cli

import (
	"fmt"
	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"github.com/spf13/cobra"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

type appStorageView struct {
	AppID             string                            `json:"app_id"`
	Enabled           bool                              `json:"enabled"`
	StorageMode       string                            `json:"storage_mode"`
	PersistentStorage *model.AppPersistentStorageSpec   `json:"persistent_storage,omitempty"`
	Mounts            []model.AppPersistentStorageMount `json:"mounts,omitempty"`
}

func (c *CLI) newAppStorageCommand() *cobra.Command {
	return newGroupCmd("storage",
		"Inspect and manage an app's persistent storage", nil, c.newAppStorageShowCommand(),
		c.newAppStorageSetCommand(),
		c.newAppStorageUnmountCommand(), c.newAppStorageCapacityCommand(),
		c.newAppStorageReplicationCommand(),
		c.newAppStorageResetCommand(),
		c.newAppStorageDisableCommand())
}

func (c *CLI) newAppStorageReplicationCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "replication",
		Short: "Inspect and update persistent volume replication",
		Long: strings.TrimSpace(`
Volume replication is the storage-level continuity policy for an app's
persistent volume. It is separate from app/database failover targets.
`),
	}
	cmd.AddCommand(
		c.newAppStorageReplicationShowCommand(),
		c.newAppStorageReplicationSetCommand(),
		c.newAppStorageReplicationDisableCommand(),
	)
	return cmd
}

func (c *CLI) newAppStorageReplicationShowCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "show <app>",
		Aliases: []string{"get", "status"},
		Short:   "Show persistent volume replication policy",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			app, err = client.GetApp(app.ID)
			if err != nil {
				return err
			}
			return c.renderAppStorageReplicationState(app, nil, false)
		}),
	}
}

func (c *CLI) newAppStorageReplicationSetCommand() *cobra.Command {
	opts := struct {
		Mode     string
		Schedule string
		Wait     bool
	}{Mode: model.AppVolumeReplicationModeManual, Wait: true}
	cmd := &cobra.Command{
		Use:   "set <app>",
		Short: "Set persistent volume replication policy",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			mode, err := model.NormalizeAppVolumeReplicationMode(opts.Mode)
			if err != nil {
				return err
			}
			if mode == model.AppVolumeReplicationModeDisabled {
				return fmt.Errorf("use 'app storage replication disable' to disable replication")
			}
			if mode == model.AppVolumeReplicationModeManual && strings.TrimSpace(opts.Schedule) != "" {
				return fmt.Errorf("--schedule is only valid with --mode scheduled")
			}
			if mode == model.AppVolumeReplicationModeScheduled && strings.TrimSpace(opts.Schedule) == "" {
				opts.Schedule = model.DefaultAppVolumeReplicationSchedule
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			response, err := client.PatchAppVolumeReplication(app.ID, &model.AppVolumeReplicationSpec{Mode: mode, Schedule: strings.TrimSpace(opts.Schedule)})
			if err != nil {
				return err
			}
			response, err = c.waitForAppSpecMutation(client, app.ID, response, opts.Wait)
			if err != nil {
				return err
			}
			return c.renderAppStorageReplicationState(response.App, response.Operation, response.AlreadyCurrent)
		},
	}
	cmd.Flags().StringVar(&opts.Mode, "mode", opts.Mode, "Replication mode: manual or scheduled")
	cmd.Flags().StringVar(&opts.Schedule, "schedule", "", "Cron schedule for scheduled replication")
	cmd.Flags().BoolVar(&opts.Wait, "wait", opts.Wait, "Wait for the deploy operation to complete")
	return cmd
}

func (c *CLI) newAppStorageReplicationDisableCommand() *cobra.Command {
	opts := struct {
		Wait bool
	}{Wait: true}
	cmd := &cobra.Command{
		Use:     "disable <app>",
		Aliases: []string{"clear", "off"},
		Short:   "Disable persistent volume replication",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
			response, err := client.PatchAppVolumeReplication(app.ID, nil)
			if err != nil {
				return err
			}
			response, err = c.waitForAppSpecMutation(client, app.ID, response, opts.Wait)
			if err != nil {
				return err
			}
			return c.renderAppStorageReplicationState(response.App, response.Operation, response.AlreadyCurrent)
		}),
	}
	cmd.Flags().BoolVar(&opts.Wait, "wait", opts.Wait, "Wait for the deploy operation to complete")
	return cmd
}

func (c *CLI) newAppStorageShowCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "show <app>",
		Aliases: []string{"get", "status"},
		Short:   "Show the app persistent storage configuration",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			app, err = client.GetApp(app.ID)
			if err != nil {
				return err
			}
			if ps := app.Spec.PersistentStorage; ps.CapacityManaged() && !ps.AccountStorage() {
				v, err := doOpenAPIQuery[sc.View](client, opGetAppStorageCapacity, url.Values{"view": {"allocation"}}, nil, app.ID)
				if err != nil {
					return err
				}
				return c.renderAppStorageState(app, nil, false, v)
			}
			return c.renderAppStorageState(app, nil, false)
		}),
	}
}

func (c *CLI) newAppStorageSetCommand() *cobra.Command {
	opts := struct {
		StorageScope string
		StorageSize  string
		StorageClass string
		StorageMode  string
		Mounts       []string
		MountFiles   []string
		Wait         bool
	}{Wait: true}
	cmd := &cobra.Command{
		Use:   "set <app>",
		Short: "Create or update persistent storage mounts for an app",
		Long: strings.TrimSpace(`
Use --mount for directories and --mount-file for persisted files seeded from a
local file.
`),
		Args: cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			app, err = client.GetApp(app.ID)
			if err != nil {
				return err
			}
			workingDir, err := os.Getwd()
			if err != nil {
				return fmt.Errorf("get working directory: %w", err)
			}
			spec := cloneAppSpec(app.Spec)
			storage, err := appStorageForMutation(spec)
			if err != nil {
				return err
			}
			storage = cloneAppPersistentStorageSpec(storage)
			if storage == nil {
				storage = &model.AppPersistentStorageSpec{}
			}
			if strings.TrimSpace(opts.StorageSize) != "" {
				storage.StorageSize = strings.TrimSpace(opts.StorageSize)
			}
			if strings.TrimSpace(opts.StorageClass) != "" {
				storage.StorageClassName = strings.TrimSpace(opts.StorageClass)
			}
			if strings.TrimSpace(opts.StorageMode) != "" {
				mode, err := model.NormalizeAppPersistentStorageMode(opts.StorageMode)
				if err != nil {
					return err
				}
				storage.Mode = mode
				switch mode {
				case model.AppPersistentStorageModeSharedProjectRWX:
					storage.ClaimName = ""
				default:
					storage.SharedSubPath = ""
				}
			}
			if len(opts.Mounts) > 0 || len(opts.MountFiles) > 0 {
				existing := cloneAppPersistentStorageMounts(storage.Mounts)
				nextMounts, err := buildUpdatedAppStorageMounts(workingDir, existing, opts.Mounts, opts.MountFiles)
				if err != nil {
					return err
				}
				storage.Mounts = nextMounts
			}
			if len(storage.Mounts) == 0 {
				storage.Mounts = []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: model.DefaultAppWorkspaceMountPath, Mode: 0o755},
				}
			}
			if spec.PersistentStorage == nil && spec.Workspace == nil {
				if err = chooseStorageScope(client, app.TenantID, spec.RuntimeID, opts.StorageScope, storage, spec.Replicas <= 1 && spec.Postgres == nil); err != nil {
					return err
				}
			} else if opts.StorageScope != "" {
				return fmt.Errorf("an existing mount keeps its storage contract")
			}
			if err = storage.ValidateCapacityScope(); err != nil {
				return err
			}
			spec.Workspace = nil
			spec.PersistentStorage = storage
			response, err := client.DeployApp(app.ID, &spec)
			if err != nil {
				return err
			}
			finalApp := app
			if opts.Wait {
				waitedApp, finalOp, err := c.waitForSingleAppOperation(client, app.ID, response.Operation, true)
				if err != nil {
					return err
				}
				if waitedApp != nil {
					finalApp = *waitedApp
				}
				if finalOp != nil {
					response.Operation = *finalOp
				}
			} else {
				finalApp.Spec = spec
			}
			return c.renderAppStorageState(finalApp, &response.Operation, false)
		}),
	}
	cmd.Flags().StringVar(&opts.StorageScope, "storage-scope", "", "New storage contract, account or volume (default from workspace)")
	cmd.Flags().StringVar(&opts.StorageSize, "size", "", "Persistent storage size, for example 10Gi")
	cmd.Flags().StringVar(&opts.StorageClass, "class", "", "Persistent storage class")
	cmd.Flags().StringVar(&opts.StorageMode, "mode", "", "Persistent storage mode: dedicated_pvc or movable_rwo")
	cmd.Flags().StringArrayVar(&opts.Mounts, "mount", nil, "Directory mount path to persist, for example /data")
	cmd.Flags().StringArrayVar(&opts.MountFiles, "mount-file", nil, "Persist one file from a local source: <absolute-path>[:mode]=<local-file>")
	cmd.Flags().BoolVar(&opts.Wait, "wait", opts.Wait, "Wait for the deploy operation to complete")
	return cmd
}

func (c *CLI) newAppStorageResetCommand() *cobra.Command {
	opts := struct {
		Wait bool
	}{Wait: true}
	cmd := &cobra.Command{
		Use:   "reset <app>",
		Short: "Reset the app persistent storage on the next deploy",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			app, err = client.GetApp(app.ID)
			if err != nil {
				return err
			}
			spec := cloneAppSpec(app.Spec)
			resetToken, err := randomResetToken()
			if err != nil {
				return err
			}
			switch {
			case spec.PersistentStorage != nil:
				spec.PersistentStorage = cloneAppPersistentStorageSpec(spec.PersistentStorage)
				spec.PersistentStorage.ResetToken = resetToken
			case spec.Workspace != nil:
				spec.Workspace = cloneAppWorkspaceSpec(spec.Workspace)
				spec.Workspace.ResetToken = resetToken
			default:
				return fmt.Errorf("app does not have persistent storage configured")
			}
			response, err := client.DeployApp(app.ID, &spec)
			if err != nil {
				return err
			}
			finalApp := app
			if opts.Wait {
				waitedApp, finalOp, err := c.waitForSingleAppOperation(client, app.ID, response.Operation, true)
				if err != nil {
					return err
				}
				if waitedApp != nil {
					finalApp = *waitedApp
				}
				if finalOp != nil {
					response.Operation = *finalOp
				}
			} else {
				finalApp.Spec = spec
			}
			return c.renderAppStorageState(finalApp, &response.Operation, true)
		}),
	}
	cmd.Flags().BoolVar(&opts.Wait, "wait", opts.Wait, "Wait for the deploy operation to complete")
	return cmd
}

func (c *CLI) newAppStorageDisableCommand() *cobra.Command {
	opts := struct {
		Wait bool
	}{Wait: true}
	cmd := &cobra.Command{
		Use:     "disable <app>",
		Aliases: []string{"off"},
		Short:   "Disable the app persistent storage",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			app, err = client.GetApp(app.ID)
			if err != nil {
				return err
			}
			if app.Spec.PersistentStorage == nil && app.Spec.Workspace == nil {
				return c.renderAppStorageState(app, nil, false)
			}
			spec := cloneAppSpec(app.Spec)
			spec.PersistentStorage = nil
			spec.Workspace = nil
			response, err := client.DeployApp(app.ID, &spec)
			if err != nil {
				return err
			}
			finalApp := app
			if opts.Wait {
				waitedApp, finalOp, err := c.waitForSingleAppOperation(client, app.ID, response.Operation, true)
				if err != nil {
					return err
				}
				if waitedApp != nil {
					finalApp = *waitedApp
				}
				if finalOp != nil {
					response.Operation = *finalOp
				}
			} else {
				finalApp.Spec = spec
			}
			return c.renderAppStorageState(finalApp, &response.Operation, false)
		}),
	}
	cmd.Flags().BoolVar(&opts.Wait, "wait", opts.Wait, "Wait for the deploy operation to complete")
	return cmd
}

func appStorageForMutation(spec model.AppSpec) (*model.AppPersistentStorageSpec, error) {
	if spec.PersistentStorage != nil {
		return cloneAppPersistentStorageSpec(spec.PersistentStorage), nil
	}
	if spec.Workspace != nil {
		return nil, fmt.Errorf("legacy workspace storage is no longer supported; migrate the app to persistent_storage before using app storage set")
	}
	return nil, nil
}

func appStorageViewFromSpec(app model.App) appStorageView {
	mode := "disabled"
	storage := cloneAppPersistentStorageSpec(app.Spec.PersistentStorage)
	mounts := []model.AppPersistentStorageMount(nil)
	if storage != nil {
		mode = "persistent_storage"
		mounts = cloneAppPersistentStorageMounts(storage.Mounts)
	}
	return appStorageView{AppID: app.ID, Enabled: mode != "disabled", StorageMode: mode, PersistentStorage: storage, Mounts: mounts}
}

func (c *CLI) renderAppStorageState(app model.App, operation *model.Operation, resetRequested bool, capacity ...sc.View) error {
	outputApp := redactAppForOutput(app)
	view := appStorageViewFromSpec(outputApp)
	if c.wantsJSON() {
		payload := map[string]any{"app": outputApp, "storage": view}
		if len(capacity) > 0 {
			payload["capacity"] = capacity[0]
		}
		if operation != nil {
			payload["operation"] = redactOperationPtrForOutput(operation)
		}
		if resetRequested {
			payload["reset_requested"] = true
		}
		return c.writeJSON(payload)
	}
	pairs := []string{"app_id", view.AppID, "storage_enabled", fmt.Sprintf("%t", view.Enabled), "storage_mode", view.StorageMode}
	if len(capacity) > 0 {
		v := capacity[0]
		pairs = append(pairs, "storage_reservation", string(v.Desired.Reservation), "capacity_state", v.Effective.State, "volume_id", v.VolumeID, "binding_revision", strconv.FormatInt(v.Revision, 10))
		if v.Policy != nil {
			pairs = append(pairs, "policy_source", v.Policy.Source, "allocation_mode", v.Policy.Mode)
			if v.Effective.SharedPressure != "" {
				pairs = append(pairs, "shared_pressure", v.Effective.SharedPressure)
			}
		}
		if v.Budget != nil {
			pairs = append(pairs, "tenant_authorized_bytes", strconv.FormatInt(v.Budget.Authorized, 10), "tenant_available_to_authorize_bytes", strconv.FormatInt(v.Budget.Available, 10))
		}
		for _, metric := range []struct {
			label string
			n     *int64
		}{{"used_bytes", v.Effective.Used}, {"effective_limit_bytes", v.Effective.Limit}, {"effective_reservation_bytes", v.Effective.Reserved}, {"write_headroom_bytes", v.Effective.WriteHeadroom}, {"shared_available_bytes", v.Effective.Shared}} {
			display := "unknown"
			if metric.n != nil {
				display = strconv.FormatInt(*metric.n, 10)
			}
			pairs = append(pairs, metric.label, display)
		}
	}
	if operation != nil {
		pairs = append(pairs, "operation_id", operation.ID)
	}
	if resetRequested {
		pairs = append(pairs, "reset_requested", "true")
	}
	switch view.StorageMode {
	case "persistent_storage":
		if view.PersistentStorage.AccountStorage() {
			pairs = append(pairs, "capacity_scope", "account", "mount_count", strconv.Itoa(len(view.PersistentStorage.Mounts)))
			if app.StorageSummary != nil {
				pairs = append(pairs, "storage_state", app.StorageSummary.State)
			}
			break
		}
		pairs = append(pairs, "persistent_mode", strings.TrimSpace(view.PersistentStorage.Mode), "storage_size", strings.TrimSpace(view.PersistentStorage.StorageSize), "storage_class", strings.TrimSpace(view.PersistentStorage.StorageClassName), "mount_count", fmt.Sprintf("%d", len(view.PersistentStorage.Mounts)))
	default:
		pairs = append(pairs, "mount_count", "0")
	}
	if err := writeKVs(c.stdout, pairs...); err != nil {
		return err
	}
	if len(view.Mounts) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(c.stdout); err != nil {
		return err
	}
	return writeAppStorageMountTable(c.stdout, view.Mounts)
}

func (c *CLI) renderAppStorageReplicationState(app model.App, operation *model.Operation, alreadyCurrent bool) error {
	replication := app.Spec.VolumeReplication
	mode := model.AppVolumeReplicationModeDisabled
	schedule := ""
	if replication != nil {
		if normalized, err := model.NormalizeAppVolumeReplicationMode(replication.Mode); err == nil && normalized != "" {
			mode = normalized
		}
		schedule = strings.TrimSpace(replication.Schedule)
		if mode == model.AppVolumeReplicationModeScheduled && schedule == "" {
			schedule = model.DefaultAppVolumeReplicationSchedule
		}
	}
	if c.wantsJSON() {
		return c.writeJSON(map[string]any{
			"app":                redactAppForOutput(app),
			"volume_replication": replication,
			"mode":               mode,
			"schedule":           schedule,
			"operation":          redactOperationPtrForOutput(operation),
			"already_current":    alreadyCurrent,
		})
	}
	pairs := []string{"app", formatDisplayName(app.Name, app.ID, c.showIDs()), "volume_replication_mode", mode, "schedule", firstNonEmpty(schedule, "-")}
	if operation != nil {
		pairs = append(pairs, "operation_id", operation.ID)
	}
	if alreadyCurrent {
		pairs = append(pairs, "already_current", "true")
	}
	return writeKVs(c.stdout, pairs...)
}

func writeAppStorageMountTable(w io.Writer, mounts []model.AppPersistentStorageMount) error {
	sorted := append([]model.AppPersistentStorageMount(nil), mounts...)
	sort.Slice(sorted, func(i, j int) bool {
		if compare := strings.Compare(sorted[i].Path, sorted[j].Path); compare != 0 {
			return compare < 0
		}
		return strings.Compare(sorted[i].Kind, sorted[j].Kind) < 0
	})
	return writeTabTable(w,
		"PATH\tKIND\tSECRET\tMODE", func(tw *errWriter) {
			for _, mount := range sorted {
				tw.Printf("%s\t%s\t%t\t%s\n", mount.Path, mount.Kind, mount.Secret, formatFileMode(mount.Mode))
			}
		})
}

func buildUpdatedAppStorageMounts(workingDir string, existing []model.AppPersistentStorageMount, mountSpecs, mountFileSpecs []string) ([]model.AppPersistentStorageMount, error) {
	mounts := cloneAppPersistentStorageMounts(existing)
	for _, raw := range mountSpecs {
		mount, err := parseAppStorageDirectoryMount(raw)
		if err != nil {
			return nil, err
		}
		mounts, err = upsertAppStorageMount(mounts, mount)
		if err != nil {
			return nil, err
		}
	}
	for _, raw := range mountFileSpecs {
		mount, err := parseAppStorageFileMount(workingDir, raw)
		if err != nil {
			return nil, err
		}
		mounts, err = upsertAppStorageMount(mounts, mount)
		if err != nil {
			return nil, err
		}
	}
	return mounts, nil
}

func parseAppStorageDirectoryMount(raw string) (model.AppPersistentStorageMount, error) {
	pathValue, err := model.NormalizeAppPersistentStorageMountPath(model.AppPersistentStorageMountKindDirectory, strings.TrimSpace(raw))
	if err != nil {
		return model.AppPersistentStorageMount{}, err
	}
	return model.AppPersistentStorageMount{Kind: model.AppPersistentStorageMountKindDirectory, Path: pathValue, Mode: 0o755}, nil
}

func parseAppStorageFileMount(workingDir, raw string) (model.AppPersistentStorageMount, error) {
	target, localFile, ok := strings.Cut(strings.TrimSpace(raw), "=")
	if !ok || strings.TrimSpace(localFile) == "" {
		return model.AppPersistentStorageMount{}, fmt.Errorf("mount file %q must use <absolute-path>[:mode]=<local-file>", raw)
	}
	pathValue, modeValue, err := parsePathWithOptionalMode(target, 0o644)
	if err != nil {
		return model.AppPersistentStorageMount{}, err
	}
	content, err := readUTF8LocalFile(workingDir, localFile)
	if err != nil {
		return model.AppPersistentStorageMount{}, err
	}
	return model.AppPersistentStorageMount{Kind: model.AppPersistentStorageMountKindFile, Path: pathValue, SeedContent: content, Mode: modeValue}, nil
}

func upsertAppStorageMount(existing []model.AppPersistentStorageMount, mount model.AppPersistentStorageMount) ([]model.AppPersistentStorageMount, error) {
	next := make([]model.AppPersistentStorageMount, 0, len(existing)+1)
	replaced := false
	for _, current := range existing {
		if sameAppStorageMount(current, mount) {
			next = append(next, mount)
			replaced = true
			continue
		}
		if model.AppPersistentStorageMountPathConflict(current, mount) {
			return nil, fmt.Errorf("mount path %s overlaps existing mount %s", mount.Path, current.Path)
		}
		next = append(next, current)
	}
	if !replaced {
		next = append(next, mount)
	}
	sort.Slice(next, func(i, j int) bool {
		if compare := strings.Compare(next[i].Path, next[j].Path); compare != 0 {
			return compare < 0
		}
		return strings.Compare(next[i].Kind, next[j].Kind) < 0
	})
	return next, nil
}

func sameAppStorageMount(left, right model.AppPersistentStorageMount) bool {
	return strings.EqualFold(strings.TrimSpace(left.Kind), strings.TrimSpace(right.Kind)) &&
		strings.EqualFold(strings.TrimSpace(left.Path), strings.TrimSpace(right.Path))
}

func parsePathWithOptionalMode(raw string, defaultMode int32) (string, int32, error) {
	target := strings.TrimSpace(raw)
	if target == "" {
		return "", 0, fmt.Errorf("target path is required")
	}
	modeValue := defaultMode
	pathValue := target
	if strings.HasPrefix(target, "/") {
		lastColon := strings.LastIndex(target, ":")
		if lastColon > 0 {
			candidatePath := strings.TrimSpace(target[:lastColon])
			candidateMode := strings.TrimSpace(target[lastColon+1:])
			if strings.HasPrefix(candidatePath, "/") && candidateMode != "" {
				parsedMode, err := parseFileMode(candidateMode)
				if err != nil {
					return "", 0, fmt.Errorf("invalid mode %q: %w", candidateMode, err)
				}
				pathValue = candidatePath
				modeValue = parsedMode
			}
		}
	}
	normalizedPath, err := model.NormalizeAppPersistentStorageMountPath(model.AppPersistentStorageMountKindFile, pathValue)
	if err != nil {
		return "", 0, err
	}
	return normalizedPath, modeValue, nil
}

func parseFileMode(raw string) (int32, error) {
	value, err := strconv.ParseInt(strings.TrimSpace(raw), 8, 32)
	if err != nil {
		return 0, err
	}
	if value < 0 || value > 0o777 {
		return 0, fmt.Errorf("mode must be between 000 and 777")
	}
	return int32(value), nil
}

func readUTF8LocalFile(workingDir, rawPath string) (string, error) {
	localPath := strings.TrimSpace(rawPath)
	if localPath == "" {
		return "", fmt.Errorf("local file is required")
	}
	if !filepath.IsAbs(localPath) {
		localPath = filepath.Join(workingDir, localPath)
	}
	data, err := os.ReadFile(localPath)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", localPath, err)
	}
	if !utf8.Valid(data) {
		return "", fmt.Errorf("file %s is not valid UTF-8", localPath)
	}
	return string(data), nil
}
