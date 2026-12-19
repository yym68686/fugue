package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"github.com/spf13/cobra"
)

func accountCapacity(client *Client, tenant string) (sc.AccountCapacity, error) {
	return doOpenAPIQuery[sc.AccountCapacity](client, opGetAccountStorageCapacity, queryValues("tenant_id", tenant), nil)
}

// Only a new, independent mount is eligible for a default. Never turn an
// existing binding, explicit class or explicit quantity into a different offer.
func chooseStorageScope(client *Client, tenant, runtime, scope string, ps *model.AppPersistentStorageSpec, eligible bool) error {
	if scope == "volume" {
		return nil
	}
	if scope != "" && scope != model.StorageScopeAccount {
		return fmt.Errorf("--storage-scope must be account or volume")
	}
	if ps == nil {
		if scope != "" {
			return fmt.Errorf("--storage-scope account requires a mount")
		}
		return nil
	}
	if scope == "" {
		if !eligible || ps.CapacityManaged() || ps.StorageClassName != "" || ps.StorageSize != "" || ps.Mode != "" && ps.Mode != model.AppPersistentStorageModeMovableRWO || ps.ClaimName != "" || len(ps.Mounts) == 0 {
			return nil
		}
		for _, m := range ps.Mounts {
			if m.Kind != model.AppPersistentStorageMountKindDirectory {
				return nil
			}
		}
		a, err := accountCapacity(client, tenant)
		if err != nil {
			// Older servers and restricted credentials cannot advertise a default.
			var ae *apiServerError
			if errors.As(err, &ae) && (ae.StatusCode == http.StatusForbidden || ae.StatusCode == http.StatusNotFound) {
				return nil
			}
			return err
		}
		if !a.Default || a.Capacity == 0 || a.Runtime != firstNonEmpty(runtime, model.DefaultManagedRuntimeID) {
			return nil
		}
		if !a.CanJoin {
			return fmt.Errorf("workspace storage cannot accept a new mount (%s), check fugue storage capacity", a.State)
		}
	}
	if !eligible || ps.Mode != "" && ps.Mode != model.AppPersistentStorageModeMovableRWO || ps.ClaimName != "" || ps.StorageClassName != "" {
		return fmt.Errorf("account storage requires a new independent single-writer mount")
	}
	ps.Mode = model.AppPersistentStorageModeMovableRWO
	ps.CapacityScope = model.StorageScopeAccount
	return ps.ValidateCapacityScope()
}

func chooseDeploymentStorage(client *Client, tenant, runtime string, opts deployCommonOptions, ps *model.AppPersistentStorageSpec) error {
	return chooseStorageScope(client, tenant, runtime, opts.StorageScope, ps, opts.Replicas <= 1 && !opts.ManagedPostgres)
}

func (c *CLI) newStorageCommand() *cobra.Command {
	capacity := &cobra.Command{Use: "capacity", Short: "Show the verified workspace application storage capacity", Args: cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			tenant := c.effectiveTenantID()
			if c.effectiveTenantName() != "" || c.effectiveAccount() != "" {
				var err error
				if tenant, err = c.resolveTenantSelection(client, tenant, c.effectiveTenantName()); err != nil {
					return err
				}
			}
			v, err := accountCapacity(client, tenant)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(v)
			}
			fields := []string{"state", v.State, "application_storage", fmt.Sprintf("%d GiB", v.Capacity>>30)}
			for _, m := range []struct {
				label string
				n     *int64
			}{{"used", v.Used}, {"remaining", v.Remaining}, {"pending", v.Pending}} {
				if m.n != nil {
					fields = append(fields, m.label, fmt.Sprintf("%.6f GiB (%d bytes)", float64(*m.n)/(1<<30), *m.n))
				}
			}
			if v.Observed != nil {
				fields = append(fields, "observed_at", v.Observed.Format(time.RFC3339))
			}
			if v.FileLimit != 0 {
				fields = append(fields, "file_limit", strconv.FormatInt(v.FileLimit, 10))
			}
			if v.FilesUsed != nil {
				fields = append(fields, "files_used", strconv.FormatInt(*v.FilesUsed, 10))
			}
			if v.Change != "" {
				fields = append(fields, "change_id", v.Change)
			}
			return writeKVs(c.stdout, fields...)
		})}
	capacity.AddCommand(c.accountStoragePlan(), c.accountStorageApply(), &cobra.Command{Use: "order <id>", Short: "Read a workspace storage order (billing administrator)", Args: cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			tenant, err := c.resolveTenantSelection(client, c.effectiveTenantID(), c.effectiveTenantName())
			if err != nil {
				return err
			}
			v, err := doOpenAPIQuery[sc.AccountChange](client, opGetAccountStorageChange, queryValues("tenant_id", tenant), nil, args[0])
			if err != nil {
				return err
			}
			if v.Tenant != tenant || v.ID != args[0] {
				return fmt.Errorf("invalid account storage receipt")
			}
			return c.writeJSON(v)
		})})
	return newGroupCmd("storage", "Workspace application storage", nil, capacity)
}

func (c *CLI) accountStoragePlan() *cobra.Command {
	var target int64
	var runtime, node string
	var increase bool
	cmd := &cobra.Command{Use: "plan", Short: "Preview workspace capacity and fees as JSON without placing an order", Args: cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			if target < 1 {
				return fmt.Errorf("provide a positive --gib target")
			}
			tenant, err := c.resolveTenantSelection(client, c.effectiveTenantID(), c.effectiveTenantName())
			if err != nil {
				return err
			}
			body := map[string]any{"tenant_id": tenant, "runtime_id": runtime, "capacity_gibibytes": target, "preview": true, "allow_total_increase": increase}
			if node != "" {
				body["node_name"] = node
			}
			v, err := doOpenAPI[sc.AccountChange](client, opChangeAccountStorageCapacity, body)
			if err != nil {
				return err
			}
			if v.Tenant != tenant || v.Runtime != runtime || v.Capacity != target || v.State != "preview" {
				return fmt.Errorf("invalid storage quote")
			}
			return c.writeJSON(v)
		})}
	cmd.Flags().Int64Var(&target, "gib", 0, "New total application storage in GiB")
	cmd.Flags().StringVar(&runtime, "runtime-id", model.DefaultManagedRuntimeID, "Managed runtime ID")
	cmd.Flags().StringVar(&node, "node", "", "Constrain placement to this node")
	cmd.Flags().BoolVar(&increase, "allow-total-increase", false, "Include any required increase to the paid storage total in this quote")
	return cmd
}

func (c *CLI) accountStorageApply() *cobra.Command {
	var file, key string
	cmd := &cobra.Command{Use: "apply", Short: "Confirm an exact reviewed JSON quote (billing administrator)", Args: cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			if strings.TrimSpace(key) == "" || len(key) > 200 || file == "" {
				return fmt.Errorf("provide --quote and --idempotency-key")
			}
			tenant, err := c.resolveTenantSelection(client, c.effectiveTenantID(), c.effectiveTenantName())
			if err != nil {
				return err
			}
			raw, err := os.ReadFile(file)
			if err != nil {
				return err
			}
			var v sc.AccountChange
			if json.Unmarshal(raw, &v) != nil || v.Tenant != tenant || v.State != "preview" || !v.Executable || len(v.Digest) != 64 || v.Node == "" || !v.AllowIncrease && v.TargetTotal > v.Total {
				return fmt.Errorf("expected an executable storage quote for the selected workspace")
			}
			preview := false
			input := sc.AccountRequest{Tenant: tenant, Runtime: v.Runtime, Node: v.Node, Preview: &preview, Capacity: v.Capacity, TargetTotal: v.TargetTotal, AllowIncrease: v.AllowIncrease, Digest: v.Digest, Expires: v.Expires}
			data, err := json.Marshal(input)
			if err != nil {
				return err
			}
			req, err := http.NewRequestWithContext(cmd.Context(), http.MethodPost, client.resolveURL(opChangeAccountStorageCapacity.buildPath()), bytes.NewReader(data))
			if err != nil {
				return err
			}
			req.Header.Set("Authorization", "Bearer "+client.token)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("If-Match", strconv.Quote(v.Digest))
			req.Header.Set("Idempotency-Key", key)
			raw, err = client.do(req)
			if err != nil {
				return err
			}
			var receipt sc.AccountChange
			if json.Unmarshal(raw, &receipt) != nil || receipt.ID == "" || receipt.Tenant != tenant || receipt.Digest != v.Digest {
				return fmt.Errorf("invalid storage order receipt, retry with the same key")
			}
			return c.writeJSON(receipt)
		})}
	cmd.Flags().StringVar(&file, "quote", "", "Reviewed JSON saved from fugue storage capacity plan")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "Stable order key, reused after an interrupted response")
	return cmd
}
