package cli

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"github.com/spf13/cobra"
)

func topologyStorageOptions(opts deployCommonOptions) (map[string]model.ServicePersistentStorageOverride, error) {
	out, err := loadTopologyServicePersistentStorageOverrides(opts.ServiceStorageSizes)
	if err != nil || len(opts.ServiceStorageReservations)+len(opts.ServiceStorageScopes) == 0 {
		return out, err
	}
	if out == nil {
		out = map[string]model.ServicePersistentStorageOverride{}
	}
	for _, raw := range opts.ServiceStorageReservations {
		service, value, err := parseServiceStorageSizeSpec(raw)
		if err != nil {
			return nil, fmt.Errorf("expected --service-storage-reservation <service>=<quantity>")
		}
		n, err := sc.Bytes(value)
		if err != nil {
			return nil, err
		}
		item := out[service]
		if item.StorageReservation != "" {
			return nil, fmt.Errorf("duplicate reservation for %q", service)
		}
		item.StorageReservation = sc.Canonical(n)
		out[service] = item
	}
	for _, raw := range opts.ServiceStorageScopes {
		service, value, err := parseServiceStorageSizeSpec(raw)
		if err != nil || value != model.StorageScopeAccount {
			return nil, fmt.Errorf("expected --service-storage-scope <service>=account")
		}
		item := out[service]
		if item.CapacityScope != "" || item.StorageSize != "" || item.StorageReservation != "" {
			return nil, fmt.Errorf("duplicate or conflicting storage contract for %q", service)
		}
		item.CapacityScope = value
		out[service] = item
	}
	return out, nil
}

func deployStorageOptions(dir string, opts deployCommonOptions) (*model.AppPersistentStorageSpec, error) {
	ps, err := buildDeployPersistentStorage(dir, opts.StorageMode, opts.StorageSize, opts.StorageClass, opts.StorageMounts, opts.StorageFiles)
	if err != nil {
		return nil, err
	}
	if opts.StorageWriterPolicy != "" {
		if ps == nil {
			return nil, fmt.Errorf("--storage-writer-policy requires a persistent volume")
		}
		ps.WriterPolicy = opts.StorageWriterPolicy
		if err := model.ValidateAppStorageWriterPolicy(model.AppSpec{Replicas: opts.Replicas, PersistentStorage: ps}); err != nil {
			return nil, err
		}
	}
	if opts.StorageReservation == "" {
		return ps, nil
	}
	if ps == nil {
		return nil, fmt.Errorf("--storage-reservation requires the new volume's storage configuration")
	}
	n, err := sc.Bytes(opts.StorageReservation)
	if err != nil {
		return nil, err
	}
	ps.StorageReservation = sc.Canonical(n)
	return ps, nil
}

func (c *CLI) newAppStorageCapacityCommand() *cobra.Command {
	group := &cobra.Command{Use: "capacity", Short: "Inspect, preview or apply an application volume's limit and reservation"}
	group.AddCommand(c.storageCapacityAction(false), c.storageCapacityAction(true))
	return group
}

func (c *CLI) storageCapacityAction(apply bool) *cobra.Command {
	var size, reservation, expected, digest, key string
	var revision int64
	var replace, downtime, wait bool
	name, description := "plan", "Read verified storage capacity and optionally preview a new limit or reservation"
	if apply {
		name, description = "apply", "Apply the exact reviewed volume plan"
	}
	cmd := &cobra.Command{Use: name + " <app>", Short: description, Args: cobra.ExactArgs(1)}
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		q := url.Values{}
		for _, f := range []struct{ flag, key, raw string }{{"size", "storage_size", size}, {"reservation", "storage_reservation", reservation}} {
			if cmd.Flags().Changed(f.flag) {
				n, err := sc.Bytes(f.raw)
				if err != nil {
					return err
				}
				q.Set(f.key, string(sc.Canonical(n)))
			}
		}
		if apply {
			for _, s := range []string{expected, digest} {
				if b, err := hex.DecodeString(s); err != nil || len(b) != 32 || strings.ToLower(s) != s {
					return fmt.Errorf("use --expect and --plan-digest from a reviewed capacity plan")
				}
			}
			if revision < 1 || len(q) == 0 || strings.TrimSpace(key) == "" || len(key) > 200 {
				return fmt.Errorf("--revision, --idempotency-key and at least one target quantity are required")
			}
		}
		client, err := c.newClient()
		if err != nil {
			return err
		}
		app, err := c.resolveNamedApp(client, args[0])
		if err != nil {
			return err
		}
		if !apply {
			q.Set("view", "allocation")
			view, err := doOpenAPIQuery[sc.View](client, opGetAppStorageCapacity, q, nil, app.ID)
			if err != nil {
				return err
			}
			if view.VolumeID == "" || view.SpecHash == "" {
				return fmt.Errorf("server did not return storage capacity")
			}
			return c.writeJSON(view)
		}
		input := sc.Request{Size: sc.Quantity(q.Get("storage_size")), Reservation: sc.Quantity(q.Get("storage_reservation")), Digest: digest, Revision: &revision, AllowDowntime: downtime, AllowReplacement: replace}
		return c.postStorageOperation(cmd, client, opExecuteAppStorageCapacity.buildPath(app.ID), app.ID, expected, key, input, wait)
	}
	cmd.Flags().StringVar(&size, "size", "", "Target upper limit, e.g. 20Gi")
	cmd.Flags().StringVar(&reservation, "reservation", "", "Target guaranteed quantity, 0 or the full limit")
	if apply {
		cmd.Flags().StringVar(&expected, "expect", "", "Reviewed spec_sha256")
		cmd.Flags().Int64Var(&revision, "revision", 0, "Reviewed binding_revision")
		cmd.Flags().StringVar(&digest, "plan-digest", "", "Reviewed plan digest")
		cmd.Flags().StringVar(&key, "idempotency-key", "", "Stable request ID to reuse on retry")
		cmd.Flags().BoolVar(&replace, "allow-replacement", false, "Accept copying to a replacement volume and retaining the old one")
		cmd.Flags().BoolVar(&downtime, "allow-downtime", false, "Confirm the offline maintenance window")
		cmd.Flags().BoolVar(&wait, "wait", false, "Wait for the capacity operation to complete")
	}
	return cmd
}

func (c *CLI) postStorageOperation(cmd *cobra.Command, client *Client, endpoint, id, expected, key string, input any, wait bool) error {
	data, err := json.Marshal(input)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(cmd.Context(), http.MethodPost, client.resolveURL(endpoint), bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+client.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("If-Match", `"`+expected+`"`)
	req.Header.Set("Idempotency-Key", key)
	raw, err := client.do(req)
	if err != nil {
		return err
	}
	var out struct {
		Operation model.Operation `json:"operation"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return err
	}
	if out.Operation.Type != sc.Action || out.Operation.ID == "" || out.Operation.AppID != id {
		return fmt.Errorf("invalid storage operation receipt")
	}
	if wait {
		ops, err := c.waitForOperations(client, []model.Operation{out.Operation})
		if err != nil {
			return err
		}
		out.Operation = ops[0]
	}
	return c.writeJSON(map[string]any{"operation": redactOperationPtrForOutput(&out.Operation)})
}
