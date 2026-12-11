package cli

import (
	"encoding/json"
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

func (c *CLI) newAdminDiscoveryCommand() *cobra.Command {
	return newGroupCmd("discovery",
		"Inspect signed discovery state", nil, c.newAdminDiscoveryBundleCommand())
}

func (c *CLI) newAdminDiscoveryBundleCommand() *cobra.Command {
	return newGroupCmd("bundle",
		"Inspect and save the signed discovery bundle", nil, c.newAdminDiscoveryBundleShowCommand(),
		c.newAdminDiscoveryBundleDownloadCommand(),
		c.newAdminDiscoveryBundleDiffCommand())
}

func (c *CLI) newAdminDiscoveryBundleShowCommand() *cobra.Command {
	return newClientZeroArgCmd(c, "show", "Show the current signed discovery bundle", []string{"get"}, cobra.NoArgs, (*Client).GetDiscoveryBundle, "", writeDiscoveryBundleSummary)
}

func (c *CLI) newAdminDiscoveryBundleDownloadCommand() *cobra.Command {
	opts := struct {
		Output string
	}{}
	cmd := &cobra.Command{
		Use:   "download [path]",
		Short: "Save the current signed discovery bundle as JSON",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			outputPath := strings.TrimSpace(opts.Output)
			if len(args) > 0 {
				if outputPath != "" && outputPath != strings.TrimSpace(args[0]) {
					return fmt.Errorf("pass either [path] or --output, not both")
				}
				outputPath = strings.TrimSpace(args[0])
			}
			if outputPath == "" {
				return fmt.Errorf("output path is required")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			bundle, err := client.GetDiscoveryBundle()
			if err != nil {
				return err
			}
			raw, err := json.MarshalIndent(bundle, "", "  ")
			if err != nil {
				return fmt.Errorf("encode discovery bundle: %w", err)
			}
			raw = append(raw, '\n')
			if dir := filepath.Dir(outputPath); dir != "" && dir != "." {
				if err := os.MkdirAll(dir, 0o755); err != nil {
					return fmt.Errorf("create output directory: %w", err)
				}
			}
			if err := os.WriteFile(outputPath, raw, 0o600); err != nil {
				return fmt.Errorf("write discovery bundle: %w", err)
			}
			return c.renderJSONOr(map[string]any{"path": outputPath, "generation": bundle.Generation}, func() error {
				return writeKVs(c.stdout, "path", outputPath, "generation", strings.TrimSpace(bundle.Generation), "valid_until", formatTime(bundle.ValidUntil))
			})
		},
	}
	cmd.Flags().StringVarP(&opts.Output, "output", "o", "", "Output file path")
	return cmd
}

func (c *CLI) newAdminDiscoveryBundleDiffCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "diff <path>",
		Short: "Compare a saved discovery bundle with the current bundle",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			localBundle, err := readDiscoveryBundleFile(args[0])
			if err != nil {
				return err
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			currentBundle, err := client.GetDiscoveryBundle()
			if err != nil {
				return err
			}
			changed := discoveryBundleDiffs(localBundle, currentBundle)
			response := map[string]any{
				"same":                 len(changed) == 0,
				"changed":              changed,
				"local_generation":     localBundle.Generation,
				"current_generation":   currentBundle.Generation,
				"local_valid_until":    localBundle.ValidUntil,
				"current_valid_until":  currentBundle.ValidUntil,
				"local_generated_at":   localBundle.GeneratedAt,
				"current_generated_at": currentBundle.GeneratedAt,
			}
			return c.renderJSONOr(response, func() error { return writeDiscoveryBundleDiff(c.stdout, localBundle, currentBundle, changed) })
		},
	}
}

func readDiscoveryBundleFile(path string) (model.DiscoveryBundle, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return model.DiscoveryBundle{}, fmt.Errorf("read discovery bundle: %w", err)
	}
	var bundle model.DiscoveryBundle
	if err := json.Unmarshal(raw, &bundle); err != nil {
		return model.DiscoveryBundle{}, fmt.Errorf("decode discovery bundle: %w", err)
	}
	return bundle, nil
}

func writeDiscoveryBundleSummary(w io.Writer, bundle model.DiscoveryBundle) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(writeKVs(out, "schema_version", strings.TrimSpace(bundle.SchemaVersion), "generation", strings.TrimSpace(bundle.Generation), "previous_generation", firstNonEmpty(strings.TrimSpace(bundle.PreviousGeneration), "-"), "issuer", strings.TrimSpace(bundle.Issuer), "key_id", firstNonEmpty(strings.TrimSpace(bundle.KeyID), "-"), "generated_at", formatTime(bundle.GeneratedAt), "valid_until", formatTime(bundle.ValidUntil), "api_endpoints", formatInt(len(bundle.APIEndpoints)), "kubernetes", formatInt(len(bundle.Kubernetes)), "registry", formatInt(len(bundle.Registry)), "edge_groups", formatInt(len(bundle.EdgeGroups)), "edge_nodes", formatInt(len(bundle.EdgeNodes)), "dns_nodes", formatInt(len(bundle.DNSNodes)), "platform_routes", formatInt(len(bundle.PlatformRoutes))))
		if len(bundle.APIEndpoints) > 0 {
			out.Println("\n[api_endpoints]")
			out.Do(writeDiscoveryEndpointTable(out, bundle.APIEndpoints))
		}
		if len(bundle.Kubernetes) > 0 {
			out.Println("\n[kubernetes]")
			out.Do(writeDiscoveryKubernetesTable(out, bundle.Kubernetes))
		}
		if len(bundle.Registry) > 0 {
			out.Println("\n[registry]")
			out.Do(writeDiscoveryRegistryTable(out, bundle.Registry))
		}
		if len(bundle.EdgeGroups) > 0 {
			out.Println("\n[edge_groups]")
			out.Do(writeEdgeGroupTable(out, bundle.EdgeGroups))
		}
		if len(bundle.EdgeNodes) > 0 {
			out.Println("\n[edge_nodes]")
			out.Do(writeEdgeNodeTable(out, bundle.EdgeNodes))
		}
		if len(bundle.DNSNodes) > 0 {
			out.Println("\n[dns_nodes]")
			out.Do(writeDNSNodeTable(out, bundle.DNSNodes))
		}
		if len(bundle.PlatformRoutes) > 0 {
			out.Println("\n[platform_routes]")
			out.Do(writeDiscoveryPlatformRouteTable(out, bundle.PlatformRoutes))
		}
	})
}

func writeDiscoveryEndpointTable(w io.Writer, endpoints []model.DiscoveryEndpoint) error {
	sorted := append([]model.DiscoveryEndpoint(nil), endpoints...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
	return writeTabTable(w,
		"NAME\tURL", func(tw *errWriter) {
			for _, endpoint := range sorted {
				tw.Printf("%s\t%s\n", endpoint.Name, endpoint.URL)
			}
		})
}

func writeDiscoveryKubernetesTable(w io.Writer, endpoints []model.DiscoveryKubernetesEndpoint) error {
	sorted := append([]model.DiscoveryKubernetesEndpoint(nil), endpoints...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
	return writeTabTable(w,
		"NAME\tSERVER\tFALLBACKS\tREGISTRY\tCA_HASH", func(tw *errWriter) {
			for _, endpoint := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\n",
					endpoint.Name,
					firstNonEmpty(endpoint.Server, "-"),
					firstNonEmpty(strings.Join(endpoint.FallbackServers, ","), "-"),
					firstNonEmpty(endpoint.RegistryEndpoint, "-"),
					firstNonEmpty(endpoint.CAHash, "-"))
			}
		})
}

func writeDiscoveryRegistryTable(w io.Writer, endpoints []model.DiscoveryRegistryEndpoint) error {
	sorted := append([]model.DiscoveryRegistryEndpoint(nil), endpoints...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
	return writeTabTable(w,
		"NAME\tPUSH_BASE\tPULL_BASE\tMIRROR", func(tw *errWriter) {
			for _, endpoint := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\n",
					endpoint.Name,
					firstNonEmpty(endpoint.PushBase, "-"),
					firstNonEmpty(endpoint.PullBase, "-"),
					firstNonEmpty(endpoint.Mirror, "-"))
			}
		})
}

func writeDiscoveryPlatformRouteTable(w io.Writer, routes []model.PlatformRoute) error {
	sorted := append([]model.PlatformRoute(nil), routes...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Hostname < sorted[j].Hostname })
	return writeTabTable(w,
		"HOSTNAME\tKIND\tUPSTREAM\tPOLICY\tEDGE_GROUP\tSTATUS", func(tw *errWriter) {
			for _, route := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\n",
					route.Hostname,
					firstNonEmpty(route.Kind, "-"),
					firstNonEmpty(route.UpstreamURL, "-"),
					firstNonEmpty(route.RoutePolicy, "-"),
					firstNonEmpty(route.EdgeGroupID, "-"),
					firstNonEmpty(route.Status, "-"))
			}
		})
}

func discoveryBundleDiffs(localBundle, currentBundle model.DiscoveryBundle) []string {
	changed := make([]string, 0)
	addIfChanged := func(name string, localValue, currentValue any) {
		if !jsonValuesEqual(localValue, currentValue) {
			changed = append(changed, name)
		}
	}
	addIfChanged("schema_version", localBundle.SchemaVersion, currentBundle.SchemaVersion)
	addIfChanged("generation", localBundle.Generation, currentBundle.Generation)
	addIfChanged("previous_generation", localBundle.PreviousGeneration, currentBundle.PreviousGeneration)
	addIfChanged("issuer", localBundle.Issuer, currentBundle.Issuer)
	addIfChanged("key_id", localBundle.KeyID, currentBundle.KeyID)
	addIfChanged("valid_until", localBundle.ValidUntil, currentBundle.ValidUntil)
	addIfChanged("api_endpoints", localBundle.APIEndpoints, currentBundle.APIEndpoints)
	addIfChanged("kubernetes", localBundle.Kubernetes, currentBundle.Kubernetes)
	addIfChanged("registry", localBundle.Registry, currentBundle.Registry)
	addIfChanged("edge_groups", localBundle.EdgeGroups, currentBundle.EdgeGroups)
	addIfChanged("edge_nodes", localBundle.EdgeNodes, currentBundle.EdgeNodes)
	addIfChanged("dns_nodes", localBundle.DNSNodes, currentBundle.DNSNodes)
	addIfChanged("platform_routes", localBundle.PlatformRoutes, currentBundle.PlatformRoutes)
	addIfChanged("public_runtime_env", localBundle.PublicRuntimeEnv, currentBundle.PublicRuntimeEnv)
	return changed
}

func jsonValuesEqual(left, right any) bool {
	leftRaw, leftErr := json.Marshal(left)
	rightRaw, rightErr := json.Marshal(right)
	if leftErr != nil || rightErr != nil {
		return fmt.Sprintf("%v", left) == fmt.Sprintf("%v", right)
	}
	return string(leftRaw) == string(rightRaw)
}

func writeDiscoveryBundleDiff(w io.Writer, localBundle, currentBundle model.DiscoveryBundle, changed []string) error {
	if err := writeKVs(w, "same", fmt.Sprintf("%t", len(changed) == 0), "local_generation", firstNonEmpty(localBundle.Generation, "-"), "current_generation", firstNonEmpty(currentBundle.Generation, "-"), "local_valid_until", formatTime(localBundle.ValidUntil), "current_valid_until", formatTime(currentBundle.ValidUntil)); err != nil {
		return err
	}
	if len(changed) == 0 {
		_, err := fmt.Fprintln(w, "changed=-")
		return err
	}
	sort.Strings(changed)
	_, err := fmt.Fprintf(w, "changed=%s\n", strings.Join(changed, ","))
	return err
}
