package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"sort"
	"strings"
)

func (c *CLI) newAdminDomainsCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "domains",
		Short: "Manage platform-owned hostname bindings",
		Long: strings.TrimSpace(`
Platform domains are hostnames inside the Fugue app domain, such as fugue.pro
or www.fugue.pro. A binding attaches one hostname to one app and lets the
authoritative DNS bundle and edge route bundle derive the data-plane state.
`),
		Example: strings.TrimSpace(`
  fugue admin domains bind fugue.pro --app fugue-web
  fugue admin domains bind www.fugue.pro --app fugue-web
  fugue admin domains get fugue.pro
`),
	}
	cmd.AddCommand(
		c.newAdminDomainsListCommand(),
		c.newAdminDomainsGetCommand(),
		c.newAdminDomainsBindCommand(),
		c.newAdminDomainsUnbindCommand(),
	)
	return cmd
}

func (c *CLI) newAdminDomainsListCommand() *cobra.Command {
	opts := struct {
		Zone string
	}{}
	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List platform-owned domain bindings",
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			bindings, err := client.ListPlatformDomainBindings(opts.Zone)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"bindings": bindings}, func() error { return writePlatformDomainBindingTable(c.stdout, bindings) })
		}),
	}
	cmd.Flags().StringVar(&opts.Zone, "zone", "", "Only show bindings inside this DNS zone")
	return cmd
}

func (c *CLI) newAdminDomainsGetCommand() *cobra.Command {
	return newClientOneArgCmd(c, "get <hostname>", "Show one platform-owned domain binding", []string{"show", "status"}, cobra.ExactArgs(1), false, (*Client).GetPlatformDomainBinding, "binding", writePlatformDomainBinding)
}

func (c *CLI) newAdminDomainsBindCommand() *cobra.Command {
	opts := struct {
		AppRef      string
		RoutePolicy string
		EdgeGroupID string
	}{}
	cmd := &cobra.Command{
		Use:   "bind <hostname>",
		Short: "Bind a platform-owned hostname to an app",
		Args:  cobra.ExactArgs(1),
		Example: strings.TrimSpace(`
  fugue admin domains bind fugue.pro --app fugue-web
  fugue admin domains bind www.fugue.pro --app fugue-web
  fugue admin domains bind preview.fugue.pro --app demo --policy edge_canary --edge-group edge-group-country-us
`),
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(opts.AppRef) == "" {
				return fmt.Errorf("--app is required")
			}
			policy := model.NormalizeEdgeRoutePolicy(opts.RoutePolicy)
			if strings.TrimSpace(opts.RoutePolicy) == "" {
				policy = model.EdgeRoutePolicyEnabled
			}
			if policy == "" {
				return fmt.Errorf("--policy must be route_a_only, edge_canary, or edge_enabled")
			}
			if policy == model.EdgeRoutePolicyCanary && strings.TrimSpace(opts.EdgeGroupID) == "" {
				return fmt.Errorf("--edge-group is required when --policy=edge_canary")
			}
			if policy == model.EdgeRoutePolicyEnabled && strings.TrimSpace(opts.EdgeGroupID) != "" {
				return fmt.Errorf("--edge-group is only supported when --policy=edge_canary")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			app, err := c.resolveNamedApp(client, opts.AppRef)
			if err != nil {
				return err
			}
			binding, err := doOpenAPI[model.PlatformDomainBinding](client, opPutPlatformDomainBinding, putPlatformDomainBindingRequest{AppID: app.ID, RoutePolicy: policy, EdgeGroupID: opts.EdgeGroupID}, args[0])
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"binding": binding}, func() error { return writePlatformDomainBinding(c.stdout, binding) })
		},
	}
	cmd.Flags().StringVar(&opts.AppRef, "app", "", "App name or ID to serve this hostname")
	cmd.Flags().StringVar(&opts.RoutePolicy, "policy", model.EdgeRoutePolicyEnabled, "Policy to apply: route_a_only, edge_canary, or edge_enabled")
	cmd.Flags().StringVar(&opts.EdgeGroupID, "edge-group", "", "Edge group for edge_canary")
	return cmd
}

func (c *CLI) newAdminDomainsUnbindCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "unbind <hostname>",
		Aliases: []string{"delete", "rm", "remove"},
		Short:   "Remove a platform-owned domain binding",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			response, err := doOpenAPI[platformDomainBindingDeleteResponse](client, opDeletePlatformDomainBinding, nil, args[0])
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(response)
			}
			if err := writePlatformDomainBinding(c.stdout, response.Binding); err != nil {
				return err
			}
			_, err = fmt.Fprintf(c.stdout, "deleted=%t\n", response.Deleted)
			return err
		}),
	}
}

func writePlatformDomainBinding(w io.Writer, binding model.PlatformDomainBinding) error {
	return writeKVs(w, "hostname", strings.TrimSpace(binding.Hostname), "zone", strings.TrimSpace(binding.Zone), "app", strings.TrimSpace(firstNonEmptyTrimmed(binding.AppName, binding.AppID)), "app_id", strings.TrimSpace(binding.AppID), "project", strings.TrimSpace(binding.ProjectID), "tenant", strings.TrimSpace(binding.TenantID), "status", strings.TrimSpace(binding.Status), "tls", strings.TrimSpace(binding.TLSStatus), "route_policy", strings.TrimSpace(binding.RoutePolicy), "edge_group", strings.TrimSpace(binding.EdgeGroupID), "dns_kind", strings.TrimSpace(binding.DNSKind), "updated", formatTime(binding.UpdatedAt))
}

func writePlatformDomainBindingTable(w io.Writer, bindings []model.PlatformDomainBinding) error {
	sorted := append([]model.PlatformDomainBinding(nil), bindings...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Hostname < sorted[j].Hostname
	})
	return writeTabTable(w,
		"HOSTNAME\tAPP\tPOLICY\tEDGE_GROUP\tSTATUS\tTLS\tDNS\tUPDATED", func(tw *errWriter) {
			for _, binding := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					strings.TrimSpace(binding.Hostname),
					strings.TrimSpace(firstNonEmptyTrimmed(binding.AppName, binding.AppID)),
					strings.TrimSpace(binding.RoutePolicy),
					strings.TrimSpace(binding.EdgeGroupID),
					strings.TrimSpace(binding.Status),
					strings.TrimSpace(binding.TLSStatus),
					strings.TrimSpace(binding.DNSKind),
					formatTime(binding.UpdatedAt))
			}
		})
}
