package cli

import (
	"fmt"
	"github.com/spf13/cobra"
	"strings"
)

func (c *CLI) newAppRouteShowCommand() *cobra.Command {
	var public bool
	cmd := &cobra.Command{
		Use:     "show <app>",
		Aliases: []string{"status", "get"},
		Short:   "Show the app's primary route",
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
			result := c.loadAppRouteShowResult(client, app)
			if public {
				checkPublicDelivery(cmd.Context(), client, app, &result)
			}
			if c.wantsJSON() {
				if err := c.writeJSON(result); err != nil {
					return err
				}
			} else {
				if err := renderAppRouteShowResult(c.stdout, result); err != nil {
					return err
				}
			}
			switch strings.TrimSpace(result.ConclusionCode) {
			case "", "in_sync":
				return nil
			case "inconclusive":
				return withExitCode(fmt.Errorf("%s", result.Conclusion), ExitCodeIndeterminate)
			default:
				return withExitCode(fmt.Errorf("%s", result.Conclusion), ExitCodeSystemFault)
			}
		}),
	}
	cmd.Flags().BoolVar(&public, "public", false, "Verify stable publication, matching Edge consumer evidence and the public HTTP path (route evidence requires platform admin)")
	return cmd
}

func (c *CLI) newAppRouteCheckCommand() *cobra.Command {
	opts := struct {
		PathPrefix string
	}{}
	cmd := &cobra.Command{
		Use:   "check <app> <hostname>",
		Short: "Check whether a primary route hostname and path prefix are available",
		Args:  cobra.ExactArgs(2),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			availability, err := client.GetAppRouteAvailability(app.ID, args[1], opts.PathPrefix)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"app_id": app.ID, "availability": availability}, func() error {
				return writeKVs(c.stdout, "app_id", app.ID, "input", availability.Input, "label", availability.Label, "hostname", availability.Hostname, "path_prefix", availability.PathPrefix, "base_domain", availability.BaseDomain, "public_url", availability.PublicURL, "valid", fmt.Sprintf("%t", availability.Valid), "available", fmt.Sprintf("%t", availability.Available), "current", fmt.Sprintf("%t", availability.Current), "reason", availability.Reason)
			})
		}),
	}
	cmd.Flags().StringVar(&opts.PathPrefix, "path-prefix", "", "Route path prefix to check (default /)")
	return cmd
}

func (c *CLI) newAppRouteSetCommand() *cobra.Command {
	opts := struct {
		PathPrefix string
	}{}
	cmd := &cobra.Command{
		Use:   "set <app> <hostname>",
		Short: "Update the app's primary route hostname and path prefix",
		Args:  cobra.ExactArgs(2),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			response, err := client.PatchAppRoute(app.ID, args[1], opts.PathPrefix)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"app_id": app.ID, "app": response.App, "availability": response.Availability, "already_current": response.AlreadyCurrent})
			}
			pairs := []string{"app_id", response.App.ID, "hostname", response.Availability.Hostname, "path_prefix", response.Availability.PathPrefix, "public_url", response.Availability.PublicURL, "available", fmt.Sprintf("%t", response.Availability.Available), "current", fmt.Sprintf("%t", response.Availability.Current)}
			if response.AlreadyCurrent {
				pairs = append(pairs, "already_current", "true")
			}
			if value := strings.TrimSpace(response.Availability.Reason); value != "" {
				pairs = append(pairs, "reason", value)
			}
			return writeKVs(c.stdout, pairs...)
		}),
	}
	cmd.Flags().StringVar(&opts.PathPrefix, "path-prefix", "", "Route path prefix to assign (default /)")
	return cmd
}
