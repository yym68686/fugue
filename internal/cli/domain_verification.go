package cli

import (
	"fmt"
	"strings"

	"fugue/internal/model"
	"github.com/spf13/cobra"
)

type appSiteVerifications struct {
	Hostname    string `json:"hostname"`
	Eligibility string `json:"eligibility"`
	CheckedAt   string `json:"checked_at"`
	Records     []struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		Value  string `json:"value"`
	} `json:"records"`
}

func (c *CLI) newDomainVerificationCommand() *cobra.Command {
	list := &cobra.Command{
		Use:     "ls <app>",
		Aliases: []string{"list"},
		Short:   "Show hostname eligibility, verification IDs and authoritative DNS status",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
			result, err := doOpenAPI[appSiteVerifications](client, opListAppSiteVerifications, nil, app.ID)
			if err != nil {
				return err
			}
			return c.renderSiteVerifications(result)
		}),
	}
	var value string
	add := &cobra.Command{
		Use:     "add <app> --value <txt>",
		Short:   "Add a Google verification TXT value to the app's assigned hostname",
		Long:    "Publish only your own Google verification value. Check DNS with ls and finish verification in Search Console once the status is published.",
		Example: "  fugue app domain verification add my-app --value 'google-site-verification=YOUR_GOOGLE_TOKEN'",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
			if strings.TrimSpace(value) == "" {
				return fmt.Errorf("--value must contain the full Google verification TXT value")
			}
			if app.Route == nil || app.Route.Hostname == "" {
				return fmt.Errorf("app %q has no assigned hostname", app.Name)
			}
			body := map[string]string{"expected_hostname": app.Route.Hostname, "value": strings.TrimSpace(value)}
			result, err := doOpenAPI[appSiteVerifications](client, opAddAppSiteVerification, body, app.ID)
			if err != nil {
				return err
			}
			return c.renderSiteVerifications(result)
		}),
	}
	add.Flags().StringVar(&value, "value", "", "Full TXT value including google-site-verification=")
	_ = add.MarkFlagRequired("value")

	remove := &cobra.Command{
		Use:     "delete <app> <record-id>",
		Aliases: []string{"rm", "remove"},
		Short:   "Withdraw one TXT record using its ID from verification ls",
		Long:    "Withdraw a record when Google services no longer need it. The hostname remains reserved for at least 24 hours after confirmed DNS removal.",
		Example: "  fugue app domain verification delete my-app site_example",
		Args:    cobra.ExactArgs(2),
		RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
			id := strings.TrimSpace(args[1])
			if id == "" || id == "." || id == ".." || strings.ContainsAny(id, "/\\") {
				return fmt.Errorf("use the record ID from fugue app domain verification ls")
			}
			result, err := doOpenAPI[appSiteVerifications](client, opRemoveAppSiteVerification, nil, app.ID, id)
			if err != nil {
				return err
			}
			return c.renderSiteVerifications(result)
		}),
	}
	return newGroupCmd("verification", "Manage Google site verification on the app's assigned hostname", nil, list, add, remove)
}

func (c *CLI) renderSiteVerifications(result appSiteVerifications) error {
	if c.wantsJSON() {
		return c.writeJSON(result)
	}
	if err := writeKVs(c.stdout, "hostname", result.Hostname, "eligibility", result.Eligibility,
		"checked_at", result.CheckedAt, "records", fmt.Sprint(len(result.Records))); err != nil {
		return err
	}
	if len(result.Records) == 0 {
		return nil
	}
	return writeTabTable(c.stdout, "ID\tSTATUS\tTXT", func(out *errWriter) {
		for _, record := range result.Records {
			out.Printf("%s\t%s\t%s\n", record.ID, record.Status, record.Value)
		}
	})
}
