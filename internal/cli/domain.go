package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"strings"
)

type domainListResult struct {
	AppID   string            `json:"app_id,omitempty"`
	Domains []model.AppDomain `json:"domains"`
}

type domainAvailabilityResult struct {
	AppID        string                `json:"app_id,omitempty"`
	Availability appDomainAvailability `json:"availability"`
}

type domainMutationResult struct {
	AppID          string                 `json:"app_id,omitempty"`
	Domain         *model.AppDomain       `json:"domain,omitempty"`
	Availability   *appDomainAvailability `json:"availability,omitempty"`
	AlreadyCurrent bool                   `json:"already_current,omitempty"`
	Verified       bool                   `json:"verified,omitempty"`
	Removed        bool                   `json:"removed,omitempty"`
}

type domainDiagnosisResult struct {
	AppID     string             `json:"app_id,omitempty"`
	Diagnosis appDomainDiagnosis `json:"diagnosis"`
}

type domainRepairResult struct {
	AppID     string             `json:"app_id,omitempty"`
	Domain    *model.AppDomain   `json:"domain,omitempty"`
	Diagnosis appDomainDiagnosis `json:"diagnosis"`
}

func (c *CLI) newDomainCommand() *cobra.Command {
	return newGroupCmd("domain",
		"Manage primary and custom domains and website verification", []string{"domains"},
		c.newDomainPrimaryCommand(),
		c.newDomainVerificationCommand(),
		c.newDomainListCommand(),
		c.newDomainCheckCommand(),
		c.newDomainAddCommand(),
		c.newDomainVerifyCommand(),
		c.newDomainDiagnoseCommand(),
		c.newDomainRepairCommand(),
		c.newDomainRemoveCommand())
}

func (c *CLI) newDomainPrimaryCommand() *cobra.Command {
	return newGroupCmd("primary",
		"Inspect and manage the primary app domain", nil, c.newDomainPrimaryShowCommand(),
		renamedCommand(c.newAppRouteShowCommand(), "verify <app>"),
		c.newDomainPrimaryCheckCommand(),
		c.newDomainPrimarySetCommand())
}

func (c *CLI) newDomainPrimaryShowCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "show <app>",
		Aliases: []string{"get", "status"},
		Short:   "Show the app's primary domain",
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
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"app_id": app.ID, "route": app.Route})
			}
			pairs := []string{"app", app.Name, "app_id", app.ID}
			if app.Route != nil {
				pairs = append(pairs, "hostname", app.Route.Hostname, "path_prefix", model.NormalizeAppRoutePathPrefix(app.Route.PathPrefix), "base_domain", app.Route.BaseDomain, "public_url", app.Route.PublicURL, "domain_name", app.Route.DomainName, "entrypoint_name", app.Route.EntrypointName)
				appendIf(&pairs, app.Route.ServicePort > 0, "service_port", fmt.Sprintf("%d", app.Route.ServicePort))
			}
			return writeKVs(c.stdout, pairs...)
		}),
	}
}

func (c *CLI) newDomainPrimaryCheckCommand() *cobra.Command { return c.newAppRouteCheckCommand() }

func (c *CLI) newDomainPrimarySetCommand() *cobra.Command { return c.newAppRouteSetCommand() }

func (c *CLI) newDomainListCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "ls <app>",
		Aliases: []string{"list"},
		Short:   "List custom domains for an app",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
			domains, err := client.ListAppDomains(app.ID)
			if err != nil {
				return err
			}
			return c.renderJSONOr(domainListResult{AppID: app.ID, Domains: domains}, func() error {
				return writeDomainTable(c.stdout, domains)
			})
		}),
	}
}

func (c *CLI) newDomainCheckCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "check <app> <hostname>",
		Aliases: []string{"status", "availability"},
		Short:   "Check whether a custom domain can be attached",
		Args:    cobra.ExactArgs(2),
		RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
			availability, err := client.GetAppDomainAvailability(app.ID, args[1])
			if err != nil {
				return err
			}
			return c.renderJSONOr(domainAvailabilityResult{AppID: app.ID, Availability: availability}, func() error {
				return writeKVs(c.stdout, "app_id", app.ID, "input", availability.Input, "hostname", availability.Hostname, "valid", fmt.Sprintf("%t", availability.Valid), "available", fmt.Sprintf("%t", availability.Available), "current", fmt.Sprintf("%t", availability.Current), "reason", availability.Reason)
			})
		}),
	}
}

func (c *CLI) newDomainAddCommand() *cobra.Command {
	var dnsMode string
	var dnsZoneID string
	var overwrite bool
	cmd := &cobra.Command{
		Use:     "add <app> <hostname>",
		Aliases: []string{"attach", "connect"},
		Short:   "Attach a custom domain to an app",
		Args:    cobra.ExactArgs(2),
		RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
			response, err := client.PutAppDomain(app.ID, args[1], appDomainMutationRequest{DNSMode: dnsMode, DNSZoneID: dnsZoneID, Overwrite: overwrite})
			if err != nil {
				return err
			}
			return c.renderDomainMutation(domainMutationResult{AppID: app.ID, Domain: &response.Domain, Availability: &response.Availability, AlreadyCurrent: response.AlreadyCurrent})
		}),
	}
	cmd.Flags().StringVar(&dnsMode, "dns", "", "DNS mode: external, managed, or manual")
	cmd.Flags().StringVar(&dnsZoneID, "dns-zone-id", "", "Hosted DNS zone ID for managed/manual mode")
	cmd.Flags().BoolVar(&overwrite, "overwrite", false, "Allow managed DNS record replacement when safe")
	return cmd
}

func (c *CLI) newDomainVerifyCommand() *cobra.Command {
	var dnsMode string
	var overwrite bool
	cmd := &cobra.Command{
		Use:   "verify <app> <hostname>",
		Short: "Re-check DNS verification for a custom domain",
		Args:  cobra.ExactArgs(2),
		RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
			response, err := client.VerifyAppDomain(app.ID, args[1], appDomainMutationRequest{DNSMode: dnsMode, Overwrite: overwrite})
			if err != nil {
				return err
			}
			return c.renderDomainMutation(domainMutationResult{AppID: app.ID, Domain: &response.Domain, Verified: response.Verified})
		}),
	}
	cmd.Flags().StringVar(&dnsMode, "dns", "", "DNS mode: external, managed, or manual")
	cmd.Flags().BoolVar(&overwrite, "overwrite", false, "Allow managed DNS record replacement when safe")
	return cmd
}

func (c *CLI) newDomainDiagnoseCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "diagnose <app> <hostname>",
		Aliases: []string{"diagnosis"},
		Short:   "Show DNS, TLS, and shared certificate health for a custom domain",
		Args:    cobra.ExactArgs(2),
		RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
			response, err := client.GetAppDomainDiagnosis(app.ID, args[1])
			if err != nil {
				return err
			}
			return c.renderDomainDiagnosis(domainDiagnosisResult{AppID: app.ID, Diagnosis: response.Diagnosis})
		}),
	}
}

func (c *CLI) newDomainRepairCommand() *cobra.Command {
	var dnsMode string
	var overwrite bool
	cmd := &cobra.Command{
		Use:   "repair <app> <hostname>",
		Short: "Re-verify and repair a custom domain's DNS and shared TLS state",
		Args:  cobra.ExactArgs(2),
		RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
			response, err := client.RepairAppDomain(app.ID, args[1], appDomainRepairRequest{DNSMode: dnsMode, Overwrite: overwrite})
			if err != nil {
				return err
			}
			return c.renderDomainRepair(domainRepairResult{AppID: app.ID, Domain: &response.Domain, Diagnosis: response.Diagnosis})
		}),
	}
	cmd.Flags().StringVar(&dnsMode, "dns", "", "DNS mode: external, managed, or manual")
	cmd.Flags().BoolVar(&overwrite, "overwrite", false, "Allow managed DNS record replacement when safe")
	return cmd
}

func (c *CLI) newDomainRemoveCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "delete <app> <hostname>",
		Aliases: []string{"rm", "remove", "detach"},
		Short:   "Remove a custom domain from an app",
		Args:    cobra.ExactArgs(2),
		RunE: c.runWithNamedApp(func(cmd *cobra.Command, args []string, client *Client, app model.App) error {
			domain, err := client.DeleteAppDomain(app.ID, args[1])
			if err != nil {
				return err
			}
			return c.renderDomainMutation(domainMutationResult{AppID: app.ID, Domain: &domain, Removed: true})
		}),
	}
}

func (c *CLI) renderDomainMutation(result domainMutationResult) error {
	if c.wantsJSON() {
		return c.writeJSON(result)
	}
	pairs := make([]string, 0, 24)
	appendIf(&pairs, strings.TrimSpace(result.AppID) != "", "app_id", result.AppID)
	if result.Domain != nil {
		pairs = append(pairs, "hostname", result.Domain.Hostname)
		if value := strings.TrimSpace(result.Domain.Status); value != "" {
			pairs = append(pairs, "status", value)
		}
		if value := strings.TrimSpace(result.Domain.DNSMode); value != "" {
			pairs = append(pairs, "dns_mode", value)
		}
		if value := strings.TrimSpace(result.Domain.DNSZoneID); value != "" {
			pairs = append(pairs, "dns_zone_id", value)
		}
		if value := strings.TrimSpace(result.Domain.DNSRecordID); value != "" {
			pairs = append(pairs, "dns_record_id", value)
		}
		if value := strings.TrimSpace(result.Domain.DNSStatus); value != "" {
			pairs = append(pairs, "dns_status", value)
		}
		if value := strings.TrimSpace(result.Domain.DNSRecordKind); value != "" {
			pairs = append(pairs, "dns_record_kind", value)
		}
		if value := strings.TrimSpace(result.Domain.TLSStatus); value != "" {
			pairs = append(pairs, "tls_status", value)
		}
		if value := strings.TrimSpace(result.Domain.RouteTarget); value != "" {
			pairs = append(pairs, "route_target", value)
		}
		if value := strings.TrimSpace(result.Domain.LastMessage); value != "" {
			pairs = append(pairs, "last_message", value)
		}
	}
	if result.Availability != nil {
		pairs = append(pairs, "available", fmt.Sprintf("%t", result.Availability.Available), "current", fmt.Sprintf("%t", result.Availability.Current))
		if value := strings.TrimSpace(result.Availability.Reason); value != "" {
			pairs = append(pairs, "reason", value)
		}
	}
	if result.AlreadyCurrent {
		pairs = append(pairs, "already_current", "true")
	}
	if result.Verified {
		pairs = append(pairs, "verified", "true")
	}
	if result.Removed {
		pairs = append(pairs, "removed", "true")
	}
	return writeKVs(c.stdout, pairs...)
}

func (c *CLI) renderDomainDiagnosis(result domainDiagnosisResult) error {
	if c.wantsJSON() {
		return c.writeJSON(result)
	}
	pairs := []string{"app_id", result.AppID, "hostname", result.Diagnosis.Domain.Hostname, "status", strings.TrimSpace(result.Diagnosis.Domain.Status), "dns_mode", strings.TrimSpace(result.Diagnosis.Domain.DNSMode), "dns_zone_id", strings.TrimSpace(result.Diagnosis.Domain.DNSZoneID), "dns_record_id", strings.TrimSpace(result.Diagnosis.Domain.DNSRecordID), "dns_status", strings.TrimSpace(result.Diagnosis.Domain.DNSStatus), "dns_record_kind", strings.TrimSpace(result.Diagnosis.Domain.DNSRecordKind), "tls_status", strings.TrimSpace(result.Diagnosis.Domain.TLSStatus), "route_target", strings.TrimSpace(result.Diagnosis.Domain.RouteTarget), "dns_verified", fmt.Sprintf("%t", result.Diagnosis.DNSObservation.Verified), "dns_record_kind_observed", strings.TrimSpace(result.Diagnosis.DNSObservation.RecordKind), "dns_cname", strings.TrimSpace(result.Diagnosis.DNSObservation.CNAME), "dns_matched_target", strings.TrimSpace(result.Diagnosis.DNSObservation.MatchedTarget), "dns_message", strings.TrimSpace(result.Diagnosis.DNSObservation.Message), "shared_tls_certificate_present", fmt.Sprintf("%t", result.Diagnosis.SharedTLSCertificate.Present), "shared_tls_certificate_sha256", strings.TrimSpace(result.Diagnosis.SharedTLSCertificate.CertificateSHA256), "shared_tls_issuer_storage", strings.TrimSpace(result.Diagnosis.SharedTLSCertificate.IssuerStorage)}
	if len(result.Diagnosis.DNSTargets) > 0 {
		pairs = append(pairs, "dns_targets", strings.Join(result.Diagnosis.DNSTargets, ", "))
	}
	for _, check := range result.Diagnosis.Checks {
		name := strings.TrimSpace(check.Name)
		if name == "" {
			continue
		}
		value := strings.TrimSpace(check.Status)
		if msg := strings.TrimSpace(check.Message); msg != "" {
			value += " (" + msg + ")"
		}
		pairs = append(pairs, "check_"+name, value)
	}
	if len(result.Diagnosis.RecommendedActions) > 0 {
		pairs = append(pairs, "recommended_actions", strings.Join(result.Diagnosis.RecommendedActions, " | "))
	}
	return writeKVs(c.stdout, pairs...)
}

func (c *CLI) renderDomainRepair(result domainRepairResult) error {
	if c.wantsJSON() {
		return c.writeJSON(result)
	}
	if err := c.renderDomainMutation(domainMutationResult{AppID: result.AppID, Domain: result.Domain}); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(c.stdout); err != nil {
		return err
	}
	return c.renderDomainDiagnosis(domainDiagnosisResult{AppID: result.AppID, Diagnosis: result.Diagnosis})
}
