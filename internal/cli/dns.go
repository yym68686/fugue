package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"sort"
	"strings"
)

func (c *CLI) newDNSCommand() *cobra.Command {
	return newGroupCmd("dns",
		"Manage Fugue hosted DNS zones and records", nil, c.newDNSZoneCommand(), c.newDNSRecordCommand())
}

func (c *CLI) newDNSZoneCommand() *cobra.Command {
	return newGroupCmd("zone",
		"Manage hosted DNS zones", nil, c.newDNSZoneAddCommand(),
		c.newDNSZoneListCommand(),
		c.newDNSZoneShowCommand(),
		c.newDNSZonePreflightCommand(),
		c.newDNSZoneDeleteCommand())
}

func (c *CLI) newDNSZoneAddCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "add <zone>",
		Short: "Create a hosted DNS zone",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			tenantID, projectID, err := c.resolveFilterSelections(client)
			if err != nil {
				return err
			}
			zone, err := doOpenAPI[model.HostedZone](client, opCreateHostedDNSZone, createHostedDNSZoneClientRequest{ZoneName: args[0], TenantID: tenantID, ProjectID: projectID})
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"zone": zone})
			}
			pairs := hostedDNSZoneKeyValues(zone)
			if len(zone.ExpectedNameservers) > 0 {
				pairs = append(pairs, "set_nameservers", strings.Join(zone.ExpectedNameservers, ", "))
			}
			return writeKVs(c.stdout, pairs...)
		}),
	}
}

func (c *CLI) newDNSZoneListCommand() *cobra.Command {
	return newClientZeroArgCmd(c, "ls", "List hosted DNS zones", []string{"list"}, cobra.NoArgs, (*Client).ListHostedDNSZones, "zones", writeHostedDNSZoneTable)
}

func (c *CLI) newDNSZoneShowCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "show <zone>",
		Short: "Show a hosted DNS zone",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			zone, err := client.GetHostedDNSZone(args[0])
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"zone": zone}, func() error { return writeKVs(c.stdout, hostedDNSZoneKeyValues(zone)...) })
		}),
	}
}

func (c *CLI) newDNSZonePreflightCommand() *cobra.Command {
	var minHealthy int
	cmd := &cobra.Command{
		Use:     "preflight <zone>",
		Aliases: []string{"diagnose"},
		Short:   "Check hosted DNS delegation and node health",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			response, err := client.HostedDNSZonePreflight(args[0], minHealthy)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(response)
			}
			if err := writeKVs(c.stdout, hostedDNSZoneKeyValues(response.Zone)...); err != nil {
				return err
			}
			if _, err := fmt.Fprintln(c.stdout); err != nil {
				return err
			}
			return writeDNSDelegationPreflight(c.stdout, response.Preflight)
		}),
	}
	cmd.Flags().IntVar(&minHealthy, "min-healthy-nodes", 0, "Minimum healthy DNS nodes required")
	return cmd
}

func (c *CLI) newDNSZoneDeleteCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "delete <zone>",
		Aliases: []string{"rm", "remove"},
		Short:   "Delete a hosted DNS zone",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			response, err := doOpenAPI[deleteHostedDNSZoneResponse](client, opDeleteHostedDNSZone, nil, args[0])
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error {
				return writeKVs(c.stdout, "deleted", fmt.Sprintf("%t", response.Deleted), "zone", response.Zone.ZoneName, "id", response.Zone.ID)
			})
		}),
	}
}

func (c *CLI) newDNSRecordCommand() *cobra.Command {
	return newGroupCmd("record",
		"Manage hosted DNS records", nil, c.newDNSRecordListCommand(),
		c.newDNSRecordAddCommand(),
		c.newDNSRecordEditCommand(),
		c.newDNSRecordDiagnoseCommand(),
		c.newDNSRecordDeleteCommand())
}

func (c *CLI) newDNSRecordListCommand() *cobra.Command {
	return newClientOneArgCmd(c, "ls <zone>", "List hosted DNS records", []string{"list"}, cobra.ExactArgs(1), false, (*Client).ListHostedDNSRecords, "records", writeHostedDNSRecordTable)
}

func (c *CLI) newDNSRecordAddCommand() *cobra.Command {
	var opts hostedDNSRecordCLIOptions
	cmd := &cobra.Command{
		Use:   "add <zone> <name> <type> <value...>",
		Short: "Create a hosted DNS record",
		Args:  cobra.MinimumNArgs(4),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			req := opts.createRequest(args[1], args[2], args[3:])
			record, err := doOpenAPI[model.DNSRecord](client, opCreateHostedDNSRecord, req, args[0])
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"record": record}, func() error { return writeKVs(c.stdout, hostedDNSRecordKeyValues(record)...) })
		}),
	}
	addHostedDNSRecordFlags(cmd, &opts, true)
	return cmd
}

func (c *CLI) newDNSRecordEditCommand() *cobra.Command {
	var opts hostedDNSRecordCLIOptions
	cmd := &cobra.Command{
		Use:   "edit <zone> <record-id-or-name>",
		Short: "Edit a hosted DNS record",
		Args:  cobra.ExactArgs(2),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			recordID, err := resolveHostedDNSRecordID(client, args[0], args[1], opts.RecordType)
			if err != nil {
				return err
			}
			req := opts.patchRequest()
			record, err := client.PatchHostedDNSRecord(args[0], recordID, req)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"record": record}, func() error { return writeKVs(c.stdout, hostedDNSRecordKeyValues(record)...) })
		}),
	}
	addHostedDNSRecordFlags(cmd, &opts, false)
	cmd.Flags().StringVar(&opts.RecordType, "type", "", "Record type when resolving a record name")
	return cmd
}

func (c *CLI) newDNSRecordDeleteCommand() *cobra.Command {
	var recordType string
	cmd := &cobra.Command{
		Use:     "delete <zone> <record-id-or-name>",
		Aliases: []string{"rm", "remove"},
		Short:   "Delete a hosted DNS record",
		Args:    cobra.ExactArgs(2),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			recordID, err := resolveHostedDNSRecordID(client, args[0], args[1], recordType)
			if err != nil {
				return err
			}
			response, err := doOpenAPI[deleteHostedDNSRecordResponse](client, opDeleteHostedDNSRecord, nil, args[0], recordID)
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error {
				return writeKVs(c.stdout, "deleted", fmt.Sprintf("%t", response.Deleted), "record_id", response.Record.ID, "name", response.Record.Name, "type", response.Record.Type)
			})
		}),
	}
	cmd.Flags().StringVar(&recordType, "type", "", "Record type when resolving a record name")
	return cmd
}

func (c *CLI) newDNSRecordDiagnoseCommand() *cobra.Command {
	var recordType string
	cmd := &cobra.Command{
		Use:   "diagnose <zone> <record-id-or-name>",
		Short: "Show hosted DNS record publish and flattening diagnostics",
		Args:  cobra.ExactArgs(2),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			recordID, err := resolveHostedDNSRecordID(client, args[0], args[1], recordType)
			if err != nil {
				return err
			}
			records, err := client.ListHostedDNSRecords(args[0])
			if err != nil {
				return err
			}
			for _, record := range records {
				if record.ID != recordID {
					continue
				}
				return c.renderJSONOr(map[string]any{"record": record}, func() error { return writeKVs(c.stdout, hostedDNSRecordKeyValues(record)...) })
			}
			return fmt.Errorf("record %s not found", args[1])
		}),
	}
	cmd.Flags().StringVar(&recordType, "type", "", "Record type when resolving a record name")
	return cmd
}

type hostedDNSRecordCLIOptions struct {
	RecordType            string
	Values                []string
	TTL                   int
	Flatten               bool
	FlattenSet            bool
	FlattenMode           string
	FlattenTarget         string
	FlattenIPv4Policy     string
	FlattenIPv6Policy     string
	FlattenTTLPolicy      string
	FlattenFallbackPolicy string
	Status                string
	Overwrite             bool
}

func (o hostedDNSRecordCLIOptions) createRequest(name, recordType string, values []string) createHostedDNSRecordClientRequest {
	return createHostedDNSRecordClientRequest{
		Name:                  name,
		Type:                  recordType,
		Values:                append([]string(nil), values...),
		TTL:                   o.TTL,
		Flatten:               o.Flatten,
		FlattenMode:           o.FlattenMode,
		FlattenTarget:         o.FlattenTarget,
		FlattenIPv4Policy:     o.FlattenIPv4Policy,
		FlattenIPv6Policy:     o.FlattenIPv6Policy,
		FlattenTTLPolicy:      o.FlattenTTLPolicy,
		FlattenFallbackPolicy: o.FlattenFallbackPolicy,
		Overwrite:             o.Overwrite,
	}
}

func (o hostedDNSRecordCLIOptions) patchRequest() patchHostedDNSRecordClientRequest {
	var flatten *bool
	if o.FlattenSet {
		flatten = &o.Flatten
	}
	return patchHostedDNSRecordClientRequest{
		Values:                append([]string(nil), o.Values...),
		TTL:                   o.TTL,
		Flatten:               flatten,
		FlattenMode:           o.FlattenMode,
		FlattenTarget:         o.FlattenTarget,
		FlattenIPv4Policy:     o.FlattenIPv4Policy,
		FlattenIPv6Policy:     o.FlattenIPv6Policy,
		FlattenTTLPolicy:      o.FlattenTTLPolicy,
		FlattenFallbackPolicy: o.FlattenFallbackPolicy,
		Status:                o.Status,
		Overwrite:             o.Overwrite,
	}
}

func addHostedDNSRecordFlags(cmd *cobra.Command, opts *hostedDNSRecordCLIOptions, includeFlattenBool bool) {
	cmd.Flags().IntVar(&opts.TTL, "ttl", 0, "Record TTL seconds")
	if includeFlattenBool {
		cmd.Flags().BoolVar(&opts.Flatten, "flatten", false, "Flatten CNAME/ALIAS/ANAME to A/AAAA")
	} else {
		cmd.Flags().BoolVar(&opts.Flatten, "flatten", false, "Enable flattening")
		cmd.Flags().BoolVar(&opts.FlattenSet, "set-flatten", false, "Apply the --flatten value")
	}
	cmd.Flags().StringVar(&opts.FlattenMode, "flatten-mode", "", "Flatten mode: none, apex, always, app")
	cmd.Flags().StringVar(&opts.FlattenTarget, "flatten-target", "", "Flatten target hostname")
	cmd.Flags().StringVar(&opts.FlattenIPv4Policy, "flatten-ipv4-policy", "", "Flatten IPv4 policy")
	cmd.Flags().StringVar(&opts.FlattenIPv6Policy, "flatten-ipv6-policy", "", "Flatten IPv6 policy")
	cmd.Flags().StringVar(&opts.FlattenTTLPolicy, "flatten-ttl-policy", "", "Flatten TTL policy")
	cmd.Flags().StringVar(&opts.FlattenFallbackPolicy, "flatten-fallback", "", "Flatten fallback policy")
	cmd.Flags().StringArrayVar(&opts.Values, "value", nil, "Replacement value for edit; repeatable")
	cmd.Flags().StringVar(&opts.Status, "status", "", "Record status for edit")
	cmd.Flags().BoolVar(&opts.Overwrite, "overwrite", false, "Allow safe replacement of conflicting records")
}

func resolveHostedDNSRecordID(client *Client, zone, ident, recordType string) (string, error) {
	ident = strings.TrimSpace(ident)
	if strings.HasPrefix(ident, "dnsrec_") {
		return ident, nil
	}
	records, err := client.ListHostedDNSRecords(zone)
	if err != nil {
		return "", err
	}
	matches := []model.DNSRecord{}
	for _, record := range records {
		if record.Name != ident && record.FQDN != ident {
			continue
		}
		if recordType != "" && !strings.EqualFold(record.Type, recordType) {
			continue
		}
		matches = append(matches, record)
	}
	if len(matches) == 0 {
		return "", fmt.Errorf("record %s not found", ident)
	}
	if len(matches) > 1 {
		return "", fmt.Errorf("record %s is ambiguous; pass --type", ident)
	}
	return matches[0].ID, nil
}

func hostedDNSZoneKeyValues(zone model.HostedZone) []string {
	return []string{"id", zone.ID, "zone", zone.ZoneName, "tenant_id", zone.TenantID, "status", zone.Status, "delegation_status", zone.DelegationStatus, "parent_nameservers", strings.Join(zone.ParentNameservers, ", "), "expected_nameservers", strings.Join(zone.ExpectedNameservers, ", "), "last_message", zone.LastMessage}
}

func hostedDNSRecordKeyValues(record model.DNSRecord) []string {
	return []string{"id", record.ID, "name", record.Name, "fqdn", record.FQDN, "type", record.Type, "values", strings.Join(record.Values, ", "), "ttl", fmt.Sprintf("%d", record.TTL), "source", record.Source, "status", record.Status, "flatten_mode", record.FlattenMode, "flatten_target", record.FlattenTarget, "flatten_status", record.FlattenStatus, "flattened_a", strings.Join(record.FlattenedA, ", "), "flattened_aaaa", strings.Join(record.FlattenedAAAA, ", "), "last_resolved_at", formatOptionalTimePtr(record.LastResolvedAt), "last_published_at", formatOptionalTimePtr(record.LastPublishedAt), "resolve_error", record.ResolveError, "last_message", record.LastMessage}
}

func writeHostedDNSZoneTable(w io.Writer, zones []model.HostedZone) error {
	sorted := append([]model.HostedZone(nil), zones...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ZoneName < sorted[j].ZoneName })
	return writeTabTable(w,
		"ZONE\tSTATUS\tDELEGATION\tNAMESERVERS\tMESSAGE", func(tw *errWriter) {
			for _, zone := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\n", zone.ZoneName, zone.Status, zone.DelegationStatus, strings.Join(zone.ExpectedNameservers, ","), zone.LastMessage)
			}
		})
}

func writeHostedDNSRecordTable(w io.Writer, records []model.DNSRecord) error {
	sorted := append([]model.DNSRecord(nil), records...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].FQDN != sorted[j].FQDN {
			return sorted[i].FQDN < sorted[j].FQDN
		}
		return sorted[i].Type < sorted[j].Type
	})
	return writeTabTable(w,
		"NAME\tTYPE\tVALUES\tTTL\tSOURCE\tSTATUS\tFLATTEN\tERROR", func(tw *errWriter) {
			for _, record := range sorted {
				flatten := record.FlattenMode
				if record.FlattenStatus != "" {
					flatten = strings.TrimSpace(flatten + "/" + record.FlattenStatus)
				}
				tw.Printf("%s\t%s\t%s\t%d\t%s\t%s\t%s\t%s\n", record.Name, record.Type, strings.Join(record.Values, ","), record.TTL, record.Source, record.Status, flatten, record.ResolveError)
			}
		})
}
