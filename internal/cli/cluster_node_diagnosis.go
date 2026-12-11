package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"sort"
	"strings"
	"text/tabwriter"
)

func (c *CLI) newAdminClusterNodeCommand() *cobra.Command {
	return newGroupCmd("node",
		"Inspect one node with host-level disk, journal, and metrics diagnostics", nil, c.newAdminClusterNodeInspectCommand(),
		c.newAdminClusterNodeDiskCommand(),
		c.newAdminClusterNodeJournalCommand(),
		c.newAdminClusterNodeMetricsCommand(),
		c.newAdminClusterNodeLocalPVCommand())
}

func (c *CLI) newAdminClusterServiceCommand() *cobra.Command {
	return newGroupCmd("service",
		"Inspect cluster services", nil, c.newAdminClusterServiceShowCommand())
}

func (c *CLI) newAdminClusterServiceShowCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "show <namespace> <name>",
		Short: "Show one cluster service",
		Args:  cobra.ExactArgs(2),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			service, err := client.GetClusterService(args[0], args[1])
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"service": service}, func() error { return writeClusterServiceDetail(c.stdout, service) })
		}),
	}
}

func (c *CLI) newAdminClusterNodeInspectCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "inspect <node>",
		Short: "Collect disk, kubelet journal, metrics, and related event evidence for one node",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			diagnosis, err := client.GetClusterNodeDiagnosis(args[0], "all")
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"diagnosis": diagnosis}, func() error { return renderClusterNodeDiagnosis(c.stdout, diagnosis) })
		}),
	}
}

func (c *CLI) newAdminClusterNodeDiskCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "disk <node>",
		Short: "Show node filesystem totals and the largest host paths without SSH",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			diagnosis, err := client.GetClusterNodeDiagnosis(args[0], "disk")
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"diagnosis": diagnosis})
			}
			if err := writeClusterNodeDiagnosisHeader(c.stdout, diagnosis); err != nil {
				return err
			}
			if _, err := fmt.Fprintln(c.stdout); err != nil {
				return err
			}
			return renderClusterNodeDiskDiagnosis(c.stdout, diagnosis)
		}),
	}
}

func (c *CLI) newAdminClusterNodeJournalCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "journal <node>",
		Short: "Show recent kubelet eviction and metrics evidence from the host journal",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			diagnosis, err := client.GetClusterNodeDiagnosis(args[0], "journal")
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"diagnosis": diagnosis})
			}
			if err := writeClusterNodeDiagnosisHeader(c.stdout, diagnosis); err != nil {
				return err
			}
			if _, err := fmt.Fprintln(c.stdout); err != nil {
				return err
			}
			return renderClusterNodeJournalDiagnosis(c.stdout, diagnosis)
		}),
	}
}

func (c *CLI) newAdminClusterNodeMetricsCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "metrics <node>",
		Short: "Explain why node CPU, memory, or storage metrics are present or missing",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			diagnosis, err := client.GetClusterNodeDiagnosis(args[0], "metrics")
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"diagnosis": diagnosis})
			}
			if err := writeClusterNodeDiagnosisHeader(c.stdout, diagnosis); err != nil {
				return err
			}
			if _, err := fmt.Fprintln(c.stdout); err != nil {
				return err
			}
			return renderClusterNodeMetricsDiagnosis(c.stdout, diagnosis)
		}),
	}
}

func renderClusterNodeDiagnosis(w io.Writer, diagnosis clusterNodeDiagnosis) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(writeClusterNodeDiagnosisHeader(out, diagnosis))
		out.Println()
		out.Println("disk")
		out.Do(renderClusterNodeDiskDiagnosis(out, diagnosis))
		if diagnosis.Metrics != nil {
			out.Println()
			out.Println("metrics")
			out.Do(renderClusterNodeMetricsDiagnosis(out, diagnosis))
		}
		if diagnosis.ControlPlaneIncident != nil {
			out.Println()
			out.Println("control_plane_incident")
			out.Do(renderClusterNodeControlPlaneIncident(out, diagnosis.ControlPlaneIncident))
		}
		if len(diagnosis.Journal) > 0 {
			out.Println()
			out.Println("journal")
			out.Do(renderClusterNodeJournalDiagnosis(out, diagnosis))
		}
		if len(diagnosis.Events) > 0 {
			out.Println()
			out.Println("events")
			out.Do(writeClusterEventTable(out, diagnosis.Events))
			return
		}
	})
}

func writeClusterNodeDiagnosisHeader(w io.Writer, diagnosis clusterNodeDiagnosis) error {
	return writeOut(w, func(out *errWriter) {
		nodeName := ""
		nodeStatus := ""
		nodeRegion := ""
		nodeRuntime := ""
		if diagnosis.Node != nil {
			nodeName = strings.TrimSpace(diagnosis.Node.Name)
			nodeStatus = strings.TrimSpace(diagnosis.Node.Status)
			nodeRegion = strings.TrimSpace(diagnosis.Node.Region)
			nodeRuntime = strings.TrimSpace(diagnosis.Node.RuntimeID)
		}
		pairs := []string{"node", nodeName, "status", nodeStatus, "region", nodeRegion, "runtime_id", nodeRuntime, "summary", strings.TrimSpace(diagnosis.Summary), "janitor_namespace", strings.TrimSpace(diagnosis.JanitorNamespace), "janitor_pod", strings.TrimSpace(diagnosis.JanitorPod)}
		out.Do(writeKVs(out, pairs...))
		for _, warning := range diagnosis.Warnings {
			out.Printf("warning=%s\n", warning)
		}
	})
}

func renderClusterNodeDiskDiagnosis(w io.Writer, diagnosis clusterNodeDiagnosis) error {
	if len(diagnosis.Filesystems) > 0 {
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		if _, err := fmt.Fprintln(tw, "MOUNT\tFILESYSTEM\tUSED\tTOTAL\tAVAILABLE\tUSE%"); err != nil {
			return err
		}
		for _, item := range diagnosis.Filesystems {
			if _, err := fmt.Fprintf(
				tw,
				"%s\t%s\t%s\t%s\t%s\t%s\n",
				item.MountPath,
				item.Filesystem,
				formatOptionalBytes(item.UsedBytes),
				formatOptionalBytes(item.SizeBytes),
				formatOptionalBytes(item.AvailableBytes),
				formatOptionalPercent(item.UsedPercent),
			); err != nil {
				return err
			}
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}
	if len(diagnosis.HotPaths) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(w); err != nil {
		return err
	}
	return writeTabTable(w,
		"PATH\tSIZE", func(tw *errWriter) {
			for _, item := range diagnosis.HotPaths {
				tw.Printf("%s\t%s\n", item.Path, formatBytes(item.Bytes))
			}
		})
}

func renderClusterNodeControlPlaneIncident(w io.Writer, incident *clusterNodeControlPlaneIncident) error {
	return writeOut(w, func(out *errWriter) {
		if incident == nil {
			return
		}
		out.KVs("name", strings.TrimSpace(incident.Name), "primary_failure_signal", strings.TrimSpace(incident.PrimaryFailureSignal), "root_cause_status", strings.TrimSpace(incident.RootCauseStatus), "archive_path", strings.TrimSpace(incident.ArchivePath), "path", strings.TrimSpace(incident.Path), "baseline_first", strings.TrimSpace(incident.BaselineFirst), "baseline_last", strings.TrimSpace(incident.BaselineLast))
		if len(incident.EvidenceCounts) > 0 {
			out.Println("evidence_counts")
			keys := make([]string, 0, len(incident.EvidenceCounts))
			for key := range incident.EvidenceCounts {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				out.Printf("%s=%d\n", key, incident.EvidenceCounts[key])
			}
		}
		for _, evidence := range incident.SelectedEvidence {
			out.Printf("evidence=%s\n", strings.TrimSpace(evidence))
		}
		for _, check := range incident.NextChecks {
			out.Printf("next_check=%s\n", strings.TrimSpace(check))
		}
	})
}

func renderClusterNodeJournalDiagnosis(w io.Writer, diagnosis clusterNodeDiagnosis) error {
	if len(diagnosis.Journal) == 0 {
		return nil
	}
	for _, entry := range diagnosis.Journal {
		prefix := ""
		if entry.Timestamp != nil && !entry.Timestamp.IsZero() {
			prefix = formatTime(entry.Timestamp.UTC()) + " "
		}
		if _, err := fmt.Fprintln(w, strings.TrimSpace(prefix+entry.Message)); err != nil {
			return err
		}
	}
	return nil
}

func writeClusterServiceDetail(w io.Writer, service model.ClusterServiceDetail) error {
	if err := writeKVs(w, "namespace", service.Namespace, "name", service.Name, "type", firstNonEmpty(service.Type, "-"), "cluster_ip", firstNonEmpty(service.ClusterIP, "-"), "external_name", firstNonEmpty(service.ExternalName, "-")); err != nil {
		return err
	}
	if len(service.Ports) > 0 {
		if _, err := fmt.Fprintln(w); err != nil {
			return err
		}
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		if _, err := fmt.Fprintln(tw, "NAME\tPORT\tPROTO\tTARGET"); err != nil {
			return err
		}
		for _, port := range service.Ports {
			if _, err := fmt.Fprintf(tw, "%s\t%d\t%s\t%s\n", port.Name, port.Port, port.Protocol, port.TargetPort); err != nil {
				return err
			}
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}
	if len(service.Endpoints) > 0 {
		if _, err := fmt.Fprintln(w); err != nil {
			return err
		}
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		if _, err := fmt.Fprintln(tw, "IP\tNODE\tREADY\tTARGET\tPOD"); err != nil {
			return err
		}
		for _, endpoint := range service.Endpoints {
			if _, err := fmt.Fprintf(
				tw,
				"%s\t%s\t%t\t%s/%s\t%s\n",
				firstNonEmpty(endpoint.IP, "-"),
				firstNonEmpty(endpoint.NodeName, "-"),
				endpoint.Ready,
				firstNonEmpty(endpoint.TargetNamespace, "-"),
				firstNonEmpty(endpoint.TargetName, "-"),
				firstNonEmpty(endpoint.Pod, "-"),
			); err != nil {
				return err
			}
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}
	return nil
}

func renderClusterNodeMetricsDiagnosis(w io.Writer, diagnosis clusterNodeDiagnosis) error {
	return writeOut(w, func(out *errWriter) {
		if diagnosis.Metrics == nil {
			return
		}
		out.KVs("status", strings.TrimSpace(diagnosis.Metrics.Status), "summary", strings.TrimSpace(diagnosis.Metrics.Summary))
		evidence := append([]string(nil), diagnosis.Metrics.Evidence...)
		sort.Strings(evidence)
		for _, item := range evidence {
			out.Printf("evidence=%s\n", item)
		}
		for _, warning := range diagnosis.Metrics.Warnings {
			out.Printf("warning=%s\n", warning)
		}
	})
}

func formatOptionalBytes(value *int64) string {
	if value == nil {
		return ""
	}
	return formatBytes(*value)
}

func formatOptionalPercent(value *float64) string {
	if value == nil {
		return ""
	}
	return fmt.Sprintf("%.0f%%", *value)
}
