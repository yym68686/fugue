package cli

import (
	"fmt"
	"github.com/spf13/cobra"
	"io"
	"strings"
)

func (c *CLI) newAppDiagnosisCommand() *cobra.Command {
	opts := struct {
		Component string
		Window    string
	}{Component: "app"}
	cmd := &cobra.Command{
		Use:   "diagnose <app>",
		Short: "Explain the most likely runtime or observability root cause for an app",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			if strings.TrimSpace(opts.Window) != "" {
				if cmd.Flags().Changed("component") {
					return fmt.Errorf("--component cannot be combined with --window")
				}
				diagnosis, err := client.GetAppObservabilityDiagnosis(app.ID, appObservabilityDiagnosisOptions{
					appObservabilityWindowOptions: appObservabilityWindowOptions{Since: opts.Window},
				})
				if err != nil {
					return err
				}
				return c.renderJSONOr(diagnosis, func() error { return renderAppObservabilityDiagnosis(c.stdout, diagnosis) })
			}
			diagnosis, err := client.GetAppDiagnosis(app.ID, opts.Component)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"diagnosis": diagnosis})
			}
			if c.shouldUseRichText() {
				return c.renderRichDiagnosis(buildAppDiagnosisEvidenceView(diagnosis))
			}
			return renderAppDiagnosis(c.stdout, diagnosis)
		}),
	}
	cmd.Flags().StringVar(&opts.Component, "component", opts.Component, "Runtime component: app or postgres")
	cmd.Flags().StringVar(&opts.Window, "window", "", "Use Fugue Observability diagnosis for a relative window like 5m")
	return cmd
}

func renderAppDiagnosis(w io.Writer, diagnosis appDiagnosis) error {
	return writeOut(w, func(out *errWriter) {
		pairs := []string{"category", strings.TrimSpace(diagnosis.Category), "summary", strings.TrimSpace(diagnosis.Summary), "hint", strings.TrimSpace(diagnosis.Hint), "component", strings.TrimSpace(diagnosis.Component), "namespace", strings.TrimSpace(diagnosis.Namespace), "selector", strings.TrimSpace(diagnosis.Selector), "implicated_node", strings.TrimSpace(diagnosis.ImplicatedNode), "implicated_pod", strings.TrimSpace(diagnosis.ImplicatedPod), "live_pods", formatInt(diagnosis.LivePods), "ready_pods", formatInt(diagnosis.ReadyPods)}
		out.KVs(pairs...)
		for _, evidence := range diagnosis.Evidence {
			out.Printf("evidence=%s\n", evidence)
		}
		for _, warning := range diagnosis.Warnings {
			out.Printf("warning=%s\n", warning)
		}
		if len(diagnosis.Events) == 0 {
			return
		}
		out.Println()
		out.Println("events")
		out.Do(writeClusterEventTable(out, diagnosis.Events))
	})
}

func appDiagnosisToOverviewDiagnosis(diagnosis *appDiagnosis) *appOverviewDiagnosis {
	if diagnosis == nil {
		return nil
	}
	evidence := append([]string(nil), diagnosis.Evidence...)
	for _, warning := range diagnosis.Warnings {
		evidence = appendUniqueString(evidence, warning)
	}
	return &appOverviewDiagnosis{Category: strings.TrimSpace(diagnosis.Category), Summary: strings.TrimSpace(diagnosis.Summary), Hint: strings.TrimSpace(diagnosis.Hint), Evidence: evidence}
}
