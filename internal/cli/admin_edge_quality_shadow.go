package cli

import (
	"encoding/json"
	"errors"
	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"github.com/spf13/cobra"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"
)

func (c *CLI) newAdminEdgeQualityShadowCommand() *cobra.Command {
	command := &cobra.Command{Use: "quality-shadow", Short: "Capture and replay network-only physical-edge shadow; never changes DNS"}
	var trafficClass, scope, dnsNodeID, pathPrefix string
	var buckets bool
	capture := &cobra.Command{Use: "capture <hostname>", Short: "Capture current evidence and explicit promotion blockers, not an actual DNS answer", Args: cobra.ExactArgs(1),
		RunE: func(command *cobra.Command, args []string) error {
			client, err := c.newClient()
			if err != nil {
				return err
			}
			query := url.Values{"traffic_class": {trafficClass}, "scope": {scope}}
			if command.Flags().Changed("path-prefix") {
				query.Set("path_prefix", pathPrefix)
			}
			timeout := time.Duration(0)
			if dnsNodeID != "" {
				query.Set("dns_node_id", dnsNodeID)
				// The server can spend 90 seconds verifying cold history before
				// starting its separate live-evidence clock. Keep this scoped to
				// capture; caller cancellation and other command budgets remain.
				timeout = 2 * time.Minute
			}
			var result edgequality.Receipt
			if err := client.doJSONWithTimeout(http.MethodGet, "/v1/edge/quality-shadow/"+url.PathEscape(args[0])+"?"+query.Encode(), nil, &result, timeout); err != nil {
				return err
			}
			return c.writeJSON(result)
		}}
	capture.Flags().StringVar(&trafficClass, "traffic-class", "", "Required explicit traffic class; never mixes streaming and static traffic")
	capture.Flags().StringVar(&pathPrefix, "path-prefix", "", "Exact normalized serving path prefix for service-specific evidence")
	capture.Flags().StringVar(&scope, "scope", "global", "Exact evidence scope, not a country eligibility filter")
	capture.Flags().StringVar(&dnsNodeID, "dns-node-id", "", "Bind a replay-verified actual answer and exact route proofs from this public DNS process")
	_ = capture.MarkFlagRequired("traffic-class")
	replay := &cobra.Command{Use: "replay <receipt-file>", Short: "Verify and replay captured shadow input offline without API or credentials", Args: cobra.ExactArgs(1),
		RunE: func(command *cobra.Command, args []string) error {
			file, err := os.Open(args[0])
			if err != nil {
				return err
			}
			defer file.Close()
			raw, err := io.ReadAll(io.LimitReader(file, (8<<20)+1))
			if err != nil {
				return err
			}
			if len(raw) > 8<<20 {
				return errors.New("shadow receipt exceeds 8 MiB")
			}
			var receipt edgequality.Receipt
			if err := json.Unmarshal(raw, &receipt); err != nil {
				return err
			}
			if len(receipt.Snapshot.ActualDNSReceipt) > 0 {
				var actual dnsserver.DNSDecisionReceipt
				if err := json.Unmarshal(receipt.Snapshot.ActualDNSReceipt, &actual); err != nil {
					return err
				}
				evidence, err := dnsserver.QualityEvidenceFromDNSDecision(actual, receipt.Snapshot.CapturedAt, time.Duration(receipt.Snapshot.Policy.EvidenceMaxAgeSeconds)*time.Second)
				if err != nil {
					return err
				}
				if evidence.Hostname != edgequality.DNSHostname(receipt.Snapshot) || evidence.Scope != receipt.Snapshot.Scope || evidence.EdgeID != receipt.Snapshot.CurrentEdgeID {
					return errors.New("captured DNS answer differs from shadow binding")
				}
			}
			result, err := edgequality.Replay(receipt)
			if err != nil {
				return err
			}
			output := struct {
				Matched bool               `json:"matched"`
				Result  edgequality.Result `json:"result"`
				Buckets *[]qualityBucket   `json:"buckets,omitempty"`
			}{Matched: true, Result: result}
			if buckets {
				s := receipt.Snapshot
				if !edgequality.IsNetworkPolicy(s.Policy.Version) || len(s.ServiceReceipts) > 0 {
					return errors.New("bucket replay requires a single network service receipt")
				}
				windows := qualityBuckets(s.CapturedAt, s.Policy, result.Comparisons)
				output.Buckets = &windows
			}
			return c.writeJSON(output)
		}}
	replay.Flags().BoolVar(&buckets, "buckets", false, "Show the verified window votes or legacy streak for one network route")
	command.AddCommand(capture, replay)
	return command
}

type qualityBucket struct {
	Incumbent  string    `json:"incumbent_edge_id"`
	Challenger string    `json:"edge_id"`
	Cohort     string    `json:"cohort"`
	Start      time.Time `json:"start"`
	End        time.Time `json:"end_exclusive"`
	State      string    `json:"state"`
}

// Replay verifies the streak for each comparison. Evaluation stops on the
// first failure, so earlier windows cannot be classified from the receipt.
func qualityBuckets(at time.Time, p edgequality.Policy, comparisons []edgequality.NetworkComparison) []qualityBucket {
	rows := []qualityBucket{}
	width := time.Duration(p.BucketSeconds) * time.Second
	lastEnd := time.Unix(at.Unix()/int64(p.BucketSeconds)*int64(p.BucketSeconds), 0).UTC()
	for _, c := range comparisons {
		end := lastEnd
		for i := 0; i < p.RequiredBuckets; i++ {
			state := "not_evaluated"
			switch {
			case i < len(c.PairedWindows):
				state = c.PairedWindows[i].State
			case i < c.SustainedBuckets:
				state = "passed"
			case i == c.SustainedBuckets:
				state = "failed"
			}
			start := end.Add(-width)
			rows = append(rows, qualityBucket{c.IncumbentEdgeID, c.EdgeID, c.Cohort, start, end, state})
			end = start
		}
	}
	return rows
}
