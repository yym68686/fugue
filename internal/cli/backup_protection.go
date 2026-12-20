package cli

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"fugue/internal/model"
	"github.com/spf13/cobra"
)

type drillOptions struct {
	Version int
	Digest  string
	Key     string
}

func (o *drillOptions) flags(cmd *cobra.Command, submit bool) {
	cmd.Flags().IntVar(&o.Version, "execution-version", 0, "Select protocol 2 for an isolated clone drill. Omit for legacy planning")
	if submit {
		cmd.Flags().StringVar(&o.Digest, "plan-digest", "", "Reviewed digest returned by the preview")
		idempotencyFlag(cmd, &o.Key)
	}
}
func idempotencyFlag(cmd *cobra.Command, key *string) {
	cmd.Flags().StringVar(key, "idempotency-key", "", "Stable key to reuse when retrying the same request")
}
func (o drillOptions) preview(c *Client, id, mode string) (model.BackupRestorePlan, error) {
	body := map[string]any{"artifact_id": id, "mode": mode}
	if o.Version != 0 {
		if o.Version != 2 {
			return model.BackupRestorePlan{}, fmt.Errorf("unsupported restore protocol")
		}
		body["execution_version"] = o.Version
	}
	plan, err := c.CreateBackupRestorePlan(body)
	if err == nil && o.Version == 2 && (plan.ExecutionVersion != 2 || plan.Mode != mode ||
		plan.ArtifactID != id || plan.ID == "" || !validPlanDigest(plan.PlanDigest) ||
		plan.ExpiresAt == nil || plan.Executable == nil) {
		return model.BackupRestorePlan{}, fmt.Errorf("server did not confirm the requested isolated preview")
	}
	return plan, err
}
func validPlanDigest(digest string) bool {
	b, err := hex.DecodeString(digest)
	return err == nil && len(b) == 32
}

func (o drillOptions) submit(c *Client, id, mode string, confirm bool) (model.BackupRestoreRun, error) {
	body := map[string]any{"plan_id": id}
	if mode != "" {
		body["mode"] = mode
	}
	if confirm {
		body["confirm_replace"] = true
	}
	if o.Version != 0 || o.Digest != "" || o.Key != "" {
		if o.Version != 2 || strings.TrimSpace(o.Key) == "" || !validPlanDigest(o.Digest) || confirm ||
			mode != "" && mode != model.BackupRestoreModeClone {
			return model.BackupRestoreRun{}, fmt.Errorf("isolated clone requires --execution-version 2, --plan-digest and --idempotency-key")
		}
		body["execution_version"] = o.Version
		body["plan_digest"] = o.Digest
		body["mode"] = model.BackupRestoreModeClone
	}
	var envelope struct {
		Run model.BackupRestoreRun `json:"run"`
	}
	err := sendBackupRequest(c, opCreateBackupRestoreRun, body, o.Key, &envelope)
	if err == nil && o.Version == 2 && (envelope.Run.ExecutionVersion != 2 || envelope.Run.Mode != model.BackupRestoreModeClone ||
		envelope.Run.PlanID != id || envelope.Run.ID == "") {
		return model.BackupRestoreRun{}, fmt.Errorf("isolated execution was not confirmed, check the plan before retrying with the same key")
	}
	return envelope.Run, err
}
func sendBackupRequest(client *Client, endpoint openAPIEndpoint, body map[string]any, key string, out any, path ...string) error {
	r, err := client.newJSONRequest(endpoint.Method, endpoint.buildPath(path...), body)
	if err != nil {
		return err
	}
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	raw, err := client.do(r)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}
func (c *CLI) newRestoreStatusCommand() *cobra.Command {
	return &cobra.Command{Use: "show <run>", Short: "Show restore progress and verification evidence", Args: cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			run, err := doOpenAPI[model.BackupRestoreRun](client, opGetBackupRestoreRun, nil, args[0])
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"run": run}, func() error { return renderBackupRestoreRun(c.stdout, run, true) })
		}),
	}
}
func policyRetention(p model.BackupPolicy) string {
	switch p.Retention.Mode {
	case "days":
		return fmt.Sprintf("%d days", p.Retention.RetainDays)
	case "count":
		return fmt.Sprintf("%d copies", p.RetainCount)
	}
	if p.Retention.RetainDays > 0 {
		return fmt.Sprintf("legacy(count=%d, days=%d)", p.RetainCount, p.Retention.RetainDays)
	}
	return fmt.Sprintf("%d copies", p.RetainCount)
}

func (c *CLI) newRetentionReviewCommand() *cobra.Command {
	var days, count int
	cmd := &cobra.Command{
		Use: "retention-preview <policy>", Short: "Review recovery points newly eligible for expiration", Args: cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			mode := "days"
			if cmd.Flags().Changed("retain-count") {
				mode = "count"
			}
			unit, err := model.ResolveRetention(nil, 0, model.BackupRetentionPolicy{Mode: mode, RetainCount: count, RetainDays: days})
			if err != nil {
				return err
			}
			review, err := doOpenAPI[model.BackupRetentionReview](client, opPreviewBackupRetention, unit, args[0])
			if err != nil {
				return err
			}
			if !validPlanDigest(review.RetentionDigest) || review.Retention != unit || review.PolicyID == "" {
				return fmt.Errorf("retention review is missing or inconsistent")
			}
			return c.renderJSONOr(review, func() error {
				_, err := fmt.Fprintf(c.stdout, "policy=%s newly_expiring=%d first_ids=%s billing=%s retention_digest=%s\n", review.PolicyID, review.NewlyExpiring, strings.Join(review.ArtifactIDs, ","), review.BillingEffect, review.RetentionDigest)
				return err
			})
		}),
	}
	cmd.Flags().IntVar(&days, "retain-days", 0, "Keep successful points for this many days")
	cmd.Flags().IntVar(&count, "retain-count", 0, "Keep this many successful points")
	cmd.MarkFlagsMutuallyExclusive("retain-days", "retain-count")
	return cmd
}
