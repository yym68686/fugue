package store

import (
	"context"
	"encoding/json"
	"io"
	"regexp"
	"slices"
	"strings"

	sc "fugue/internal/storagecapacity"
)

type rootStorageChange struct {
	Action         string   `json:"action"`
	Pool           string   `json:"pool_id"`
	NodeUID        string   `json:"node_uid"`
	Epoch          string   `json:"epoch"`
	Boot           string   `json:"boot_id"`
	Budget         int64    `json:"budget_bytes,omitempty"`
	Slots          int64    `json:"max_volumes,omitempty"`
	PreviousBudget int64    `json:"previous_budget_bytes,omitempty"`
	PreviousSlots  int64    `json:"previous_max_volumes,omitempty"`
	Handles        []string `json:"handles,omitempty"`
}

var rootBootID = regexp.MustCompile("^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")

// CheckRootStorageTask is run both on submission and immediately before
// delivery. Expansion follows owner consent. Archival is allowed only after
// every listed legacy source has a retained, committed copy on this domain.
func (s *Store) CheckRootStorageTask(ctx context.Context, updater string, payload map[string]string) error {
	var c rootStorageChange
	dry := payload["dry_run"] == "true"
	dec := json.NewDecoder(strings.NewReader(payload["policy_json"]))
	dec.DisallowUnknownFields()
	if len(payload) != 2 || len(payload["policy_json"]) > 4096 || (!dry && payload["dry_run"] != "false") || dec.Decode(&c) != nil || dec.Decode(new(any)) != io.EOF || !rootBootID.MatchString(c.Boot) || c.Pool == "" {
		return sc.Invalid("an exact, boot-scoped root maintenance plan and explicit dry_run are required")
	}
	p, err := s.StorageNodePool(ctx, c.Pool)
	if err != nil {
		return err
	}
	d := p.Device
	if updater == "" || p.Updater != updater || !p.Attached || d.Root == nil || d.Root.Sharing == nil || c.Epoch != d.Epoch || c.NodeUID != d.NodeUID || p.CopyPeak != 0 {
		return sc.RevisionChanged()
	}
	r := d.Root
	switch c.Action {
	case "expand":
		if len(c.Handles) != 0 || c.PreviousBudget <= 0 || c.Budget <= c.PreviousBudget || c.Slots < c.PreviousSlots || c.PreviousSlots < 2 {
			return sc.Invalid("only monotonic increases on the same shared directory are allowed")
		}
		if dry {
			if (p.State != "ready" && p.State != "draining") || c.PreviousBudget != r.Budget || c.PreviousSlots != r.Sharing.MaxVolumes {
				return sc.RevisionChanged()
			}
			r.Budget, r.Sharing.MaxVolumes = c.Budget, c.Slots
			return d.Validate()
		}
		if p.State != "verifying" || r.Budget != c.Budget || r.Sharing.MaxVolumes != c.Slots {
			return sc.RevisionChanged()
		}
	case "archive":
		if p.State != "draining" || r.ImageBytes == 0 || len(c.Handles) == 0 || c.Budget != 0 || c.Slots != 0 || c.PreviousSlots != 0 || c.PreviousBudget != 0 {
			return sc.RevisionChanged()
		}
		rows, err := s.db.QueryContext(ctx, `SELECT a.review #>> '{source,volume_handle}' FROM fugue_storage_adoptions a
    JOIN fugue_storage_bindings b USING(domain_id,volume_id,generation)
    WHERE a.domain_id=$1 AND a.retained_at IS NOT NULL AND a.failed_at IS NULL AND a.released_at IS NULL
    AND a.copy_sha256 IS NOT NULL AND b.state='active' AND b.pv_uid IS NOT NULL AND b.confirmed_bytes=b.target_bytes
    AND b.acknowledged_revision=b.grant_revision AND b.grant_error IS NULL`, p.Domain)
		if err != nil {
			return err
		}
		defer rows.Close()
		var handles []string
		for rows.Next() {
			var h string
			if err := rows.Scan(&h); err != nil {
				return err
			}
			if !strings.HasPrefix(h, "pvc-") || !rootBootID.MatchString(strings.TrimPrefix(h, "pvc-")) {
				return sc.RevisionChanged()
			}
			handles = append(handles, h)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		slices.Sort(handles)
		slices.Sort(c.Handles)
		if !slices.Equal(handles, c.Handles) {
			return sc.RevisionChanged()
		}
	default:
		return sc.Invalid("unknown root maintenance action")
	}
	return nil
}
