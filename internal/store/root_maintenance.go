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
	Digest         string   `json:"plan_sha256,omitempty"`
	Inode          int64    `json:"image_inode,omitempty"`
	Size           int64    `json:"image_bytes,omitempty"`
	Allocated      int64    `json:"allocated_bytes,omitempty"`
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
	if c.Action == "detach" || c.Action == "retire" {
		_, err := s.RetirementForTask(ctx, updater, payload)
		return err
	}
	if c.Digest != "" || c.Inode != 0 || c.Size != 0 || c.Allocated != 0 {
		return sc.Invalid("archive identity fields require a retirement review")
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

func RetirementPayload(view sc.LegacyRetirement, req sc.RetirementRequest) map[string]string {
	p, d := view.Plan, view.Pool.Device
	c := rootStorageChange{Action: req.Action, Pool: p.Pool, NodeUID: d.NodeUID, Epoch: d.Epoch, Boot: req.Boot,
		Handles: p.Handles(), Digest: view.Digest, Inode: p.Inode, Size: p.Size, Allocated: p.Allocated}
	raw, _ := json.Marshal(c)
	return map[string]string{"policy_json": string(raw), "dry_run": "false"}
}

// Only a transactionally reviewed transition may reach the node. This also
// covers creators using the generic updater endpoint and queued work.
func (s *Store) RetirementForTask(ctx context.Context, updater string, payload map[string]string) (*sc.LegacyRetirement, error) {
	var c rootStorageChange
	if json.Unmarshal([]byte(payload["policy_json"]), &c) != nil {
		return nil, sc.RevisionChanged()
	}
	if c.Action != "detach" && c.Action != "retire" {
		return nil, nil
	}
	view, saved, err := s.legacyReview(ctx, c.Pool)
	if err != nil {
		return nil, err
	}
	req := sc.RetirementRequest{Action: c.Action, Boot: c.Boot, Digest: c.Digest}
	if updater == "" || updater != view.Pool.Updater || !rootBootID.MatchString(c.Boot) || len(payload) != 2 || payload["dry_run"] != "false" ||
		RetirementPayload(view, req)["policy_json"] != payload["policy_json"] {
		return nil, sc.RevisionChanged()
	}
	if c.Action == "detach" && view.Phase != "detaching" || c.Action == "retire" && (view.Phase != "detached" || saved.DeleteBoot != c.Boot) {
		return nil, sc.RevisionChanged()
	}
	view.Boot = c.Boot
	return &view, nil
}
