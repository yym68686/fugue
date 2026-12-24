package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	sc "fugue/internal/storagecapacity"
)

// Kept with each adoption in one transaction, including across an interrupted
// node update. No filesystem operation or Kubernetes call holds a DB lock.
type retirementReview struct {
	Digest     string `json:"archive_sha256"`
	Inode      int64  `json:"image_inode"`
	Size       int64  `json:"image_bytes"`
	Allocated  int64  `json:"allocated_bytes"`
	DeleteBoot string `json:"delete_boot,omitempty"`
}

func retainedRootCopies(ctx context.Context, tx *sql.Tx, p sc.NodePool) ([]sc.RetainedCopy, retirementReview, bool, error) {
	var copies []sc.RetainedCopy
	var saved retirementReview
	var released bool
	rows, err := tx.QueryContext(ctx, `SELECT a.operation_id,a.app_id,a.review->'source',coalesce(a.copy_sha256,''),a.settlement,
 a.released_at IS NOT NULL, b.claim_name, coalesce(b.pvc_uid,''),coalesce(b.pv_uid,''),coalesce(b.backend_id,''),
 coalesce(a.retained_at IS NOT NULL AND a.source_claim=a.review#>>'{source,claim_name}'
 AND a.source_pvc_uid=a.review#>>'{source,pvc_uid}' AND a.source_pv_uid=a.review#>>'{source,pv_uid}'
 AND a.tenant_id=b.tenant_id AND b.app_id=coalesce(a.review#>>'{source,postgres_service_id}',a.app_id)
 AND b.pool_id=$2 AND b.node_epoch=$3 AND b.state='active' AND b.layout_version=2
 AND b.policy_source IN ('adoption','postgres_adoption') AND b.delivered_at IS NOT NULL
 AND b.confirmed_bytes>0 AND b.confirmed_bytes=b.target_bytes AND b.acknowledged_revision=b.grant_revision
 AND b.grant_error IS NULL AND b.project_id IS NOT NULL,false)
 FROM fugue_storage_adoptions a JOIN fugue_storage_bindings b USING(domain_id,volume_id,generation)
 WHERE a.domain_id=$1 AND a.failed_at IS NULL AND (a.released_at IS NULL OR a.settlement ? 'archive_sha256')
 ORDER BY a.review#>>'{source,volume_handle}'`, p.Domain, p.ID, p.Device.Epoch)
	if err != nil {
		return nil, saved, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var v sc.RetainedCopy
		var raw, prev []byte
		var valid, done bool
		var recorded retirementReview
		if err = rows.Scan(&v.Operation, &v.App, &raw, &v.Copy, &prev, &done, &v.Claim, &v.PVC, &v.PV, &v.Backend, &valid); err != nil {
			return nil, saved, false, err
		}
		if !valid || json.Unmarshal(raw, &v.Source) != nil {
			return nil, saved, false, sc.RetirementBlocked()
		}
		if len(prev) > 0 && (json.Unmarshal(prev, &recorded) != nil || recorded.Digest == "") {
			return nil, saved, false, sc.RevisionChanged()
		}
		if len(copies) > 0 && (recorded != saved || released != done) {
			return nil, saved, false, sc.RevisionChanged()
		}
		saved, released = recorded, done
		copies = append(copies, v)
	}
	return copies, saved, released, rows.Err()
}

func reviewRootArchive(ctx context.Context, tx *sql.Tx, p sc.NodePool) (sc.LegacyRetirement, retirementReview, error) {
	out := sc.LegacyRetirement{Pool: p}
	var saved retirementReview
	r := p.Device.Root
	if r == nil || r.Sharing == nil || !p.Attached || p.CopyPeak != 0 || p.Holds != 0 || p.Count == 0 || p.Fingerprint != sc.Digest(p.Device) {
		return out, saved, sc.RetirementBlocked()
	}
	copies, saved, released, err := retainedRootCopies(ctx, tx, p)
	if err != nil {
		return out, saved, err
	}
	original := p.Device
	prior := *r
	if saved.Digest != "" {
		if r.Image != 0 || (p.State != "verifying" && !(released && p.State == "ready")) {
			return out, saved, sc.RevisionChanged()
		}
		prior.Image, prior.ImageBytes = saved.Inode, saved.Size
	} else if r.Image == 0 || p.State != "ready" && p.State != "draining" || released {
		return out, saved, sc.RevisionChanged()
	}
	original.Root = &prior
	out.Plan = sc.RetirementPlan{Pool: p.ID, Domain: p.Domain, Updater: p.Updater, Device: sc.Digest(original), Inode: prior.Image, Size: prior.ImageBytes, Allocated: saved.Allocated, Volumes: copies}
	var archive *sc.LegacyArchive
	if saved.Digest != "" && p.Snapshot == nil {
		out.Phase = "detaching"
	} else {
		if err = p.Fresh(time.Now().UTC()); err != nil {
			return out, saved, err
		}
		if err = p.CanGrow(sc.BlockUnit); err != nil {
			return out, saved, err
		}
		if err = checkRootCoverage(ctx, tx, p); err != nil {
			return out, saved, err
		}
		archive = p.Snapshot.Root.Archive
		if archive == nil || p.Pressure == "unknown" || p.Pressure == "blocked" {
			return out, saved, sc.Reject("storage_archive_unobserved", "a guarded archive observation is required", "verify the storage updater, legacy isolation and the latest full inventory")
		}
		if saved.Digest == "" {
			out.Plan.Allocated = archive.Allocated
		}
		if !out.Plan.Matches(archive) {
			return out, saved, sc.RetirementBlocked()
		}
		out.Phase = archive.State
		if released {
			if archive.State != "retired" {
				return out, saved, sc.RevisionChanged()
			}
			out.Phase = "released"
		}
	}
	if err = out.Plan.Verify(p); err != nil {
		return out, saved, err
	}
	out.Digest = sc.Digest(out.Plan)
	if saved.Digest != "" && saved.Digest != out.Digest {
		return out, saved, sc.RevisionChanged()
	}
	return out, saved, nil
}

func (s *Store) legacyReview(ctx context.Context, id string) (sc.LegacyRetirement, retirementReview, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return sc.LegacyRetirement{}, retirementReview{}, err
	}
	defer tx.Rollback()
	p, err := readNodePool(ctx, tx, id)
	if err != nil {
		return sc.LegacyRetirement{}, retirementReview{}, err
	}
	return reviewRootArchive(ctx, tx, p)
}

func (s *Store) LegacyRetirement(ctx context.Context, id string) (sc.LegacyRetirement, error) {
	out, _, err := s.legacyReview(ctx, id)
	return out, err
}

// Begin verification against the same physical root. Only the legacy fields
// are cleared. Shifting the fingerprint and closing placement are atomic.
func detachRootArchive(ctx context.Context, tx *sql.Tx, p sc.NodePool, digest string) error {
	before, err := json.Marshal(p.Device)
	if err != nil {
		return err
	}
	r := *p.Device.Root
	r.Image, r.ImageBytes = 0, 0
	p.Device.Root = &r
	if err = p.Device.Validate(); err != nil {
		return err
	}
	raw, err := json.Marshal(p.Device)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE fugue_storage_delegations SET device=$2,revision=revision+1,
 updated_at=clock_timestamp(),owner_evidence=$3 WHERE updater_id=$1 AND state='approved' AND device=$4::jsonb`, p.Updater, raw, "retire-legacy:"+digest, before)
	if err != nil {
		return err
	}
	if n, e := res.RowsAffected(); e != nil || n != 1 {
		return sc.RevisionChanged()
	}
	return replaceRootEnrollment(ctx, tx, p, raw)
}

// No individual source hold is released early. The evidence is the measured
// image once for the whole domain, not a reclaim amount per logical volume.
func (s *Store) AdvanceLegacyRetirement(ctx context.Context, id string, req sc.RetirementRequest) error {
	if !rootBootID.MatchString(req.Boot) || len(req.Digest) != 64 {
		return ErrInvalidInput
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = lockStorageRegistry(ctx, tx); err != nil {
		return err
	}
	p, err := lockNodePool(ctx, tx, id)
	if err != nil {
		return err
	}
	out, review, err := reviewRootArchive(ctx, tx, p)
	if err != nil {
		return err
	}
	if req.Digest != out.Digest {
		return sc.RevisionChanged()
	}
	var release []byte
	switch req.Action {
	case "detach":
		if out.Phase == "detaching" {
			return nil
		}
		if out.Phase != "archived" {
			return sc.RevisionChanged()
		}
		if err = detachRootArchive(ctx, tx, p, out.Digest); err != nil {
			return err
		}
		review = retirementReview{Digest: out.Digest, Inode: out.Plan.Inode, Size: out.Plan.Size, Allocated: out.Plan.Allocated}
	case "retire":
		if out.Phase != "detached" {
			return sc.RevisionChanged()
		}
		review.DeleteBoot = req.Boot
	case "settle":
		if out.Phase == "released" {
			return nil
		}
		if out.Phase != "retired" || review.DeleteBoot == "" {
			return sc.RevisionChanged()
		}
		release, err = json.Marshal(p.Snapshot.Root.Archive)
		if err != nil {
			return err
		}
	default:
		return ErrInvalidInput
	}
	raw, err := json.Marshal(review)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE fugue_storage_adoptions SET settlement=$2,release_evidence=$3::jsonb,
 released_at=CASE WHEN $3::jsonb IS NOT NULL THEN clock_timestamp() END
 WHERE domain_id=$1 AND retained_at IS NOT NULL AND failed_at IS NULL AND released_at IS NULL`, p.Domain, raw, release)
	if err != nil {
		return err
	}
	if n, e := res.RowsAffected(); e != nil || int(n) != len(out.Plan.Volumes) {
		return sc.RevisionChanged()
	}
	return tx.Commit()
}
