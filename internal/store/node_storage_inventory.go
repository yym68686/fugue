package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

// A node name or user-supplied label is never authority to administer other
// tenants. Resolve the current platform attachment again on every write.
func authorizeStorageUpdater(ctx context.Context, q sqlQueryer, id, node, runtime string) error {
	return authorizeStorageCapability(ctx, q, id, node, runtime, sc.GrantTask)
}

// Keep reports and placement on the same definition of platform authority.
// Selecting the relation in the pool query also covers revocation between
// inventory samples, without making one authorization query per device.
const storageExecutors = `SELECT u.id,u.cluster_node_name,u.runtime_id,u.capabilities_json,NULL::jsonb AS authorized_device
 FROM fugue_node_updaters u
 JOIN fugue_machines m ON m.id=u.machine_id AND m.node_key_id=u.node_key_id AND m.cluster_node_name=u.cluster_node_name
 JOIN fugue_node_keys k ON k.id=u.node_key_id
 WHERE u.status='` + model.NodeUpdaterStatusActive + `' AND m.scope='` + model.MachineScopePlatformNode + `'
 AND m.status='` + model.RuntimeStatusActive + `' AND k.scope='` + model.NodeKeyScopePlatformNode + `'
 AND k.status='` + model.NodeKeyStatusActive + `'
 AND coalesce(u.tenant_id,'')='' AND m.tenant_id IS NULL AND k.tenant_id IS NULL UNION ALL ` + delegatedStorageExecutors

func authorizeStorageCapability(ctx context.Context, q sqlQueryer, id, node, runtime, capability string) error {
	return authorizeStorageMedia(ctx, q, id, node, runtime, capability, nil)
}
func authorizeStorageMedia(ctx context.Context, q sqlQueryer, id, node, runtime, capability string, device []byte) error {
	var ok bool
	err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM (`+storageExecutors+`) u
 WHERE u.id=$1 AND u.cluster_node_name=$2 AND (u.runtime_id='' OR u.runtime_id=$3)
 AND u.capabilities_json ? $4
 AND (u.capabilities_json ? 'root_project_v1' OR NOT (coalesce($5::jsonb,(SELECT device FROM fugue_storage_node_pools WHERE updater_id=$1),'{}'::jsonb) ? 'root_directory'))
 AND (u.capabilities_json ? 'root_shared_v2' OR coalesce($5::jsonb,(SELECT device FROM fugue_storage_node_pools WHERE updater_id=$1)) #> '{root_directory,sharing}' IS NULL)
 AND (u.authorized_device IS NULL OR u.authorized_device=coalesce($5::jsonb,(SELECT device FROM fugue_storage_node_pools WHERE updater_id=$1))))`, id, node, runtime, capability, device).Scan(&ok)
	if err != nil {
		return err
	}
	if !ok {
		return sc.Detached()
	}
	return nil
}

func quarantineStorage(ctx context.Context, tx *sql.Tx, id string) error {
	_, err := tx.ExecContext(ctx, `UPDATE fugue_storage_node_pools SET state='quarantined',revision=revision+1
 WHERE pool_id=$1 AND state NOT IN ('quarantined','retired')`, id)
	if err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return sc.Reject("storage_pool_quarantined", "storage identity, snapshot or quota conflict", "isolate the device and re-verify the complete inventory")
}

func discoverNodeStorage(ctx context.Context, tx *sql.Tx, updater string, part sc.InventoryPart) (string, error) {
	d := part.Device
	if err := lockStorageRegistry(ctx, tx); err != nil {
		return "", err
	}
	var taken bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_storage_pools WHERE node_uid=$1 OR updater_id=$2 OR vg_uuid=$3 OR filesystem_uuid=$4)`, d.NodeUID, updater, d.VG, d.FS).Scan(&taken)
	if err != nil {
		return "", err
	}
	if taken {
		return "", ErrConflict
	}
	var prior string
	err = tx.QueryRowContext(ctx, `SELECT pool_id FROM fugue_storage_node_pools
 WHERE updater_id=$1 OR node_uid=$2 OR vg_uuid=$3 OR lv_uuid=$4 OR filesystem_uuid=$5
 OR domain_id IN (SELECT domain_id FROM fugue_storage_devices WHERE pv_uuid=ANY($6::text[]))
 ORDER BY pool_id LIMIT 1 FOR UPDATE`, updater, d.NodeUID, d.VG, d.LV, d.FS, d.PVs).Scan(&prior)
	if err == nil {
		p, err := readNodePool(ctx, tx, prior)
		if err != nil {
			return "", err
		}
		if p.Updater == updater && p.Fingerprint == sc.Digest(d) {
			return prior, nil
		}
		return "", quarantineStorage(ctx, tx, prior)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if part.Domain != "" || part.Allocation != 0 {
		return "", sc.RevisionChanged()
	}
	if d.Root != nil && d.Root.Sharing != nil && d.Root.Sharing.ProtectedProject != 0 {
		return "", sc.Invalid("protected projects require an existing approved directory")
	}
	domain, id := model.NewID("sd"), model.NewID("sp")
	raw, err := json.Marshal(d)
	if err != nil {
		return "", err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO fugue_storage_node_pools
 (domain_id,pool_id,runtime_id,updater_id,node_uid,vg_uuid,lv_uuid,filesystem_uuid,node_epoch,device)
 VALUES($1,$2,$3,$4,$5,NULLIF($6,''),NULLIF($7,''),$8,$9,$10)`, domain, id, d.Runtime, updater, d.NodeUID, d.VG, d.LV, d.FS, d.Epoch, raw)
	if err != nil {
		return "", mapDBErr(err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO fugue_storage_devices(pv_uuid,domain_id) SELECT unnest($1::text[]),$2`, d.PVs, domain)
	return id, mapDBErr(err)
}

func (s *Store) ReportStorageInventory(ctx context.Context, updater string, part sc.InventoryPart) (sc.InventoryReceipt, error) {
	r := sc.InventoryReceipt{Missing: []int64{}}
	now := time.Now().UTC()
	if err := part.Validate(now); err != nil {
		return r, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	d := part.Device
	capability := sc.GrantTask
	if d.AccountOnly() {
		capability = sc.AccountTask
	}
	rawDevice, err := json.Marshal(d)
	if err != nil {
		return r, err
	}
	if err = authorizeStorageMedia(ctx, tx, updater, d.Node, d.Runtime, capability, rawDevice); err != nil {
		return r, err
	}
	if err = s.managedStorageRuntime(ctx, tx, d.Runtime, false); err != nil {
		return r, err
	}
	var id string
	err = tx.QueryRowContext(ctx, `SELECT pool_id FROM fugue_storage_node_pools WHERE updater_id=$1`, updater).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		id, err = discoverNodeStorage(ctx, tx, updater, part)
	}
	if err != nil {
		return r, err
	}
	p, err := lockNodePool(ctx, tx, id)
	if err != nil {
		return r, err
	}
	if p.Updater != updater || p.State == "retired" || part.Domain != "" && part.Domain != p.Domain {
		return r, sc.Detached()
	}
	if p.Fingerprint != sc.Digest(d) {
		return r, quarantineStorage(ctx, tx, id)
	}
	r.Domain = p.Domain
	r.Pool = id
	r.State = p.State
	r.Allocation = p.Allocation
	r.Published = p.Sequence
	if part.Sequence < p.Sequence {
		return r, sc.RevisionChanged()
	}
	var last int64
	if err = tx.QueryRowContext(ctx, `SELECT coalesce(max(sequence),0) FROM fugue_storage_inventory_parts WHERE domain_id=$1`, p.Domain).Scan(&last); err != nil {
		return r, err
	}
	if part.Sequence < last {
		return r, sc.RevisionChanged()
	}
	if part.Sequence == p.Sequence {
		var same bool
		err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_storage_inventory_parts
 WHERE domain_id=$1 AND sequence=$2 AND part_index=$3 AND digest=$4)`, p.Domain, part.Sequence, part.Index, part.Digest).Scan(&same)
		if err != nil {
			return r, err
		}
		if !same {
			return r, quarantineStorage(ctx, tx, id)
		}
		return r, tx.Commit()
	}
	// Keep the sequence and digest tombstones to reject out-of-order data
	// after an incomplete scan expires. Never rebuild an expired sequence.
	if part.Sequence == last {
		var expired bool
		err = tx.QueryRowContext(ctx, `SELECT min(received_at)<clock_timestamp()-interval '30 seconds'
 FROM fugue_storage_inventory_parts WHERE domain_id=$1 AND sequence=$2`, p.Domain, last).Scan(&expired)
		if err != nil {
			return r, err
		}
		if expired {
			if _, err = tx.ExecContext(ctx, `UPDATE fugue_storage_inventory_parts SET content=NULL WHERE domain_id=$1 AND content IS NOT NULL`, p.Domain); err != nil {
				return r, err
			}
			if err = tx.Commit(); err != nil {
				return r, err
			}
			return r, sc.RevisionChanged()
		}
	}
	if part.Sequence > last {
		_, err = tx.ExecContext(ctx, `DELETE FROM fugue_storage_inventory_parts WHERE domain_id=$1`, p.Domain)
		if err != nil {
			return r, err
		}
	}
	raw, err := json.Marshal(part)
	if err != nil {
		return r, err
	}
	var digest string
	err = tx.QueryRowContext(ctx, `INSERT INTO fugue_storage_inventory_parts(domain_id,sequence,part_index,digest,content)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT(domain_id,sequence,part_index) DO UPDATE SET digest=fugue_storage_inventory_parts.digest RETURNING digest`, p.Domain, part.Sequence, part.Index, part.Digest, raw).Scan(&digest)
	if err != nil {
		return r, err
	}
	if digest != part.Digest {
		return r, quarantineStorage(ctx, tx, id)
	}
	// Never publish a scan raced by assignment or cleanup. Return the new
	// allocation revision so the updater can restart the scan at a new sequence.
	if part.Allocation != p.Allocation || p.Snapshot != nil && !part.Snapshot.At.After(p.Snapshot.At) {
		return r, tx.Commit()
	}
	rows, err := tx.QueryContext(ctx, `SELECT i FROM generate_series(0,$2::int-1) i WHERE NOT EXISTS
 (SELECT 1 FROM fugue_storage_inventory_parts WHERE domain_id=$1 AND part_index=i)`, p.Domain, part.Parts)
	if err != nil {
		return r, err
	}
	defer rows.Close()
	for rows.Next() {
		var i int64
		if err = rows.Scan(&i); err != nil {
			return r, err
		}
		r.Missing = append(r.Missing, i)
	}
	if err = rows.Err(); err != nil {
		return r, err
	}
	if len(r.Missing) != 0 {
		return r, tx.Commit()
	}
	var data []byte
	err = tx.QueryRowContext(ctx, `SELECT jsonb_agg(content ORDER BY part_index) FROM fugue_storage_inventory_parts WHERE domain_id=$1`, p.Domain).Scan(&data)
	if err != nil {
		return r, err
	}
	var parts []sc.InventoryPart
	if err = json.Unmarshal(data, &parts); err != nil {
		return r, err
	}
	all, err := sc.Assemble(parts, p, time.Now().UTC())
	if err != nil {
		return r, quarantineStorage(ctx, tx, id)
	}
	if err = publishInventory(ctx, tx, p, all); err != nil {
		return r, err
	}
	r.Published = part.Sequence
	if err = tx.Commit(); err != nil {
		return r, err
	}
	return r, nil
}

func matchesInventory(ctx context.Context, tx *sql.Tx, domain string, all sc.InventoryPart) (bool, error) {
	if len(all.Snapshot.Volumes) == 0 {
		return true, nil
	}
	reported := make(map[string]sc.Volume, len(all.Snapshot.Volumes))
	for _, v := range all.Snapshot.Volumes {
		reported[v.PVC] = v
	}
	rows, err := tx.QueryContext(ctx, `SELECT pvc_uid,coalesce(backend_id,''),coalesce(project_id,0),limit_bytes,reservation_bytes,
 grant_revision,acknowledged_revision,coalesce(target_bytes,0),coalesce(confirmed_bytes,0)
 FROM fugue_storage_bindings WHERE domain_id=$1 AND layout_version=2 AND state<>'released' AND pvc_uid IS NOT NULL`, domain)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var pvc, backend string
		var project, limit, reserved, revision, ack, target, confirmed int64
		if err = rows.Scan(&pvc, &backend, &project, &limit, &reserved, &revision, &ack, &target, &confirmed); err != nil {
			return false, err
		}
		v, ok := reported[pvc]
		if !ok {
			continue
		}
		if backend != "" && backend != v.Backend {
			return false, nil
		}
		if reserved > 0 {
			physical, err := sc.Aligned(limit, all.Snapshot.Extent)
			if err != nil {
				return false, err
			}
			if v.Kind != sc.Thick || v.Limit != physical {
				return false, nil
			}
		} else {
			seen := all.Revisions[pvc]
			if v.Kind != sc.Project || project != v.Project || !(revision == seen && target == v.Limit || ack == seen && confirmed == v.Limit) {
				return false, nil
			}
		}
		delete(reported, pvc)
	}
	return len(reported) == 0, rows.Err()
}

// MVCC preserves the previous complete snapshot for in-flight readers.
// No billing or application lock is taken in the domain publication path.
func publishInventory(ctx context.Context, tx *sql.Tx, p sc.NodePool, all sc.InventoryPart) error {
	o := all.Snapshot
	// A newly populated domain can have no planner statistics. Verify the
	// already assembled observations once by PVC before replacing the last
	// complete evidence. Missing claims remain unknown, never released.
	match := matchesInventory
	if p.Device.AccountOnly() {
		match = matchAccounts
	}
	valid, err := match(ctx, tx, p.Domain, all)
	if err != nil {
		return err
	}
	if !valid {
		return quarantineStorage(ctx, tx, p.ID)
	}
	var recovering bool
	if err = tx.QueryRowContext(ctx, `SELECT recovering FROM fugue_storage_node_pools WHERE domain_id=$1`, p.Domain).Scan(&recovering); err != nil {
		return err
	}
	var observations []byte
	if p.Device.AccountOnly() {
		observations, err = publishAccounts(ctx, tx, p, all)
	} else {
		observations, err = json.Marshal(o.Volumes)
	}
	if err != nil {
		return err
	}
	revisions, err := json.Marshal(all.Revisions)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM fugue_storage_volume_evidence WHERE domain_id=$1`, p.Domain)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO fugue_storage_volume_evidence(domain_id,sequence,pvc_uid,grant_revision,observation)
 SELECT $1,$2,v->>'pvc_uid',coalesce(($4::jsonb->>(v->>'pvc_uid'))::bigint,0),v FROM jsonb_array_elements($3::jsonb) v`, p.Domain, all.Sequence, observations, revisions)
	if err != nil {
		return err
	}
	pressure, recovering := sc.Pressure(&o, p.Pressure, recovering)
	o.Volumes = []sc.Volume{}
	raw, err := json.Marshal(o)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_node_pools SET snapshot=$2, observed_at=$3,received_at=clock_timestamp(),
 published_seq=$4,published_revision=allocation_revision,pressure=$5,recovering=$6,cleared_projects=$7 WHERE domain_id=$1`,
		p.Domain, raw, o.At, all.Sequence, pressure, recovering, all.Cleared)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_inventory_parts SET content=NULL WHERE domain_id=$1`, p.Domain)
	return err
}
