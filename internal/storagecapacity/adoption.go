package storagecapacity

import (
	"encoding/hex"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
)

// A legacy PVC is evidence of an existing object, never a managed generation.
// It cannot be supplied through the tenant-facing capacity request.
type LegacySource struct {
	Namespace   string `json:"namespace"`
	Claim       string `json:"claim_name"`
	PVC         string `json:"pvc_uid,omitempty"`
	PVName      string `json:"pv_name,omitempty"`
	PV          string `json:"pv_uid,omitempty"`
	Class       string `json:"storage_class"`
	Driver      string `json:"driver,omitempty"`
	Handle      string `json:"volume_handle,omitempty"`
	Filesystem  string `json:"filesystem,omitempty"`
	Node        string `json:"node_name,omitempty"`
	UID         string `json:"node_uid,omitempty"`
	Reclaim     string `json:"reclaim_policy,omitempty"`
	OwnerUID    string `json:"owner_uid,omitempty"`
	ServiceID   string `json:"postgres_service_id,omitempty"`
	Cluster     string `json:"cluster_name,omitempty"`
	SystemID    string `json:"system_identifier,omitempty"`
	EndpointUID string `json:"endpoint_uid,omitempty"`
	ServiceHash string `json:"service_fingerprint,omitempty"`
	Limit       int64  `json:"limit_bytes"`
	Pods        *int   `json:"pod_references,omitempty"`
	Attachments *int   `json:"attachment_references,omitempty"`
}

const PostgresLegacyClass = "fugue-postgres-rwo"
const PostgresAdoption = "postgres_adoption"

func (s LegacySource) Valid() bool {
	if s.ServiceID != "" && (s.OwnerUID == "" || s.Class != PostgresLegacyClass || s.Cluster == "" || s.Claim != s.Cluster+"-1" || !ValidPostgresID(s.SystemID) || s.EndpointUID == "" || len(s.ServiceHash) != 64) {
		return false
	}
	return s.Namespace != "" && s.Claim != "" && s.Class != "" && !ManagedClass(s.Class) && s.PVC != "" && s.PVName != "" && s.PV != "" && s.Driver == "local.csi.openebs.io" && s.Handle != "" && s.Filesystem == "ext4" && s.Node != "" && s.UID != "" && s.Reclaim == "Retain" && s.Limit > 0 && s.Pods != nil && *s.Pods == 0 && s.Attachments != nil && *s.Attachments == 0
}

// Retained is the sole permitted change between an approved source and its
// readback. It does not change Valid, which remains strict for cutover.
func (s LegacySource) Retained() LegacySource {
	if s.Reclaim == "Delete" && s.OwnerUID != "" && (s.Class == model.AppStorageClassFugueWorkspaceRWO || s.Class == PostgresLegacyClass && s.ServiceID != "") {
		s.Reclaim = "Retain"
	}
	return s
}

func AdoptableSource(ps *model.AppPersistentStorageSpec) bool {
	if ps == nil || ps.CapacityManaged() || ManagedClass(ps.StorageClassName) || ps.SharedSubPath != "" || ps.StoragePath != "" {
		return false
	}
	mode, err := model.NormalizeAppPersistentStorageMode(ps.Mode)
	return err == nil && (mode == model.AppPersistentStorageModeMovableRWO ||
		mode == model.AppPersistentStorageModeDedicatedPVC && ps.StorageClassName == model.AppStorageClassFugueWorkspaceRWO && ps.ClaimName == "")
}

type AdoptionPlan struct {
	RequireRecovery   bool         `json:"requires_recovery_drill"`
	RequireCostReview bool         `json:"requires_zero_cost_review"`
	At                time.Time    `json:"observed_at"`
	Tenant            string       `json:"tenant_id"`
	App               string       `json:"app_id"`
	Runtime           string       `json:"runtime_id"`
	Hash              string       `json:"spec_hash"`
	Source            LegacySource `json:"source"`
	Pool              string       `json:"target_pool_id,omitempty"`
	Class             string       `json:"target_class"`
	Fingerprint       string       `json:"device_digest,omitempty"`
	PolicyRevision    int64        `json:"policy_revision,omitempty"`
	PoolRevision      int64        `json:"pool_revision,omitempty"`
	Peak              int64        `json:"copy_peak_bytes,omitempty"`
	Grant             int64        `json:"grant_bytes,omitempty"`
	Free              *int64       `json:"budget_available_bytes,omitempty"`
	Executable        bool         `json:"executable"`
	Downtime          bool         `json:"requires_downtime"`
	Retain            bool         `json:"retain_source"`
	Digest            string       `json:"plan_digest,omitempty"`
	Blockers          []Blocker    `json:"blockers"`
}

func ValidPostgresID(s string) bool {
	n, err := strconv.ParseUint(s, 10, 64)
	return err == nil && n > 0 && strconv.FormatUint(n, 10) == s
}

type AdoptionConfirmation struct {
	SystemID  string    `json:"postgres_system_id,omitempty"`
	ServiceID string    `json:"postgres_service_id,omitempty"`
	Resume    bool      `json:"resume_database,omitempty"`
	Digest    string    `json:"plan_digest"`
	Pool      string    `json:"target_pool_id"`
	Peak      int64     `json:"copy_peak_bytes"`
	Downtime  bool      `json:"allow_downtime"`
	Retain    bool      `json:"retain_source"`
	Recovery  string    `json:"recovery_evidence"`
	Cost      string    `json:"zero_cost_evidence"`
	Isolation string    `json:"isolation_evidence"`
	End       time.Time `json:"maintenance_ends_at"`
}
type CopyReceipt struct {
	PodUID   string    `json:"pod_uid"`
	PVC      string    `json:"pvc_uid"`
	PV       string    `json:"pv_uid"`
	Digest   string    `json:"copy_digest"`
	Finished time.Time `json:"finished_at"`
}
type Adoption struct {
	Copy     *CopyReceipt         `json:"copy,omitempty"`
	Source   LegacySource         `json:"source"`
	Approval AdoptionConfirmation `json:"approval"`
}

func (c AdoptionConfirmation) Validate(now time.Time) error {
	if c.ServiceID == "" && c.SystemID != "" || c.ServiceID != "" && !ValidPostgresID(c.SystemID) {
		return Invalid("a PostgreSQL handoff requires the system identifier observed before suspension")
	}
	if (c.ServiceID != "") != c.Resume || c.ServiceID != "" && !identityPattern.MatchString(c.ServiceID) {
		return Invalid("database handoff requires the exact service ID and confirmation to start the verified primary")
	}
	d, err := hex.DecodeString(c.Digest)
	if err != nil || len(d) != 32 || !identityPattern.MatchString(c.Pool) || c.Peak < BlockUnit || c.Peak > MaxCapacity || !c.Downtime || !c.Retain || !now.Before(c.End) {
		return Invalid("confirm the stopped copy, exact plan, source retention and an unexpired maintenance window")
	}
	for _, ref := range []string{c.Recovery, c.Cost, c.Isolation} {
		if strings.TrimSpace(ref) == "" || len(ref) > 256 || strings.ContainsAny(ref, "\r\n\t") {
			return Invalid("reviewed recovery, zero-cost and writer isolation evidence required")
		}
	}
	return nil
}

func (v *AdoptionPlan) Block(b *Blocker) {
	v.Blockers = append(v.Blockers, *b)
	v.Executable = false
	v.Digest = ""
}

func (v *AdoptionPlan) CheckApp(app model.App) {
	ps := app.Spec.PersistentStorage
	if v.Source.ServiceID != "" {
		if ps != nil || app.Spec.Workspace != nil || app.Spec.Postgres != nil || len(app.Bindings) != 1 || !app.HasServiceBinding(v.Source.ServiceID) {
			v.Block(Unsupported("a stopped consumer with exactly one standalone PostgreSQL service and no application storage is required"))
		}
	} else if !IndependentWriter(app.Spec) || !AdoptableSource(ps) || app.Spec.Postgres != nil || len(app.Bindings) > 0 || len(app.BackingServices) > 0 {
		v.Block(Unsupported("only a standalone legacy RWO workspace without database or service dependencies can be adopted"))
	}
	if app.Spec.Replicas != 0 || app.Status.CurrentReplicas != 0 || strings.EqualFold(app.Status.Phase, "stop_blocked") || app.Status.CurrentRuntimeID != "" && app.Status.CurrentRuntimeID != app.Spec.RuntimeID {
		v.Block(Reject("storage_writer_active", "the source is not stopped on its original runtime", "drain background work and stop the application in an approved window"))
	}
	if !v.Source.Retained().Valid() {
		v.Block(Reject("storage_source_unverified", "the bound retained source and writer isolation must be verified", "inspect PVC, PV, CSI, node readiness, references and reclaim policy"))
	}
	if v.Pool == "" {
		v.Block(Unsupported("select the approved same-node project quota pool"))
	}
}

// A plan is stable across observation heartbeats. Any material change to the
// app, device, approved limit, authorization, or policy requires a new review.
func (v *AdoptionPlan) Seal(project string) {
	if len(v.Blockers) != 0 || v.Grant <= 0 || v.Free == nil || !v.Source.Retained().Valid() {
		return
	}
	v.Digest = Digest([]any{"storage-adoption/v1", project, v.Tenant, v.App, v.Hash, v.Runtime, v.Source, v.Pool, v.Fingerprint, v.Class, v.PolicyRevision, v.PoolRevision, v.Peak, v.Grant, *v.Free})
	v.Executable = true
}

// The first CNPG primary claim must use the name <cluster>-1. Keep it in
// the capacity namespace, independent of an application or service name.
func PostgresTarget(operation string) string {
	return "capacity-vol-e2-pg-" + Digest(operation)[:20]
}
