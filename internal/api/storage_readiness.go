package api

import (
	"context"
	"errors"
	"math"
	"math/bits"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/localpvsafety"
	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	storagekube "fugue/internal/storagecapacity/kube"
	"fugue/internal/store"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Separate the old VG, a prepared quota filesystem and replica placement.
// None of the figures below is interchangeable with another domain's free bytes.
type storageReadiness struct {
	QuotaClass      *bool             `json:"quota_class_verified,omitempty"`
	Classes         *[]longhornClass  `json:"longhorn_classes,omitempty"`
	Volumes         *[]longhornVolume `json:"longhorn_volumes,omitempty"`
	At              time.Time         `json:"observed_at"`
	Node            string            `json:"node_name"`
	UID             string            `json:"node_uid,omitempty"`
	Runtime         string            `json:"runtime_id"`
	Policy          sc.PolicyReview   `json:"policy"`
	Local           []sc.NodePool     `json:"local_pools"`
	VGAt            *time.Time        `json:"localpv_observed_at,omitempty"`
	VGSize          *int64            `json:"localpv_size_bytes,omitempty"`
	VGFree          *int64            `json:"localpv_free_bytes,omitempty"`
	VGRequired      *int64            `json:"localpv_required_free_bytes,omitempty"`
	Ready           *bool             `json:"longhorn_node_ready,omitempty"`
	CSI             *bool             `json:"longhorn_csi_registered,omitempty"`
	Minimum         *int64            `json:"minimal_available_percent,omitempty"`
	Over            *int64            `json:"over_provisioning_percent,omitempty"`
	Disks           []replicaDisk     `json:"replica_disks"`
	ReplicaBlockers []string          `json:"longhorn_blockers"`
	Blockers        []sc.Blocker      `json:"blockers"`
}

type replicaDisk struct {
	Node        string   `json:"node_name"`
	Zone        string   `json:"zone,omitempty"`
	Name        string   `json:"disk_name"`
	UUID        string   `json:"disk_uuid,omitempty"`
	Schedulable bool     `json:"schedulable"`
	Maximum     *int64   `json:"maximum_bytes,omitempty"`
	Available   *int64   `json:"available_bytes,omitempty"`
	Reserved    *int64   `json:"reserved_bytes,omitempty"`
	Scheduled   *int64   `json:"scheduled_bytes,omitempty"`
	Physical    *int64   `json:"physical_headroom_bytes,omitempty"`
	Logical     *int64   `json:"logical_headroom_bytes,omitempty"`
	Replicas    *int64   `json:"scheduled_replicas,omitempty"`
	Blockers    []string `json:"blockers"`
}

// Floor division is intentional. Longhorn requires remaining physical
// availability strictly above its floor, and allows equality for scheduled bytes.
func percentBytes(n, percent int64) *int64 {
	if n < 0 || percent < 0 {
		return nil
	}
	hi, lo := bits.Mul64(uint64(n), uint64(percent))
	if hi >= 100 {
		return nil
	}
	q, _ := bits.Div64(hi, lo, 100)
	if q > math.MaxInt64 {
		return nil
	}
	result := int64(q)
	return &result
}
func (d *replicaDisk) measure(minimum, over *int64) {
	if d.Maximum == nil || *d.Maximum <= 0 || d.Available == nil || *d.Available < 0 || *d.Available > *d.Maximum || d.Reserved == nil || *d.Reserved < 0 || *d.Reserved > *d.Maximum || d.Scheduled == nil || *d.Scheduled < 0 {
		d.Blockers = append(d.Blockers, "disk_measurement_missing_or_invalid")
		return
	}
	if minimum != nil && *minimum >= 0 && *minimum <= 100 {
		floor := percentBytes(*d.Maximum, *minimum)
		available := max(0, *d.Available-*floor-1)
		d.Physical = &available
		if available == 0 {
			d.Blockers = append(d.Blockers, "physical_headroom_exhausted")
		}
	}
	if over != nil {
		if ceiling := percentBytes(*d.Maximum-*d.Reserved, *over); ceiling != nil {
			available := max(0, *ceiling-*d.Scheduled)
			d.Logical = &available
			if available == 0 {
				d.Blockers = append(d.Blockers, "logical_headroom_exhausted")
			}
		}
	}
	if d.Logical == nil || d.Physical == nil {
		d.Blockers = append(d.Blockers, "disk_policy_unknown")
	}
	d.Schedulable = len(d.Blockers) == 0
}

type replicaConditions []struct{ Type, Status string }

func (c replicaConditions) enabled(name string) bool {
	for _, item := range c {
		if item.Type == name {
			return item.Status == "True"
		}
	}
	return false
}

type replicaNode struct {
	Metadata struct {
		Name              string
		DeletionTimestamp *time.Time
	}
	Spec struct {
		AllowScheduling, EvictionRequested bool
		Disks                              map[string]struct {
			AllowScheduling, EvictionRequested bool
			StorageReserved                    *int64
		}
	}
	Status struct {
		Zone       string
		Conditions replicaConditions
		DiskStatus map[string]struct {
			DiskUUID                                           string
			Conditions                                         replicaConditions
			StorageMaximum, StorageAvailable, StorageScheduled *int64
			ScheduledReplica                                   map[string]int64
		}
	}
}

const replicaRoot = "/apis/longhorn.io/v1beta2/namespaces/longhorn-system/"

func (c *clusterNodeClient) replicaPercent(ctx context.Context, name string) *int64 {
	var setting struct{ Value string }
	if c.doJSON(ctx, http.MethodGet, replicaRoot+"settings/"+name, &setting) != nil {
		return nil
	}
	v, err := strconv.ParseInt(setting.Value, 10, 64)
	if err != nil || v < 0 || name == "storage-minimal-available-percentage" && v > 100 {
		return nil
	}
	return &v
}
func (o *storageReadiness) inspectReplicas(ctx context.Context, c *clusterNodeClient) {
	// A dynamic blank filesystem claim can trigger CSI formatting. This route
	// never creates a PVC, assumes default settings, or treats capacity as approval.
	o.ReplicaBlockers = []string{"preformatted_exclusive_target_unverified"}
	var driver storagev1.CSINode
	if c.doJSON(ctx, http.MethodGet, "/apis/storage.k8s.io/v1/csinodes/"+url.PathEscape(o.Node), &driver) == nil && driver.Name == o.Node {
		ok := slices.ContainsFunc(driver.Spec.Drivers, func(d storagev1.CSINodeDriver) bool { return d.Name == "driver.longhorn.io" && d.NodeID != "" })
		o.CSI = &ok
	}
	if o.CSI == nil || !*o.CSI {
		o.ReplicaBlockers = append(o.ReplicaBlockers, "csi_registration_unverified")
	}
	var nodes struct {
		Items    []replicaNode
		Metadata struct{ Continue string }
	}
	if c.doJSON(ctx, http.MethodGet, replicaRoot+"nodes", &nodes) != nil || nodes.Items == nil || nodes.Metadata.Continue != "" {
		o.ReplicaBlockers = append(o.ReplicaBlockers, "longhorn_inventory_unavailable")
		return
	}
	o.Minimum = c.replicaPercent(ctx, "storage-minimal-available-percentage")
	o.Over = c.replicaPercent(ctx, "storage-over-provisioning-percentage")
	if o.Minimum == nil || o.Over == nil {
		o.ReplicaBlockers = append(o.ReplicaBlockers, "longhorn_settings_unavailable")
	}
	ready := false
	for _, n := range nodes.Items {
		healthy := n.Metadata.DeletionTimestamp == nil && n.Status.Conditions.enabled("Ready")
		if n.Metadata.Name == o.Node {
			ready = healthy
		}
		for name, cfg := range n.Spec.Disks {
			v := n.Status.DiskStatus[name]
			d := replicaDisk{Node: n.Metadata.Name, Zone: n.Status.Zone, Name: name, UUID: v.DiskUUID, Maximum: v.StorageMaximum, Available: v.StorageAvailable, Scheduled: v.StorageScheduled, Reserved: cfg.StorageReserved, Blockers: []string{}}
			if v.ScheduledReplica != nil {
				count := int64(len(v.ScheduledReplica))
				d.Replicas = &count
			}
			if !healthy || !n.Spec.AllowScheduling || n.Spec.EvictionRequested || !n.Status.Conditions.enabled("Schedulable") {
				d.Blockers = append(d.Blockers, "replica_node_not_schedulable")
			}
			if d.UUID == "" || !cfg.AllowScheduling || cfg.EvictionRequested || !v.Conditions.enabled("Ready") || !v.Conditions.enabled("Schedulable") {
				d.Blockers = append(d.Blockers, "disk_not_schedulable")
			}
			d.measure(o.Minimum, o.Over)
			o.Disks = append(o.Disks, d)
		}
	}
	o.Ready = &ready
	if !ready {
		o.ReplicaBlockers = append(o.ReplicaBlockers, "longhorn_mount_node_not_ready")
	}
	slices.SortFunc(o.Disks, func(a, b replicaDisk) int {
		if a.Node != b.Node {
			return strings.Compare(a.Node, b.Node)
		}
		return strings.Compare(a.Name, b.Name)
	})
}

func (s *Server) handleAdminGetElasticReadiness(w http.ResponseWriter, r *http.Request) {
	if _, ok := storageAdmin(w, r, false); !ok {
		return
	}
	q := r.URL.Query()
	out := storageReadiness{At: time.Now().UTC(), Node: q.Get("node_name"), Runtime: q.Get("runtime_id"), Local: []sc.NodePool{}, Disks: []replicaDisk{}, Blockers: []sc.Blocker{}, ReplicaBlockers: []string{"longhorn_inventory_unavailable"}}
	if len(validation.IsDNS1123Subdomain(out.Node)) != 0 || len(q["node_name"]) != 1 || len(q["runtime_id"]) != 1 || out.Runtime == "" || len(out.Runtime) > 128 {
		httpx.WriteError(w, 400, "one node_name and runtime_id are required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 18*time.Second)
	defer cancel()
	policy, err := s.store.ReviewStoragePolicy(ctx, out.Runtime, nil)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	out.Policy = policy
	out.Blockers = append(out.Blockers, policy.Blockers...)
	if policy.Current.Stage != "default" || policy.Current.Contract != "shared_ceiling" || policy.Current.Freeze || policy.Eligible == 0 {
		out.Blockers = append(out.Blockers, *sc.Reject("storage_default_inactive", "runtime does not select new elastic volumes by default", "review the eligible cohort, contract and rollout stage"))
	}
	vgs, err := s.store.ListLocalPVInventories(model.LocalPVInventoryFilter{ClusterNodeName: out.Node})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if len(vgs) == 1 && localpvsafety.IsFresh(vgs[0].ObservedAt, out.At, localpvsafety.DefaultInventoryTTL) && vgs[0].PVSizeBytes > 0 && vgs[0].PVFreeBytes >= 0 && vgs[0].PVFreeBytes <= vgs[0].PVSizeBytes {
		vg := vgs[0]
		floor := localpvsafety.RequiredFreeBytes(vg.PVSizeBytes)
		out.VGAt, out.VGSize, out.VGFree, out.VGRequired = &vg.ObservedAt, &vg.PVSizeBytes, &vg.PVFreeBytes, &floor
	}
	c, err := s.requireClusterNodeClient()
	if err == nil {
		defer c.closeIdleConnections()
		var node corev1.Node
		if c.doJSON(ctx, http.MethodGet, "/api/v1/nodes/"+url.PathEscape(out.Node), &node) == nil && node.Name == out.Node && node.UID != "" {
			out.UID = string(node.UID)
			if !storagekube.NodeAvailable(node) {
				out.Blockers = append(out.Blockers, *sc.Reject("storage_node_unavailable", "node is not ready for storage placement", "verify node health and scheduling"))
			}
			pools, err := s.store.ListStorageNodePools(ctx, store.PoolFilter{Runtime: out.Runtime, NodeUID: out.UID})
			if err != nil {
				s.writeStoreError(w, err)
				return
			}
			out.Local = pools.Items
			for _, pool := range pools.Items {
				if !pool.Device.Root.MatchesHost(node.Status.NodeInfo.SystemUUID) {
					out.Blockers = append(out.Blockers, *sc.Detached())
					continue
				}
				if _, err = pool.Admit(policy.Current, sc.Amount{Limit: policy.Current.Startup}, policy.Current.Startup, out.At); err != nil {
					var b *sc.Blocker
					if errors.As(err, &b) {
						out.Blockers = append(out.Blockers, *b)
					}
				}
			}
		}
		out.inspectLonghornVolumes(ctx, c)
		out.inspectReplicas(ctx, c)
	}
	if out.QuotaClass == nil || !*out.QuotaClass {
		out.Blockers = append(out.Blockers, *sc.Reject("storage_class_unverified", "local project quota class unavailable or not verified", "qualify the existing directory provisioner before admitting new claims"))
	}
	if out.UID == "" {
		out.Blockers = append(out.Blockers, *sc.Reject("storage_node_unverified", "node UID unavailable", "restore read-only node observation"))
	}
	if len(out.Local) == 0 {
		out.Blockers = append(out.Blockers, *sc.Unsupported("no approved local quota pool for this runtime and node UID"))
	}
	httpx.WriteJSON(w, 200, out)
}
