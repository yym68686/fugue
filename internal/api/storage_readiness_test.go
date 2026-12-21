package api

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
)

func TestReplicaDiskSeparatesSchedulingAndAvailableSpace(t *testing.T) {
	n, a, r, s, minPct, over := int64(8000), int64(2048), int64(1000), int64(10500), int64(25), int64(200)
	disk := func() replicaDisk { return replicaDisk{Maximum: &n, Available: &a, Reserved: &r, Scheduled: &s} }
	d := disk()
	d.measure(&minPct, &over)
	if !d.Schedulable || *d.Physical != 47 || *d.Logical != 3500 {
		t.Fatalf("strict physical / inclusive logical: %+v", d)
	}
	a = 2000
	d = disk()
	d.measure(&minPct, &over)
	if d.Schedulable || *d.Physical != 0 || *d.Logical != 3500 {
		t.Fatal("credited the safety floor")
	}
	d = disk()
	d.measure(nil, &over)
	if d.Physical != nil || d.Schedulable || !slices.Contains(d.Blockers, "disk_policy_unknown") {
		t.Fatal("invented a setting")
	}
	if percentBytes(math.MaxInt64, 200) != nil || *percentBytes(math.MaxInt64, 100) != math.MaxInt64 {
		t.Fatal("wrapped a disk budget")
	}
}

func TestReadOnlyReplicaInventory(t *testing.T) {
	mux := http.NewServeMux()
	serve := func(path, body string) {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, body) })
	}
	serve("/apis/storage.k8s.io/v1/csinodes/compute", `{"metadata":{"name":"compute"},"spec":{"drivers":[{"name":"driver.longhorn.io","nodeID":"compute"}]}}`)
	serve(replicaRoot+"nodes", `{"items":[{"metadata":{"name":"store"},"spec":{"allowScheduling":true,"disks":{"data":{"allowScheduling":true,"storageReserved":50}}},"status":{"zone":"east","conditions":[{"type":"Ready","status":"True"},{"type":"Schedulable","status":"True"}],"diskStatus":{"data":{"diskUUID":"uuid","storageMaximum":500,"storageAvailable":170,"storageScheduled":100,"scheduledReplica":{"id":100},"conditions":[{"type":"Ready","status":"True"},{"type":"Schedulable","status":"True"}]}}}}]}`)
	serve(replicaRoot+"settings/storage-minimal-available-percentage", `{"value":"20"}`)
	// A missing read permission for the other setting must leave it unknown.
	server := httptest.NewServer(mux)
	defer server.Close()
	client := &clusterNodeClient{client: server.Client(), baseURL: server.URL}
	out := storageReadiness{Node: "compute"}
	out.inspectReplicas(t.Context(), client)
	if out.Ready == nil || *out.Ready || out.CSI == nil || !*out.CSI || out.Over != nil || len(out.Disks) != 1 || !slices.Contains(out.ReplicaBlockers, "preformatted_exclusive_target_unverified") {
		t.Fatalf("mounted from CSI alone: %+v", out)
	}
	disk := out.Disks[0]
	if disk.Physical == nil || *disk.Physical != 69 || disk.Logical != nil || disk.Schedulable || disk.Replicas == nil || *disk.Replicas != 1 {
		t.Fatalf("bad replica evidence %+v", disk)
	}
}

func TestLonghornEvidenceOmitsCredentialsAndDoesNotInferUnknown(t *testing.T) {
	mux := http.NewServeMux()
	serve := func(path, body string) {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, body) })
	}
	serve("/apis/storage.k8s.io/v1/storageclasses", `{"items":[{"metadata":{"name":"replicated"},"provisioner":"driver.longhorn.io","parameters":{"numberOfReplicas":"2","unrelated":"not-for-export"},"reclaimPolicy":"Retain"}]}`)
	serve(replicaRoot+"volumes", `{"items":[{"metadata":{"name":"test"},"spec":{"dataEngine":"v1","size":"4096","numberOfReplicas":2,"accessMode":"rwo"},"status":{"actualSize":0,"robustness":"healthy"}}]}`)
	serve(replicaRoot+"snapshots", `{"items":[{"spec":{"volume":"test"}}]}`)
	server := httptest.NewServer(mux)
	defer server.Close()
	out := storageReadiness{}
	out.inspectLonghornVolumes(t.Context(), &clusterNodeClient{client: server.Client(), baseURL: server.URL})
	if out.QuotaClass == nil || *out.QuotaClass || out.Classes == nil || len(*out.Classes) != 1 || (*out.Classes)[0].Replicas != 2 || out.Volumes == nil || len(*out.Volumes) != 1 {
		t.Fatal("inconsistent backend evidence")
	}
	v := (*out.Volumes)[0]
	if v.Logical == nil || *v.Logical != 4096 || v.Actual == nil || *v.Actual != 0 || v.Snapshots == nil || *v.Snapshots != 1 || v.Engine != "v1" {
		t.Fatalf("bad volume %+v", v)
	}
}
