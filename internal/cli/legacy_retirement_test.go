package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	sc "fugue/internal/storagecapacity"
)

// Model Retain, asynchronous claim protection and the OpenEBS finalizer
// without granting the test access to a real kubeconfig.
func TestArchivedDriverRetirement(t *testing.T) {
	const handle = "pvc-22222222-0000-0000-0000-000000000002"
	zero := 0
	s := sc.LegacySource{Namespace: "work", Claim: "old", PVC: "different-from-handle", PVName: handle, PV: "pv-old", Class: "old-rwo", Driver: "local.csi.openebs.io", Handle: handle, Filesystem: "ext4", Node: "worker", UID: "node", Reclaim: "Retain", Limit: 1 << 30, Pods: &zero, Attachments: &zero}
	copy := sc.RetainedCopy{Source: s, Claim: "new", PVC: "new-id", PV: "pv-new"}
	ref := driverReference{Namespace: "driver", Name: handle, UID: "volume-id"}
	r := archiveReview{Node: s.Node, Objects: []driverReference{ref}, Plan: sc.RetirementPlan{Volumes: []sc.RetainedCopy{copy}}}
	type object = map[string]any
	meta := func(name, uid string) object {
		return object{"name": name, "uid": uid, "namespace": s.Namespace, "resourceVersion": "41"}
	}
	claim := func(name, uid, pv, cls string) object {
		return object{"metadata": meta(name, uid), "spec": object{"volumeName": pv, "storageClassName": cls}, "status": object{"phase": "Bound", "capacity": object{"storage": "1Gi"}}}
	}
	pv := func(name, uid, claim, cid, cls string) object {
		return object{"metadata": meta(name, uid), "spec": object{"storageClassName": cls, "claimRef": meta(claim, cid), "capacity": object{"storage": "1Gi"},
			"persistentVolumeReclaimPolicy": "Retain", "csi": object{"driver": s.Driver, "volumeHandle": name},
			"nodeAffinity": object{"required": object{"nodeSelectorTerms": []object{{"matchExpressions": []object{{"key": "openebs.io/nodename", "operator": "In", "values": []string{s.Node}}}}}}}},
			"status": object{"phase": "Bound"}}
	}
	list := func(items ...object) object {
		if items == nil {
			items = []object{}
		}
		return object{"metadata": object{"resourceVersion": "42"}, "items": items}
	}
	for _, issue := range []string{"writer", "attachment", "snapshot", "foreign", "wrong-driver-uid", "stale-claim", "incomplete", "unhealthy", "lost-target", "retained", "released", "partial-settlement"} {
		t.Run(issue, func(t *testing.T) {
			ctx := t.Context()
			oldClaim, oldPV, driver := issue != "released" && issue != "partial-settlement", issue != "partial-settlement", issue != "partial-settlement"
			var deleted []string
			kube := func(ctx context.Context, body any, args ...string) (object, error) {
				if len(args) < 3 || args[1] != "--raw" {
					t.Fatalf("unexpected command %q", args)
				}
				path := args[2]
				if args[0] == "delete" {
					if issue != "retained" && issue != "released" {
						t.Fatalf("mutation on blocked review %s", issue)
					}
					pre := body.(object)["preconditions"].(object)
					uid := pre["uid"].(string)
					if pre["resourceVersion"] != "41" {
						t.Fatal("missing resource version")
					}
					switch path {
					case "/api/v1/namespaces/work/persistentvolumeclaims/old":
						if uid != s.PVC || !oldClaim {
							t.Fatal(path)
						}
						oldClaim = false
					case "/api/v1/persistentvolumes/" + handle:
						if uid != s.PV || oldClaim || !oldPV {
							t.Fatal(path)
						}
						oldPV = false
					case legacyDriverAPI + "namespaces/driver/lvmvolumes/" + handle:
						if uid != ref.UID || oldPV || !driver {
							t.Fatal(path)
						}
						driver = false
					default:
						t.Fatal("unexpected deletion", path)
					}
					deleted = append(deleted, uid)
					return object{}, nil
				}
				if args[0] != "get" || body != nil {
					t.Fatal(args)
				}
				switch path {
				case legacyDriverAPI + "lvmvolumes":
					if !driver {
						return list(), nil
					}
					m := meta(handle, ref.UID)
					m["namespace"] = ref.Namespace
					m["finalizers"] = []string{"lvm.openebs.io/finalizer"}
					if issue == "wrong-driver-uid" {
						m["uid"] = "reused"
					}
					vol := object{"metadata": m, "spec": object{"ownerNodeID": s.Node, "volGroup": "fugue-vg", "thinProvision": "no", "shared": "no", "capacity": "1073741824"}, "status": object{"state": "Ready"}}
					if issue == "foreign" {
						return list(vol, vol), nil
					}
					if issue == "incomplete" {
						return object{}, nil
					}
					return list(vol), nil
				case legacyDriverAPI + "lvmsnapshots", snapshotAPI + "volumesnapshots":
					return list(), nil
				case snapshotAPI + "volumesnapshotcontents":
					if issue == "snapshot" {
						return list(object{"spec": object{"source": object{"volumeHandle": handle}}}), nil
					}
					return list(), nil
				case "/api/v1/nodes/worker":
					return object{"metadata": meta(s.Node, s.UID), "status": object{"conditions": []object{{"type": "Ready", "status": "True"}}}}, nil
				case "/apis/storage.k8s.io/v1/volumeattachments":
					if issue == "attachment" {
						return list(object{"spec": object{"source": object{"persistentVolumeName": handle}}}), nil
					}
					return list(), nil
				case "/api/v1/namespaces/work/pods":
					name := copy.Claim
					if issue == "writer" {
						name = s.Claim
					}
					if issue == "unhealthy" {
						return list(), nil
					}
					return list(object{"spec": object{"nodeName": s.Node, "volumes": []object{{"persistentVolumeClaim": object{"claimName": name}}}}, "status": object{"phase": "Running", "conditions": []object{{"type": "Ready", "status": "True"}}}}), nil
				case "/api/v1/namespaces/work/persistentvolumeclaims":
					dst := claim(copy.Claim, copy.PVC, "data", sc.NodeElasticClass)
					if !oldClaim {
						return list(dst), nil
					}
					uid := s.PVC
					if issue == "stale-claim" {
						uid = "other"
					}
					return list(dst, claim(s.Claim, uid, handle, s.Class)), nil
				case "/api/v1/persistentvolumes":
					dst := pv("data", copy.PV, copy.Claim, copy.PVC, sc.NodeElasticClass)
					if !oldPV {
						return list(dst), nil
					}
					src := pv(handle, s.PV, s.Claim, s.PVC, s.Class)
					if !oldClaim {
						src["status"] = object{"phase": "Released"}
					}
					if issue == "lost-target" {
						return list(src), nil
					}
					return list(src, dst), nil
				}
				return nil, fmt.Errorf("unexpected path %q", path)
			}
			if issue != "partial-settlement" {
				err := removeRetainedPairs(ctx, kube, r)
				if issue != "retained" && issue != "released" {
					if err == nil {
						t.Fatal("unsafe removal allowed")
					}
					return
				}
				if err != nil || oldPV || oldClaim || !driver {
					t.Fatalf("binding removal: %v %v", err, deleted)
				}
				if err = removeRetainedPairs(ctx, kube, r); err != nil {
					t.Fatal("interrupted request could not resume", err)
				}
			}
			if err := removeDriverRecords(ctx, kube, r); err != nil {
				t.Fatal(err)
			}
			if err := removeDriverRecords(ctx, kube, r); err != nil {
				t.Fatal(err)
			}
			want := []string{s.PVC, s.PV, ref.UID}
			if issue == "released" {
				want = want[1:]
			}
			if issue == "partial-settlement" {
				want = nil
			}
			if !slices.Equal(want, deleted) {
				t.Fatalf("deletions=%v want %v", deleted, want)
			}
		})
	}
}

func TestArchiveReviewPinsBootAndDrivers(t *testing.T) {
	r := archiveReview{Boot: "first", Plan: sc.RetirementPlan{Volumes: []sc.RetainedCopy{{App: "a"}}}, Objects: []driverReference{{UID: "first"}}}
	sha := sc.Digest(r)
	path := filepath.Join(t.TempDir(), "plan.json")
	write := func() {
		raw, _ := json.Marshal(archivePreview{Review: r, SHA: sha})
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write()
	if _, err := readArchiveReview(path, sha); err != nil {
		t.Fatal(err)
	}
	if _, err := readArchiveReview(path, strings.Repeat("0", 64)); err == nil {
		t.Fatal("incorrect digest accepted")
	}
	r.Objects[0].UID = "other"
	write()
	if _, err := readArchiveReview(path, sha); err == nil {
		t.Fatal("driver substitution accepted")
	}
}
