package cli

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	sc "fugue/internal/storagecapacity"
	storagekube "fugue/internal/storagecapacity/kube"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

const legacyDriverAPI = "/apis/local.openebs.io/v1alpha1/"
const snapshotAPI = "/apis/snapshot.storage.k8s.io/v1/"

type driverReference struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
}
type legacyObject struct {
	Metadata metav1.ObjectMeta `json:"metadata"`
	Spec     struct {
		Node     string `json:"ownerNodeID"`
		VG       string `json:"volGroup"`
		Capacity string `json:"capacity"`
		Thin     string `json:"thinProvision"`
		Shared   string `json:"shared"`
		Source   struct {
			Claim  string `json:"persistentVolumeClaimName"`
			Handle string `json:"volumeHandle"`
		} `json:"source"`
	} `json:"spec"`
	Status struct {
		State string `json:"state"`
	} `json:"status"`
}
type driverObject struct {
	Reference driverReference
	Version   string
}

func driverList(ctx context.Context, get storagekube.Get, path string) ([]legacyObject, error) {
	var list struct {
		Metadata metav1.ListMeta `json:"metadata"`
		Items    []legacyObject  `json:"items"`
	}
	if err := get(ctx, path, &list); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if list.Items == nil || list.Metadata.Continue != "" || list.Metadata.ResourceVersion == "" {
		return nil, fmt.Errorf("incomplete %s inventory", path)
	}
	return list.Items, nil
}

// Only the operator's selected kubectl context reads or deletes driver
// resources. No cluster-wide driver write permission is added to the API.
func inspectDriver(ctx context.Context, get storagekube.Get, r archiveReview, want []driverReference, allowAbsent bool) ([]driverObject, error) {
	for _, resource := range []string{legacyDriverAPI + "lvmsnapshots", snapshotAPI + "volumesnapshots", snapshotAPI + "volumesnapshotcontents"} {
		snapshots, err := driverList(ctx, get, resource)
		if err != nil {
			return nil, err
		}
		for _, x := range snapshots {
			if x.Spec.Node == r.Node && x.Spec.VG == "fugue-vg" {
				return nil, fmt.Errorf("legacy VG has a driver snapshot")
			}
			for _, v := range r.Plan.Volumes {
				if x.Spec.Source.Handle == v.Source.Handle || x.Metadata.Namespace == v.Source.Namespace && x.Spec.Source.Claim == v.Source.Claim {
					return nil, fmt.Errorf("snapshot still references a reviewed volume")
				}
			}
		}
	}
	items, err := driverList(ctx, get, legacyDriverAPI+"lvmvolumes")
	if err != nil {
		return nil, err
	}
	var out []driverObject
	seen := map[string]bool{}
	for _, o := range items {
		m, s := o.Metadata, o.Spec
		idx := slices.IndexFunc(r.Plan.Volumes, func(v sc.RetainedCopy) bool { return v.Source.Handle == m.Name })
		if idx < 0 && (s.Node != r.Node || s.VG != "fugue-vg") {
			continue
		}
		ref := driverReference{Namespace: m.Namespace, Name: m.Name, UID: string(m.UID)}
		if idx < 0 || seen[m.Name] || m.UID == "" || m.ResourceVersion == "" || m.DeletionTimestamp != nil || len(validation.IsDNS1123Label(m.Namespace)) != 0 ||
			s.Node != r.Node || s.VG != "fugue-vg" || s.Thin != "no" || s.Shared != "no" || s.Capacity != strconv.FormatInt(r.Plan.Volumes[idx].Source.Limit, 10) ||
			o.Status.State != "Ready" || len(m.Finalizers) != 1 || m.Finalizers[0] != "lvm.openebs.io/finalizer" || want != nil && !slices.Contains(want, ref) {
			return nil, fmt.Errorf("driver volume set, identity or state changed; review complete OpenEBS inventory")
		}
		seen[m.Name] = true
		out = append(out, driverObject{Reference: ref, Version: m.ResourceVersion})
	}
	if !allowAbsent && len(out) != len(r.Plan.Volumes) {
		return nil, fmt.Errorf("incomplete archived LVM volume set")
	}
	slices.SortFunc(out, func(a, b driverObject) int { return strings.Compare(a.Reference.Name, b.Reference.Name) })
	return out, nil
}

func removeDriverRecords(ctx context.Context, kube physicalKubeFunc, r archiveReview) error {
	get := archiveKube(kube)
	objects, err := inspectDriver(ctx, get, r, r.Objects, true)
	if err != nil {
		return err
	}
	for _, obj := range objects {
		ref := obj.Reference
		for _, v := range r.Plan.Volumes {
			if v.Source.Handle == ref.Name {
				pair, e := storagekube.InspectRetained(ctx, get, v.Source, &v)
				if e != nil {
					return e
				}
				if !pair.Gone() {
					return fmt.Errorf("old binding reappeared")
				}
			}
		}
		path := legacyDriverAPI + "namespaces/" + ref.Namespace + "/lvmvolumes/" + ref.Name
		if err = deleteRetirementObject(ctx, kube, path, ref.UID, obj.Version); err != nil {
			return err
		}
		if err = retirementWait(ctx, func() (bool, error) {
			items, e := driverList(ctx, get, legacyDriverAPI+"lvmvolumes")
			if e != nil {
				return false, e
			}
			for _, item := range items {
				if item.Metadata.Name == ref.Name {
					if string(item.Metadata.UID) != ref.UID {
						return false, fmt.Errorf("driver name was reused")
					}
					return false, nil
				}
			}
			return true, nil
		}); err != nil {
			return err
		}
	}
	left, err := inspectDriver(ctx, get, r, r.Objects, true)
	if err != nil {
		return err
	}
	if len(left) != 0 {
		return fmt.Errorf("legacy driver records remain")
	}
	return nil
}
