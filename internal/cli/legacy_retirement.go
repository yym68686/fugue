package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"

	sc "fugue/internal/storagecapacity"
	storagekube "fugue/internal/storagecapacity/kube"
	"github.com/spf13/cobra"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// A saved review pins the operator's Kubernetes context and driver UIDs in
// addition to the independent control-plane copy/identity digest.
type archiveReview struct {
	Plan    sc.RetirementPlan `json:"plan"`
	Boot    string            `json:"boot_id"`
	Cluster string            `json:"cluster_id"`
	Node    string            `json:"node_name"`
	UID     string            `json:"node_uid"`
	Objects []driverReference `json:"driver_objects"`
}
type archivePreview struct {
	Review archiveReview `json:"review"`
	SHA    string        `json:"plan_sha256"`
}

type archiveStatus struct {
	sc.LegacyRetirement
	Safe *int64 `json:"safe_total_budget_bytes,omitempty"`
	Room *int64 `json:"remaining_shared_grant_bytes,omitempty"`
}

func retirementStatus(v sc.LegacyRetirement) archiveStatus {
	result := archiveStatus{LegacyRetirement: v}
	if v.Pool.Snapshot != nil {
		safe, room := v.Pool.RootBudgetCeiling(), v.Pool.GrantRoom(0, 0)
		result.Safe, result.Room = &safe, &room
	}
	return result
}

func readArchiveReview(filename, sha string) (archiveReview, error) {
	var preview archivePreview
	f, err := os.Open(filename)
	if err != nil {
		return preview.Review, err
	}
	defer f.Close()
	dec := json.NewDecoder(io.LimitReader(f, 1<<20))
	dec.DisallowUnknownFields()
	if dec.Decode(&preview) != nil || dec.Decode(new(any)) != io.EOF || preview.SHA != sha || sc.Digest(preview.Review) != sha ||
		len(preview.Review.Objects) == 0 || len(preview.Review.Objects) != len(preview.Review.Plan.Volumes) {
		return archiveReview{}, fmt.Errorf("the complete saved retirement preview and its exact --plan-sha256 are required")
	}
	return preview.Review, nil
}

func checkArchiveResponse(pool string, v sc.LegacyRetirement) error {
	if pool == "" || strings.Contains(pool, "/") || pool == "." || pool == ".." || v.Pool.ID != pool || v.Boot == "" ||
		sc.Digest(v.Plan) != v.Digest || v.Pool.Fingerprint != sc.Digest(v.Pool.Device) || v.Plan.Verify(v.Pool) != nil {
		return fmt.Errorf("inconsistent retirement review")
	}
	if v.Phase == "detaching" && v.Pool.Snapshot == nil && v.Pool.State == "verifying" && v.Pool.Device.Root.Image == 0 {
		return nil
	}
	s := v.Pool.Snapshot
	if s == nil || !s.Complete || !s.Quota || s.Root == nil || s.Root.Growth != 0 || !v.Plan.Matches(s.Root.Archive) ||
		(v.Phase != s.Root.Archive.State && !(v.Phase == "released" && s.Root.Archive.State == "retired")) {
		return fmt.Errorf("current guarded retirement inventory required")
	}
	return nil
}

func archiveKube(kube physicalKubeFunc) storagekube.Get {
	return func(ctx context.Context, path string, out any) error {
		v, err := kube(ctx, nil, "get", "--raw", path)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(v)
		if err != nil {
			return err
		}
		return json.Unmarshal(raw, out)
	}
}

func inspectArchiveContext(ctx context.Context, get storagekube.Get, v sc.LegacyRetirement) (archiveReview, error) {
	d := v.Pool.Device
	var ns corev1.Namespace
	var n corev1.Node
	if get(ctx, "/api/v1/namespaces/kube-system", &ns) != nil || string(ns.UID) != d.Cluster ||
		get(ctx, "/api/v1/nodes/"+url.PathEscape(d.Node), &n) != nil || n.Name != d.Node || string(n.UID) != d.NodeUID ||
		!storagekube.NodeAvailable(n) || !d.Root.MatchesHost(n.Status.NodeInfo.SystemUUID) || n.Status.NodeInfo.BootID != v.Boot {
		return archiveReview{}, fmt.Errorf("Kubernetes cluster, node, firmware or boot differs from the review")
	}
	return archiveReview{Plan: v.Plan, Boot: v.Boot, Cluster: d.Cluster, Node: d.Node, UID: d.NodeUID}, nil
}

func getArchive(client *Client, id string) (sc.LegacyRetirement, error) {
	if id == "" || strings.Contains(id, "/") || id == "." || id == ".." {
		return sc.LegacyRetirement{}, fmt.Errorf("one exact pool ID is required")
	}
	v, err := doOpenAPI[sc.LegacyRetirement](client, opAdminGetLegacyRetirement, nil, id)
	if err != nil {
		return v, err
	}
	return v, checkArchiveResponse(id, v)
}

func (c *CLI) newLegacyRetirementCommand() *cobra.Command {
	opts := volumeRetirementOptions{namespace: "default"}
	var filename, digest string
	var destroy bool
	root := &cobra.Command{Use: "legacy-retirement", Short: "Retire one fully migrated, archived shared-root LVM image"}
	f := root.PersistentFlags()
	f.StringVar(&opts.ssh, "ssh", "", "Pinned host alias for the operator's kubectl")
	f.StringVar(&opts.kubeconfig, "kubeconfig", "", "Explicit kubectl configuration, on the selected host when using --ssh")
	f.StringVar(&opts.kubeContext, "kube-context", "", "Operator Kubernetes context")
	root.AddCommand(&cobra.Command{Use: "status POOL", Example: "fugue admin storage legacy-retirement status sp_example --json", Short: "Read the guarded phase and recompute safe capacity without increasing grants", Args: cobra.ExactArgs(1), RunE: c.runWithClient(func(_ *cobra.Command, args []string, cl *Client) error {
		v, err := getArchive(cl, args[0])
		if err != nil {
			return err
		}
		return c.writeJSON(retirementStatus(v))
	})})
	for _, step := range []struct{ name, help string }{
		{"plan", "Review one complete archived image and the exact old bindings without changes"},
		{"detach", "Stop new placements and verify a zero-image identity while retaining the immutable file"},
		{"retire", "Remove reviewed Retain pairs, then request removal of only the detached file"},
		{"settle", "Remove verified stale driver records, settle old holds and reopen the verified pool"},
	} {
		action := step.name
		cmd := &cobra.Command{Use: action + " POOL", Short: step.help, Args: cobra.ExactArgs(1), RunE: c.runWithClient(func(cmd *cobra.Command, args []string, cl *Client) error {
			ctx := cmd.Context()
			if opts.ssh == "" && opts.kubeconfig == "" && opts.kubeContext == "" {
				return fmt.Errorf("select --ssh, --kubeconfig or --kube-context explicitly")
			}
			kube, _, err := volumeRetirementRunners(opts, true)
			if err != nil {
				return err
			}
			get := archiveKube(kube)
			id := args[0]
			v, err := getArchive(cl, id)
			if err != nil {
				return err
			}
			review, err := inspectArchiveContext(ctx, get, v)
			if err != nil {
				return err
			}
			if action == "plan" {
				objects, err := inspectDriver(ctx, get, review, nil, false)
				if err != nil {
					return err
				}
				for _, o := range objects {
					review.Objects = append(review.Objects, o.Reference)
				}
				if len(review.Objects) != len(review.Plan.Volumes) {
					return fmt.Errorf("no complete image remains for a new plan; use the original review")
				}
				return c.writeJSON(archivePreview{Review: review, SHA: sc.Digest(review)})
			}
			pinned, err := readArchiveReview(filename, digest)
			if err != nil {
				return err
			}
			review.Objects = pinned.Objects
			if sc.Digest(review) != digest {
				return fmt.Errorf("boot, cluster or migration set changed; inspect a fresh plan")
			}
			switch action {
			case "detach":
				if v.Phase != "archived" && v.Phase != "detaching" {
					return fmt.Errorf("detach requires the immutable archived set")
				}
				if _, err = inspectDriver(ctx, get, review, pinned.Objects, false); err != nil {
					return err
				}
			case "retire":
				if !destroy || v.Phase != "detached" || v.Pool.State != "verifying" || v.Pool.Device.Root.Image != 0 {
					return fmt.Errorf("retire requires --confirm-delete and a fresh detached inventory")
				}
				if err = removeRetainedPairs(ctx, kube, review); err != nil {
					return err
				}
			case "settle":
				if !destroy || (v.Phase != "retired" && v.Phase != "released") {
					return fmt.Errorf("settle requires --confirm-delete and a measured removal receipt")
				}
				if err = removeDriverRecords(ctx, kube, review); err != nil {
					return err
				}
			}
			req := sc.RetirementRequest{Action: action, Digest: v.Digest, Boot: v.Boot}
			out, err := doOpenAPI[sc.LegacyRetirement](cl, opAdminAdvanceLegacyRetirement, req, id)
			if err != nil {
				return err
			}
			if err = checkArchiveResponse(id, out); err != nil {
				return err
			}
			if v.Digest != out.Digest || v.Boot != out.Boot || action != "settle" && out.Task == "" || action == "settle" && (out.Phase != "released" || out.Pool.State != "ready") {
				return fmt.Errorf("unexpected transition receipt; inspect status before continuing")
			}
			return c.writeJSON(retirementStatus(out))
		})}
		cmd.Example = "fugue admin storage legacy-retirement " + action + " sp_example --ssh control-node --json"
		if action == "plan" {
			cmd.Example += " --output-file plan.json"
		}
		if action != "plan" {
			cmd.Example += " --plan plan.json --plan-sha256 $PLAN_SHA256"
			cmd.Flags().StringVar(&filename, "plan", "", "Saved JSON preview")
			cmd.Flags().StringVar(&digest, "plan-sha256", "", "Exact preview digest")
			if action != "detach" {
				cmd.Example += " --confirm-delete"
				cmd.Flags().BoolVar(&destroy, "confirm-delete", false, "Permanently remove only the reviewed legacy objects for this step")
			}
		}
		root.AddCommand(cmd)
	}
	return root
}

// Kubernetes protection controllers own their finalizers. Do not patch
// them, change a reclaim policy or remove the retired database owner.
func removeRetainedPairs(ctx context.Context, kube physicalKubeFunc, r archiveReview) error {
	get := archiveKube(kube)
	if _, err := inspectDriver(ctx, get, r, r.Objects, false); err != nil {
		return err
	}
	for _, v := range r.Plan.Volumes {
		s := v.Source
		inspect := func() (storagekube.RetainedPair, error) { return storagekube.InspectRetained(ctx, get, s, &v) }
		pair, err := inspect()
		if err != nil {
			return err
		}
		if pair.Claim != nil {
			if err = retirementDelete(ctx, kube, "persistentvolumeclaims", s.Claim, s.Namespace, objectVersion(pair.Claim.ObjectMeta)); err != nil {
				return err
			}
		}
		if pair.PV == nil {
			continue
		}
		if err = waitRetainedRelease(ctx, get, s, true); err != nil {
			return err
		}
		pair, err = inspect()
		if err != nil {
			return err
		}
		if pair.Claim != nil || pair.PV != nil && pair.PV.Status.Phase != corev1.VolumeReleased {
			return sc.RevisionChanged()
		}
		if pair.PV != nil {
			if err = retirementDelete(ctx, kube, "persistentvolumes", s.PVName, "", objectVersion(pair.PV.ObjectMeta)); err != nil {
				return err
			}
			if err = waitRetainedRelease(ctx, get, s, false); err != nil {
				return err
			}
		}
	}
	_, err := inspectDriver(ctx, get, r, r.Objects, false)
	return err
}

func objectVersion(m metav1.ObjectMeta) map[string]any {
	return map[string]any{"metadata": map[string]any{"uid": string(m.UID), "resourceVersion": m.ResourceVersion}}
}

// Wait for ordinary PVC/PV protection while the exact object terminates.
// Re-read all references before acting on the resulting Released PV.
func waitRetainedRelease(ctx context.Context, get storagekube.Get, s sc.LegacySource, release bool) error {
	return retirementWait(ctx, func() (bool, error) {
		var pvs corev1.PersistentVolumeList
		if err := get(ctx, "/api/v1/persistentvolumes", &pvs); err != nil {
			return false, err
		}
		if pvs.Items == nil || pvs.Continue != "" {
			return false, sc.RetirementBlocked()
		}
		for _, pv := range pvs.Items {
			if pv.Name == s.PVName {
				if string(pv.UID) != s.PV || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
					return false, sc.RevisionChanged()
				}
				return release && pv.Status.Phase == corev1.VolumeReleased, nil
			}
		}
		return true, nil
	})
}
