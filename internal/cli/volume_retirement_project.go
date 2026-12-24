package cli

import (
	"context"
	"fmt"
	"path"
	"strconv"
	"strings"
	"time"

	sc "fugue/internal/storagecapacity"
	"github.com/spf13/cobra"
)

// The retained generation is independent of the Kubernetes claim. Carry its
// immutable identity through planning, every destructive step and settlement.
type retirementProject struct {
	Tenant     string `json:"tenant_id"`
	App        string `json:"app_id"`
	Volume     string `json:"volume_id"`
	Generation int64  `json:"generation"`
	Domain     string `json:"domain_id"`
	Pool       string `json:"pool_id"`
	Epoch      string `json:"node_epoch"`
	Backend    string `json:"backend_id"`
	Project    int64  `json:"project_id"`
	Revision   int64  `json:"grant_revision"`
	Bytes      int64  `json:"target_bytes"`
	Retained   string `json:"retained_at"`
}

type retirementCapacity func(string) (sc.TenantCapacity, error)

func (c *CLI) readRetirementCapacity(tenant string) (sc.TenantCapacity, error) {
	client, err := c.newClient()
	if err != nil {
		return sc.TenantCapacity{}, err
	}
	return doOpenAPI[sc.TenantCapacity](client, opAdminGetTenantStorageCapacity, nil, tenant)
}

func (p retirementPlan) projectPath() bool {
	return p.StorageRoot == sc.NodeRoot && p.Source == "" && p.DatabaseCluster == "" &&
		p.PVCUID != "" && p.PV == "pvc-"+p.PVCUID && p.Path == sc.NodeRoot+"/"+p.PV && path.Dir(p.Path) == sc.NodeRoot
}

func (p retirementPlan) checkProjectScope() error {
	if p.Project != nil {
		if !p.projectPath() {
			return fmt.Errorf("project retirement requires the exact managed application claim")
		}
	} else if p.StorageRoot == sc.NodeRoot || strings.HasPrefix(p.Path, sc.NodeRoot+"/") {
		return fmt.Errorf("the enrolled volume directory requires a retained project plan")
	}
	return nil
}

func (p retirementPlan) projectBinding(tenant string, read retirementCapacity) (*retirementProject, error) {
	if !p.projectPath() || tenant == "" || read == nil {
		return nil, fmt.Errorf("specify --capacity-tenant-id for the retained application PVC in the enrolled root")
	}
	data, err := read(tenant)
	if err != nil {
		return nil, err
	}
	if data.Tenant != tenant {
		return nil, fmt.Errorf("capacity tenant changed")
	}
	var found *retirementProject
	for _, row := range data.Bindings {
		b := row.Binding
		if b.Claim != p.PVC && b.PVC != p.PVCUID && b.PV != p.PVUID {
			continue
		}
		if found != nil || b.Claim != p.PVC || b.PVC != p.PVCUID || b.PV != p.PVUID ||
			b.State != "retained" || b.RetainedAt == nil || !strings.HasPrefix(b.AppID, "app_") || b.Reserved != 0 ||
			b.Project < 10000 || b.Project >= 1048576 || b.ID == "" || b.Generation < 1 || b.Backend == "" ||
			row.Pool == "" || row.Domain == "" || row.Epoch == "" || row.Class != sc.NodeElasticClass ||
			row.Revision <= 0 || row.Revision != row.Ack || row.Confirmed == nil || row.Target == nil ||
			*row.Confirmed != *row.Target || *row.Target <= 0 || *row.Target > b.Limit {
			return nil, fmt.Errorf("requires exactly one retained application generation with a matching, acknowledged grant")
		}
		found = &retirementProject{Tenant: tenant, App: b.AppID, Volume: b.ID, Generation: b.Generation, Domain: row.Domain, Pool: row.Pool,
			Epoch: row.Epoch, Backend: b.Backend, Project: b.Project, Revision: row.Revision, Bytes: *row.Target, Retained: b.RetainedAt.UTC().Format(time.RFC3339Nano)}
	}
	if found == nil {
		return nil, fmt.Errorf("no retained generation for the exact claim")
	}
	return found, nil
}

func (p retirementPlan) checkProject(read retirementCapacity) error {
	if err := p.checkProjectScope(); err != nil {
		return err
	}
	if p.Project == nil {
		return nil
	}
	current, err := p.projectBinding(p.Project.Tenant, read)
	if err != nil {
		return err
	}
	if *current != *p.Project {
		return fmt.Errorf("retained volume or grant changed since preview")
	}
	return nil
}

func (p retirementPlan) checkClass(spec map[string]any) error {
	class := physicalString(spec, "storageClassName")
	if class == sc.AccountClass || (class == sc.NodeElasticClass) != (p.Project != nil) {
		return fmt.Errorf("managed volume class does not match a supported retirement plan")
	}
	return nil
}

func (p retirementPlan) releaseBody(r map[string]any, digest string) (map[string]any, error) {
	complete, err := time.Parse(time.RFC3339Nano, physicalString(r, "completed_at"))
	a := p.Project
	if a == nil || err != nil || complete.Before(p.ObservedAt) || r["phase"] != "completed" || r["verified_pv_absent"] != true ||
		r["plan_sha256"] != digest || !retirementNodeVerified(physicalMap(r, "node_receipt"), retirementPreview{Plan: p, SHA256: digest}) {
		return nil, fmt.Errorf("completed claim, node quota and PV receipts required before settlement")
	}
	return map[string]any{"tenant_id": a.Tenant, "domain_id": a.Domain, "node_epoch": a.Epoch, "cleanup_at": complete,
		"confirmation": map[string]any{"volume_id": a.Volume, "generation": a.Generation, "claim_name": p.PVC, "pvc_uid": p.PVCUID,
			"pv_uid": p.PVUID, "project_id": a.Project, "backend_id": a.Backend, "cleanup_verified": true,
			"evidence_reference": "fugue-volume-retirement/" + retirementReceiptName(p.PVUID) + "/" + digest}}, nil
}

// Settlement does not delete data. The API requires an independent later
// inventory with zero quota and no matching PVC/project/backend evidence.
func (c *CLI) newRetirementSettleCommand(opts *volumeRetirementOptions) *cobra.Command {
	var file, digest string
	var ack bool
	cmd := &cobra.Command{Use: "settle", Short: "Release a cleared elastic generation after a subsequent complete node inventory", Args: cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, _ []string, cl *Client) error {
			if !ack {
				return fmt.Errorf("settlement requires --ack-release")
			}
			v, err := loadRetirementPlan(file, digest)
			if err != nil {
				return err
			}
			p := v.Plan
			if p.Project == nil || !p.projectPath() || cmd.Flags().Changed("namespace") && p.Namespace != opts.namespace {
				return fmt.Errorf("expected an elastic plan in its original namespace")
			}
			o := *opts
			o.namespace = p.Namespace
			kube, _, err := volumeRetirementRunners(o, true)
			if err != nil {
				return err
			}
			receipt, err := readProjectCompletion(cmd.Context(), kube, v)
			if err != nil {
				return err
			}
			a := p.Project
			out, err := doOpenAPI[sc.NodeBinding](cl, opAdminReleaseNodeStorageVolume, receipt, a.Volume, strconv.FormatInt(a.Generation, 10))
			if err != nil {
				return err
			}
			b := out.Binding
			if b.State != "released" || b.ID != a.Volume || b.Generation != a.Generation || b.Project != a.Project ||
				b.PVC != p.PVCUID || b.PV != p.PVUID || b.Backend != a.Backend {
				return fmt.Errorf("release response did not match the reviewed generation")
			}
			return c.writeJSON(out)
		})}
	cmd.Flags().StringVar(&file, "plan-file", "", "Original retirement plan")
	cmd.Flags().StringVar(&digest, "plan-sha256", "", "Exact reviewed plan digest")
	cmd.Flags().BoolVar(&ack, "ack-release", false, "Settle the reviewed retained volume against the storage ledger")
	return cmd
}

func readProjectCompletion(ctx context.Context, kube physicalKubeFunc, v retirementPreview) (map[string]any, error) {
	p := v.Plan
	cm, err := kube(ctx, nil, "get", "configmap", retirementReceiptName(p.PVUID), "-o", "json")
	if err != nil {
		return nil, err
	}
	r, err := retirementReadReceipt(cm)
	if err != nil {
		return nil, err
	}
	body, err := p.releaseBody(r, v.SHA256)
	if err != nil {
		return nil, err
	}
	sys, err := kube(ctx, nil, "get", "namespace", "kube-system", "-o", "json")
	if err != nil {
		return nil, err
	}
	if physicalString(physicalMap(sys, "metadata"), "uid") != p.KubeSystemUID {
		return nil, fmt.Errorf("Kubernetes cluster identity changed")
	}
	for _, ref := range []struct{ kind, name string }{{"pvc", p.PVC}, {"pv", p.PV}} {
		obj, err := kube(ctx, nil, "get", ref.kind, ref.name, "-o", "json", "--ignore-not-found")
		if err != nil {
			return nil, err
		}
		if len(obj) != 0 {
			return nil, fmt.Errorf("retired %s name exists again", ref.kind)
		}
	}
	return body, nil
}
