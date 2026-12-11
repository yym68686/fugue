package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"sort"
	"strings"
)

func (c *CLI) newAdminClusterNodeLocalPVCommand() *cobra.Command {
	return newGroupCmd("localpv",
		"Inspect Fugue LVM LocalPV inventory and decommission eligibility", nil, c.newAdminClusterNodeLocalPVListCommand(),
		c.newAdminClusterNodeLocalPVShowCommand())
}

func (c *CLI) newAdminClusterNodeLocalPVListCommand() *cobra.Command {
	opts := adminImageCacheNodeFilter{}
	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List LocalPV inventories for cluster nodes",
		Args:    cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			inventories, err := client.ListLocalPVInventories(opts.NodeID, opts.ClusterNodeName, opts.RuntimeID)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"inventories": inventories}, func() error { return writeLocalPVInventoryTable(c.stdout, inventories) })
		}),
	}
	addImageCacheNodeFilterFlags(cmd, &opts)
	return cmd
}

func (c *CLI) newAdminClusterNodeLocalPVShowCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "show <node>",
		Short: "Show one node's LocalPV inventory and safety gates",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			inventories, err := client.ListLocalPVInventories("", args[0], "")
			if err != nil {
				return err
			}
			if len(inventories) == 0 {
				return fmt.Errorf("no LocalPV inventory found for node %s", args[0])
			}
			inventory := newestLocalPVInventory(inventories)
			return c.renderJSONOr(map[string]any{"inventory": inventory}, func() error { return writeLocalPVInventoryDetail(c.stdout, inventory) })
		}),
	}
}

func writeLocalPVInventoryTable(w io.Writer, inventories []model.LocalPVInventory) error {
	sorted := append([]model.LocalPVInventory(nil), inventories...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].ClusterNodeName != sorted[j].ClusterNodeName {
			return sorted[i].ClusterNodeName < sorted[j].ClusterNodeName
		}
		return sorted[i].ObservedAt.After(sorted[j].ObservedAt)
	})
	return writeTabTable(w,
		"NODE\tELIGIBILITY\tVG\tIMAGE\tIMAGE_SIZE\tFREE\tLVS\tACTIVE_LVS\tBOUND_PVS\tOBSERVED\tUNSAFE_REASONS", func(tw *errWriter) {
			for _, inventory := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%d\t%d\t%d\t%s\t%s\n",
					firstNonEmpty(strings.TrimSpace(inventory.ClusterNodeName), strings.TrimSpace(inventory.NodeID), "-"),
					localPVEligibility(inventory),
					firstNonEmpty(strings.TrimSpace(inventory.VGName), "-"),
					firstNonEmpty(strings.TrimSpace(inventory.ImagePath), "-"),
					formatBytes(inventory.ImageSizeBytes),
					formatBytes(inventory.PVFreeBytes),
					inventory.LVCount,
					inventory.ActiveLVCount,
					inventory.BoundPVCount,
					formatTime(inventory.ObservedAt),
					firstNonEmpty(strings.Join(inventory.UnsafeReasons, ","), "-"))
			}
		})
}

func writeLocalPVInventoryDetail(w io.Writer, inventory model.LocalPVInventory) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(writeKVs(out, "node", firstNonEmpty(strings.TrimSpace(inventory.ClusterNodeName), strings.TrimSpace(inventory.NodeID), "-"), "eligibility", localPVEligibility(inventory), "vg_name", firstNonEmpty(strings.TrimSpace(inventory.VGName), "-"), "image_path", firstNonEmpty(strings.TrimSpace(inventory.ImagePath), "-"), "image_size", formatBytes(inventory.ImageSizeBytes), "loop_device", firstNonEmpty(strings.TrimSpace(inventory.LoopDevice), "-"), "loop_backing_file", firstNonEmpty(strings.TrimSpace(inventory.LoopBackingFile), "-"), "pv_size", formatBytes(inventory.PVSizeBytes), "pv_free", formatBytes(inventory.PVFreeBytes), "lv_count", formatInt(inventory.LVCount), "active_lv_count", formatInt(inventory.ActiveLVCount), "bound_pv_count", localPVBoundCount(inventory), "observed_at", formatTime(inventory.ObservedAt), "unsafe_reasons", firstNonEmpty(strings.Join(inventory.UnsafeReasons, ","), "-")))
		if len(inventory.LVNames) > 0 {
			out.Println("\n[lv_names]")
			for _, name := range inventory.LVNames {
				out.Printf("- %s\n", name)
			}
		}
		if len(inventory.BoundPVCRefs) > 0 {
			out.Println("\n[bound_pvcs]")
			for _, ref := range inventory.BoundPVCRefs {
				out.Printf("- %s\n", ref)
			}
		}
	})
}

func newestLocalPVInventory(inventories []model.LocalPVInventory) model.LocalPVInventory {
	out := inventories[0]
	for _, inventory := range inventories[1:] {
		if inventory.ObservedAt.After(out.ObservedAt) {
			out = inventory
		}
	}
	return out
}

func localPVEligibility(inventory model.LocalPVInventory) string {
	if inventory.SafeToDecommission {
		return "eligible"
	}
	return "not eligible"
}

func localPVBoundCount(in model.LocalPVInventory) string {
	if in.BoundPVCount < 0 {
		return "unknown"
	}
	return formatInt(in.BoundPVCount)
}
