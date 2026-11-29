// Package imagecacheprune owns the Controller's image-cache prune decisions.
package imagecacheprune

import (
	"sort"
	"strings"
	"time"

	"fugue/internal/imagecachegraph"
	"fugue/internal/imagecacheusage"
	"fugue/internal/model"
)

const DefaultNodeCooldown = 30 * time.Minute

type NodePlan struct {
	Node model.ImageCacheNodeInventory
	Plan model.ImageCachePrunePlan
}

// A failed deletion leaves the node's cache contents uncertain. Keep that node
// paused until a later inventory proves its current state, rather than letting
// one historical failure permanently stop cleanup throughout the cluster.
// The caller only supplies fresh inventories and recomputes the protected set
// and delete plan; it never replays the failed task's targets.
func RecoveryBlock(node model.ImageCacheNodeInventory, updater model.NodeUpdater, failures []model.NodeUpdateTask, now time.Time) (model.NodeUpdateTask, string) {
	var latest model.NodeUpdateTask
	var finished time.Time
	for _, task := range failures {
		matches := task.NodeUpdaterID != "" && task.NodeUpdaterID == updater.ID ||
			task.ClusterNodeName != "" && task.ClusterNodeName == node.ClusterNodeName ||
			task.MachineID != "" && task.MachineID == node.NodeID
		if !matches {
			continue
		}
		at := TaskFinishedAt(task)
		if latest.ID == "" || at.After(finished) {
			latest, finished = task, at
		}
	}
	if latest.ID == "" {
		return model.NodeUpdateTask{}, ""
	}
	if finished.IsZero() {
		return latest, "missing_failure_timestamp"
	}
	if now.Before(finished.Add(DefaultNodeCooldown)) {
		return latest, "failure_cooldown"
	}
	if node.LastError != "" || node.ReportedByNodeUpdaterID != updater.ID || !node.ObservedAt.After(finished) || node.ObservedAt.After(now) {
		return latest, "awaiting_post_failure_inventory"
	}
	return latest, ""
}

func TaskFinishedAt(task model.NodeUpdateTask) time.Time {
	if task.CompletedAt != nil {
		return task.CompletedAt.UTC()
	}
	if !task.UpdatedAt.IsZero() {
		return task.UpdatedAt.UTC()
	}
	return task.CreatedAt.UTC()
}

// HasCompletedInventory requires an acknowledgement spanning this observation.
// A new partial report cannot inherit an older task's acknowledgement.
func HasCompletedInventory(observedAt time.Time, completed []model.NodeUpdateTask) bool {
	for _, task := range completed {
		reportsInventory := task.Type == model.NodeUpdateTaskTypeReportImageCache ||
			task.Type == model.NodeUpdateTaskTypePruneImageCache && task.Payload["allow_delete"] == "true" && task.Payload["dry_run"] == "false"
		if reportsInventory && task.ErrorMessage == "" && task.CompletedAt != nil &&
			!task.CreatedAt.After(observedAt) && !task.CompletedAt.Before(observedAt) {
			return true
		}
	}
	return false
}

func SortNodePlans(plans []NodePlan) {
	sort.SliceStable(plans, func(i, j int) bool {
		left := plans[i].Plan
		right := plans[j].Plan
		if left.NodePressure != right.NodePressure {
			return left.NodePressure
		}
		leftBytes := pruneCandidateBytes(left)
		rightBytes := pruneCandidateBytes(right)
		if leftBytes != rightBytes {
			return leftBytes > rightBytes
		}
		if left.CandidateBlobBytes != right.CandidateBlobBytes {
			return left.CandidateBlobBytes > right.CandidateBlobBytes
		}
		leftCandidates := left.CandidateManifestCount + left.CandidateBlobCount
		rightCandidates := right.CandidateManifestCount + right.CandidateBlobCount
		if leftCandidates != rightCandidates {
			return leftCandidates > rightCandidates
		}
		leftName := firstNonEmpty(left.ClusterNodeName, left.NodeID, left.RuntimeID)
		rightName := firstNonEmpty(right.ClusterNodeName, right.NodeID, right.RuntimeID)
		return leftName < rightName
	})
}

func pruneCandidateBytes(plan model.ImageCachePrunePlan) int64 {
	total := plan.CandidateBlobBytes
	for _, candidate := range plan.Candidates {
		total += candidate.PlannedDeleteBytes
	}
	return total
}

func UpdaterForNode(updaters []model.NodeUpdater, node model.ImageCacheNodeInventory) (model.NodeUpdater, bool) {
	for _, updater := range updaters {
		if !strings.EqualFold(strings.TrimSpace(updater.Status), model.NodeUpdaterStatusActive) {
			continue
		}
		if node.ClusterNodeName != "" {
			if strings.TrimSpace(updater.ClusterNodeName) != "" && strings.TrimSpace(updater.ClusterNodeName) != strings.TrimSpace(node.ClusterNodeName) {
				continue
			}
			return updater, true
		}
		if node.RuntimeID != "" && strings.TrimSpace(updater.RuntimeID) != "" && strings.TrimSpace(updater.RuntimeID) != strings.TrimSpace(node.RuntimeID) {
			continue
		}
		if node.NodeID != "" && strings.TrimSpace(updater.MachineID) != "" && strings.TrimSpace(updater.MachineID) != strings.TrimSpace(node.NodeID) {
			continue
		}
		return updater, true
	}
	return model.NodeUpdater{}, false
}

func Targets(candidates []model.ImageCachePruneCandidate, limit int) []map[string]string {
	selected := imagecachegraph.SelectCandidatesWithGraphClosure(candidates, limit)
	out := make([]map[string]string, 0, len(selected))
	for _, candidate := range selected {
		out = append(out, map[string]string{
			"repo":   candidate.Repo,
			"target": candidate.Target,
			"digest": candidate.Digest,
		})
	}
	return out
}

func UnsafeDeleteReason(plan model.ImageCachePrunePlan) string {
	for _, candidate := range plan.Candidates {
		if reason := unsafeDeleteCandidateReason(candidate); reason != "" {
			return reason
		}
	}
	return ""
}

func DeleteCandidates(candidates []model.ImageCachePruneCandidate) []model.ImageCachePruneCandidate {
	out := make([]model.ImageCachePruneCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		if unsafeDeleteCandidateReason(candidate) == "" {
			out = append(out, candidate)
		}
	}
	return out
}

func unsafeDeleteCandidateReason(candidate model.ImageCachePruneCandidate) string {
	if candidate.Protected {
		return "protected_candidate"
	}
	reason := strings.TrimSpace(candidate.Reason)
	if imagecachegraph.AutomaticDeleteReasonSafe(reason) {
		return ""
	}
	if reason == "" {
		return "empty_candidate_reason"
	}
	return reason
}

func NormalizeMode(raw string) string {
	switch strings.TrimSpace(strings.ToLower(raw)) {
	case "", "off", "disabled", "none":
		return ""
	case model.ImageCachePruneModeObserve:
		return model.ImageCachePruneModeObserve
	case model.ImageCachePruneModeDryRun, "dryrun":
		return model.ImageCachePruneModeDryRun
	case model.ImageCachePruneModeDelete:
		return model.ImageCachePruneModeDelete
	default:
		return model.ImageCachePruneModeObserve
	}
}

func NodePressure(node model.ImageCacheNodeInventory) bool {
	usedPercent := imagecacheusage.ConservativeUsedPercent(
		node.FilesystemUsedPercent,
		node.FilesystemTotalBytes,
		node.FilesystemFreeBytes,
	)
	if usedPercent >= 85 {
		return true
	}
	return strings.Contains(strings.ToLower(strings.TrimSpace(node.Status)), "pressure")
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}
