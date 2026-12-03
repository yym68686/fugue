package billingpause

import (
	"iter"
	"slices"

	"fugue/internal/model"
)

// PodEvidence is the subset of a workload Pod the billing pause owner needs.
type PodEvidence struct {
	Node, Phase        string
	Terminating, Ready bool
}

// ObservePods counts terminating Pods as still running, but never as ready
// targets. Keep their nodes in the evidence until the workload is quiescent.
func ObservePods(pods iter.Seq[PodEvidence]) Observation {
	result := Observation{Nodes: []string{}}
	for pod := range pods {
		if pod.Phase == "Succeeded" || pod.Phase == "Failed" {
			continue
		}
		result.Running = true
		if pod.Node != "" {
			result.Nodes = append(result.Nodes, pod.Node)
		}
		result.Ready = result.Ready || !pod.Terminating && pod.Ready
	}
	slices.Sort(result.Nodes)
	result.Nodes = slices.Compact(result.Nodes)
	return result
}

func MergeNodes(previous, current []string) []string {
	combined := append(append([]string{}, previous...), current...)
	slices.Sort(combined)
	return slices.Compact(combined)
}

// OperationStartsWorkload distinguishes increasing runnable capacity from
// operations that are safe to execute while a billing hold remains active.
func OperationStartsWorkload(app model.App, op model.Operation) bool {
	switch op.Type {
	case model.OperationTypeDeploy, model.OperationTypeImport:
		return op.DesiredSpec != nil && op.DesiredSpec.Replicas > 0
	case model.OperationTypeScale:
		return op.DesiredReplicas != nil && *op.DesiredReplicas > 0
	case model.OperationTypeFailover, model.OperationTypeMigrate,
		model.OperationTypeAppCPUResize, model.OperationTypeAppMemoryResize, model.OperationTypeAppMemoryLimitResize:
		return app.Spec.Replicas > 0 || app.Status.CurrentReplicas > 0
	default:
		return false
	}
}
