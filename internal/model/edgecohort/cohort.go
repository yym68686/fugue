// Package edgecohort projects explicit node enrollment intent into a release
// cohort. Readiness is still proven by the release executor, never by labels.
package edgecohort

import (
	"errors"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

const PhaseLabel = "fugue.io/edge-enrollment-phase"
const Preparing = "preparing"
const Admitted = "admitted"
const CapabilityAnnotation = "fugue.pro/managed-edge-cohort"
const CapabilityV1 = "v1"

type Snapshot struct {
	Group     string
	Expected  int
	Preparing map[string]bool
	Admitted  map[string]bool
	Suspended map[string]bool
}

func FromNodes(nodes []corev1.Node, group string, baseline int) (Snapshot, error) {
	s := Snapshot{Group: group, Expected: baseline, Preparing: map[string]bool{}, Admitted: map[string]bool{}, Suspended: map[string]bool{}}
	if group == "" || baseline < 1 || baseline > 100 {
		return s, errors.New("invalid Edge cohort baseline")
	}
	baselineMembers, excludedBaseline := 0, 0
	seen := map[string]bool{}
	for _, n := range nodes {
		if n.Labels["fugue.io/edge-group-id"] != group || n.Labels["fugue.io/role.edge"] != "true" {
			continue
		}
		if seen[n.Name] {
			return s, errors.New("duplicate Edge cohort identity")
		}
		seen[n.Name] = true
		held, err := ReleaseHeld(n, group)
		if err != nil {
			return s, err
		}
		if held {
			s.Suspended[n.Name] = true
		}
		if n.Labels["fugue.io/schedulable"] == "false" {
			if n.Name == "" || n.UID == "" || n.ResourceVersion == "" || n.DeletionTimestamp != nil {
				return s, errors.New("invalid explicitly suspended Edge identity")
			}
			s.Suspended[n.Name] = true
		}
		phase := n.Labels[PhaseLabel]
		if phase == "" {
			baselineMembers++
			static := n.Labels["fugue.io/edge-workload"] == "static"
			if static {
				if n.Name == "" || n.UID == "" || n.ResourceVersion == "" || n.DeletionTimestamp != nil {
					return s, errors.New("invalid static Edge inventory identity")
				}
				s.Suspended[n.Name] = true
			}
			if held || static {
				excludedBaseline++
			}
			continue
		}
		if n.Name == "" || n.UID == "" || n.DeletionTimestamp != nil || n.Labels["fugue.io/edge-workload"] != "dynamic" {
			return s, errors.New("invalid managed Edge cohort identity")
		}
		switch phase {
		case Preparing:
			s.Preparing[n.Name] = true
		case Admitted:
			s.Admitted[n.Name] = true
		default:
			return s, errors.New("unknown managed Edge enrollment phase")
		}
	}
	// Static members belong to physical inventory but have no dynamic Worker.
	// Require the complete inventory before subtracting any exclusions.
	if excludedBaseline > 0 {
		if baselineMembers != baseline {
			return s, errors.New("held Edge baseline membership is incomplete or ambiguous")
		}
		s.Expected -= excludedBaseline
	}
	// Count the same explicitly enrolled extensions that FilterPods includes.
	// A suspended extension must not leave an impossible extra required slot.
	for node := range s.Admitted {
		if !s.Suspended[node] {
			s.Expected++
		}
	}
	if s.Expected < 1 {
		return s, errors.New("no participating dynamic Edge release members")
	}
	if s.Expected > 100 {
		return s, errors.New("managed Edge cohort exceeds capacity")
	}
	return s, nil
}

func (s Snapshot) FilterPods(pods []corev1.Pod) []corev1.Pod {
	out := make([]corev1.Pod, 0, len(pods))
	for _, p := range pods {
		if !s.Preparing[strings.TrimSpace(p.Spec.NodeName)] && !s.Suspended[strings.TrimSpace(p.Spec.NodeName)] {
			out = append(out, p)
		}
	}
	return out
}
