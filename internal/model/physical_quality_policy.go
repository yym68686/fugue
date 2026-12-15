package model

import (
	"errors"
	"math"
)

const (
	PairedLatencyV1 = "paired-latency-v1"
	PairedLatencyV2 = "paired-latency-v2"
)

func IsPairedLatency(version string) bool {
	return version == PairedLatencyV1 || version == PairedLatencyV2
}

// Comparison is an opt-in producer decision, separate from wire order and retention.
func (policy PhysicalEdgeQualityPolicy) SupportsPairedLatency() bool {
	return policy.Version == PhysicalLastValidPolicyVersion && policy.RequiredBuckets == 3 && policy.MinimumRecords >= 3
}

const PhysicalNetworkPolicyVersion = "physical-network-cohort-v2"
const PhysicalBoundedNetworkPolicyVersion = "physical-network-bounded-v3"
const PhysicalDeliveryNetworkPolicyVersion = "physical-network-delivery-v4"
const PhysicalFailureAwareNetworkPolicyVersion = "physical-network-failure-aware-v5"
const PhysicalComparableDeliveryPolicyVersion = "physical-network-comparable-delivery-v6"
const PhysicalPairedContinuityPolicyVersion = "physical-network-paired-continuity-v7"
const PhysicalLastValidPolicyVersion = "physical-network-last-valid-v8"

func IsContinuityPhysicalNetworkPolicy(version string) bool {
	return version == PhysicalPairedContinuityPolicyVersion || version == PhysicalLastValidPolicyVersion
}

func IsFailureAwarePhysicalNetworkPolicy(version string) bool {
	return version == PhysicalFailureAwareNetworkPolicyVersion || version == PhysicalComparableDeliveryPolicyVersion || IsContinuityPhysicalNetworkPolicy(version)
}

func IsDeliveryPhysicalNetworkPolicy(version string) bool {
	return version == PhysicalDeliveryNetworkPolicyVersion || IsFailureAwarePhysicalNetworkPolicy(version)
}

func IsBoundedPhysicalNetworkPolicy(version string) bool {
	return version == PhysicalBoundedNetworkPolicyVersion || IsDeliveryPhysicalNetworkPolicy(version)
}

type PhysicalEdgeQualityPolicy struct {
	RetainOrderSeconds     int     `json:"retain_order_seconds,omitempty"`
	MaximumNodeUtilization float64 `json:"maximum_node_utilization,omitempty"`
	Version                string  `json:"version"`
	WindowSeconds          int     `json:"window_seconds"`
	BucketSeconds          int     `json:"bucket_seconds"`
	RequiredBuckets        int     `json:"required_buckets"`
	MinimumRecords         int     `json:"minimum_records"`
	CooldownSeconds        int     `json:"cooldown_seconds"`
	EvidenceMaxAgeSeconds  int     `json:"evidence_max_age_seconds"`
	AdvantageMS            float64 `json:"advantage_ms"`
	AdvantageRatio         float64 `json:"advantage_ratio"`
	UnknownCostMS          float64 `json:"unknown_cost_ms"`
	UncertaintyMS          float64 `json:"uncertainty_ms"`
	FailureCostMS          float64 `json:"failure_cost_ms"`
	CapacityCostMS         float64 `json:"capacity_cost_ms"`
	ThroughputCostMS       float64 `json:"throughput_cost_ms"`
	ThroughputTargetBPS    float64 `json:"throughput_target_bps"`
	ProbeIntervalSeconds   int     `json:"probe_interval_seconds"`
	ProbeBudgetPerInterval int     `json:"probe_budget_per_interval"`
}

func ValidatePhysicalEdgeQualityPolicy(policy PhysicalEdgeQualityPolicy) error {
	if policy.Version == PhysicalPairedContinuityPolicyVersion {
		if policy.RetainOrderSeconds < policy.EvidenceMaxAgeSeconds || policy.RetainOrderSeconds < 600 || policy.RetainOrderSeconds > 86400 {
			return errors.New("paired continuity requires an explicit bounded order retention window")
		}
	} else if policy.RetainOrderSeconds != 0 {
		return errors.New("historical policies cannot retain stale quality orders")
	}
	if (policy.Version != PhysicalNetworkPolicyVersion && !IsBoundedPhysicalNetworkPolicy(policy.Version)) || math.IsNaN(policy.MaximumNodeUtilization) || math.IsInf(policy.MaximumNodeUtilization, 0) || policy.MaximumNodeUtilization <= 0 || policy.MaximumNodeUtilization > 1 {
		return errors.New("unsupported physical network policy or node utilization limit")
	}
	if policy.WindowSeconds < 60 || policy.WindowSeconds > 86400 || policy.BucketSeconds < 60 || policy.BucketSeconds > policy.WindowSeconds || policy.RequiredBuckets < 2 || policy.RequiredBuckets > 12 || policy.RequiredBuckets*policy.BucketSeconds > policy.WindowSeconds || policy.MinimumRecords < 2 || policy.MinimumRecords > 10000 || policy.CooldownSeconds < 0 || policy.CooldownSeconds > 86400 || policy.ProbeIntervalSeconds < 60 || policy.ProbeIntervalSeconds > 86400 || policy.ProbeBudgetPerInterval < 0 || policy.ProbeBudgetPerInterval > 2 || policy.EvidenceMaxAgeSeconds < 60 || policy.EvidenceMaxAgeSeconds > policy.WindowSeconds {
		return errors.New("physical network policy outside bounded measurement windows")
	}
	for _, value := range []float64{policy.AdvantageMS, policy.AdvantageRatio, policy.UnknownCostMS, policy.UncertaintyMS, policy.FailureCostMS, policy.CapacityCostMS, policy.ThroughputCostMS, policy.ThroughputTargetBPS} {
		if math.IsNaN(value) || math.IsInf(value, 0) || value <= 0 || value > 1e12 {
			return errors.New("physical network policy requires explicit bounded costs")
		}
	}
	if policy.AdvantageRatio >= 1 {
		return errors.New("physical network advantage ratio outside bounds")
	}
	return nil
}
