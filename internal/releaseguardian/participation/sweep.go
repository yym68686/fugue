package participation

import (
	"context"
	"errors"
	"maps"
	"time"

	"fugue/internal/model/edgecohort"
	"fugue/internal/productioncontrol"
	"k8s.io/client-go/rest"
)

const sweepReadTimeout = 15 * time.Second

type ParticipationSweep struct {
	Kind              string                     `json:"kind"`
	ExecutionEvidence bool                       `json:"executionEvidence"`
	Cluster           string                     `json:"cluster"`
	StartedAt         time.Time                  `json:"startedAt"`
	FinishedAt        time.Time                  `json:"finishedAt"`
	Topology          *productioncontrol.Version `json:"topology,omitempty"`
	TopologyApproval  string                     `json:"topologyApproval,omitempty"`
	Status            string                     `json:"status"`
	Reason            string                     `json:"reason,omitempty"`
	Members           []ParticipationSweepMember `json:"members,omitempty"`
}

type ParticipationSweepMember struct {
	Node       string            `json:"node"`
	StartedAt  time.Time         `json:"startedAt"`
	FinishedAt time.Time         `json:"finishedAt"`
	Status     string            `json:"status"`
	Reason     string            `json:"reason,omitempty"`
	Shadow     *KubernetesShadow `json:"shadow,omitempty"`
}

// SweepKubernetes observes every member in one approved topology revision.
// A topology or namespace change invalidates the entire sweep. A failed
// member read is retained as unavailable without preventing the other reads.
func SweepKubernetes(ctx context.Context, journal *productioncontrol.Journal, cluster string, kube *rest.Config,
	dns func(origin, node string) (*DNSObserver, error), now func() time.Time) (ParticipationSweep, error) {
	return sweepKubernetes(ctx, func(ctx context.Context) (productioncontrol.VerifiedParticipationTopology, error) {
		return journal.ReadParticipationTopology(ctx, cluster)
	}, cluster, kube, dns, now)
}

func sweepKubernetes(ctx context.Context, readTopology func(context.Context) (productioncontrol.VerifiedParticipationTopology, error),
	cluster string, kube *rest.Config, dns func(origin, node string) (*DNSObserver, error), now func() time.Time) (ParticipationSweep, error) {
	report := ParticipationSweep{Kind: "participation_topology_shadow", Cluster: cluster, StartedAt: now().UTC(), Status: "complete"}
	read := func() (productioncontrol.VerifiedParticipationTopology, error) {
		readCtx, cancel := context.WithTimeout(ctx, sweepReadTimeout)
		defer cancel()
		return readTopology(readCtx)
	}
	topology, err := read()
	if err != nil {
		return ParticipationSweep{}, errors.New("approved participation topology is unavailable")
	}
	observer, err := NewBoundKubernetesObserver(kube, topology.Policy)
	if err != nil {
		return ParticipationSweep{}, err
	}
	verifyNamespace := func() error {
		readCtx, cancel := context.WithTimeout(ctx, sweepReadTimeout)
		defer cancel()
		return observer.VerifyNamespace(readCtx)
	}
	if err := verifyNamespace(); err != nil {
		return ParticipationSweep{}, err
	}
	report.Topology, report.TopologyApproval = &topology.Version, topology.ApprovalDigest
	report.Members = make([]ParticipationSweepMember, 0, len(topology.Policy.Members))
	for _, member := range topology.Policy.Members {
		if err := ctx.Err(); err != nil {
			return ParticipationSweep{}, err
		}
		result := observer.sweepMember(ctx, topology.Policy, member.Node, dns, now)
		if result.Status == "unavailable" {
			report.Status = "partial"
		}
		report.Members = append(report.Members, result)
	}
	if err := verifyNamespace(); err != nil {
		return ParticipationSweep{}, err
	}
	latest, err := read()
	if err != nil || latest.Version != topology.Version || latest.IntentDigest != topology.IntentDigest || latest.ApprovalDigest != topology.ApprovalDigest {
		return ParticipationSweep{}, errors.New("approved participation topology could not be revalidated after observation")
	}
	report.FinishedAt = now().UTC()
	return report, nil
}

func (o *KubernetesObserver) sweepMember(ctx context.Context, policy productioncontrol.ParticipationPolicy, node string,
	dns func(origin, node string) (*DNSObserver, error), now func() time.Time) ParticipationSweepMember {
	ctx, cancel := context.WithTimeout(ctx, sweepReadTimeout)
	defer cancel()
	result := ParticipationSweepMember{Node: node, StartedAt: now().UTC()}
	var dnsObserver *DNSObserver
	var dnsForMember func() (*DNSObserver, error)
	if dns != nil {
		dnsForMember = func() (*DNSObserver, error) {
			var err error
			dnsObserver, err = dns(policy.Origin, node)
			return dnsObserver, err
		}
	}
	shadow, err := o.shadowKubernetes(ctx, policy, node, dnsForMember, now)
	if dnsObserver != nil && dnsObserver.client != nil {
		dnsObserver.client.CloseIdleConnections()
	}
	result.FinishedAt = now().UTC()
	if err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		result.Status, result.Reason = "unavailable", err.Error()
		return result
	}
	if shadow.Preview != nil && shadow.Preview.HoldPlan != nil {
		// The sweep log needs the owned before/after values for parity, not
		// unrelated Node annotations from the generic hold preview.
		plan := shadow.Preview.HoldPlan
		outsideHold := func(key, _ string) bool {
			return key != participationAnnotation && key != edgecohort.ReleaseHoldAnnotation
		}
		maps.DeleteFunc(plan.Before, outsideHold)
		maps.DeleteFunc(plan.After, outsideHold)
	}
	result.Status, result.Shadow = "observed", &shadow
	if shadow.Waiting != "" {
		result.Status = "waiting"
	}
	return result
}
