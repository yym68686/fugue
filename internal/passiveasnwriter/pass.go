package passiveasnwriter

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/observationstorage"
	"fugue/internal/passiveasn"
	"fugue/internal/passiveasn/backendproof"
	"fugue/internal/passiveasn/backendreader"
	"fugue/internal/passiveasn/checkpoint"
	"fugue/internal/passiveasn/evidence"
)

// Inputs exposes the same bounded projections as the read-only comparison.
// A production grant to these functions is separate from the write grant.
type Inputs interface {
	ReadPassiveASNInputs(context.Context) (observationstorage.PassiveASNInputs, bool, error)
	ReadPassiveASNDNSCandidates(context.Context, string) ([]evidence.DNSCandidate, error)
}

type Backends interface {
	ReadFront(context.Context, model.EdgeNode) (backendreader.FrontResult, error)
	ReadDNS(context.Context, string, []evidence.DNSCandidate, time.Time) (backendproof.DNSObservation, error)
}

type Committer interface {
	CommitPassiveASNObservation(context.Context, time.Time, []string, []model.EdgeNetworkSample,
		func([]byte, evidence.ClosedWindows) ([]byte, error)) (bool, error)
}

type PassStatus string

const (
	PassInactive   PassStatus = "inactive"
	PassInputStale PassStatus = "input_stale"
	PassNoMapping  PassStatus = "mapping_unavailable"
	PassNeedsRIS   PassStatus = "ris_unavailable"
	PassNoBackend  PassStatus = "transport_unavailable"
	PassContended  PassStatus = "not_admitted"
	PassCommitted  PassStatus = "committed"
	PassFailed     PassStatus = "failed"
	PassPending    PassStatus = "pending"
)

// RunPass collects outside PostgreSQL and supplies only closed, Pod-bound
// samples to the fenced transaction. The owner projection is an I/O guard;
// only the transaction can authorize a commit. The caller owns retry cadence
// and RIS refresh. Neither this function nor the shadow grants permissions.
func RunPass(ctx context.Context, at time.Time, inputs Inputs, backends Backends, writer Committer, ris *passiveasn.Index) (PassStatus, error) {
	if backends == nil {
		return "", errors.New("Passive ASN writer pass is not configured")
	}
	return runPassWithBackends(ctx, at, inputs, func() Backends { return backends }, writer, ris)
}

// runPassWithBackends does not open backend transport until the durable owner
// and usable inputs have been checked. The committer still fences the write.
func runPassWithBackends(ctx context.Context, at time.Time, inputs Inputs, connect func() Backends, writer Committer, ris *passiveasn.Index) (PassStatus, error) {
	if at.IsZero() || inputs == nil || connect == nil || writer == nil {
		return "", errors.New("Passive ASN writer pass is not configured")
	}
	at = at.UTC()
	ctx, cancel := context.WithTimeout(ctx, 26*time.Second)
	defer cancel()
	input, ready, err := inputs.ReadPassiveASNInputs(ctx)
	if err != nil {
		return "", err
	}
	if input.Owner != observationstorage.PassiveASNObservationWriter {
		return PassInactive, nil
	}
	if !ready {
		return PassInputStale, nil
	}
	var attribution evidence.Attribution
	var risDigest string
	if ris != nil {
		attribution, err = evidence.SelectAttribution(input.Mappings, at, ris.Lookup, ris.SourceAt)
		risDigest = ris.Digest
	} else {
		attribution, err = evidence.SelectAttribution(input.Mappings, at, nil, time.Time{})
	}
	if err != nil {
		return "", err
	}
	if attribution.Rules == 0 && attribution.Mapping != evidence.RISMapping {
		for _, policy := range input.Mappings {
			if len(policy.Rules) != 0 {
				return PassNoMapping, nil
			}
		}
		if len(input.Mappings) != 0 {
			return PassNeedsRIS, nil
		}
		return PassNoMapping, nil
	}
	backends := connect()
	if backends == nil {
		return PassNoBackend, nil
	}

	var nodes []model.EdgeNode
	for _, node := range input.Nodes {
		if n := node.ObservationNode(); evidence.EligibleFront(n, at) {
			nodes = append(nodes, n)
		}
	}
	frontReads := make([]backendreader.FrontResult, len(nodes))
	dnsReads := make([]checkpoint.DNSProof, len(input.Mappings))
	var frontWG, dnsWG sync.WaitGroup
	frontCtx, stopFront := context.WithTimeout(ctx, 8*time.Second)
	defer stopFront()
	dnsCtx, stopDNS := context.WithTimeout(ctx, 10*time.Second)
	defer stopDNS()
	budget := make(chan struct{}, 4)
	for i, node := range nodes {
		frontWG.Go(func() {
			select {
			case <-frontCtx.Done():
				return
			case budget <- struct{}{}:
			}
			defer func() { <-budget }()
			read, err := backends.ReadFront(frontCtx, node)
			if err == nil {
				frontReads[i] = read
			} else if read.Identity.Backend.PodUID != "" && !read.Identity.ProcessStartedAt.IsZero() {
				// Verified Front identity without usable batch content. It can
				// still explain history but must not permit exploration or writes.
				frontReads[i] = backendreader.FrontResult{Identity: read.Identity, Status: "batch_unavailable"}
			}
		})
	}
	// Bound each DNS query, as in the API path. Never reconstruct a missing
	// proof from the last checkpoint; Apply may inherit only for a verified
	// match of the current process, scope, and loaded publication.
	dnsWG.Go(func() {
		for i, mapping := range input.Mappings {
			if dnsCtx.Err() != nil {
				return
			}
			readCtx, stop := context.WithTimeout(dnsCtx, 4*time.Second)
			candidates, err := inputs.ReadPassiveASNDNSCandidates(readCtx, mapping.NodeID)
			if err == nil && len(candidates) != 0 {
				if read, err := backends.ReadDNS(readCtx, mapping.NodeID, candidates, at); err == nil {
					dnsReads[i] = read.Proof
				}
			}
			stop()
		}
	})
	frontWG.Wait()
	dnsWG.Wait()
	if err := ctx.Err(); err != nil {
		return "", err
	}

	cutoff := at.Truncate(edgequality.PassiveASNInterval)
	ids := make([]string, 0, len(nodes))
	identities := make(map[string]edgequality.PassiveEdgeIdentity, len(nodes))
	var samples []model.EdgeNetworkSample
	var holds []edgequality.PassiveEndpoint
	for i, node := range nodes {
		read := &frontReads[i]
		id := edgequality.PassiveEdgeIdentity{GroupID: node.EdgeGroupID, IPv4: node.PublicIPv4, IPv6: node.PublicIPv6, Bundle: node.RouteBundleVersion}
		if read.Identity.Backend.PodUID != "" && !read.Identity.ProcessStartedAt.IsZero() {
			id.Front = &read.Identity
		}
		ids = append(ids, node.ID)
		identities[node.ID] = id
		if explorationHold(*read) || id.Front == nil {
			for _, address := range []string{id.IPv4, id.IPv6} {
				if address != "" {
					holds = append(holds, edgequality.PassiveEndpoint{EdgeID: node.ID, GroupID: id.GroupID, Address: address})
				}
			}
		}
		if read.Status == "ready" && id.Front != nil {
			for _, sample := range read.Samples {
				if sample.ObservedAt.Before(cutoff) {
					samples = append(samples, sample)
				}
			}
		}
	}
	slices.Sort(ids)
	slices.SortFunc(holds, func(a, b edgequality.PassiveEndpoint) int {
		if a.EdgeID != b.EdgeID {
			return strings.Compare(a.EdgeID, b.EdgeID)
		}
		return strings.Compare(a.Address, b.Address)
	})
	proofs := make(map[string]checkpoint.DNSProof, len(dnsReads))
	for i, proof := range dnsReads {
		if proof.Publication.ArtifactID != "" && proof.PodUID != "" {
			proofs[input.Mappings[i].NodeID] = proof
		}
	}
	committed, err := writer.CommitPassiveASNObservation(ctx, at, ids, samples,
		func(raw []byte, windows evidence.ClosedWindows) ([]byte, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			observation := checkpoint.Observation{At: at, Windows: windows,
				Classification: evidence.ClassifyClosedWindows(windows, identities, attribution, risDigest, at),
				Identities:     identities, Attribution: attribution, Holds: holds, DNSProofs: proofs}
			next, _, err := observation.Apply(raw)
			return next, err
		})
	if err != nil {
		return "", err
	}
	if !committed {
		return PassContended, nil
	}
	return PassCommitted, nil
}

func explorationHold(read backendreader.FrontResult) bool {
	if read.Status != "ready" || read.Stats == nil {
		return true
	}
	// Match the incumbent API's canary guard. The only counted failures
	// are explicit Front-to-Worker forwarding failures.
	failures, ok := read.Stats.RecentForwardError, read.Stats.RecentForwardOK
	return failures >= 3 && (failures >= 10 || ok >= 10-failures) && failures > ok/9
}
