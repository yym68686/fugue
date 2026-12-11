package edgeevidence

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/originbinding"
	"fugue/internal/routeprobe"
	"fugue/internal/routeproof"
)

const (
	// Signed publication includes an independently scheduled producer, readiness
	// capture and consumer application. Allow two publication/verification cycles
	// plus heartbeat convergence while preserving the old route and exact proofs.
	safeRolloutEdgeBundleWaitTimeout  = 10 * time.Minute
	safeRolloutEdgeBundlePollInterval = 3 * time.Second
)

type Observation struct {
	Ready           bool
	RequiredNodes   int
	ReadyNodes      int
	ObservedNodes   int
	WaitingNodes    []string
	ServingVersions []string
	Summary         map[string]any
}

func (o Observation) HasCapabilityMismatch() bool {
	for _, node := range o.WaitingNodes {
		if strings.Contains(node, ":origin_vip_worker_capability_mismatch:") {
			return true
		}
	}
	return false
}

type trafficReader interface {
	GetAppTrafficPolicy(tenantID string, platformAdmin bool, appID string) (model.AppTrafficPolicy, error)
	ListAppReleaseMetadata(filter model.AppReleaseFilter) ([]model.AppRelease, error)
}

type routeProbe func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error)

type Observer struct {
	Nodes        nodeReader
	Timeout      time.Duration
	Interval     time.Duration
	Sleep        func(context.Context, time.Duration) error
	Now          func() time.Time
	Traffic      trafficReader
	Probe        routeProbe
	ServingEdges interface {
		SelectSafeRolloutServingEdges([]model.EdgeNode) ([]model.EdgeNode, error)
	}
	Membership             membershipReader
	AcquireRead            func(context.Context) (func(), error)
	PublicationPending     error
	OriginDirectTargets    string
	OriginDispatchProofKey string
	// Read the expected physical target from the verified serving publication,
	// independently of any statement made by the probed Workers.
	ExpectedOriginDispatch func(context.Context, string, model.App, model.AppRelease, string, time.Time) (string, error)
}

type membershipReader interface {
	ListMachines(tenantID string, platformAdmin bool) ([]model.Machine, error)
}

// Historical heartbeats do not declare membership. Explicit machine policy can
// remove an Edge role; an unhealthy or absent declared Edge remains required.
func (o Observer) requiredNodes() ([]model.EdgeNode, error) {
	nodes, _, err := o.Nodes.ListActiveEdgeNodes("")
	if err != nil || o.Membership == nil {
		return nodes, err
	}
	machines, err := o.Membership.ListMachines("", true)
	if err != nil {
		return nil, fmt.Errorf("read desired Edge membership: %w", err)
	}
	policies := make(map[string]bool, len(machines))
	for _, machine := range machines {
		id := strings.TrimSpace(machine.ClusterNodeName)
		if id == "" {
			continue
		}
		if _, duplicate := policies[id]; duplicate {
			return nil, fmt.Errorf("ambiguous desired Edge membership")
		}
		policies[id] = machine.Policy.AllowEdge
	}
	present := make(map[string]bool, len(nodes))
	out := make([]model.EdgeNode, 0, len(nodes))
	for _, node := range nodes {
		if enabled, explicit := policies[node.ID]; explicit && !enabled {
			continue
		}
		present[node.ID] = true
		out = append(out, node)
	}
	for id, enabled := range policies {
		if enabled && !present[id] {
			return nil, fmt.Errorf("declared Edge %s is missing from inventory", id)
		}
	}
	if o.ServingEdges != nil {
		return o.ServingEdges.SelectSafeRolloutServingEdges(out)
	}
	return out, nil
}

type nodeReader interface {
	ListActiveEdgeNodes(edgeGroupID string) ([]model.EdgeNode, []model.EdgeGroup, error)
}

func (o Observer) WaitForSafeRolloutEdgeRouteBundle(ctx context.Context, app model.App, release model.AppRelease, targetCandidateWeight int, since time.Time) (Observation, error) {
	if o.Nodes == nil {
		return Observation{}, fmt.Errorf("edge node store is not configured")
	}
	timeout := o.Timeout
	if timeout <= 0 {
		timeout = safeRolloutEdgeBundleWaitTimeout
	}
	interval := o.Interval
	if interval <= 0 {
		interval = safeRolloutEdgeBundlePollInterval
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	deadline := o.now().Add(timeout)
	wait := safeRolloutEdgeWait{groups: map[string]string{}}
	var last Observation
	waitReasons := map[string]int{}
	observations := 0
	for {
		observation, err := o.observeWait(ctx, app, release, targetCandidateWeight, since, &wait)
		if err != nil {
			if (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) && last.Summary != nil {
				return last, err
			}
			return observation, err
		}
		observations++
		for _, reason := range observation.WaitingNodes {
			waitReasons[reason]++
		}
		if observation.Summary != nil {
			observation.Summary["observation_count"] = observations
			reasons := make(map[string]int, len(waitReasons))
			for reason, count := range waitReasons {
				reasons[reason] = count
			}
			observation.Summary["wait_reason_counts"] = reasons
		}
		last = observation
		if observation.Ready || observation.HasCapabilityMismatch() || !o.now().Before(deadline) {
			return observation, nil
		}
		if err := o.sleep(ctx, interval); err != nil {
			return last, err
		}
	}
}

// A wait can add newly serving nodes but cannot forget a node merely because
// it became unhealthy, stopped heartbeating, drained or vanished from inventory.
// These expectations live only for this bounded observation, not in a new ledger.
type safeRolloutEdgeWait struct {
	groups        map[string]string
	trafficDigest string
}

func (o Observer) acquireRead(ctx context.Context) (func(), error) {
	if o.AcquireRead == nil {
		return func() {}, ctx.Err()
	}
	return o.AcquireRead(ctx)
}

func (o Observer) ReadRequiredNodes(ctx context.Context) ([]model.EdgeNode, error) {
	releaseRead, err := o.acquireRead(ctx)
	if err != nil {
		return nil, err
	}
	defer releaseRead()
	return o.requiredNodes()
}

func (o Observer) trafficDigestForObservation(ctx context.Context, app model.App, release model.AppRelease, weight int, policyAt *time.Time) (string, error) {
	releaseRead, err := o.acquireRead(ctx)
	if err != nil {
		return "", err
	}
	defer releaseRead()
	return o.expectedAppTrafficDigest(app, release, weight, policyAt)
}

func (o Observer) ObserveOnce(ctx context.Context, app model.App, release model.AppRelease, weight int, since time.Time) (Observation, error) {
	return o.observeWait(ctx, app, release, weight, since, &safeRolloutEdgeWait{groups: map[string]string{}})
}

func (o Observer) observeWait(ctx context.Context, app model.App, release model.AppRelease, weight int, since time.Time, wait *safeRolloutEdgeWait) (Observation, error) {
	observation := Observation{WaitingNodes: []string{}, Summary: map[string]any{"release_id": release.ID, "app_id": app.ID, "target_candidate_weight": weight}}
	enrolled, err := originbinding.SelectApplication(o.OriginDirectTargets, app.TenantID, app.ID)
	if err != nil {
		return observation, fmt.Errorf("invalid origin dispatch enrollment")
	}
	requireDispatch := enrolled && weight == 0
	if requireDispatch && len(o.OriginDispatchProofKey) < 32 {
		return observation, fmt.Errorf("origin dispatch proof authentication is not configured")
	}
	var policyAt time.Time
	digest, err := o.trafficDigestForObservation(ctx, app, release, weight, &policyAt)
	if err != nil {
		return observation, err
	}
	if requireDispatch && policyAt.IsZero() {
		return observation, fmt.Errorf("origin dispatch policy has no publication boundary")
	}
	if requireDispatch && o.ExpectedOriginDispatch == nil {
		return observation, fmt.Errorf("verified origin VIP publication reader is not configured")
	}
	dispatchSince := policyAt
	if release.PromotedAt != nil && release.PromotedAt.After(dispatchSince) {
		dispatchSince = *release.PromotedAt
	}
	if wait.trafficDigest == "" {
		wait.trafficDigest = digest
	}
	if digest != wait.trafficDigest {
		return observation, fmt.Errorf("app traffic target changed during edge confirmation")
	}
	observation.Summary["expected_app_traffic_digest"] = digest
	if requireDispatch {
		observation.Summary["origin_dispatch_required"] = true
		observation.Summary["origin_dispatch_since"] = dispatchSince
	}
	nodes, err := o.ReadRequiredNodes(ctx)
	if o.PublicationPending != nil && errors.Is(err, o.PublicationPending) {
		observation.RequiredNodes = len(wait.groups)
		observation.WaitingNodes = append(observation.WaitingNodes, "serving-publication")
		observation.Summary["serving_publication_pending"] = err.Error()
		return observation, nil
	}
	if err != nil {
		return observation, err
	}
	observation.ObservedNodes = len(nodes)
	current := make(map[string]model.EdgeNode, len(nodes))
	for _, node := range nodes {
		if node.ID == "" || node.EdgeGroupID == "" {
			return observation, fmt.Errorf("edge inventory identity is missing")
		}
		if _, duplicate := current[node.ID]; duplicate {
			return observation, fmt.Errorf("edge inventory identity is ambiguous")
		}
		current[node.ID] = node
		if _, expected := wait.groups[node.ID]; !expected && !node.Draining {
			wait.groups[node.ID] = node.EdgeGroupID
		}
	}
	ids := make([]string, 0, len(wait.groups))
	for id := range wait.groups {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	observation.RequiredNodes = len(ids)
	versions := map[string]struct{}{}
	proofs := make(map[string]routeprobe.Proof, len(ids))
	observedDigests := make(map[string]string, len(ids))
	inventoryVersions := make(map[string]string, len(ids))
	observedVersions := make(map[string]string, len(ids))
	dispatchIdentities := map[string]string{}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return observation, err
		}
		node, exists := current[id]
		inventoryVersions[id] = node.CaddyAppliedVersion
		reason := ""
		switch {
		case !exists:
			reason = "edge_missing"
		case node.EdgeGroupID != wait.groups[id]:
			reason = "edge_group_changed"
		case node.Draining:
			reason = "edge_draining"
		case !node.Healthy || node.Status != model.EdgeHealthHealthy:
			reason = "edge_unhealthy"
		case node.LastHeartbeatAt == nil || o.now().Sub(*node.LastHeartbeatAt) > 2*time.Minute:
			reason = "edge_heartbeat_stale"
		case node.LastHeartbeatAt.After(o.now().Add(5 * time.Second)):
			reason = "edge_heartbeat_future"
		default:
			_, reason = safeRolloutEdgeNodeBundleApplied(node, since)
			if reason == "" && (node.RouteBundleVersion == "" || node.CaddyAppliedVersion != node.RouteBundleVersion) {
				reason = "caddy_bundle_not_applied"
			}
		}
		if reason == "" {
			group := wait.groups[id]
			if requireDispatch {
				if _, ok := dispatchIdentities[group]; !ok {
					identity, err := o.ExpectedOriginDispatch(ctx, group, app, release, digest, o.now())
					if err != nil {
						return observation, err
					}
					dispatchIdentities[group] = identity
				}
			}
			started := o.now()
			probeCtx := ctx
			if requireDispatch {
				probeCtx = routeprobe.WithOriginDispatchAuthorization(ctx, o.OriginDispatchProofKey)
			}
			proof, probeErr := o.probeNode(probeCtx, app, node)
			observedDigests[id] = proof.AppTrafficDigest
			observedVersions[id] = proof.Version
			excluded := proof.State == routeproof.StateExcluded && proof.AppTrafficDigest == ""
			switch {
			case probeErr != nil:
				reason = "app_traffic_probe_failed"
			case !excluded && proof.AppTrafficDigest != digest:
				reason = "app_traffic_proof_mismatch"
			case proof.EdgeID != id || proof.GroupID != wait.groups[id]:
				reason = "app_traffic_identity_mismatch"
			case !safeRolloutProofPublicationAtLeast(proof.Version, node.RouteBundleVersion) || (excluded && proof.Version != node.CaddyAppliedVersion):
				reason = "app_traffic_bundle_mismatch"
			case (proof.State != "" && !excluded) || proof.CheckedAt.Before(started) || proof.CheckedAt.After(o.now()) || !proof.ValidUntil.After(o.now()):
				reason = "app_traffic_proof_stale"
			case requireDispatch && !excluded && proof.OriginDispatchCapability != "" && proof.OriginDispatchCapability != routeproof.OriginDispatchCapabilityReady:
				reason = "origin_vip_worker_capability_mismatch:" + proof.OriginDispatchCapability
			case requireDispatch && !excluded && (proof.OriginDispatch == nil || !proof.OriginDispatch.Valid(o.now(), dispatchSince)):
				reason = "origin_vip_dispatch_unconfirmed"
			case requireDispatch && !excluded && dispatchIdentities[group] == "":
				reason = "origin_vip_publication_pending"
			case requireDispatch && !excluded && proof.OriginDispatch.Identity != dispatchIdentities[group]:
				reason = "origin_vip_identity_mismatch"
			default:
				proofs[id] = proof
				versions[proof.Version] = struct{}{}
			}
		}
		if reason != "" {
			observation.WaitingNodes = append(observation.WaitingNodes, id+":"+reason)
		}
	}
	if err := ctx.Err(); err != nil {
		return observation, err
	}
	// Recheck desired traffic after the network calls; no ACK may be reused after
	// the policy or target upstream changed while evidence was being collected.
	var currentPolicyAt time.Time
	currentDigest, err := o.trafficDigestForObservation(ctx, app, release, weight, &currentPolicyAt)
	if err != nil {
		return observation, err
	}
	if currentDigest != digest || (requireDispatch && !currentPolicyAt.Equal(policyAt)) {
		return observation, fmt.Errorf("app traffic target changed during edge probes")
	}
	for group, expected := range dispatchIdentities {
		current, err := o.ExpectedOriginDispatch(ctx, group, app, release, digest, o.now())
		if err != nil {
			return observation, err
		}
		if current != expected {
			observation.WaitingNodes = append(observation.WaitingNodes, "origin_vip_publication_changed")
			return observation, nil
		}
	}
	// Confirm that the inventory used for this batch still describes serving
	// nodes. A topology change requires another complete observation batch.
	after, err := o.ReadRequiredNodes(ctx)
	if o.PublicationPending != nil && errors.Is(err, o.PublicationPending) {
		observation.RequiredNodes = len(wait.groups)
		observation.WaitingNodes = append(observation.WaitingNodes, "serving-publication")
		observation.Summary["serving_publication_pending"] = err.Error()
		return observation, nil
	}
	if err != nil {
		return observation, err
	}
	afterByID := make(map[string]model.EdgeNode, len(after))
	for _, node := range after {
		if node.ID == "" || node.EdgeGroupID == "" {
			return observation, fmt.Errorf("edge inventory identity is missing")
		}
		if _, duplicate := afterByID[node.ID]; duplicate {
			return observation, fmt.Errorf("edge inventory identity is ambiguous")
		}
		afterByID[node.ID] = node
		if _, expected := wait.groups[node.ID]; !expected && !node.Draining {
			wait.groups[node.ID] = node.EdgeGroupID
			observation.WaitingNodes = append(observation.WaitingNodes, node.ID+":edge_joined_during_probes")
		}
	}
	observation.RequiredNodes = len(wait.groups)
	for id, proof := range proofs {
		node, exists := afterByID[id]
		before := current[id]
		if !exists || node.EdgeGroupID != wait.groups[id] || node.Draining || !node.Healthy || node.Status != model.EdgeHealthHealthy ||
			!safeRolloutProofPublicationAtLeast(proof.Version, node.RouteBundleVersion) ||
			(proof.State == routeproof.StateExcluded && proof.Version != node.CaddyAppliedVersion) ||
			!safeRolloutProofPublicationAtLeast(node.RouteBundleVersion, before.RouteBundleVersion) ||
			node.CaddyAppliedVersion != node.RouteBundleVersion || node.PublicIPv4 != before.PublicIPv4 || node.PublicIPv6 != before.PublicIPv6 ||
			node.LastHeartbeatAt == nil || node.LastHeartbeatAt.Before(o.now().Add(-2*time.Minute)) || node.LastHeartbeatAt.After(o.now().Add(5*time.Second)) || node.CaddyLastError != "" || node.LastError != "" {
			delete(proofs, id)
			observation.WaitingNodes = append(observation.WaitingNodes, id+":edge_changed_during_probes")
		}
	}
	// Exclusion is fresh evidence that this Edge cannot forward the route, not
	// evidence of serving capacity. At least one Edge must prove the exact traffic.
	servingNodes, excludedNodes := 0, 0
	// A slow later probe must not make an earlier expired proof count as success.
	for _, id := range ids {
		if proof, ok := proofs[id]; ok {
			if proof.ValidUntil.After(o.now()) && (!requireDispatch || proof.State == routeproof.StateExcluded ||
				(proof.OriginDispatch != nil && proof.OriginDispatch.Valid(o.now(), dispatchSince))) {
				observation.ReadyNodes++
				if proof.State == routeproof.StateExcluded {
					excludedNodes++
				} else {
					servingNodes++
				}
			} else {
				observation.WaitingNodes = append(observation.WaitingNodes, id+":app_traffic_proof_expired")
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return observation, err
	}
	sort.Strings(observation.WaitingNodes)
	observation.Ready = servingNodes > 0 && observation.ReadyNodes == observation.RequiredNodes
	if observation.RequiredNodes == 0 {
		observation.Summary["reason"] = "no edge serving evidence available"
	}
	observation.ServingVersions = sortedStringSet(versions)
	observation.Summary["serving_nodes"] = servingNodes
	if requireDispatch && servingNodes > 0 {
		observation.Summary["origin_dispatch_identities"] = dispatchIdentities
	}
	observation.Summary["excluded_nodes"] = excludedNodes
	observation.Summary["observed_app_traffic_digests"] = observedDigests
	observation.Summary["inventory_applied_versions"] = inventoryVersions
	observation.Summary["observed_proof_versions"] = observedVersions
	observation.Summary["required_nodes"] = observation.RequiredNodes
	observation.Summary["ready_nodes"] = observation.ReadyNodes
	observation.Summary["waiting_nodes"] = observation.WaitingNodes
	observation.Summary["serving_versions"] = observation.ServingVersions
	return observation, nil
}

// The nonce-bound HTTPS app proof attests the exact locally applied index.
// A healthy inventory heartbeat can lag a newer group publication, even when
// the application's release/weight/upstream digest is unchanged. Never accept
// an older proof, a recovery epoch change, or unordered legacy versions.
func safeRolloutProofPublicationAtLeast(proofVersion, inventoryVersion string) bool {
	if proofVersion == inventoryVersion {
		return proofVersion != ""
	}
	proofSequence, proofEpoch, proofOK := safeRolloutGroupPublicationOrder(proofVersion)
	inventorySequence, inventoryEpoch, inventoryOK := safeRolloutGroupPublicationOrder(inventoryVersion)
	return proofOK && inventoryOK && proofEpoch == inventoryEpoch && proofSequence > inventorySequence
}

func safeRolloutGroupPublicationOrder(version string) (uint64, uint64, bool) {
	const prefix = "edgegroupbundle_"
	if !strings.HasPrefix(version, prefix) || len(version) <= len(prefix)+64 {
		return 0, 0, false
	}
	digest := version[len(prefix) : len(prefix)+64]
	for _, c := range digest {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return 0, 0, false
		}
	}
	suffix, ok := strings.CutPrefix(version[len(prefix)+64:], ".p")
	if !ok {
		return 0, 0, false
	}
	publication, recovery, ok := strings.Cut(suffix, ".r")
	if !ok {
		return 0, 0, false
	}
	sequence, sequenceErr := strconv.ParseUint(publication, 10, 64)
	epoch, epochErr := strconv.ParseUint(recovery, 10, 64)
	return sequence, epoch, sequenceErr == nil && epochErr == nil && sequence > 0 &&
		version == fmt.Sprintf("%s%s.p%d.r%d", prefix, digest, sequence, epoch)
}

func (o Observer) ExpectedAppTrafficDigest(app model.App, release model.AppRelease, targetCandidateWeight int) (string, error) {
	return o.expectedAppTrafficDigest(app, release, targetCandidateWeight, nil)
}

func (o Observer) expectedAppTrafficDigest(app model.App, release model.AppRelease, targetCandidateWeight int, policyAt *time.Time) (string, error) {
	if o.Traffic == nil {
		return "", fmt.Errorf("traffic policy store is not configured")
	}
	if app.Route == nil || strings.TrimSpace(app.Route.Hostname) == "" {
		return "", fmt.Errorf("safe rollout app route is missing")
	}
	policy, err := o.Traffic.GetAppTrafficPolicy(app.TenantID, true, app.ID)
	if err != nil {
		return "", fmt.Errorf("read app traffic policy for edge proof: %w", err)
	}
	if policy.AppID != app.ID || policy.TenantID != app.TenantID || release.AppID != app.ID || release.TenantID != app.TenantID {
		return "", fmt.Errorf("app traffic policy or target release owner differs")
	}
	if targetCandidateWeight > 0 && policy.Mode != model.AppTrafficModeCanary && policy.Mode != model.AppTrafficModeWeighted {
		return "", fmt.Errorf("app traffic policy mode does not allow candidate traffic")
	}
	if targetCandidateWeight == 0 && policy.Mode != model.AppTrafficModeSingle {
		return "", fmt.Errorf("app traffic policy mode does not identify a promoted stable")
	}
	if targetCandidateWeight < 0 || targetCandidateWeight > 100 || policy.CandidateWeight != targetCandidateWeight {
		return "", fmt.Errorf("app traffic policy candidate weight does not match rollout target")
	}
	if targetCandidateWeight > 0 && (policy.CandidateReleaseID != release.ID || policy.StableReleaseID == "" || policy.StableWeight+policy.CandidateWeight != 100) {
		return "", fmt.Errorf("app traffic policy release identities do not match candidate rollout")
	}
	if targetCandidateWeight == 0 && (policy.StableReleaseID != release.ID || policy.StableWeight != 100 || policy.CandidateReleaseID != "") {
		return "", fmt.Errorf("app traffic policy does not identify promoted stable release")
	}
	if policy.StickyHeader != "" || (policy.StickyCookie != "" && policy.StickyCookie != "Fugue-Release-Stickiness") {
		return "", fmt.Errorf("app traffic policy uses unsupported sticky semantics")
	}
	// Traffic proof uses current release identities and targets, not executable
	// configuration. Keep re-reading those facts on each observation.
	releases, err := o.Traffic.ListAppReleaseMetadata(model.AppReleaseFilter{TenantID: app.TenantID, AppID: app.ID, IncludeRetired: false, PlatformAdmin: true})
	if err != nil {
		return "", fmt.Errorf("read app releases for edge proof: %w", err)
	}
	byID := make(map[string]model.AppRelease, len(releases))
	for _, item := range releases {
		byID[item.ID] = item
	}
	target, ok := byID[release.ID]
	if !ok || target.UpstreamURL != release.UpstreamURL || target.RuntimeID != release.RuntimeID || firstNonEmptyString(target.ResolvedImageRef, target.SourceRef) != firstNonEmptyString(release.ResolvedImageRef, release.SourceRef) {
		return "", fmt.Errorf("app release target changed from rollout state")
	}
	upstreams := make([]model.EdgeRouteUpstream, 0, 2)
	for _, target := range []struct {
		id, role string
		weight   int
	}{{policy.StableReleaseID, model.AppReleaseRoleStable, policy.StableWeight}, {policy.CandidateReleaseID, model.AppReleaseRoleCandidate, policy.CandidateWeight}} {
		if target.weight <= 0 {
			continue
		}
		item, ok := byID[target.id]
		if !ok || item.AppID != app.ID || item.TenantID != app.TenantID || strings.TrimSpace(item.UpstreamURL) == "" {
			return "", fmt.Errorf("app traffic policy references an unavailable release")
		}
		upstreams = append(upstreams, model.EdgeRouteUpstream{Role: target.role, ReleaseID: item.ID, Weight: target.weight, UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService, UpstreamScope: model.EdgeRouteUpstreamScopeLocalService, UpstreamURL: item.UpstreamURL, ServicePort: app.Route.ServicePort, RuntimeID: item.RuntimeID, DeploymentGeneration: firstNonEmptyString(item.ResolvedImageRef, item.SourceRef)})
	}
	route := model.EdgeRouteBinding{Hostname: app.Route.Hostname, PathPrefix: app.Route.PathPrefix, AppID: app.ID, TenantID: app.TenantID, Upstreams: upstreams}
	digest, err := routeproof.AppTrafficDigest(route)
	if err != nil {
		return "", fmt.Errorf("build expected app traffic proof: %w", err)
	}
	if policyAt != nil {
		*policyAt = policy.UpdatedAt
	}
	return digest, nil
}

func (o Observer) probeNode(ctx context.Context, app model.App, node model.EdgeNode) (routeprobe.Proof, error) {
	if app.Route == nil {
		return routeprobe.Proof{}, fmt.Errorf("safe rollout app route is missing")
	}
	address := strings.TrimSpace(node.PublicIPv4)
	if address == "" {
		address = strings.TrimSpace(node.PublicIPv6)
	}
	if address == "" {
		return routeprobe.Proof{}, fmt.Errorf("edge node has no public probe address")
	}
	probe := o.Probe
	if probe == nil {
		probe = routeprobe.Probe
	}
	proof, err := probe(ctx, app.Route.Hostname, model.NormalizeAppRoutePathPrefix(app.Route.PathPrefix), address, "", 5*time.Second)
	if err == nil {
		if proof.State != "" {
			return routeprobe.Proof{}, fmt.Errorf("unexpected active route proof state")
		}
		return proof, nil
	}
	if ctx.Err() != nil {
		return proof, err
	}
	// A hostname may deliberately exclude an otherwise healthy physical Edge.
	// Never infer this from failure or inventory: require a new authenticated,
	// nonce-bound exclusion proof from that Edge's applied route publication.
	proof, err = probe(ctx, app.Route.Hostname, model.NormalizeAppRoutePathPrefix(app.Route.PathPrefix), address, routeproof.StateExcluded, 5*time.Second)
	if err == nil && proof.State != routeproof.StateExcluded {
		return routeprobe.Proof{}, fmt.Errorf("expected explicit route exclusion proof")
	}
	return proof, err
}

func safeRolloutEdgeNodeBundleApplied(node model.EdgeNode, since time.Time) (bool, string) {
	version := firstNonEmptyString(strings.TrimSpace(node.RouteBundleVersion), strings.TrimSpace(node.ServingGeneration), strings.TrimSpace(node.CaddyAppliedVersion))
	if version == "" {
		return false, "missing_route_generation"
	}
	if strings.TrimSpace(node.CaddyLastError) != "" || strings.TrimSpace(node.LastError) != "" {
		return false, "edge_reports_error"
	}
	if strings.TrimSpace(node.ServingGeneration) != "" &&
		strings.TrimSpace(node.LKGGeneration) != "" &&
		strings.TrimSpace(node.RouteBundleVersion) != "" &&
		strings.TrimSpace(node.ServingGeneration) == strings.TrimSpace(node.LKGGeneration) &&
		!safeRolloutEdgePublicationMatchesServingGeneration(node) {
		return false, "serving_lkg"
	}
	if !since.IsZero() && node.LastHeartbeatAt != nil && node.LastHeartbeatAt.UTC().Before(since.UTC()) {
		return false, "heartbeat_before_promotion"
	}
	return true, ""
}

func safeRolloutEdgePublicationMatchesServingGeneration(node model.EdgeNode) bool {
	version := strings.TrimSpace(node.RouteBundleVersion)
	generation := strings.TrimSpace(node.ServingGeneration)
	if version == generation {
		return true
	}
	// Group authority publications identify both the content generation and
	// the publication/recovery sequence. Edge serving/LKG status reports only
	// the content generation. Accept that representation only when the proxy
	// confirms the exact publication and its suffix has the canonical format
	// emitted by edgecontrol.groupPublicationVersion.
	if generation == "" || strings.TrimSpace(node.CaddyAppliedVersion) != version {
		return false
	}
	suffix, ok := strings.CutPrefix(version, generation+".p")
	if !ok {
		return false
	}
	publication, recovery, ok := strings.Cut(suffix, ".r")
	if !ok {
		return false
	}
	sequence, sequenceErr := strconv.ParseUint(publication, 10, 64)
	epoch, epochErr := strconv.ParseUint(recovery, 10, 64)
	return sequenceErr == nil && epochErr == nil && sequence > 0 &&
		version == fmt.Sprintf("%s.p%d.r%d", generation, sequence, epoch)
}

func (o Observer) sleep(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	if o.Sleep != nil {
		return o.Sleep(ctx, delay)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (o Observer) now() time.Time {
	if o.Now != nil {
		return o.Now().UTC()
	}
	return time.Now().UTC()
}

func sortedStringSet(values map[string]struct{}) []string {
	out := make([]string, 0, len(values))
	for value := range values {
		if strings.TrimSpace(value) != "" {
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}

func firstNonEmptyString(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}
