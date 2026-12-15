package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"reflect"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/releaseguardian"
	"fugue/internal/routeprobe"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"
)

func startNodeWorkerCanaries(ctx context.Context, store *releaseguardian.AuthorityStore, client kubernetes.Interface, namespace string, probes []candidateCanaryProbe) {
	for _, probe := range probes {
		go func(probe candidateCanaryProbe) {
			ticker := time.NewTicker(probe.Interval)
			defer ticker.Stop()
			for {
				if err := probeNodeWorkerClaim(ctx, store, client, namespace, probe); err != nil && ctx.Err() == nil {
					logCandidateCanaryError(probe.GroupID, err)
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}(probe)
	}
}

func probeNodeWorkerClaim(ctx context.Context, store *releaseguardian.AuthorityStore, client kubernetes.Interface, namespace string, probe candidateCanaryProbe) error {
	setup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	fence, found, err := store.LoadNodeWorker(setup, probe.GroupID)
	if err != nil || !found || fence.PlanDigest == "" {
		return err
	}
	plan, found, err := store.RequireNodeWorkerPlan(setup, fence)
	if err != nil || !found || plan.ProbeProtocol != releaseguardian.NodeWorkerProbeIndependent {
		return err
	}
	j := fence.Journal
	cutoff := j.CreatedAt.Add(5 * time.Minute)
	if time.Until(cutoff) < 45*time.Second {
		return nil
	}
	pub, err := releaseguardian.CandidateCanaryPublicKey(probe.SigningMaterial)
	if err != nil {
		return err
	}
	verifier := releaseguardian.CandidateCanaryVerifier{KeyID: probe.KeyID, Key: pub}
	// A prior process opening and arming a connection is irreversible for
	// this attempt. On restart never open a substitute for that socket.
	_, armed, err := store.ReadNodeWorkerCanaryEvidence(setup, fence, verifier, true)
	if err != nil || armed {
		return err
	}
	pods := client.CoreV1().Pods(namespace)
	list, err := pods.List(setup, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", j.Recipient.Node).String(),
		LabelSelector: "fugue.io/edge-group-id=" + j.Recipient.Group,
		Limit:         nodeWorkerListLimit,
	})
	if err != nil || list.Continue != "" {
		return errors.Join(errors.New("independent node Worker probe cannot find the pinned Front"), err)
	}
	var front *corev1.Pod
	for i := range list.Items {
		if string(list.Items[i].UID) == j.Recipient.PodUID {
			front = &list.Items[i]
			break
		}
	}
	if front == nil || front.Spec.NodeName != j.Recipient.Node || front.Labels["fugue.io/edge-node"] != j.Recipient.Node {
		return errors.New("independent node Worker probe lacks the requested Front")
	}
	process, err := repairPodProcess(*front, namespace, "edge-front")
	addr, ipErr := netip.ParseAddr(front.Status.HostIP)
	if err != nil || ipErr != nil {
		return errors.Join(errors.New("independent node Worker probe lacks the running Front address"), err, ipErr)
	}
	if err := verifyWorkerIngress(j, front.Status.HostIP); err != nil {
		return err
	}
	addr = addr.Unmap()
	observation, stop := context.WithDeadline(ctx, cutoff)
	defer stop()
	observe := func() (nodeWorkerFrontHealth, error) {
		var state nodeWorkerFrontHealth
		check, cancel := context.WithTimeout(observation, 5*time.Second)
		defer cancel()
		current, err := pods.Get(check, front.Name, metav1.GetOptions{})
		if err != nil {
			return state, err
		}
		got, err := repairPodProcess(*current, namespace, "edge-front")
		if err != nil || got != process || current.UID != front.UID || current.Spec.NodeName != j.Recipient.Node ||
			current.Status.PodIP != front.Status.PodIP || current.Status.HostIP != front.Status.HostIP ||
			current.Labels["fugue.io/edge-node"] != j.Recipient.Node || current.Labels["fugue.io/edge-group-id"] != j.Recipient.Group {
			return state, errors.Join(errors.New("independent node Worker probe lost the Front incarnation"), err)
		}
		err = readAuthorityRuntimeJSON(check, repairHealthEndpoint(front.Status.PodIP, frontHealthPort, "/healthz"), &state)
		return state, err
	}
	facts := func(sessions ...*routeprobe.HeldTLS) ([]releaseguardian.NodeWorkerConnection, error) {
		raw, err := readNodeWorkerConnectionInventory(observation, front.Status.PodIP)
		inventory, ok := decodeNodeWorkerConnectionInventory(raw)
		if err != nil || !ok {
			return nil, errors.Join(errors.New("independent node Worker probe lacks complete Front connection inventory"), err)
		}
		refs := make([]releaseguardian.NodeWorkerConnection, 0, len(sessions))
		for _, s := range sessions {
			ref, err := nodeWorkerConnectionAtSource(inventory, j.Recipient.PodUID, s.Source(), addr, time.Now().UTC())
			if err != nil {
				return nil, err
			}
			refs = append(refs, ref)
		}
		return refs, nil
	}
	public := netip.AddrPortFrom(addr, 443)
	dial := func(address netip.AddrPort) (*routeprobe.HeldTLS, error) {
		return routeprobe.OpenHeldTLS(observation, address, probe.Host, candidateTLSRootCAs)
	}
	return witnessNodeWorkerCutover(observation, store, fence, probe, public, cutoff, observe, facts, dial)
}

// This session belongs to the independent observer and survives the submitter.
// Its transport and live Front readers are chosen by probeNodeWorkerClaim.
func witnessNodeWorkerCutover(observation context.Context, store *releaseguardian.AuthorityStore, fence releaseguardian.NodeWorkerFence,
	probe candidateCanaryProbe, public netip.AddrPort, cutoff time.Time,
	observe func() (nodeWorkerFrontHealth, error),
	facts func(...*routeprobe.HeldTLS) ([]releaseguardian.NodeWorkerConnection, error),
	dial func(netip.AddrPort) (*routeprobe.HeldTLS, error),
) error {
	j, addr := fence.Journal, public.Addr()
	// Leave a full reconciliation interval for informer or ticker recovery.
	prepared, err := store.PreparedWorkerPublication(observation, fence, time.Now().Add(nodeWorkerReconcileInterval))
	if err != nil || prepared == "" {
		return err
	}
	serve := func(socket *routeprobe.HeldTLS) error {
		return socket.Serving(observation, probe.Path, probe.ExpectedBodyDigest)
	}
	proof := func(socket *routeprobe.HeldTLS) (routeprobe.Proof, error) {
		r, err := socket.ActiveProof(observation, probe.Path, j.Recipient.Node, j.Recipient.Group)
		return nodeWorkerPublicationIdentity(r), err
	}
	oldAddr := netip.AddrPortFrom(addr, j.PredecessorHTTPSPort()).String()
	newAddr := netip.AddrPortFrom(addr, j.CandidateHTTPSPort()).String()
	state, err := observe()
	if err != nil || !frontRepairLiveMatches(state.observedFront, j.Expected) || state.Target != oldAddr {
		return errors.Join(errors.New("independent node Worker probe cannot prove the exact predecessor"), err)
	}
	retained, err := dial(public)
	if err != nil {
		return err
	}
	defer retained.Close()
	reference, err := proof(retained)
	if err != nil {
		return err
	}
	publicationDigest, err := nodeWorkerPublicationDigest(reference)
	if err != nil {
		return err
	}
	if publicationDigest != prepared {
		return errors.New("public Worker no longer serves the prepared route publication")
	}
	if err := serve(retained); err != nil {
		return err
	}
	refs, err := facts(retained)
	if err != nil || refs[0].Slot != j.Expected.ActiveSlot || refs[0].Target != oldAddr {
		return errors.Join(errors.New("independent node Worker probe did not open on the old slot"), err)
	}
	held := refs[0]
	opened := time.Now().UTC()
	state, err = observe()
	if err != nil || !frontRepairLiveMatches(state.observedFront, j.Expected) || state.Target != oldAddr {
		return errors.Join(errors.New("independent node Worker predecessor changed while opening the arm"), err)
	}
	// Re-read after opening the socket. An immutable arm cannot be
	// replaced if the preparation changed while checking the Front.
	current, err := store.PreparedWorkerPublication(observation, fence, time.Now().Add(nodeWorkerReconcileInterval))
	if err != nil || current != publicationDigest {
		return errors.Join(errors.New("Worker preparation changed before independent arm"), err)
	}
	deadline := opened.Add(150 * time.Second)
	if deadline.After(cutoff) {
		deadline = cutoff
	}
	evidence := releaseguardian.NodeWorkerCanaryEvidence{
		KeyID: probe.KeyID, Group: j.Recipient.Group, FenceUID: string(fence.UID),
		PlanDigest: fence.PlanDigest, JournalDigest: j.Digest, RouteDigest: reference.Digest,
		RoutePublicationProofDigest: publicationDigest,
	}
	armEvidence := evidence
	armEvidence.Arm = &releaseguardian.NodeWorkerArm{Schema: releaseguardian.NodeWorkerArmSchema, JournalDigest: j.Digest, Held: held, OpenedAt: opened, Deadline: deadline}
	if err := publishNodeWorkerCanary(observation, store, fence, armEvidence, probe.SigningMaterial); err != nil {
		return err
	}
	for time.Now().Before(deadline) {
		if err := serve(retained); err != nil {
			return err
		}
		refs, err := facts(retained)
		if err != nil || !held.Same(refs[0]) {
			return errors.Join(errors.New("independent node Worker probe lost the armed socket"), err)
		}
		state, err := observe()
		if err != nil {
			return err
		}
		if frontRepairLiveMatches(state.observedFront, j.Expected) && state.Target == oldAddr {
			if err := waitNodeWorkerCanary(observation); err != nil {
				return err
			}
			continue
		}
		if !nodeWorkerCanaryOnCandidate(state, j, newAddr) {
			return errors.New("independent node Worker probe saw an unexpected Front selection")
		}
		// Standby route proofs can take time to converge. A fresh public
		// or probe socket can be retried, but never the retained socket.
		witnessed, err := func() (bool, error) {
			fresh, err := dial(public)
			if err != nil {
				return false, nil
			}
			defer fresh.Close()
			aux, err := dial(netip.AddrPortFrom(addr, nodeWorkerProbePort))
			if err != nil {
				return false, nil
			}
			defer aux.Close()
			first, err1 := proof(fresh)
			second, err2 := proof(aux)
			last, err3 := proof(fresh)
			if err1 != nil || err2 != nil || err3 != nil {
				return false, nil
			}
			// The signed arm pins the predecessor publication. After selection
			// only the new Worker can attest it. Asking the retired listener for
			// active authority would close the very connection we must preserve.
			if !reflect.DeepEqual(first, reference) || !reflect.DeepEqual(first, second) || !reflect.DeepEqual(first, last) {
				return false, errors.New("independent node Worker route publication changed after arm")
			}
			if err := serve(retained); err != nil {
				return false, err
			}
			if serve(fresh) != nil || serve(aux) != nil {
				return false, nil
			}
			refs, err := facts(retained, fresh, aux)
			if err != nil || !held.Same(refs[0]) || refs[1].ID == refs[2].ID || refs[1].ID == held.ID || refs[2].ID == held.ID ||
				refs[1].Slot != j.Candidate.Slot || refs[2].Slot != j.Candidate.Slot || refs[1].Target != newAddr || refs[2].Target != newAddr {
				return false, errors.Join(errors.New("independent node Worker probe lacks three distinct bound TLS sockets"), err)
			}
			current, err := observe()
			if err != nil || !nodeWorkerCanaryOnCandidate(current, j, newAddr) {
				return false, errors.Join(errors.New("independent node Worker selection changed while witnessing the cutover"), err)
			}
			if time.Now().After(deadline) {
				return false, errors.New("independent node Worker witness expired before publication")
			}
			evidence.Witness = &releaseguardian.NodeWorkerWitness{Schema: releaseguardian.NodeWorkerWitnessSchema,
				JournalDigest: j.Digest, Held: held, Fresh: refs[1], ProbeFresh: &refs[2], ObservedAt: time.Now().UTC()}
			if err := publishNodeWorkerCanary(observation, store, fence, evidence, probe.SigningMaterial); err != nil {
				return false, err
			}
			// Keep all three bound sockets alive until Guardian has actually
			// checked live inventory and recorded its own cutover result.
			for time.Now().Before(deadline) {
				result, found, err := store.ReadNodeWorkerResult(observation, j)
				if err != nil {
					return true, err
				}
				if found {
					if result.Outcome != "verified" || result.Witness == nil || !result.Witness.Held.Same(held) ||
						!result.Witness.Fresh.Same(refs[1]) || result.Witness.ProbeFresh == nil || !result.Witness.ProbeFresh.Same(refs[2]) {
						return true, errors.New("Guardian did not verify the independent cutover evidence")
					}
					return true, nil
				}
				for _, s := range []*routeprobe.HeldTLS{retained, fresh, aux} {
					if err := serve(s); err != nil {
						return true, err
					}
				}
				if err := waitNodeWorkerCanary(observation); err != nil {
					return true, err
				}
			}
			return true, errors.New("Guardian did not acknowledge independent evidence before the cutover deadline")
		}()
		if err != nil || witnessed {
			return err
		}
		if err := waitNodeWorkerCanary(observation); err != nil {
			return err
		}
	}
	return errors.New("independent node Worker probe did not witness cutover before the arm expired")
}

func nodeWorkerPublicationIdentity(p routeprobe.Proof) routeprobe.Proof {
	// Each socket validates its own lease and dispatch observation. Neither
	// observation time identifies the signed publication.
	p.CheckedAt, p.ValidUntil = time.Time{}, time.Time{}
	p.OriginDispatch = nil
	return p
}

func nodeWorkerPublicationDigest(p routeprobe.Proof) (string, error) {
	if p.Digest == "" || p.Version == "" || p.TrafficRelease == nil {
		return "", errors.New("node Worker did not prove an active route publication")
	}
	wire, err := json.Marshal(nodeWorkerPublicationIdentity(p))
	if err != nil {
		return "", err
	}
	return shaDigest(wire), nil
}

func nodeWorkerCanaryOnCandidate(state nodeWorkerFrontHealth, j edgegroupfront.NodeWorkerJournal, target string) bool {
	c := j.Candidate
	return state.Status == "ok" && state.RouteAuthority == edgegroupfront.ActivationAuthority &&
		state.Target == target && state.Generation == j.Expected.Generation+1 && state.ActiveSlot == c.Slot &&
		state.BundleGeneration == c.BundleGeneration && state.WorkerSourceCommit == c.WorkerSourceCommit && state.WorkerImageDigest == c.WorkerImageDigest
}

func publishNodeWorkerCanary(ctx context.Context, store *releaseguardian.AuthorityStore, fence releaseguardian.NodeWorkerFence, evidence releaseguardian.NodeWorkerCanaryEvidence, material []byte) error {
	sealed, err := releaseguardian.SignNodeWorkerCanaryEvidence(evidence, fence, material)
	if err != nil {
		return err
	}
	submit, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	return store.CreateNodeWorkerCanaryEvidence(submit, fence, sealed)
}

func waitNodeWorkerCanary(ctx context.Context) error {
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
