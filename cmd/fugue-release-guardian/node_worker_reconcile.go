package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/releaseguardian"
	"fugue/internal/routeprobe"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var errNodeWorkerWriteUnknown = errors.New("node Worker native write result is unknown; retain the lease until expiry")

// An existing installation may have durable node-local outcomes predating
// the named index. Populate it under the same lease as normal finalization.
func (a *frontAuthorityActivator) ensureNodeWorkerIndex(parent context.Context, store *releaseguardian.AuthorityStore) (resultErr error) {
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	group := a.config.GroupID
	if found, err := store.HasNodeWorkerIndex(ctx, group); found || err != nil {
		return err
	}
	lease, err := a.acquireLease(ctx)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		resultErr = errors.Join(resultErr, lease.release(cleanup))
	}()
	if err := store.RequireNoActivatedTransition(ctx, group); err != nil {
		return err
	}
	if _, active, err := store.LoadNodeWorker(ctx, group); err != nil || active {
		return err // an active journal indexes its terminal result before release
	}
	return store.EnsureNodeWorkerIndex(ctx, group)
}

// Reconcile only a journal that the release lane has already authorized. A
// Kubernetes event alone cannot create a journal or arm a public cutover.
func (a *frontAuthorityActivator) reconcileNodeWorker(ctx context.Context, store *releaseguardian.AuthorityStore) (handled bool, change string, resultErr error) {
	ctx, cancel := context.WithTimeout(ctx, 35*time.Second)
	defer cancel()
	group := a.config.GroupID
	fence, found, err := store.LoadNodeWorker(ctx, group)
	if err != nil {
		return true, "", err
	}
	if !found {
		return a.observeRetainedDrain(ctx, store)
	}
	j := fence.Journal
	lease, err := a.acquireLease(ctx)
	if err != nil {
		return true, "", err
	}
	defer func() {
		if !errors.Is(resultErr, errNodeWorkerWriteUnknown) {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer stop()
			resultErr = errors.Join(resultErr, lease.release(cleanup))
		}
	}()
	current, found, err := store.LoadNodeWorker(ctx, group)
	if err != nil || !found || current != fence {
		return true, "", errors.Join(errors.New("node Worker transaction was replaced before reconciliation"), err)
	}
	if err := store.RequireNoActivatedTransition(ctx, group); err != nil {
		return true, "", err
	}
	if result, exists, err := store.ReadNodeWorkerResult(ctx, j); err != nil {
		return true, "", err
	} else if exists {
		if result.DrainStart != nil {
			finished, err := a.reconcileNodeWorkerDrain(ctx, store, fence, result)
			if err != nil {
				return true, "", err
			}
			if !finished {
				plan, _, err := store.RequireNodeWorkerPlan(ctx, fence)
				if err != nil || plan.ProbeProtocol != releaseguardian.NodeWorkerProbeIndependent {
					return true, "", err
				}
				if err := store.RetainNodeWorker(ctx, fence); err != nil {
					return true, "", err
				}
				return true, "retained_drain_on_node", nil
			}
		}
		if err := store.FinalizeNodeWorker(ctx, fence); err != nil {
			return true, "", err
		}
		return true, "released_terminal_fence", nil
	}
	plan, planned, err := store.RequireNodeWorkerPlan(ctx, fence)
	if err != nil {
		return true, "", err
	}
	independent := planned && plan.ProbeProtocol == releaseguardian.NodeWorkerProbeIndependent
	var arm releaseguardian.NodeWorkerArm
	var signedArm releaseguardian.NodeWorkerCanaryEvidence
	var armed bool
	if independent {
		signedArm, armed, err = store.ReadNodeWorkerCanaryEvidence(ctx, fence, a.nodeWorkerCanary, true)
		if err == nil && armed {
			arm = *signedArm.Arm
			err = arm.Validate(j, a.now())
		}
	} else {
		arm, armed, err = store.ReadNodeWorkerArm(ctx, j, a.now())
	}
	if err != nil {
		return true, "", err
	}
	cutoff := j.CreatedAt.Add(5 * time.Minute)
	if !independent && !armed && a.now().Before(cutoff) {
		// The original submitter can lose the reply after the fence was
		// created, or Guardian can stop before projecting it. Resume the
		// same immutable projection under the lease; this does not arm it.
		return true, "", store.EnsureNodeWorkerProjection(ctx, fence)
	}
	// To recover a failed cutover, observe the original Worker even when
	// the candidate failed its readiness or has disappeared.
	runtime, err := a.observeNodeWorkerRuntime(ctx, j, false, false)
	if err != nil {
		return true, "", err
	}
	state, err := a.readNodeWorkerSelection(ctx, j, runtime)
	if err != nil {
		return true, "", err
	}
	now := a.now().UTC()
	switch j.Progress(state) {
	case edgegroupfront.NodeWorkerPending:
		if (!armed && !now.Before(cutoff)) || (armed && !now.Before(arm.Deadline)) {
			return true, "expired_without_cutover", store.RecordNodeWorkerResult(ctx, fence, state, "expired_without_cutover", nil)
		}
		if err := store.EnsureNodeWorkerProjection(ctx, fence); err != nil {
			return true, "", err
		}
		if !armed {
			return true, "", a.prepareOrActivateNodeWorker(ctx, store, lease, fence, state, nil, plan, "")
		}
		return true, "", a.prepareOrActivateNodeWorker(ctx, store, lease, fence, state, &arm, plan, signedArm.RoutePublicationProofDigest)
	case edgegroupfront.NodeWorkerActivated:
		if !armed {
			return true, "", errors.New("node Worker activation has no surviving authorization; preserve the mutation fence")
		}
		var witness releaseguardian.NodeWorkerWitness
		var available bool
		var witnessErr error
		if independent {
			var evidence releaseguardian.NodeWorkerCanaryEvidence
			evidence, available, witnessErr = store.ReadNodeWorkerCanaryEvidence(ctx, fence, a.nodeWorkerCanary, false)
			if witnessErr == nil && available {
				witness = *evidence.Witness
				witnessErr = evidence.ValidateCutover(fence, signedArm, state, now)
			}
		} else {
			witness, available, witnessErr = store.ReadNodeWorkerWitness(ctx, j)
		}
		if witnessErr == nil && available {
			witnessErr = a.verifyNodeWorkerWitness(ctx, store, j, arm, witness, state, independent)
			if independent && witnessErr == nil && !a.now().Before(arm.Deadline) {
				witnessErr = errors.New("independent node Worker witness expired during live validation")
			}
			if witnessErr == nil {
				if j.ProbeServiceUID != "" {
					return true, "verified_drain_start", store.RecordNodeWorkerDrainStart(ctx, fence, state, witness, a.now())
				}
				return true, "verified", store.RecordNodeWorkerResult(ctx, fence, state, "verified", &witness)
			}
		}
		candidateStillRunning := runtime.next.pod.UID != "" &&
			edgegroupfront.NodeWorkerProcessDigest(runtime.next.edgeID, runtime.next.caddyID) == j.CandidateProcess
		if now.Before(arm.Deadline) && candidateStillRunning {
			return true, "", witnessErr
		}
		if err := a.verifyLocalWorkerServing(ctx, j, runtime.prior, j.Expected.BundleGeneration); err != nil {
			return true, "", errors.Join(errors.New("node Worker verification failed but the retained listener cannot safely resume"), err)
		}
		if err := a.requireSameNodeWorkerRuntime(ctx, j, state, runtime, false); err != nil {
			return true, "", err
		}
		if err := store.EnsureNodeWorkerProjection(ctx, fence); err != nil {
			return true, "", err
		}
		return true, "rollback_requested", a.nativeNodeWorkerWrite(ctx, lease, fence, runtime, "rollback", time.Time{}, nil)
	case edgegroupfront.NodeWorkerReverted:
		runtime, err := a.observeNodeWorkerRuntime(ctx, j, false, true)
		if err != nil {
			return true, "", err
		}
		if err := a.verifyLocalWorkerServing(ctx, j, runtime.prior, j.Expected.BundleGeneration); err != nil {
			return true, "", err
		}
		return true, "reverted", store.RecordNodeWorkerResult(ctx, fence, state, "reverted", nil)
	default:
		return true, "", edgegroupfront.ErrActivationCASConflict
	}
}

func (a *frontAuthorityActivator) prepareOrActivateNodeWorker(ctx context.Context, store *releaseguardian.AuthorityStore, lease *heldAuthorityLease,
	fence releaseguardian.NodeWorkerFence, state edgegroupfront.ActivationState, arm *releaseguardian.NodeWorkerArm,
	plan releaseguardian.NodeWorkerPlan, armedPublication string) error {
	j := fence.Journal
	independent := plan.ProbeProtocol == releaseguardian.NodeWorkerProbeIndependent
	deadline := j.CreatedAt.Add(5 * time.Minute)
	if arm != nil {
		deadline = arm.Deadline
	} else if !independent {
		return errors.New("legacy Worker preparation requires a retained connection")
	}
	// An independent arm seals the existing preparation. Re-running prepare
	// would reopen a window after the original receipt expired. The Front
	// validates the exact on-disk receipt again in the guarded commit.
	sealed := independent && arm != nil
	if sealed {
		prepared, err := store.PreparedWorkerPublication(ctx, fence, a.now())
		if err != nil {
			return err
		}
		if err := verifyWorkerPreparation(prepared, armedPublication); err != nil {
			return err
		}
	}
	runtime, err := a.observeNodeWorkerRuntime(ctx, j, true, true)
	if err != nil {
		return err
	}
	if err := a.requireNodeWorkerPlan(ctx, store, fence, runtime); err != nil {
		return err
	}
	if err := a.requireWorkerRetirementPreflight(ctx, j, runtime); err != nil {
		return err
	}
	if arm != nil && (arm.Held.Target != runtime.prior.target || !a.nodeWorkerConnectionsLive(ctx, runtime, arm.Held)) {
		return errors.New("release job's original TLS connection is no longer present on the retained listener")
	}
	if err := store.VerifyNodeWorkerArtifact(ctx, j, runtime.next.pod, runtime.independentFront(independent)); err != nil {
		return err
	}
	if err := a.requireSameNodeWorkerRuntime(ctx, j, state, runtime, true); err != nil {
		return err
	}
	var prep edgegroupfront.PublicationPreparation
	if !sealed {
		if err := a.nativeNodeWorkerWrite(ctx, lease, fence, runtime, "prepare", deadline, &prep); err != nil {
			return err
		}
		if prep.CreatedAt.Before(j.CreatedAt) || !prep.Matches(state, j.Candidate.Slot, j.Candidate.WorkerSourceCommit, a.now().UTC()) ||
			prep.WorkerImageDigest != j.Candidate.WorkerImageDigest || prep.BundleGeneration != j.Candidate.BundleGeneration {
			return errors.New("node Worker preparation receipt did not match the exact signed publication and candidate")
		}
	}
	var current string
	if independent {
		current, err = a.nodeWorkerPublication(ctx, j, runtime)
		if err != nil {
			return err
		}
	} else {
		if err := a.verifyLocalWorkerServing(ctx, j, runtime.prior, j.Expected.BundleGeneration); err != nil {
			return fmt.Errorf("retained Worker cannot serve before cutover: %w", err)
		}
		if err := a.verifyLocalWorkerServing(ctx, j, runtime.next, j.Candidate.BundleGeneration); err != nil {
			return fmt.Errorf("candidate Worker has not proved its signed publication and TLS canary: %w", err)
		}
	}
	if err := a.requireNodeWorkerPlan(ctx, store, fence, runtime); err != nil {
		return err
	}
	if err := a.requireSameNodeWorkerRuntime(ctx, j, state, runtime, true); err != nil {
		return err
	}
	if independent {
		if arm == nil {
			return store.PublishWorkerPreparation(ctx, fence, current, prep.ExpiresAt)
		}
		prepared, err := store.PreparedWorkerPublication(ctx, fence, a.now())
		if err != nil {
			return err
		}
		if err := verifyArmedPublication(prepared, current, armedPublication); err != nil {
			return err
		}
	}
	if !a.nodeWorkerConnectionsLive(ctx, runtime, arm.Held) {
		return errors.New("original TLS connection disappeared before node Worker cutover")
	}
	return a.nativeNodeWorkerWrite(ctx, lease, fence, runtime, "commit", arm.Deadline, nil)
}

func (a *frontAuthorityActivator) nodeWorkerPublication(ctx context.Context, j edgegroupfront.NodeWorkerJournal, runtime nodeWorkerRuntime) (string, error) {
	// Both TLS reads are independent. Observe them in the same interval
	// to minimize skew during a signed publication refresh.
	var prior routeprobe.Proof
	var priorErr error
	var reads sync.WaitGroup
	reads.Go(func() {
		prior, priorErr = a.readLocalWorkerActiveProof(ctx, j, runtime.prior, j.Expected.BundleGeneration)
	})
	next, nextErr := a.readLocalWorkerActiveProof(ctx, j, runtime.next, j.Candidate.BundleGeneration)
	reads.Wait()
	if priorErr != nil {
		return "", fmt.Errorf("retained Worker publication: %w", priorErr)
	}
	if nextErr != nil {
		return "", fmt.Errorf("candidate Worker publication: %w", nextErr)
	}
	return matchingWorkerPublication(prior, next)
}

var (
	errPreparationUnavailable = errors.New("independent Worker preparation is absent or expired")
	errPreparationReplaced    = errors.New("independent Worker preparation does not match the signed arm")
	errPublicationChanged     = errors.New("live route publication changed after the independent arm")
)

func verifyWorkerPreparation(prepared, armed string) error {
	if prepared == "" {
		return errPreparationUnavailable
	}
	if !exactSHA256Digest(armed) || prepared != armed {
		return errPreparationReplaced
	}
	return nil
}

func verifyArmedPublication(prepared, current, armed string) error {
	if err := verifyWorkerPreparation(prepared, armed); err != nil {
		return err
	}
	if current != armed {
		return errPublicationChanged
	}
	return nil
}

func matchingWorkerPublication(prior, next routeprobe.Proof) (string, error) {
	before, err := nodeWorkerPublicationDigest(prior)
	if err != nil {
		return "", err
	}
	after, err := nodeWorkerPublicationDigest(next)
	if err != nil {
		return "", err
	}
	if before != after {
		return "", errors.New("retained and candidate Workers serve different route publications")
	}
	return before, nil
}

func (a *frontAuthorityActivator) readLocalWorkerActiveProof(ctx context.Context, j edgegroupfront.NodeWorkerJournal, worker nodeWorkerProcess, bundle string) (routeprobe.Proof, error) {
	if err := a.verifyWorkerHealth(ctx, j, worker, bundle); err != nil {
		return routeprobe.Proof{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	socket, err := routeprobe.OpenWorkerTLS(ctx, worker.probe, a.config.RouteHost, candidateTLSRootCAs)
	if err != nil {
		return routeprobe.Proof{}, err
	}
	defer socket.Close()
	if err := socket.Serving(ctx, a.config.RoutePath, a.config.RouteBodyDigest); err != nil {
		return routeprobe.Proof{}, err
	}
	return socket.ActiveProof(ctx, a.config.RoutePath, j.Recipient.Node, j.Recipient.Group)
}

func (a *frontAuthorityActivator) checkNodeWorkerProjection(ctx context.Context, j edgegroupfront.NodeWorkerJournal, runtime nodeWorkerRuntime) error {
	wire, err := json.Marshal(j)
	if err != nil {
		return err
	}
	digest, err := edgegroupfront.ProjectedJournalDigest(wire)
	if err != nil {
		return err
	}
	raw, execErr := a.executor.Exec(ctx, a.config.Namespace, runtime.front.Name, "edge-front", frontActivationCASBinary, "--worker-journal")
	var projected edgegroupfront.NativeProjection
	if execErr != nil || decodeStrictJSON(raw, &projected) != nil || projected.Recipient != j.Recipient || projected.Digest != digest {
		return errors.Join(errors.New("exact Front process has not mounted the current node Worker journal"), execErr)
	}
	return nil
}

func (a *frontAuthorityActivator) readNodeWorkerSelection(ctx context.Context, j edgegroupfront.NodeWorkerJournal, runtime nodeWorkerRuntime) (edgegroupfront.ActivationState, error) {
	raw, err := a.executor.Exec(ctx, a.config.Namespace, runtime.front.Name, "edge-front", "cat", edgegroupfront.NativeStatePath)
	var s edgegroupfront.ActivationState
	if err != nil || decodeStrictJSON(raw, &s) != nil || j.Progress(s) == edgegroupfront.NodeWorkerConflict {
		return s, errors.Join(errors.New("node Worker Front activation is invalid"), err)
	}
	var live nodeWorkerFrontHealth
	if err := readAuthorityRuntimeJSON(ctx, repairHealthEndpoint(runtime.front.Status.PodIP, frontHealthPort, "/healthz"), &live); err != nil ||
		!frontRepairLiveMatches(live.observedFront, s) {
		return s, errors.Join(errors.New("public Front does not match the durable node activation"), err)
	}
	target := runtime.prior.target
	if j.Progress(s) == edgegroupfront.NodeWorkerActivated {
		// Derive from the exact Front host even if its selected Worker
		// replica is gone. Never dial an address from the health response.
		target = net.JoinHostPort(runtime.front.Status.HostIP, strconv.Itoa(int(j.CandidateHTTPSPort())))
	}
	if live.Target != target {
		return s, errors.New("public Front did not select the journal's exact physical listener")
	}
	return s, nil
}

func (a *frontAuthorityActivator) requireSameNodeWorkerRuntime(ctx context.Context, j edgegroupfront.NodeWorkerJournal, state edgegroupfront.ActivationState,
	runtime nodeWorkerRuntime, needCandidate bool) error {
	fresh, err := a.observeNodeWorkerRuntime(ctx, j, needCandidate, needCandidate)
	if err != nil || !runtime.sameBinding(fresh, needCandidate) {
		return errors.Join(errors.New("node Worker physical binding changed during observation"), err)
	}
	check, err := a.readNodeWorkerSelection(ctx, j, fresh)
	if err != nil || check != state {
		return errors.Join(errors.New("node Worker serving pointer drifted before the operation"), err)
	}
	return nil
}

func (a *frontAuthorityActivator) verifyWorkerHealth(ctx context.Context, j edgegroupfront.NodeWorkerJournal, worker nodeWorkerProcess, bundle string) error {
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var h authorityWorkerHealth
	if err := readAuthorityRuntimeJSON(probeCtx, repairHealthEndpoint(worker.probe.Addr().String(), workerHealthPort, "/healthz"), &h); err != nil ||
		!preparedWorkerPublicationReady(h, releaseguardian.FrontAuthorityTarget{GroupID: j.Recipient.Group, FrontBundleGeneration: bundle}) ||
		h.CaddyLastError != "" || h.StaleCache == nil || *h.StaleCache || h.MaxStaleExceeded || !a.now().Add(10*time.Second).Before(h.BundleValidUntil) {
		return errors.Join(errors.New("Caddy did not apply a fresh signed route publication"), err)
	}
	return nil
}

func (a *frontAuthorityActivator) verifyLocalWorkerServing(ctx context.Context, j edgegroupfront.NodeWorkerJournal, worker nodeWorkerProcess, bundle string) error {
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := a.verifyWorkerHealth(probeCtx, j, worker, bundle); err != nil {
		return err
	}
	code, payload, _, err := requestCandidateRoute(probeCtx, worker.probe.String(), a.config.RouteHost, a.config.RoutePath)
	if err != nil || code != http.StatusOK || shaDigest(payload) != a.config.RouteBodyDigest {
		return errors.Join(errors.New("exact Worker listener did not pass the established TLS route canary"), err)
	}
	return nil
}

func (a *frontAuthorityActivator) verifyNodeWorkerWitness(ctx context.Context, store *releaseguardian.AuthorityStore, j edgegroupfront.NodeWorkerJournal,
	arm releaseguardian.NodeWorkerArm, witness releaseguardian.NodeWorkerWitness, state edgegroupfront.ActivationState, independent bool) error {
	if err := witness.Validate(j, arm, state, a.now().UTC()); err != nil {
		return err
	}
	r, err := a.observeNodeWorkerRuntime(ctx, j, true, true)
	if err != nil {
		return err
	}
	refs := []releaseguardian.NodeWorkerConnection{witness.Held, witness.Fresh}
	if witness.ProbeFresh != nil {
		refs = append(refs, *witness.ProbeFresh)
	}
	if witness.Held.Target != r.prior.target || witness.Fresh.Target != r.next.target ||
		!a.nodeWorkerConnectionsLive(ctx, r, refs...) {
		return errors.New("required live TLS connections were not observed on their expected physical Workers")
	}
	if err := store.VerifyNodeWorkerArtifact(ctx, j, r.next.pod, r.independentFront(independent)); err != nil {
		return err
	}
	if err := a.verifyLocalWorkerServing(ctx, j, r.next, j.Candidate.BundleGeneration); err != nil {
		return err
	}
	return a.requireSameNodeWorkerRuntime(ctx, j, state, r, true)
}

func (a *frontAuthorityActivator) nativeNodeWorkerWrite(ctx context.Context, lease *heldAuthorityLease, fence releaseguardian.NodeWorkerFence,
	runtime nodeWorkerRuntime, op string, until time.Time, receipt any) error {
	j := fence.Journal
	if err := a.checkNodeWorkerProjection(ctx, j, runtime); err != nil {
		return err
	}
	object, err := lease.client.CoordinationV1().Leases(lease.namespace).Get(ctx, lease.name, metav1.GetOptions{})
	if err != nil || string(object.UID) != lease.uid || object.ResourceVersion != lease.rv || valueOrEmpty(object.Spec.HolderIdentity) != lease.holder ||
		object.Spec.RenewTime == nil || object.Spec.LeaseDurationSeconds == nil {
		return errors.Join(errors.New("node Worker lost its exact group mutation Lease"), err)
	}
	now := a.now().UTC()
	deadline := now.Add(10 * time.Second)
	fencedAt := object.Spec.RenewTime.Time.Add(time.Duration(*object.Spec.LeaseDurationSeconds)*time.Second - 2*time.Second)
	if fencedAt.Before(deadline) {
		deadline = fencedAt
	}
	if !until.IsZero() && until.Before(deadline) {
		deadline = until
	}
	if !now.Add(time.Second).Before(deadline) {
		return errors.New("node Worker has no guarded write window left")
	}
	args, err := json.Marshal(edgegroupfront.NodeWorkerWrite{
		Schema: edgegroupfront.NodeWorkerWriteSchema, Recipient: j.Recipient, JournalDigest: j.Digest, Operation: op, ExpiresAt: deadline,
	})
	if err != nil {
		return err
	}
	writeCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	raw, err := a.executor.Exec(writeCtx, a.config.Namespace, runtime.front.Name, "edge-front", frontActivationCASBinary,
		"--node-worker-advance", base64.RawURLEncoding.EncodeToString(args))
	if err != nil {
		return errors.Join(errNodeWorkerWriteUnknown, err)
	}
	if receipt != nil {
		return decodeStrictJSON(raw, receipt)
	}
	var activated edgegroupfront.ActivationReceipt
	want := edgegroupfront.NodeWorkerActivated
	if op == "rollback" {
		want = edgegroupfront.NodeWorkerReverted
	}
	if err := decodeStrictJSON(raw, &activated); err != nil || activated.Schema != edgegroupfront.ActivationReceiptSchemaV1 ||
		activated.GroupID != j.Recipient.Group || j.Progress(activated.Current) != want {
		return errors.Join(errNodeWorkerWriteUnknown, err)
	}
	return nil
}

func (a *frontAuthorityActivator) nodeWorkerConnectionsLive(ctx context.Context, runtime nodeWorkerRuntime, refs ...releaseguardian.NodeWorkerConnection) bool {
	body, err := readNodeWorkerConnectionInventory(ctx, runtime.front.Status.PodIP)
	return err == nil && nodeWorkerConnectionInventoryMatches(body, string(runtime.front.UID), refs)
}

func readNodeWorkerConnectionInventory(ctx context.Context, podIP string) ([]byte, error) {
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	path := repairHealthEndpoint(podIP, frontHealthPort, "/edge/tcp-connections")
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := nodeWorkerInventoryClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	const limit = 4 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(body) > limit || resp.StatusCode != http.StatusOK {
		return nil, errors.Join(errors.New("Front connection inventory is unavailable or oversized"), err)
	}
	return body, nil
}

var nodeWorkerInventoryClient = &http.Client{
	Transport:     &http.Transport{MaxIdleConns: 32, IdleConnTimeout: 30 * time.Second},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

type nodeWorkerConnectionEntry struct {
	ID        string    `json:"id"`
	Protocol  string    `json:"protocol"`
	StartedAt time.Time `json:"started_at"`
	Slot      string    `json:"slot"`
	Target    string    `json:"target"`
	Source    string    `json:"downstream_remote"`
}

func (e nodeWorkerConnectionEntry) fact(uid string) releaseguardian.NodeWorkerConnection {
	return releaseguardian.NodeWorkerConnection{FrontUID: uid, ID: e.ID, StartedAt: e.StartedAt, Slot: e.Slot, Target: e.Target}
}

func decodeNodeWorkerConnectionInventory(raw []byte) ([]nodeWorkerConnectionEntry, bool) {
	var view struct {
		Count  *int                        `json:"count"`
		Active []nodeWorkerConnectionEntry `json:"active"`
	}
	ok := json.Unmarshal(raw, &view) == nil && view.Count != nil && *view.Count == len(view.Active) && len(view.Active) <= 16_384
	return view.Active, ok
}

func nodeWorkerConnectionInventoryMatches(raw []byte, uid string, refs []releaseguardian.NodeWorkerConnection) bool {
	active, ok := decodeNodeWorkerConnectionInventory(raw)
	if len(refs) == 0 || len(refs) > 3 || !ok {
		return false
	}
	seen := make(map[string]bool, len(refs))
	for _, ref := range refs {
		if seen[ref.ID] {
			return false
		}
		seen[ref.ID] = true
		matches := 0
		for _, c := range active {
			if c.Protocol == "https" && c.fact(uid).Same(ref) {
				matches++
			}
		}
		if matches != 1 {
			return false
		}
	}
	return true
}
