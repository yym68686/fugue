package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/releaseguardian"
	"k8s.io/client-go/kubernetes"
)

// The release job uses stdin inside the running Guardian container. The
// command accepts no kubeconfig, authority endpoint, pod command or alternate
// state file from the input. Claiming alone cannot arm traffic.
func runNodeWorkerClaim(args []string, in io.Reader, out io.Writer) error {
	if (len(args) != 0 && len(args) != 2 && len(args) != 3) || os.Getenv("FUGUE_RELEASE_GUARDIAN_ROLE") != "guardian" ||
		os.Getenv("FUGUE_RELEASE_GUARDIAN_MODE") != string(releaseguardian.ModeWrite) ||
		os.Getenv("FUGUE_RELEASE_GUARDIAN_POD_UID") == "" || in == nil || out == nil {
		return errors.New("node Worker claim requires the normal write Guardian and one canonical stdin journal")
	}
	var commit, declaration string
	independent := len(args) == 3
	if len(args) >= 2 {
		commit, declaration = args[0], args[1]
		if commit == "" || !releaseguardian.ValidNodeWorkerSubmission(commit, declaration) {
			return errors.New("node Worker claim has an invalid release submission identity")
		}
	}
	if independent && args[2] != releaseguardian.NodeWorkerProbeIndependent {
		return errors.New("unknown node Worker evidence protocol")
	}
	raw, err := readClaimStdin(in)
	if err != nil {
		return err
	}
	j, err := edgegroupfront.ReadNodeWorkerJournal(raw)
	if err != nil {
		return err
	}
	targets, err := parseTargets(os.Getenv("FUGUE_RELEASE_GUARDIAN_TARGETS"))
	if err != nil || len(targets) == 0 {
		return errors.Join(errors.New("release Guardian has no configured namespace"), err)
	}
	ns := targets[0].Namespace
	for _, target := range targets {
		if ns != target.Namespace {
			return errors.New("node Worker claim cannot span namespaces")
		}
	}
	config, err := loadKubeConfig()
	if err != nil {
		return err
	}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return err
	}
	store, err := releaseguardian.NewAuthorityStore(client, ns)
	if err != nil {
		return err
	}
	runtime, err := newAuthorityRuntimeWithActivators(store, client, config, ns,
		os.Getenv("FUGUE_RELEASE_GUARDIAN_AUTHORITY_GROUPS"), os.Getenv("FUGUE_RELEASE_GUARDIAN_AUTHORITY_ACTIVATORS"))
	if err != nil {
		return err
	}
	if runtime == nil || runtime.fronts[j.Recipient.Group] == nil {
		return errors.New("node Worker claim is not for an enrolled authority group")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	if independent {
		status, err := readIndependentNodeWorkerClaim(ctx, store, j, commit, declaration)
		if err != nil {
			return err
		}
		if status.Journal != nil && status.Phase != "reserved" {
			return json.NewEncoder(out).Encode(status)
		}
	}
	// The journal digest is a content-addressed operation ID. A retry may
	// have missed the claim reply or may arrive after archival. Return what
	// is already durable; do not verify a new predecessor or reopen it.
	status, err := store.ReadNodeWorkerStatus(ctx, j.Recipient.Group, j.Digest)
	if err != nil {
		return err
	}
	submissionMatches := func(status releaseguardian.NodeWorkerStatus) bool {
		return status.Plan != nil && status.Plan.SourceCommit == commit && status.Plan.DeclarationDigest == declaration &&
			(status.Plan.ProbeProtocol == releaseguardian.NodeWorkerProbeIndependent) == independent
	}
	if status.Journal != nil {
		if commit != "" && !submissionMatches(status) {
			return errors.New("existing node Worker claim binds another submission")
		}
		return json.NewEncoder(out).Encode(status)
	}
	// Enrollment is deliberately off until the specific canary and
	// participation gate have been qualified. Never downgrade an already
	// claimed independent operation: query/reconcile stays available.
	if independent && os.Getenv("FUGUE_RELEASE_GUARDIAN_NODE_WORKER_INDEPENDENT") != "true" {
		return errors.New("independent node Worker submission is not enrolled on this Guardian")
	}
	component, err := store.FindNodeWorkerComponent(ctx, targets, j.Recipient.Group)
	if err != nil {
		return err
	}
	_, err = runtime.fronts[j.Recipient.Group].claimNodeWorker(ctx, store, component, os.Getenv("FUGUE_RELEASE_GUARDIAN_POD_UID"), j, commit, declaration, independent)
	if err != nil {
		// Another submitter could have won between the lookup and acquiring
		// the component and group leases. Recover only this exact journal.
		status, readErr := store.ReadNodeWorkerStatus(ctx, j.Recipient.Group, j.Digest)
		if independent {
			status, readErr = readIndependentNodeWorkerClaim(ctx, store, j, commit, declaration)
		}
		if readErr == nil && status.Journal != nil && (commit == "" || submissionMatches(status)) {
			return json.NewEncoder(out).Encode(status)
		}
		return errors.Join(err, readErr)
	}
	status, err = store.ReadNodeWorkerStatus(ctx, j.Recipient.Group, j.Digest)
	if err != nil || status.Journal == nil || status.Plan == nil {
		return errors.Join(errors.New("node Worker plan and claim readback unavailable"), err)
	}
	return json.NewEncoder(out).Encode(status)
}

func readIndependentNodeWorkerClaim(ctx context.Context, store *releaseguardian.AuthorityStore, j edgegroupfront.NodeWorkerJournal, commit, declaration string) (releaseguardian.NodeWorkerStatus, error) {
	status, err := store.ReadNodeWorkerSubmissionStatus(ctx, j.Recipient.Group, commit, declaration)
	if err == nil && status.Journal != nil && status.Journal.Digest != j.Digest {
		return status, errors.New("node Worker claim conflicts with the journal already bound to this release submission")
	}
	return status, err
}

// Seal emits canonical wire data for the release job so it can retain the
// journal digest before requesting a claim. It does not read Kubernetes or
// grant authority. node-worker-claim still proves the exact live binding.
func runNodeWorkerSeal(args []string, in io.Reader, out io.Writer) error {
	if len(args) != 0 || in == nil || out == nil {
		return errors.New("node-worker-seal requires one unsigned stdin journal")
	}
	raw, err := readClaimStdin(in)
	if err != nil {
		return err
	}
	var j edgegroupfront.NodeWorkerJournal
	if err := decodeStrictJSON(raw, &j); err != nil || j.Digest != "" {
		return errors.Join(errors.New("node Worker input must be an unsigned journal"), err)
	}
	sealed, err := j.Seal()
	if err != nil {
		return err
	}
	// The claim command requires this exact object, without a trailing newline.
	canonical, err := json.Marshal(sealed)
	if err != nil {
		return err
	}
	_, err = out.Write(canonical)
	return err
}

// The independent witness reads Front state directly. Only Progress interprets
// a generation, activation or rollback as belonging to this sealed journal.
func runNodeWorkerProgress(args []string, in io.Reader, out io.Writer) error {
	if len(args) != 0 || in == nil || out == nil {
		return errors.New("node-worker-progress requires one journal and activation on stdin")
	}
	raw, err := readClaimStdin(in)
	if err != nil {
		return err
	}
	var observation struct {
		Journal edgegroupfront.NodeWorkerJournal `json:"journal"`
		State   edgegroupfront.ActivationState   `json:"activation"`
	}
	if err := decodeStrictJSON(raw, &observation); err != nil {
		return err
	}
	phase := observation.Journal.Progress(observation.State)
	if phase == edgegroupfront.NodeWorkerConflict {
		return errors.New("public Front durable activation changed outside this journal")
	}
	_, err = io.WriteString(out, string(phase))
	return err
}

func readClaimStdin(in io.Reader) ([]byte, error) {
	const limit = 16 << 10
	raw, err := io.ReadAll(io.LimitReader(in, limit+1))
	if err != nil || len(raw) > limit {
		return nil, errors.Join(errors.New("node Worker claim input is unreadable or oversized"), err)
	}
	return raw, nil
}

func waitNodeWorkerComponent(ctx context.Context, recent func() bool, wait, interval time.Duration,
	acquire func() (releaseguardian.NodeWorkerComponentHold, error)) (releaseguardian.NodeWorkerComponentHold, error) {
	deadline := time.Now().Add(wait)
	for {
		if err := ctx.Err(); err != nil {
			return releaseguardian.NodeWorkerComponentHold{}, err
		}
		if !recent() {
			return releaseguardian.NodeWorkerComponentHold{}, errors.New("new node Worker journal was not made from recent observations")
		}
		hold, err := acquire()
		if !errors.Is(err, releaseguardian.ErrNodeWorkerComponentBusy) {
			return hold, err
		}
		left := time.Until(deadline)
		if left <= 0 {
			return hold, err
		}
		timer := time.NewTimer(min(interval, left))
		select {
		case <-ctx.Done():
			timer.Stop()
			return hold, errors.Join(err, ctx.Err())
		case <-timer.C:
		}
	}
}

func (a *frontAuthorityActivator) claimNodeWorker(ctx context.Context, store *releaseguardian.AuthorityStore,
	component releaseguardian.NodeWorkerComponent, podUID string, j edgegroupfront.NodeWorkerJournal, commit, declaration string, independent bool) (fence releaseguardian.NodeWorkerFence, resultErr error) {
	// Ordinary slot-template writes hold this component Lease, then take the
	// group Lease for Front activation. Keep the same order. After the
	// immutable journal is claimed, ordinary writers see it under their lock.
	componentHold, err := waitNodeWorkerComponent(ctx, func() bool {
		now := a.now().UTC()
		return !j.CreatedAt.After(now) && j.CreatedAt.Add(2*time.Minute).After(now)
	}, 10*time.Second, time.Second, func() (releaseguardian.NodeWorkerComponentHold, error) {
		return releaseguardian.AcquireNodeWorkerComponent(ctx, a.client, component, podUID, j.Digest, a.now().UTC())
	})
	if err != nil {
		return fence, err
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		resultErr = errors.Join(resultErr, componentHold.Release(cleanup, a.now()))
	}()
	lease, err := a.acquireLease(ctx)
	if err != nil {
		return fence, err
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		resultErr = errors.Join(resultErr, lease.release(cleanup))
	}()
	r, err := a.observeNodeWorkerRuntime(ctx, j, true, true)
	if err != nil {
		return fence, err
	}
	if err := a.requireWorkerRetirementPreflight(ctx, j, r); err != nil {
		return fence, err
	}
	raw, execErr := a.executor.Exec(ctx, a.config.Namespace, r.front.Name, "edge-front", frontActivationCASBinary, "--worker-recipient")
	var id edgegroupfront.NativeRecipient
	if execErr != nil || decodeStrictJSON(raw, &id) != nil || id != j.Recipient {
		return fence, errors.Join(errors.New("new node Worker journal lacks the exact running Front recipient"), execErr)
	}
	state, err := a.readNodeWorkerSelection(ctx, j, r)
	if err != nil || j.Progress(state) != edgegroupfront.NodeWorkerPending {
		return fence, errors.Join(errors.New("node Worker serving pointer is not the exact observed predecessor"), err)
	}
	if _, alreadyFinished, err := store.ReadNodeWorkerResult(ctx, j); err != nil || alreadyFinished {
		return fence, errors.Join(errors.New("node Worker journal was already finalized"), err)
	}
	if err := store.VerifyNodeWorkerClaimArtifact(ctx, j, r.next.pod, component, r.independentFront(independent)); err != nil {
		return fence, err
	}
	if err := a.requireSameNodeWorkerRuntime(ctx, j, state, r, true); err != nil {
		return fence, err
	}
	plan, err := a.buildNodeWorkerPlan(ctx, j, r, commit, declaration)
	if err != nil {
		return fence, err
	}
	if independent {
		if err := verifyWorkerIngress(j, r.front.Status.HostIP); err != nil {
			return fence, err
		}
		if plan.Scope != releaseguardian.NodeWorkerScopeLocal || !j.FixedTransport || j.ProbeServiceUID == "" || len(a.nodeWorkerCanary.Key) != 32 {
			return fence, errors.New("independent node Worker handoff requires a pinned local plan, probe ingress and canary verification key")
		}
		plan.ProbeProtocol = releaseguardian.NodeWorkerProbeIndependent
		if err := store.ReserveNodeWorkerSubmission(ctx, j, commit, declaration); err != nil {
			return fence, err
		}
	}
	fence, err = store.ClaimPlannedNodeWorker(ctx, j, plan)
	if err != nil {
		return fence, err
	}
	return fence, store.EnsureNodeWorkerProjection(ctx, fence)
}
