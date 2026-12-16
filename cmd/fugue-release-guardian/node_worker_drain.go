package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/releaseguardian"
)

// Observe without a lease until either the exact drain is due or the
// Front has actually finished. Both writes require a fresh serving proof.
func (a *frontAuthorityActivator) observeRetainedDrain(ctx context.Context, store *releaseguardian.AuthorityStore) (handled bool, change string, resultErr error) {
	group := a.config.GroupID
	d, cursor, err := store.NextRetainedDrain(ctx, group, a.drainCursor)
	a.drainCursor = cursor
	if err != nil || d == nil {
		return err != nil, "", err
	}
	var metrics nodeWorkerDrainMetrics
	var r nodeWorkerRuntime
	if !d.Recorded() {
		r, err = a.observeNodeWorkerRuntime(ctx, d.Journal, true, true)
		if err != nil {
			return true, "", err
		}
		metrics, err = observeNodeWorkerDrain(ctx, repairHealthEndpoint(r.front.Status.PodIP, frontHealthPort, "/metrics"), d.Grant)
		if err != nil || !metrics.matched {
			return true, "", err
		}
		if !metrics.completed && !metrics.due(*d, a.now()) {
			return true, "", nil
		}
	}
	lease, err := a.acquireLease(ctx)
	if err != nil {
		return true, "", err
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		resultErr = errors.Join(resultErr, lease.release(cleanup))
	}()
	if _, active, err := store.LoadNodeWorker(ctx, group); err != nil || active {
		return true, "", err
	}
	if err := store.RequireNoActivatedTransition(ctx, group); err != nil {
		return true, "", err
	}
	if !d.Recorded() {
		if metrics.natural && !metrics.completed {
			if err := a.checkGracefulPredecessor(ctx, *d, r, metrics.remaining); err != nil {
				return true, "", err
			}
		}
		if err := a.proveNodeWorkerDrainServing(ctx, d.Journal, d.Result.Activation, r, false); err != nil {
			return true, "", err
		}
		if !metrics.completed {
			// Consume a natural-only migration request before dispatch. A lost
			// reply or a restarted controller must never trigger another reload.
			authorized := a.now().UTC()
			if err := store.RenewRetainedDrain(ctx, *d, authorized); err != nil {
				return true, "", err
			}
			if metrics.natural {
				return true, "requested_graceful_drain", a.requestGracefulDrain(ctx, *d, r, authorized)
			}
			return true, "authorized_retained_deadline", nil
		}
	}
	if err := store.CompleteRetainedDrain(ctx, *d, metrics.forced, a.now()); err != nil {
		return true, "", err
	}
	return true, "completed_retained_drain", nil
}

func (a *frontAuthorityActivator) refreshNodeWorkerDrain(ctx context.Context, store *releaseguardian.AuthorityStore,
	fence releaseguardian.NodeWorkerFence, result releaseguardian.NodeWorkerResult) (bool, error) {
	j := fence.Journal
	if _, found, err := store.ReadNodeWorkerFrontDrain(ctx, j, result); err != nil || found {
		return found, err
	}
	r, err := a.observeNodeWorkerRuntime(ctx, j, true, true)
	if err != nil {
		return false, err
	}
	if err := a.proveNodeWorkerDrainServing(ctx, j, result.Activation, r, false); err != nil {
		return false, err
	}
	grant, err := store.ProjectNodeWorkerDrain(ctx, fence, a.now())
	if err != nil {
		return false, err
	}
	return a.recordCompletedNodeWorkerFrontDrain(ctx, store, fence, r, grant)
}

func (a *frontAuthorityActivator) recordCompletedNodeWorkerFrontDrain(ctx context.Context, store *releaseguardian.AuthorityStore,
	fence releaseguardian.NodeWorkerFence, r nodeWorkerRuntime, grant edgegroupfront.WorkerDrainGrant) (bool, error) {
	metrics, err := observeNodeWorkerDrain(ctx, repairHealthEndpoint(r.front.Status.PodIP, frontHealthPort, "/metrics"), grant)
	if err != nil || !metrics.completed {
		return false, err
	}
	j := fence.Journal
	if err := a.requireSameNodeWorkerRuntime(ctx, j, grant.Serving, r, true); err != nil {
		return false, err
	}
	return true, store.RecordNodeWorkerFrontDrain(ctx, fence, grant, metrics.forced, a.now())
}

func (a *frontAuthorityActivator) proveNodeWorkerDrainServing(ctx context.Context, j edgegroupfront.NodeWorkerJournal,
	state edgegroupfront.ActivationState, r nodeWorkerRuntime, excluded bool) error {
	if r.probe.UID == "" {
		return errors.New("bounded Worker drain lost the pinned probe transport")
	}
	if err := a.verifyLocalWorkerServing(ctx, j, r.next, j.Candidate.BundleGeneration); err != nil {
		return err
	}
	// New TLS handshakes through both declared listeners. The same physical
	// Front and exact selected Worker binding are verified independently.
	for _, port := range []int{443, int(r.probe.Spec.Ports[0].Port)} {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		status, payload, err := requestPublicRoute(ctx, canaryProbe{
			Address: net.JoinHostPort(r.front.Status.HostIP, strconv.Itoa(port)), Host: a.config.RouteHost, Path: a.config.RoutePath,
		})
		cancel()
		if err != nil || status != http.StatusOK || shaDigest(payload) != a.config.RouteBodyDigest {
			return errors.Join(fmt.Errorf("bounded Worker drain lost serving health on ingress port %d", port), err)
		}
	}
	fresh, err := a.observeNodeWorkerRuntimeWithRetirement(ctx, j, true, true, excluded)
	if err != nil || !r.sameBinding(fresh, true) {
		return errors.Join(errors.New("bounded Worker drain physical binding changed"), err)
	}
	selected, err := a.readNodeWorkerSelection(ctx, j, fresh)
	if err != nil || selected != state {
		return errors.Join(errors.New("bounded Worker drain serving pointer changed"), err)
	}
	return nil
}

type nodeWorkerDrainMetrics struct {
	matched, natural, completed bool
	remaining, forced           uint64
}

func (m nodeWorkerDrainMetrics) due(d releaseguardian.RetainedDrain, now time.Time) bool {
	if !m.matched || m.completed || m.remaining == 0 || m.forced != 0 ||
		now.Before(d.Grant.Deadline) || !now.After(d.Grant.HealthyAt) {
		return false
	}
	return !m.natural || gracefulDrainRequested(d)
}

func observeNodeWorkerDrain(ctx context.Context, addr string, grant edgegroupfront.WorkerDrainGrant) (nodeWorkerDrainMetrics, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr, nil)
	if err != nil {
		return nodeWorkerDrainMetrics{}, err
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	reply, err := client.Do(req)
	if err != nil {
		return nodeWorkerDrainMetrics{}, err
	}
	defer reply.Body.Close()
	const limit = 1 << 20
	body, err := io.ReadAll(io.LimitReader(reply.Body, limit+1))
	if err != nil || len(body) > limit || reply.StatusCode != http.StatusOK {
		return nodeWorkerDrainMetrics{}, errors.Join(errors.New("invalid Front Worker drain metrics response"), err)
	}
	return parseNodeWorkerDrainMetrics(body, grant), nil
}

// A missing or stale projection is normal during handoff. It must never
// be interpreted as either permission to close or proof of completion.
func parseNodeWorkerDrainMetrics(body []byte, grant edgegroupfront.WorkerDrainGrant) nodeWorkerDrainMetrics {
	var unknown nodeWorkerDrainMetrics
	values := map[string]uint64{}
	scan := bufio.NewScanner(bytes.NewReader(body))
	for scan.Scan() {
		line, ok := strings.CutPrefix(scan.Text(), "fugue_edge_front_worker_drain_")
		if !ok {
			continue
		}
		key, value, _ := strings.Cut(line, " ")
		switch key {
		case "capability", "natural", "last_generation", "last_deadline_seconds", "last_remaining", "last_forced", "last_completed":
		default:
			continue
		}
		n, err := strconv.ParseUint(value, 10, 64)
		if _, duplicate := values[key]; duplicate || err != nil || strconv.FormatUint(n, 10) != value {
			return unknown
		}
		values[key] = n
	}
	natural, hasMode := values["natural"]
	if hasMode && natural != 1 {
		return unknown
	}
	delete(values, "natural")
	if scan.Err() != nil || len(values) != 6 || values["capability"] != 1 ||
		values["last_generation"] != grant.Serving.Generation ||
		values["last_deadline_seconds"] != uint64(grant.Deadline.Unix()) ||
		values["last_completed"] > 1 || (values["last_completed"] == 1 && values["last_remaining"] != 0) ||
		(hasMode && values["last_forced"] != 0) {
		return unknown
	}
	return nodeWorkerDrainMetrics{matched: true, natural: hasMode, completed: values["last_completed"] == 1,
		remaining: values["last_remaining"], forced: values["last_forced"]}
}
