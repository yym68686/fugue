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

// A retained drain has no write authority on the Front. Read the existing
// grant without renewing it. Only quiet completion needs the group lease.
func (a *frontAuthorityActivator) observeRetainedDrain(ctx context.Context, store *releaseguardian.AuthorityStore) (handled bool, change string, resultErr error) {
	group := a.config.GroupID
	d, cursor, err := store.NextRetainedDrain(ctx, group, a.drainCursor)
	a.drainCursor = cursor
	if err != nil || d == nil {
		return err != nil, "", err
	}
	var forced uint64
	var r nodeWorkerRuntime
	if !d.Recorded() {
		r, err = a.observeNodeWorkerRuntime(ctx, d.Journal, true, true)
		if err != nil {
			return true, "", err
		}
		var done bool
		forced, done, err = observeNodeWorkerDrain(ctx, repairHealthEndpoint(r.front.Status.PodIP, frontHealthPort, "/metrics"), d.Grant)
		if err != nil || !done {
			return true, "", err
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
		if err := a.proveNodeWorkerDrainServing(ctx, d.Journal, d.Result.Activation, r, false); err != nil {
			return true, "", err
		}
	}
	if err := store.CompleteRetainedDrain(ctx, *d, forced, a.now()); err != nil {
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
	forced, done, err := observeNodeWorkerDrain(ctx, repairHealthEndpoint(r.front.Status.PodIP, frontHealthPort, "/metrics"), grant)
	if err != nil || !done {
		return false, err
	}
	j := fence.Journal
	if err := a.requireSameNodeWorkerRuntime(ctx, j, grant.Serving, r, true); err != nil {
		return false, err
	}
	return true, store.RecordNodeWorkerFrontDrain(ctx, fence, grant, forced, a.now())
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

func observeNodeWorkerDrain(ctx context.Context, addr string, grant edgegroupfront.WorkerDrainGrant) (uint64, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr, nil)
	if err != nil {
		return 0, false, err
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	reply, err := client.Do(req)
	if err != nil {
		return 0, false, err
	}
	defer reply.Body.Close()
	const limit = 1 << 20
	body, err := io.ReadAll(io.LimitReader(reply.Body, limit+1))
	if err != nil || len(body) > limit || reply.StatusCode != http.StatusOK {
		return 0, false, errors.Join(errors.New("invalid Front Worker drain metrics response"), err)
	}
	forced, completed := parseNodeWorkerDrainMetrics(body, grant)
	return forced, completed, nil
}

func parseNodeWorkerDrainMetrics(body []byte, grant edgegroupfront.WorkerDrainGrant) (uint64, bool) {
	want := map[string]string{
		"capability":            "1",
		"last_generation":       strconv.FormatUint(grant.Serving.Generation, 10),
		"last_deadline_seconds": strconv.FormatInt(grant.Deadline.Unix(), 10),
		"last_remaining":        "0",
		"last_completed":        "1",
	}
	seen := map[string]bool{}
	var forced uint64
	scan := bufio.NewScanner(bytes.NewReader(body))
	for scan.Scan() {
		line, ok := strings.CutPrefix(scan.Text(), "fugue_edge_front_worker_drain_")
		if !ok {
			continue
		}
		key, value, _ := strings.Cut(line, " ")
		if key == "last_forced" {
			var err error
			forced, err = strconv.ParseUint(value, 10, 64)
			if seen[key] || err != nil {
				return 0, false
			}
			seen[key] = true
		}
		if expected, tracked := want[key]; tracked {
			if seen[key] || value != expected {
				return 0, false
			}
			seen[key] = true
		}
	}
	return forced, scan.Err() == nil && len(seen) == len(want)+1
}
