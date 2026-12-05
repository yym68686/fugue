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
	"net/http/httptest"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/model"
	"fugue/internal/releaseguardian"
	"fugue/internal/routeprobe"
	"fugue/internal/routeproof"
	"fugue/internal/trafficbinding"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

// The child only submits over loopback and stays alive until the test kills
// it. It does not own the canary's context, its sockets or the durable state.
func TestNodeWorkerRehearsalSubmitter(t *testing.T) {
	raw := os.Getenv("FUGUE_TEST_NODE_WORKER_SUBMITTER_URL")
	if raw == "" {
		t.Skip("only executed as the disposable runner")
	}
	host := strings.TrimPrefix(raw, "http://")
	addr, err := netip.ParseAddrPort(host)
	if err != nil || raw != "http://"+host || !addr.Addr().IsLoopback() {
		t.Fatal("refusing a non-loopback rehearsal")
	}
	client := http.Client{
		Timeout:       25 * time.Second,
		Transport:     &http.Transport{},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	r, err := client.Post(raw+"/submit", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	if r.StatusCode != http.StatusAccepted {
		t.Fatalf("submission: %d", r.StatusCode)
	}
	r, err = client.Get(raw + "/wait")
	if err == nil {
		r.Body.Close()
	}
	t.Fatal("runner was not terminated while waiting for the result")
}

type rehearsalIngressKey struct{}

// Run the production observer and native Front CAS against real, local TLS
// sockets. Kubernetes, the ingress listeners and the route metadata are
// disposable fixtures; no production receipt or deployment is created.
func TestIndependentNodeWorkerWitnessSurvivesRunnerTermination(t *testing.T) {
	for _, outcome := range []string{"verified", "lost_socket", "replaced_publication"} {
		t.Run(outcome, func(t *testing.T) {
			rehearseNodeWorkerRunnerTermination(t, outcome)
		})
	}
}

func rehearseNodeWorkerRunnerTermination(t *testing.T, outcome string) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const ns, group, node = "test-system", "edge-group-test", "test-edge"
	const body = "same canary response on both Workers"
	const host = "127.0.0.1"
	digest := func(s string) string { return "sha256:" + strings.Repeat(s, 64) }
	uid := func(i int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", i) }
	path := filepath.Join(t.TempDir(), "activation.json")
	prior, err := edgegroupfront.ApplyActivationCAS(path, edgegroupfront.ActivationCASRequest{
		Operation: edgegroupfront.ActivationOperationInit, GroupID: group, ExpectedSlot: "b", TargetSlot: "b",
		InitialGeneration: 6, BundleGeneration: "prior", WorkerSourceCommit: strings.Repeat("b", 40),
		WorkerImageDigest: digest("b"), Reason: "initialize disposable Front",
	}, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	j, err := (edgegroupfront.NodeWorkerJournal{
		Schema: edgegroupfront.NodeWorkerJournalSchema, Recipient: edgegroupfront.NativeRecipient{
			PodUID: uid(1), Group: group, Node: node, Incarnation: digest("1"),
		},
		NodeUID: uid(2), ServiceUID: uid(3), PredecessorWorkerUID: uid(4), CandidateWorkerUID: uid(5), ProbeServiceUID: uid(6),
		FixedTransport: true, PredecessorProcess: digest("2"), CandidateProcess: digest("3"),
		CandidateComponent: "test-worker", Expected: prior.Current,
		Candidate: edgegroupfront.ActivationRepairRelease{
			Slot: "a", BundleGeneration: "next", WorkerSourceCommit: strings.Repeat("a", 40), WorkerImageDigest: digest("a"),
		},
		ReleaseDigest: digest("4"), CreatedAt: time.Now().UTC(),
	}).Seal()
	if err != nil {
		t.Fatal(err)
	}
	slot := func(s string) edgegroupfront.SlotTargets {
		if s == "a" {
			return edgegroupfront.SlotTargets{HTTPAddress: host + ":18080", HTTPSAddress: host + ":18443"}
		}
		return edgegroupfront.SlotTargets{HTTPAddress: host + ":28080", HTTPSAddress: host + ":28443"}
	}
	cfg := edgegroupfront.Config{ActiveSlotFile: path, RequireActivationState: true, EdgeGroupID: group, EdgeID: node, NodeHost: host,
		Slots: map[string]edgegroupfront.SlotTargets{"a": slot("a"), "b": slot("b")},
		WorkerTransport: fmt.Sprintf(`{"schema":"fugue.worker-transport-fixed/v1","group":%q,"node":%q,"retained":[{"slot":"a","source":%q,"image":%q},{"slot":"b","source":%q,"image":%q}]}`,
			group, node, j.Candidate.WorkerSourceCommit, j.Candidate.WorkerImageDigest, j.Expected.WorkerSourceCommit, j.Expected.WorkerImageDigest),
	}
	current := func() (edgegroupfront.ActivationState, error) {
		s, found, e := edgegroupfront.ReadActivationState(path)
		if e == nil && !found {
			e = errors.New("missing disposable activation")
		}
		return s, e
	}
	observe := func() (nodeWorkerFrontHealth, error) {
		s, e := current()
		return nodeWorkerFrontHealth{
			observedFront: observedFront{Generation: s.Generation, ActiveSlot: s.ActiveSlot, BundleGeneration: s.BundleGeneration,
				WorkerSourceCommit: s.WorkerSourceCommit, WorkerImageDigest: s.WorkerImageDigest, Status: "ok", RouteAuthority: s.Authority},
			Target: slot(s.ActiveSlot).HTTPSAddress,
		}, e
	}

	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "configmaps", func(a ktesting.Action) (bool, runtime.Object, error) {
		m := a.(ktesting.CreateAction).GetObject().(*corev1.ConfigMap)
		m.UID, m.ResourceVersion = types.UID("test-"+m.Name), "1"
		return false, nil, nil
	})
	store, err := releaseguardian.NewAuthorityStore(client, ns)
	if err != nil {
		t.Fatal(err)
	}
	plan := releaseguardian.NodeWorkerPlan{Schema: releaseguardian.NodeWorkerPlanSchema, JournalDigest: j.Digest,
		SourceCommit: strings.Repeat("1", 40), DeclarationDigest: digest("5"), TransportDigest: digest("6"),
		Scope: releaseguardian.NodeWorkerScopeLocal, ProbeProtocol: releaseguardian.NodeWorkerProbeIndependent,
	}
	f, waiting := make(chan releaseguardian.NodeWorkerFence, 1), make(chan struct{})
	runner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/submit":
			if err := store.ReserveNodeWorkerSubmission(r.Context(), j, plan.SourceCommit, plan.DeclarationDigest); err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			fence, err := store.ClaimPlannedNodeWorker(r.Context(), j, plan)
			if err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			f <- fence
			w.WriteHeader(http.StatusAccepted)
		case "/wait":
			close(waiting)
			<-r.Context().Done()
		default:
			http.NotFound(w, r)
		}
	}))
	defer runner.Close()
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestNodeWorkerRehearsalSubmitter$")
	child.Env = append(os.Environ(), "FUGUE_TEST_NODE_WORKER_SUBMITTER_URL="+runner.URL)
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if child.ProcessState == nil {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	}()
	var fence releaseguardian.NodeWorkerFence
	select {
	case fence = <-f:
	case <-ctx.Done():
		t.Fatal("runner did not submit the disposable journal")
	}
	select {
	case <-waiting:
	case <-ctx.Done():
		t.Fatal("runner did not wait for the operation")
	}

	var mu sync.Mutex
	var replaced atomic.Bool
	active := make(map[net.Conn]nodeWorkerConnectionEntry)
	count := 0
	d := digest("7")
	binding := model.TrafficReleaseBinding{
		Schema: trafficbinding.Schema, ReleaseSetID: "set", ReleaseSetGeneration: "set-g", ReleaseSetDigest: d,
		RouteArtifactID: "route", RouteArtifactGeneration: "route-g", RouteArtifactDigest: d, RouteArtifactSequence: 1,
		ReleaseID: "release", ReleaseChannel: "full", FencingToken: 1, ScopeKey: "global", IntentDigest: d,
		PolicyDigest: d, InputSnapshotDigest: d, CompilerVersion: "test", ProjectionDigest: d,
	}
	ingress := func(name string) *httptest.Server {
		s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			entry, ok := r.Context().Value(rehearsalIngressKey{}).(nodeWorkerConnectionEntry)
			if !ok || entry.Slot == "" || r.URL.Path != "/canary" {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			if r.Method == http.MethodHead {
				current := binding
				if replaced.Load() {
					current.FencingToken++
					current.ReleaseID = "replacement"
				}
				wire, err := json.Marshal(current)
				if err != nil {
					http.Error(w, "invalid disposable binding", http.StatusInternalServerError)
					return
				}
				w.Header().Set("Cache-Control", "no-store")
				w.Header().Set(routeproof.DigestHeader, d)
				w.Header().Set(routeproof.NonceHeader, r.Header.Get(routeproof.NonceHeader))
				w.Header().Set(routeproof.VersionHeader, "test")
				w.Header().Set(routeproof.ExpiryHeader, time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano))
				w.Header().Set(routeproof.EdgeHeader, node)
				w.Header().Set(routeproof.GroupHeader, group)
				w.Header().Set(routeproof.TrafficHeader, base64.RawURLEncoding.EncodeToString(wire))
				w.WriteHeader(http.StatusNoContent)
				return
			}
			_, _ = io.WriteString(w, body)
		}))
		s.Config.ConnContext = func(c context.Context, socket net.Conn) context.Context {
			a, err := current()
			if err != nil {
				t.Error(err)
				return c
			}
			mu.Lock()
			defer mu.Unlock()
			count++
			entry := nodeWorkerConnectionEntry{ID: fmt.Sprintf("%s-%d", name, count), Protocol: "https",
				StartedAt: time.Now().UTC(), Slot: a.ActiveSlot, Target: slot(a.ActiveSlot).HTTPSAddress, Source: socket.RemoteAddr().String()}
			active[socket] = entry
			return context.WithValue(c, rehearsalIngressKey{}, entry)
		}
		s.Config.ConnState = func(c net.Conn, s http.ConnState) {
			if s == http.StateClosed {
				mu.Lock()
				delete(active, c)
				mu.Unlock()
			}
		}
		s.StartTLS()
		return s
	}
	pub, aux := ingress("public"), ingress("probe")
	defer pub.Close()
	defer aux.Close()
	public := netip.MustParseAddrPort(pub.Listener.Addr().String())
	probeAddr := netip.MustParseAddrPort(aux.Listener.Addr().String())
	roots := pub.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs.Clone()
	roots.AddCert(aux.Certificate())
	dial := func(target netip.AddrPort) (*routeprobe.HeldTLS, error) {
		if target == netip.AddrPortFrom(public.Addr(), nodeWorkerProbePort) {
			target = probeAddr
		} else if target != public {
			return nil, errors.New("unexpected disposable ingress")
		}
		return routeprobe.OpenHeldTLS(ctx, target, host, roots)
	}
	inventory := func() []nodeWorkerConnectionEntry {
		mu.Lock()
		defer mu.Unlock()
		all := make([]nodeWorkerConnectionEntry, 0, len(active))
		for _, entry := range active {
			all = append(all, entry)
		}
		return all
	}
	facts := func(sockets ...*routeprobe.HeldTLS) ([]releaseguardian.NodeWorkerConnection, error) {
		out := make([]releaseguardian.NodeWorkerConnection, len(sockets))
		all := inventory()
		for i, s := range sockets {
			ref, err := nodeWorkerConnectionAtSource(all, j.Recipient.PodUID, s.Source(), public.Addr(), time.Now().UTC())
			if err != nil {
				return nil, err
			}
			out[i] = ref
		}
		return out, nil
	}
	probe := candidateCanaryProbe{Path: "/canary", ExpectedBodyDigest: shaDigest([]byte(body)),
		KeyID: "test-key", SigningMaterial: []byte(strings.Repeat("k", 32)),
	}
	key, err := releaseguardian.CandidateCanaryPublicKey(probe.SigningMaterial)
	if err != nil {
		t.Fatal(err)
	}
	verifier := releaseguardian.CandidateCanaryVerifier{KeyID: probe.KeyID, Key: key}
	finished := make(chan error, 1)
	go func() {
		finished <- witnessNodeWorkerCutover(ctx, store, fence, probe, public, j.CreatedAt.Add(time.Minute), observe, facts, dial)
	}()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	waitForEvidence := func(reader *releaseguardian.AuthorityStore, armed bool) releaseguardian.NodeWorkerCanaryEvidence {
		t.Helper()
		for {
			e, found, err := reader.ReadNodeWorkerCanaryEvidence(ctx, fence, verifier, armed)
			if err != nil {
				t.Fatal(err)
			}
			if found {
				return e
			}
			select {
			case err := <-finished:
				t.Fatalf("independent observer exited before the expected evidence: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-tick.C:
			}
		}
	}
	arm := waitForEvidence(store, true)
	if arm.RoutePublicationProofDigest == "" {
		t.Fatal("arm did not sign the exact observed route publication")
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := child.Wait(); err == nil {
		t.Fatal("the disposable runner unexpectedly exited normally")
	}
	reader, _ := releaseguardian.NewAuthorityStore(client, ns)
	attempt, err := reader.ReadNodeWorkerSubmissionStatus(ctx, group, plan.SourceCommit, plan.DeclarationDigest)
	if err != nil || attempt.JournalDigest != j.Digest || attempt.Phase != "claimed" {
		t.Fatalf("runner loss changed the original operation: %+v %v", attempt, err)
	}
	raw, err := json.Marshal(j)
	if err != nil {
		t.Fatal(err)
	}
	write := func(op string) {
		t.Helper()
		if _, err := edgegroupfront.ExecuteNodeWorkerWrite(cfg, j.Recipient, raw, edgegroupfront.NodeWorkerWrite{
			Schema: edgegroupfront.NodeWorkerWriteSchema, Recipient: j.Recipient, JournalDigest: j.Digest,
			Operation: op, ExpiresAt: time.Now().Add(5 * time.Second).UTC(),
		}); err != nil {
			t.Fatalf("%s after runner loss: %v", op, err)
		}
	}
	write("prepare")
	// Close before selection is committed so the observer cannot legitimately
	// open new ingress sockets while the fixture is deliberately breaking TLS.
	if outcome == "lost_socket" {
		pub.CloseClientConnections()
	}
	if outcome == "replaced_publication" {
		replaced.Store(true)
	}
	write("commit")
	if outcome != "verified" {
		if err := <-finished; err == nil {
			t.Fatalf("observer accepted %s", outcome)
		}
		_, witnessed, err := reader.ReadNodeWorkerCanaryEvidence(ctx, fence, verifier, false)
		mu.Lock()
		opened := count
		mu.Unlock()
		if err != nil || witnessed || outcome == "lost_socket" && opened != 1 {
			t.Fatalf("%s produced a witness or replaced the retained socket: opened=%d witness=%t err=%v", outcome, opened, witnessed, err)
		}
		write("rollback")
		state, err := current()
		if err != nil || j.Progress(state) != edgegroupfront.NodeWorkerReverted {
			t.Fatalf("retained Worker selection was not recoverable: %+v %v", state, err)
		}
		if err := reader.RecordNodeWorkerResult(ctx, fence, state, "reverted", nil); err != nil {
			t.Fatal(err)
		}
		retry, err := reader.ReadNodeWorkerSubmissionStatus(ctx, group, plan.SourceCommit, plan.DeclarationDigest)
		if err != nil || retry.JournalDigest != j.Digest || retry.Result == nil || retry.Result.Outcome != "reverted" {
			t.Fatalf("%s did not retain the non-successful outcome: %+v %v", outcome, retry, err)
		}
		return
	}
	w := waitForEvidence(reader, false)
	a, err := current()
	if err != nil {
		t.Fatal(err)
	}
	if err := w.ValidateCutover(fence, arm, a, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	all := inventory()
	inv, err := json.Marshal(map[string]any{"count": len(all), "active": all})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 || !nodeWorkerConnectionInventoryMatches(inv, j.Recipient.PodUID,
		[]releaseguardian.NodeWorkerConnection{w.Witness.Held, w.Witness.Fresh, *w.Witness.ProbeFresh}) ||
		!strings.HasPrefix(w.Witness.Fresh.ID, "public-") || !strings.HasPrefix(w.Witness.ProbeFresh.ID, "probe-") {
		t.Fatal("the original public TLS connection and both new ingress sockets were not live together")
	}
	if err := reader.RecordNodeWorkerDrainStart(ctx, fence, a, *w.Witness, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	receipt, err := reader.ReadNodeWorkerSubmissionStatus(ctx, group, plan.SourceCommit, plan.DeclarationDigest)
	if err != nil || receipt.JournalDigest != j.Digest || receipt.Result == nil || receipt.Result.Outcome != "verified" ||
		receipt.Result.DrainStart == nil || receipt.Result.Activation.Generation != j.Expected.Generation+1 {
		t.Fatalf("retry did not read the one acknowledged activation: %+v %v", receipt, err)
	}
	if err := reader.ReserveNodeWorkerSubmission(ctx, j, plan.SourceCommit, digest("9")); err == nil {
		t.Fatal("changed declaration could reuse the original submission")
	}
}
