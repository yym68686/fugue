package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/edgegroupfront"
	"fugue/internal/model"
	"fugue/internal/proxyproto"
	"fugue/internal/releaseguardian"
	"fugue/internal/routeprobe"
	"fugue/internal/routeproof"
	"fugue/internal/testkit"
	"fugue/internal/trafficbinding"
	"io"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/clientcmd"
	"log"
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
	testkit.Require(t, !(err != nil || raw != "http://"+host || !addr.Addr().IsLoopback()), "refusing a non-loopback rehearsal")
	client := http.Client{
		Timeout:       25 * time.Second,
		Transport:     &http.Transport{},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	r, err := client.Post(raw+"/submit", "application/json", nil)
	testkit.NoErr(t, err)
	r.Body.Close()
	testkit.Requiref(t, r.StatusCode == http.StatusAccepted, "submission: %d", r.StatusCode)
	r, err = client.Get(raw + "/wait")
	if err == nil {
		r.Body.Close()
	}
	t.Fatal("runner was not terminated while waiting for the result")
}

type rehearsalIngressKey struct{}

// The private Worker listener expects a PROXY line before the TLS handshake.
type rehearsalWorkerListener struct{ net.Listener }

func (l rehearsalWorkerListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	reader := bufio.NewReader(conn)
	header, err := reader.ReadString('\n')
	if err != nil || header != proxyproto.HeaderV1(conn.RemoteAddr(), conn.LocalAddr()) {
		conn.Close()
		return nil, errors.New("incorrect Worker PROXY preamble")
	}
	return &bufferedConn{Conn: conn, reader: reader}, nil
}

// Run the production observer and native Front CAS against real, local TLS
// sockets. Kubernetes, the ingress listeners and the route metadata are
// disposable fixtures; no production receipt or deployment is created.
func TestIndependentNodeWorkerWitnessSurvivesRunnerTermination(t *testing.T) {
	for _, physical := range []string{"fixed", "overlap"} {
		t.Run(physical, func(t *testing.T) {
			for _, outcome := range []string{"verified", "lost_socket", "replaced_publication"} {
				t.Run(outcome, func(t *testing.T) { rehearseNodeWorkerRunnerTermination(t, outcome, physical == "overlap") })
			}
		})
	}
}

func freeRehearsalAddress(t *testing.T) string {
	t.Helper()
	l := testkit.Must(net.Listen("tcp4", "127.0.0.1:0"))(t)
	addr := l.Addr().String()
	testkit.NoErr(t, l.Close())
	return addr
}

func waitRehearsal(t *testing.T, ctx context.Context, description string, ready func() bool) {
	t.Helper()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("%s: %v", description, ctx.Err())
		case <-ticker.C:
		}
	}
}

// The opt-in rehearsal writes only to an explicitly labeled disposable
// local Docker container, never an ambient kubeconfig or remote cluster.
func nodeWorkerRehearsalStore(t *testing.T, ctx context.Context, fallbackNamespace string) (*releaseguardian.AuthorityStore, func() *releaseguardian.AuthorityStore) {
	t.Helper()
	var client kubernetes.Interface
	ns := fallbackNamespace
	if os.Getenv("FUGUE_TEST_NODE_WORKER_K3S") == "1" {
		const container = "fugue-node-worker-k3s-rehearsal"
		docker := func(args ...string) string {
			t.Helper()
			out, err := exec.CommandContext(ctx, "docker", args...).Output()
			testkit.Requiref(t, err == nil, "unavailable disposable Kubernetes fixture (docker %s): %v", args[0], err)
			return strings.TrimSpace(string(out))
		}
		metadata := docker("inspect", "--format", `{{index .Config.Labels "fugue.test.node-worker"}} {{.Config.Image}}`, container)
		testkit.Require(t, strings.HasPrefix(metadata, "disposable rancher/k3s:"), "refusing an unlabeled or non-K3s container")
		address, err := netip.ParseAddrPort(docker("port", container, "6443/tcp"))
		testkit.Require(t, !(err != nil || address.Addr() != netip.MustParseAddr("127.0.0.1")), "disposable Kubernetes must be published only on loopback")
		cfg, err := clientcmd.RESTConfigFromKubeConfig([]byte(docker("exec", container, "cat", "/etc/rancher/k3s/k3s.yaml")))
		testkit.Require(t, err == nil, "cannot parse isolated Kubernetes credentials")
		cfg.Host = "https://" + address.String()
		client, err = kubernetes.NewForConfig(cfg)
		testkit.Require(t, err == nil, "cannot open isolated Kubernetes credentials")
		namespaces := client.CoreV1().Namespaces()
		created := testkit.Must(namespaces.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "node-worker-test-"}}, metav1.CreateOptions{}))(t)
		ns = created.Name
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			testkit.CheckNoErr(t, namespaces.Delete(cleanup, ns, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &created.UID}}))
		})
	} else {
		f := fake.NewSimpleClientset()
		f.PrependReactor("create", "configmaps", func(a ktesting.Action) (bool, runtime.Object, error) {
			m := a.(ktesting.CreateAction).GetObject().(*corev1.ConfigMap)
			m.UID, m.ResourceVersion = types.UID("test-"+m.Name), "1"
			return false, nil, nil
		})
		client = f
	}
	open := func() *releaseguardian.AuthorityStore {
		store := testkit.Must(releaseguardian.NewAuthorityStore(client, ns))(t)
		return store
	}
	return open(), open
}

func rehearseNodeWorkerRunnerTermination(t *testing.T, outcome string, overlap bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	realFront := os.Getenv("FUGUE_TEST_NODE_WORKER_K3S") == "1" || os.Getenv("FUGUE_TEST_NODE_WORKER_REAL_FRONT") == "1"
	const ns, group, node = "test-system", "edge-group-test", "test-edge"
	const body = "same canary response on both Workers"
	const host = "127.0.0.1"
	digest := func(s string) string { return "sha256:" + strings.Repeat(s, 64) }
	uid := func(i int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", i) }
	path := filepath.Join(t.TempDir(), "activation.json")
	prior, err := edgegroupfront.ApplyActivationCAS(path, edgegroupfront.ActivationCASRequest{Operation: edgegroupfront.ActivationOperationInit, GroupID: group, ExpectedSlot: "b", TargetSlot: "b", InitialGeneration: 6, BundleGeneration: "prior", WorkerSourceCommit: strings.Repeat("b", 40), WorkerImageDigest: digest("b"), Reason: "initialize disposable Front"}, time.Now().UTC())
	testkit.NoErr(t, err)
	j, err := (edgegroupfront.NodeWorkerJournal{
		Schema: edgegroupfront.NodeWorkerJournalSchema, Recipient: edgegroupfront.NativeRecipient{PodUID: uid(1), Group: group, Node: node, Incarnation: digest("1")},
		NodeUID: uid(2), ServiceUID: uid(3), PredecessorWorkerUID: uid(4), CandidateWorkerUID: uid(5), ProbeServiceUID: uid(6),
		FixedTransport: true, OverlapPredecessor: overlap, PredecessorProcess: digest("2"), CandidateProcess: digest("3"),
		CandidateComponent: "test-worker", Expected: prior.Current,
		Candidate:     edgegroupfront.ActivationRepairRelease{Slot: "a", BundleGeneration: "next", WorkerSourceCommit: strings.Repeat("a", 40), WorkerImageDigest: digest("a")},
		ReleaseDigest: digest("4"), CreatedAt: time.Now().UTC(),
	}).Seal()
	testkit.NoErr(t, err)
	slot := func(s string) edgegroupfront.SlotTargets {
		if s == "a" {
			return edgegroupfront.SlotTargets{HTTPAddress: host + ":18080", HTTPSAddress: host + ":18443"}
		}
		if overlap {
			return edgegroupfront.SlotTargets{HTTPAddress: host + ":38080", HTTPSAddress: host + ":38443"}
		}
		return edgegroupfront.SlotTargets{HTTPAddress: host + ":28080", HTTPSAddress: host + ":28443"}
	}
	cfg := edgegroupfront.Config{ActiveSlotFile: path, RequireActivationState: true, EdgeGroupID: group, EdgeID: node, NodeHost: host, Slots: map[string]edgegroupfront.SlotTargets{"a": slot("a"), "b": slot("b")}, WorkerTransport: fmt.Sprintf(`{"schema":"fugue.worker-transport-fixed/v1","group":%q,"node":%q,"retained":[{"slot":"a","source":%q,"image":%q},{"slot":"b","source":%q,"image":%q}]}`, group, node, j.Candidate.WorkerSourceCommit, j.Candidate.WorkerImageDigest, j.Expected.WorkerSourceCommit, j.Expected.WorkerImageDigest)}
	if realFront {
		cfg.HTTPMode = edgegroupfront.HTTPModeDisabled
		cfg.HTTPSListenAddr = freeRehearsalAddress(t)
		for cfg.HealthAddr == "" || cfg.HealthAddr == cfg.HTTPSListenAddr {
			cfg.HealthAddr = freeRehearsalAddress(t)
		}
		cfg.WorkerDrainGrantPath = filepath.Join(filepath.Dir(path), "drain.json")
		cfg.WorkerDrainFrontUID = j.Recipient.PodUID
	}
	current := func() (edgegroupfront.ActivationState, error) {
		s, found, e := edgegroupfront.ReadActivationState(path)
		if e == nil && !found {
			e = errors.New("missing disposable activation")
		}
		return s, e
	}
	observe := func() (nodeWorkerFrontHealth, error) {
		if realFront {
			var result nodeWorkerFrontHealth
			err := readAuthorityRuntimeJSON(ctx, "http://"+cfg.HealthAddr+"/healthz", &result)
			return result, err
		}
		s, e := current()
		return nodeWorkerFrontHealth{observedFront: observedFront{Generation: s.Generation, ActiveSlot: s.ActiveSlot, BundleGeneration: s.BundleGeneration, WorkerSourceCommit: s.WorkerSourceCommit, WorkerImageDigest: s.WorkerImageDigest, Status: "ok", RouteAuthority: s.Authority}, Target: slot(s.ActiveSlot).HTTPSAddress}, e
	}
	store, openStore := nodeWorkerRehearsalStore(t, ctx, ns)
	plan := releaseguardian.NodeWorkerPlan{Schema: releaseguardian.NodeWorkerPlanSchema, JournalDigest: j.Digest, SourceCommit: strings.Repeat("1", 40), DeclarationDigest: digest("5"), TransportDigest: digest("6"), Scope: releaseguardian.NodeWorkerScopeLocal, ProbeProtocol: releaseguardian.NodeWorkerProbeIndependent}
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
	testkit.NoErr(t, child.Start())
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
	binding := model.TrafficReleaseBinding{Schema: trafficbinding.Schema, ReleaseSetID: "set", ReleaseSetGeneration: "set-g", ReleaseSetDigest: d, RouteArtifactID: "route", RouteArtifactGeneration: "route-g", RouteArtifactDigest: d, RouteArtifactSequence: 1, ReleaseID: "release", ReleaseChannel: "full", FencingToken: 1, ScopeKey: "global", IntentDigest: d, PolicyDigest: d, InputSnapshotDigest: d, CompilerVersion: "test", ProjectionDigest: d}
	ingress := func(name, address string) *httptest.Server {
		s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			entry, ok := r.Context().Value(rehearsalIngressKey{}).(nodeWorkerConnectionEntry)
			if (name != "worker" && !realFront && (!ok || entry.Slot == "")) || r.URL.Path != "/canary" {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			// The physical Edge rejects an active route proof on the old
			// listener after cutover. Caddy closes only rejected proof requests.
			// Existing application requests on that socket remain valid.
			priorSocket := entry.Slot == j.Expected.ActiveSlot
			if realFront {
				priorSocket = name == "public"
			}
			if priorSocket {
				state, err := current()
				if err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				if state.ActiveSlot != j.Expected.ActiveSlot && r.Method == http.MethodHead {
					w.Header().Set("Connection", "close")
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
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
		if name == "worker" {
			s.Listener = rehearsalWorkerListener{s.Listener}
			s.StartTLS()
			return s
		}
		if realFront {
			_ = s.Listener.Close()
			l := testkit.Must(net.Listen("tcp4", address))(t)
			s.Listener = l
		}
		s.Config.ConnContext = func(c context.Context, socket net.Conn) context.Context {
			if realFront {
				mu.Lock()
				count++
				mu.Unlock()
				return c
			}
			a, err := current()
			if err != nil {
				t.Error(err)
				return c
			}
			mu.Lock()
			defer mu.Unlock()
			count++
			entry := nodeWorkerConnectionEntry{ID: fmt.Sprintf("%s-%d", name, count), Protocol: "https", StartedAt: time.Now().UTC(), Slot: a.ActiveSlot, Target: slot(a.ActiveSlot).HTTPSAddress, Source: socket.RemoteAddr().String()}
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
	pub, aux := ingress("public", slot(j.Expected.ActiveSlot).HTTPSAddress), ingress("probe", slot(j.Candidate.Slot).HTTPSAddress)
	defer pub.Close()
	defer aux.Close()
	public := netip.MustParseAddrPort(pub.Listener.Addr().String())
	probeAddr := netip.MustParseAddrPort(aux.Listener.Addr().String())
	if realFront {
		frontCtx, stopFront := context.WithCancel(ctx)
		frontErr := make(chan error, 1)
		go func() { frontErr <- edgegroupfront.NewService(cfg, log.New(io.Discard, "", 0)).Run(frontCtx) }()
		defer func() {
			stopFront()
			select {
			case err := <-frontErr:
				testkit.Check(t, errors.Is(err, context.Canceled), err)
			case <-time.After(5 * time.Second):
				t.Error("disposable Front did not stop")
			}
		}()
		waitRehearsal(t, ctx, "Front readiness", func() bool {
			s, err := observe()
			return err == nil && frontRepairLiveMatches(s.observedFront, j.Expected)
		})
		public = netip.MustParseAddrPort(cfg.HTTPSListenAddr)
		// Model two ingress Services resolving to the same real Front.
		probeAddr = public
	}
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
	inventory := func() ([]nodeWorkerConnectionEntry, error) {
		if realFront {
			var view struct {
				Count  int                         `json:"count"`
				Active []nodeWorkerConnectionEntry `json:"active"`
			}
			err := readAuthorityRuntimeJSON(ctx, "http://"+cfg.HealthAddr+"/edge/tcp-connections", &view)
			if view.Count != len(view.Active) {
				err = errors.Join(err, errors.New("disposable Front inventory is incomplete"))
			}
			return view.Active, err
		}
		mu.Lock()
		defer mu.Unlock()
		all := make([]nodeWorkerConnectionEntry, 0, len(active))
		for _, entry := range active {
			all = append(all, entry)
		}
		return all, nil
	}
	facts := func(sockets ...*routeprobe.HeldTLS) ([]releaseguardian.NodeWorkerConnection, error) {
		out := make([]releaseguardian.NodeWorkerConnection, len(sockets))
		all, err := inventory()
		if err != nil {
			return nil, err
		}
		for i, s := range sockets {
			ref, err := nodeWorkerConnectionAtSource(all, j.Recipient.PodUID, s.Source(), public.Addr(), time.Now().UTC())
			if err != nil {
				return nil, err
			}
			out[i] = ref
		}
		return out, nil
	}
	probe := candidateCanaryProbe{Path: "/canary", ExpectedBodyDigest: shaDigest([]byte(body)), KeyID: "test-key", SigningMaterial: []byte(strings.Repeat("k", 32))}
	key, err := releaseguardian.CandidateCanaryPublicKey(probe.SigningMaterial)
	testkit.NoErr(t, err)
	verifier := releaseguardian.CandidateCanaryVerifier{KeyID: probe.KeyID, Key: key}
	testkit.NoErr(t, store.EnsureNodeWorkerProjection(ctx, fence))
	// A claim alone must not consume the one retained socket.
	testkit.NoErr(t, witnessNodeWorkerCutover(ctx, store, fence, probe, public, j.CreatedAt.Add(time.Minute), observe, facts, func(netip.AddrPort) (*routeprobe.HeldTLS, error) {
		t.Fatal("observer opened an ingress before the Worker was prepared")
		return nil, nil
	}))
	raw, err := json.Marshal(j)
	testkit.NoErr(t, err)
	write := func(op string) {
		t.Helper()
		if _, err := edgegroupfront.ExecuteNodeWorkerWrite(cfg, j.Recipient, raw, edgegroupfront.NodeWorkerWrite{Schema: edgegroupfront.NodeWorkerWriteSchema, Recipient: j.Recipient, JournalDigest: j.Digest, Operation: op, ExpiresAt: time.Now().Add(5 * time.Second).UTC()}); err != nil {
			t.Fatalf("%s after runner loss: %v", op, err)
		}
	}
	write("prepare")
	prep, found, err := edgegroupfront.ReadPublicationPreparation(path)
	testkit.NoErr(t, err)
	testkit.Require(t, found, "Front did not prepare the candidate")
	readWorker := func() routeprobe.Proof {
		t.Helper()
		server := ingress("worker", "")
		defer server.Close()
		addr := netip.MustParseAddrPort(server.Listener.Addr().String())
		socket := testkit.Must(routeprobe.OpenWorkerTLS(ctx, addr, host, roots))(t)
		defer socket.Close()
		testkit.NoErr(t, socket.Serving(ctx, probe.Path, probe.ExpectedBodyDigest))
		return testkit.Must(socket.ActiveProof(ctx, probe.Path, node, group))(t)
	}
	priorProof, candidateProof := readWorker(), readWorker()
	publication := testkit.Must(matchingWorkerPublication(priorProof, candidateProof))(t)
	testkit.NoErr(t, store.PublishWorkerPreparation(ctx, fence, publication, prep.ExpiresAt))
	testkit.Require(t, testkit.Must(store.PreparedWorkerPublication(ctx, fence, prep.ExpiresAt))(t) == "", "expired Front preparation can still arm")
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
			testkit.NoErr(t, err)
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
	testkit.Require(t, arm.RoutePublicationProofDigest == publication, "arm did not sign the exact observed route publication")
	// Exercise the same informer path used in production, including its
	// initial-list guard and the signed active-claim check before wake-up.
	rawArm, err := json.Marshal(arm)
	testkit.NoErr(t, err)
	immutable := true
	armObject := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: "fugue-node-worker-canary-arm-" + arm.JournalDigest[7:39],
			UID:  types.UID("arm-object"), ResourceVersion: "1",
			Labels: map[string]string{"fugue.pro/group": arm.Group, "fugue.pro/authority-kind": "node-worker-canary-arm"},
		},
		Immutable: &immutable, Data: map[string]string{"canary.json": string(rawArm)},
	}
	eventRuntime := &authorityRuntime{
		nodeWrite: true, fronts: map[string]*frontAuthorityActivator{
			group: {nodeWorkerCanary: verifier},
		},
		canaries: map[string]chan releaseguardian.NodeWorkerCanaryEvidence{
			group: make(chan releaseguardian.NodeWorkerCanaryEvidence, 2),
		},
	}
	eventRuntime.enqueueCanary(armObject, true)
	testkit.Require(t, len(eventRuntime.canaries[group]) == 0, "historical informer list caused a reconciliation")
	eventRuntime.enqueueCanary(armObject, false)
	testkit.Require(t, len(eventRuntime.canaries[group]) == 1, "missing arm event")
	evidence := <-eventRuntime.canaries[group]
	var wake canaryWake
	testkit.Require(t, wake.accept(ctx, store, verifier, evidence), "new sealed arm did not wake its live claim")
	testkit.Require(t, !wake.accept(ctx, store, verifier, evidence), "duplicate arm repeated reconciliation")
	altered := arm
	altered.Signature = "tampered"
	rawAltered, err := json.Marshal(altered)
	testkit.NoErr(t, err)
	alteredObject := armObject.DeepCopy()
	alteredObject.Data["canary.json"] = string(rawAltered)
	eventRuntime.enqueueCanary(alteredObject, false)
	testkit.Require(t, len(eventRuntime.canaries[group]) == 1, "missing signature test event")
	untrusted := <-eventRuntime.canaries[group]
	var unauthenticated canaryWake
	testkit.Require(t, !unauthenticated.accept(ctx, store, verifier, untrusted), "invalid signature advanced the active Worker claim")
	testkit.NoErr(t, child.Process.Kill())
	testkit.Require(t, child.Wait() != nil, "the disposable runner unexpectedly exited normally")
	reader := openStore()
	attempt, err := reader.ReadNodeWorkerSubmissionStatus(ctx, group, plan.SourceCommit, plan.DeclarationDigest)
	testkit.Requiref(t, !(err != nil || attempt.JournalDigest != j.Digest || attempt.Phase != "claimed"), "runner loss changed the original operation: %+v %v", attempt, err)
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
		testkit.Requiref(t, <-finished != nil, "observer accepted %s", outcome)
		_, witnessed, err := reader.ReadNodeWorkerCanaryEvidence(ctx, fence, verifier, false)
		mu.Lock()
		opened := count
		mu.Unlock()
		testkit.Requiref(t, !(err != nil || witnessed || outcome == "lost_socket" && opened != 1), "%s produced a witness or replaced the retained socket: opened=%d witness=%t err=%v", outcome, opened, witnessed, err)
		write("rollback")
		state, err := current()
		testkit.Requiref(t, !(err != nil || j.Progress(state) != edgegroupfront.NodeWorkerReverted), "retained Worker selection was not recoverable: %+v %v", state, err)
		testkit.NoErr(t, reader.RecordNodeWorkerResult(ctx, fence, state, "reverted", nil))
		retry, err := reader.ReadNodeWorkerSubmissionStatus(ctx, group, plan.SourceCommit, plan.DeclarationDigest)
		testkit.Requiref(t, !(err != nil || retry.JournalDigest != j.Digest || retry.Result == nil || retry.Result.Outcome != "reverted"), "%s did not retain the non-successful outcome: %+v %v", outcome, retry, err)
		return
	}
	w := waitForEvidence(reader, false)
	rawWitness, err := json.Marshal(w)
	testkit.NoErr(t, err)
	witnessObject := armObject.DeepCopy()
	witnessObject.Name = "fugue-node-worker-canary-witness-" + w.JournalDigest[7:39]
	witnessObject.Labels["fugue.pro/authority-kind"] = "node-worker-canary-witness"
	witnessObject.Data["canary.json"] = string(rawWitness)
	eventRuntime.enqueueCanary(witnessObject, false)
	testkit.Require(t, len(eventRuntime.canaries[group]) == 1, "missing witness event")
	witnessNotice := <-eventRuntime.canaries[group]
	testkit.Require(t, wake.accept(ctx, reader, verifier, witnessNotice), "new sealed witness did not wake its live claim")
	testkit.Require(t, !wake.accept(ctx, reader, verifier, witnessNotice), "duplicate witness repeated reconciliation")
	a, err := current()
	testkit.NoErr(t, err)
	testkit.NoErr(t, w.ValidateCutover(fence, arm, a, time.Now().UTC()))
	all, err := inventory()
	testkit.NoErr(t, err)
	inv, err := json.Marshal(map[string]any{"count": len(all), "active": all})
	testkit.NoErr(t, err)
	testkit.Require(t, !(len(all) != 3 || !nodeWorkerConnectionInventoryMatches(inv, j.Recipient.PodUID, []releaseguardian.NodeWorkerConnection{w.Witness.Held, w.Witness.Fresh, *w.Witness.ProbeFresh}) || !realFront && (!strings.HasPrefix(w.Witness.Fresh.ID, "public-") || !strings.HasPrefix(w.Witness.ProbeFresh.ID, "probe-"))), "the original public TLS connection and both new ingress sockets were not live together")
	testkit.NoErr(t, reader.RecordNodeWorkerDrainStart(ctx, fence, a, *w.Witness, time.Now().UTC()))
	testkit.NoErr(t, <-finished)
	if realFront {
		rehearseNodeWorkerDrain(t, ctx, cfg, reader, fence)
	}
	receipt, err := reader.ReadNodeWorkerSubmissionStatus(ctx, group, plan.SourceCommit, plan.DeclarationDigest)
	testkit.Requiref(t, !(err != nil || receipt.JournalDigest != j.Digest || receipt.Result == nil || receipt.Result.Outcome != "verified" || receipt.Result.DrainStart == nil || receipt.Result.Activation.Generation != j.Expected.Generation+1), "retry did not read the one acknowledged activation: %+v %v", receipt, err)
	testkit.Require(t, reader.ReserveNodeWorkerSubmission(ctx, j, plan.SourceCommit, digest("9")) != nil, "changed declaration could reuse the original submission")
}

func rehearseNodeWorkerDrain(t *testing.T, ctx context.Context, cfg edgegroupfront.Config, store *releaseguardian.AuthorityStore, fence releaseguardian.NodeWorkerFence) {
	t.Helper()
	grant, err := store.ProjectNodeWorkerDrain(ctx, fence, time.Now().UTC())
	testkit.NoErr(t, err)
	raw, err := json.Marshal(grant)
	testkit.NoErr(t, err)
	testkit.NoErr(t, os.WriteFile(cfg.WorkerDrainGrantPath, raw, 0600))
	var forced uint64
	waitRehearsal(t, ctx, "Front natural drain", func() bool {
		metrics, err := observeNodeWorkerDrain(ctx, "http://"+cfg.HealthAddr+"/metrics", grant)
		forced = metrics.forced
		return err == nil && metrics.completed
	})
	testkit.Requiref(t, forced == 0, "expected a natural drain; forced=%d", forced)
	testkit.NoErr(t, store.RecordNodeWorkerFrontDrain(ctx, fence, grant, forced, time.Now().UTC()))
	testkit.NoErr(t, store.FinalizeNodeWorker(ctx, fence))
	got, err := store.ReadNodeWorkerStatus(ctx, fence.Journal.Recipient.Group, fence.Journal.Digest)
	testkit.Requiref(t, !(err != nil || got.Phase != "archived" || got.FrontDrain == nil || got.FrontDrain.Forced != 0), "archived operation does not contain the natural drain: %+v %v", got, err)
}

func TestIndependentWorkerPublicationChangesBeforeCommit(t *testing.T) {
	original := routeprobe.Proof{Digest: "sha256:" + strings.Repeat("1", 64), Version: "v1", TrafficRelease: &model.TrafficReleaseBinding{ReleaseID: "full", FencingToken: 1}}
	old := original
	old.Version = "earlier"
	testkit.WantErr(t, testkit.Err(matchingWorkerPublication(original, old)), "candidate still on an earlier route")
	armed := testkit.Must(matchingWorkerPublication(original, original))(t)
	testkit.NoErr(t, verifyArmedPublication(armed, armed, armed))
	testkit.Require(t, errors.Is(verifyWorkerPreparation("", armed), errPreparationUnavailable), "expired preparation was not reported as an unavailable authorization")
	changedPrep := "sha256:" + strings.Repeat("9", 64)
	testkit.Require(t, errors.Is(verifyWorkerPreparation(changedPrep, armed), errPreparationReplaced), "replacement preparation was not identified")
	testkit.WantErr(t, verifyArmedPublication("", armed, armed), "expired preparation allowed commit")
	refresh := original
	refresh.Version = "v2"
	refreshed := testkit.Must(matchingWorkerPublication(refresh, refresh))(t)
	testkit.Require(t, errors.Is(verifyArmedPublication(armed, refreshed, armed), errPublicationChanged), "a newer publication under the same release reused the signed arm")
	replacement := original
	replacement.TrafficRelease = &model.TrafficReleaseBinding{ReleaseID: "new", FencingToken: 2}
	testkit.WantErr(t, testkit.Err(matchingWorkerPublication(original, replacement)), "same route under a different release was treated as ready")
	advanced := testkit.Must(matchingWorkerPublication(replacement, replacement))(t)
	testkit.WantErr(t, verifyArmedPublication(armed, advanced, armed), "both slots advanced beyond the arm")
	testkit.WantErr(t, verifyArmedPublication(advanced, armed, armed), "preparation replaced during arm")
}
