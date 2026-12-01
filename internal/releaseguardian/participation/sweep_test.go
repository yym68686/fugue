package participation

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model/edgecohort"
	"fugue/internal/productioncontrol"
	"fugue/internal/routeprobe"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func TestSweepKubernetesIsolatesMemberFailureAndDiscardsDrift(t *testing.T) {
	now := time.Now().UTC()
	adopt := true
	policy := productioncontrol.ParticipationPolicy{
		Schema: productioncontrol.BoundParticipationPolicySchema, Namespace: "fixture", Generation: 1,
		Readers: productioncontrol.ParticipationReaders{Guardian: "guardian", CanaryProber: "canary-prober"},
		Members: []productioncontrol.ParticipationMember{
			{Node: "node-a", NodeUID: "uid-a", Group: "cell-a", Component: "release-a", AdoptHold: &adopt, Reason: "network_unavailable"},
			{Node: "unavailable-node", NodeUID: "unavailable-uid", Group: "cell-b"},
			{Node: "node-c", NodeUID: "uid-c", Group: "cell-a", AdoptHold: &adopt,
				Reason: "network_unavailable", StableSeconds: 300},
		},
	}
	snapshot := participationFixtureSnapshot(t, policy, now, "", 0)
	snapshot.Node.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Node"}
	ready := snapshot.Node.DeepCopy()
	ready.Name, ready.UID = "node-c", "uid-c"
	ready.Status.Conditions[0].Status = corev1.ConditionTrue
	recovering := ready.DeepCopy()
	identity, err := json.Marshal(map[string]string{"node": "node-c", "node_uid": "uid-c", "group": "cell-a", "component": ""})
	if err != nil {
		t.Fatal(err)
	}
	state, err := json.Marshal(memberParticipationState{participationStateSchema, digest(identity), ParticipationRecovering, now.Add(-time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	recovering.Annotations[participationAnnotation] = string(state)
	recovering.Annotations[edgecohort.ReleaseHoldAnnotation] = `{"schema":"` + edgecohort.ReleaseHoldSchema + `","node_uid":"uid-c","edge_group_id":"cell-a","reason":"network_unavailable"}`
	peer := ready.DeepCopy()
	peer.Name, peer.UID = "admitted-peer", "uid-admitted-peer"
	peer.Labels[participationEnrollment] = "admitted"
	// The Ready member is screened for phase evidence without reading the
	// reader rollouts until its DNS/heartbeat observation is available.
	projection := func(node string) []byte {
		return []byte(`{"externalIPs":["192.0.2.8"],"externalTrafficPolicy":"Local","ports":[{"name":"https","port":443,"protocol":"TCP","targetPort":8443}],"publishNotReadyAddresses":false,"selector":{"fugue.io/edge-node":"` + node + `"},"type":"ClusterIP"}`)
	}
	service := func(node string) corev1.Service {
		return corev1.Service{
			TypeMeta: metav1.TypeMeta{Kind: "Service", APIVersion: "v1"},
			ObjectMeta: metav1.ObjectMeta{Name: "front-" + node, Namespace: "fixture", UID: "service-uid", ResourceVersion: "20",
				Labels:      map[string]string{frontManagerKey: frontManager},
				Annotations: map[string]string{frontPhase: "serving", frontGeneration: "4", frontDigest: digest(projection(node))}},
			Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, ExternalTrafficPolicy: corev1.ServiceExternalTrafficPolicyLocal,
				Selector: map[string]string{frontNodeKey: node}, ExternalIPs: []string{"192.0.2.8"},
				Ports: []corev1.ServicePort{{Name: "https", Protocol: corev1.ProtocolTCP, Port: 443, TargetPort: intstr.FromInt(8443)}}},
		}
	}
	services := []corev1.Service{service("node-a"), service("node-c")}
	guardian, guardianRS, guardianPod := readerObjects("guardian")
	canary, canaryRS, canaryPod := readerObjects("canary-prober")
	namespaceUID := atomic.Value{}
	namespaceUID.Store("ns-a")
	var namespaceReads atomic.Int32
	var recoverNode atomic.Bool
	var recoveryReads atomic.Int32
	var serviceChanged, heartbeatChanged atomic.Bool
	handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet || req.URL.Query().Has("watch") {
			t.Errorf("unexpected provider request: %s %s", req.Method, req.URL)
			http.Error(w, "not a bounded read", http.StatusMethodNotAllowed)
			return
		}
		var body any
		switch req.URL.Path {
		case "/api/v1/namespaces/fixture":
			namespaceReads.Add(1)
			ns := corev1.Namespace{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
				ObjectMeta: metav1.ObjectMeta{Name: "fixture", UID: "ns-a", ResourceVersion: "1"}}
			if namespaceUID.Load() != "ns-a" {
				ns.UID = "replacement-namespace"
			}
			body = ns
		case "/api/v1/nodes/node-a":
			body = snapshot.Node
		case "/api/v1/nodes/node-c":
			body = ready
			if recoverNode.Load() {
				body = recovering
			}
		case "/api/v1/nodes":
			nodes := []corev1.Node{snapshot.Node, *ready}
			if recoverNode.Load() {
				nodes = []corev1.Node{snapshot.Node, *recovering, *peer}
			}
			body = corev1.NodeList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "NodeList"},
				ListMeta: metav1.ListMeta{ResourceVersion: "14"}, Items: nodes}
		case "/api/v1/namespaces/fixture/services":
			items := append([]corev1.Service(nil), services...)
			if serviceChanged.Load() {
				items[1].ResourceVersion = "23"
			}
			body = corev1.ServiceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceList"},
				ListMeta: metav1.ListMeta{ResourceVersion: "21"}, Items: items}
		case "/api/v1/namespaces/fixture/services/front-node-a":
			body = services[0]
		case "/api/v1/namespaces/fixture/services/front-node-c":
			item := services[1]
			if serviceChanged.Load() {
				item.ResourceVersion = "23"
			}
			body = item
		case "/apis/apps/v1/namespaces/fixture/deployments/guardian":
			body = guardian
		case "/apis/apps/v1/namespaces/fixture/deployments/canary-prober":
			body = canary
		case "/apis/apps/v1/namespaces/fixture/replicasets/guardian-rs":
			body = guardianRS
		case "/apis/apps/v1/namespaces/fixture/replicasets/canary-prober-rs":
			body = canaryRS
		case "/api/v1/namespaces/fixture/pods":
			pod := guardianPod
			if req.URL.Query().Get("labelSelector") == "reader=canary-prober" {
				pod = canaryPod
			}
			body = corev1.PodList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PodList"},
				ListMeta: metav1.ListMeta{ResourceVersion: "22"}, Items: []corev1.Pod{pod}}
		case "/api/v1/namespaces/fixture/configmaps/recovery-fixture":
			recoveryReads.Add(1)
			body = corev1.ConfigMap{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
				ObjectMeta: metav1.ObjectMeta{Name: "recovery-fixture", Namespace: "fixture"}}
		case "/api/v1/nodes/unavailable-node":
			http.NotFound(w, req)
			return
		default:
			t.Errorf("unexpected provider read: %s", req.URL.Path)
			http.NotFound(w, req)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(body); err != nil {
			t.Error(err)
		}
	})
	server := httptest.NewTLSServer(handler)
	defer server.Close()
	var dnsRequests atomic.Int32
	dnsServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		dnsRequests.Add(1)
		if req.Method != http.MethodGet || req.URL.Path != "/v1/edge/nodes/node-c/participation-observation" ||
			req.Header.Get("Authorization") != "Bearer fugue_pc_v1.fixture-node-c" {
			t.Errorf("unexpected DNS observation: %s %s", req.Method, req.URL.Path)
			http.NotFound(w, req)
			return
		}
		reply := map[string]any{"node": "node-c", "group": "cell-a", "public_ipv4": "192.0.2.8",
			"evaluated_at": time.Now().UTC(), "heartbeat_fresh": recoverNode.Load() && !heartbeatChanged.Load(), "dns_state": "allowed",
			"dns_reason": "", "dns_serving_evidence": "not_evaluated"}
		if recoverNode.Load() {
			reply["fresh_until"] = now.Add(time.Hour)
		}
		_ = json.NewEncoder(w).Encode(reply)
	}))
	defer dnsServer.Close()
	policy.Origin = dnsServer.URL
	policy.Kubernetes = &productioncontrol.ParticipationKubernetesBinding{
		Endpoint: server.URL, CADigest: digest(server.Certificate().Raw), NamespaceUID: "ns-a",
	}
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	config := &rest.Config{Host: server.URL, TLSClientConfig: rest.TLSClientConfig{CAData: ca}}
	topology := productioncontrol.VerifiedParticipationTopology{
		Version:      productioncontrol.Version{Generation: 1, Digest: digest([]byte("topology"))},
		IntentDigest: digest([]byte("intent")), ApprovalDigest: digest([]byte("approval")), Policy: policy,
	}
	for _, mode := range []string{"partial", "verified DNS", "token unavailable", "topology changed", "namespace changed",
		"recovery waiting", "recovery unavailable", "recovery routes", "recovery Service changed", "recovery heartbeat changed", "recovery expired proof"} {
		t.Run(mode, func(t *testing.T) {
			namespaceUID.Store("ns-a")
			namespaceReads.Store(0)
			dnsRequests.Store(0)
			recoveryReads.Store(0)
			serviceChanged.Store(false)
			heartbeatChanged.Store(false)
			wantsRecovery := strings.HasPrefix(mode, "recovery ")
			recoverNode.Store(wantsRecovery)
			topologyReads, tokenRequests := 0, 0
			readTopology := func(context.Context) (productioncontrol.VerifiedParticipationTopology, error) {
				topologyReads++
				result := topology
				if mode == "topology changed" && topologyReads == 2 {
					result.Version.Generation++
				}
				return result, nil
			}
			var dns func(string, string) (*DNSObserver, error)
			if mode != "partial" {
				dns = func(origin, node string) (*DNSObserver, error) {
					tokenRequests++
					if origin != policy.Origin || node != "node-c" {
						t.Fatalf("unexpected token request: %q %q", origin, node)
					}
					if mode == "namespace changed" {
						namespaceUID.Store("replacement-namespace")
					}
					if mode == "verified DNS" || wantsRecovery {
						observer, err := NewDNSObserver(origin, "fugue_pc_v1.fixture-node-c")
						if err != nil {
							t.Fatal(err)
						}
						roots := x509.NewCertPool()
						roots.AddCert(dnsServer.Certificate())
						observer.client.Transport.(*http.Transport).TLSClientConfig = &tls.Config{RootCAs: roots}
						return observer, nil
					}
					return nil, errors.New("token unavailable")
				}
			}
			recovery := func(ctx context.Context, kube kubernetes.Interface, namespace string, m productioncontrol.ParticipationMember,
				baseline MemberObservation) (RecoveryObservation, error) {
				if !wantsRecovery || m.Node != "node-c" || baseline.Node.UID != m.NodeUID || namespace != "fixture" {
					t.Fatalf("unexpected recovery invocation: %+v, %+v", m, baseline)
				}
				maps := kube.CoreV1().ConfigMaps(namespace)
				if _, err := maps.Get(ctx, "recovery-fixture", metav1.GetOptions{}); err != nil {
					t.Fatalf("recovery could not use the bound read client: %v", err)
				}
				if _, err := maps.Create(ctx, &corev1.ConfigMap{}, metav1.CreateOptions{}); err == nil {
					t.Fatal("recovery callback unexpectedly gained outbound write access")
				}
				if mode == "recovery unavailable" {
					return RecoveryObservation{}, errors.New("recovery fence unavailable")
				}
				result := RecoveryObservation{Status: "group_worker_code_matches"}
				if mode != "recovery waiting" {
					expiry := time.Now().Add(time.Minute)
					if mode == "recovery expired proof" {
						expiry = time.Now().Add(time.Second)
					}
					serviceChanged.Store(mode == "recovery Service changed")
					heartbeatChanged.Store(mode == "recovery heartbeat changed")
					result.PublicRoutes = &RecoveryRouteObservations{Status: "public_routes_match_committed_bundle", Address: baseline.Service.Address,
						Probes: []RecoveryRouteObservation{{Proof: routeprobe.Proof{ValidUntil: expiry}}}}
				}
				return result, nil
			}
			report, err := sweepKubernetes(t.Context(), readTopology, "fixture", config, dns, recovery, time.Now)
			if mode == "topology changed" || mode == "namespace changed" {
				if err == nil || report.Topology != nil || len(report.Members) != 0 || tokenRequests != 1 {
					t.Fatalf("drift must discard the report: %+v, %v", report, err)
				}
				return
			}
			if err != nil || report.Status != "partial" || report.ExecutionEvidence || len(report.Members) != 3 ||
				report.Topology == nil || *report.Topology != topology.Version || topologyReads != 2 || namespaceReads.Load() != 2 {
				t.Fatalf("unexpected sweep report: %+v, %v", report, err)
			}
			a, b, c := report.Members[0], report.Members[1], report.Members[2]
			if a.Status != "observed" || a.Shadow == nil || a.Shadow.Preview == nil || a.Shadow.Preview.Phase != ParticipationOffline ||
				a.Shadow.Preview.HoldPlan == nil || a.Shadow.Preview.HoldPlan.After[edgecohort.ReleaseHoldAnnotation] == "" {
				t.Fatalf("offline hold proposal missing: %+v", a)
			}
			raw, err := json.Marshal(a)
			if err != nil || strings.Contains(string(raw), `"fixture":"preserve"`) {
				t.Fatalf("unexpected annotation in scheduled log: %s, %v", raw, err)
			}
			if b.Status != "unavailable" || b.Shadow != nil || b.Reason == "" {
				t.Fatalf("failed member must not report a proposal: %+v", b)
			}
			if mode == "partial" && (c.Status != "waiting" || c.Shadow == nil || c.Shadow.Preview != nil || tokenRequests != 0) {
				t.Fatalf("missing DNS evidence should produce a waiting member: %+v", c)
			}
			if mode == "token unavailable" && (c.Status != "unavailable" || c.Shadow != nil || tokenRequests != 1) {
				t.Fatalf("failed token read should fail only that member: %+v", c)
			}
			if mode == "verified DNS" && (c.Status != "observed" || c.Shadow == nil || !c.Shadow.Member.DNSObserved ||
				c.Shadow.Preview == nil || c.Shadow.Preview.Phase != ParticipationActive || tokenRequests != 1 || dnsRequests.Load() != 2) {
				t.Fatalf("expected two matching DNS reads with the exact member token: %+v", c)
			}
			if wantsRecovery {
				if c.Shadow == nil || c.Shadow.Preview == nil || c.Shadow.Preview.Action != ParticipationReviewRecovery ||
					c.Shadow.Preview.HoldPlan != nil || c.Shadow.Waiting == "" || recoveryReads.Load() != 1 {
					t.Fatalf("elapsed stabilization must report diagnostics without authorizing readmission: %+v", c)
				}
				failures := map[string]string{
					"recovery unavailable":       "recovery fence unavailable",
					"recovery Service changed":   "serving Front Service changed",
					"recovery heartbeat changed": "DNS or heartbeat changed",
					"recovery expired proof":     "expired during revalidation",
				}
				if reason, unavailable := failures[mode]; unavailable {
					if c.Status != "unavailable" || c.Recovery != nil || !strings.Contains(c.Reason, reason) {
						t.Fatalf("failed recovery read must stay unavailable: %+v", c)
					}
				} else if c.Status != "waiting" || c.Recovery == nil || c.Recovery.Status != "group_worker_code_matches" {
					t.Fatalf("matching code still waits for independent readmission evidence: %+v", c)
				} else if mode == "recovery routes" && (dnsRequests.Load() != 3 || c.Recovery.PublicRoutes == nil || len(c.Recovery.PublicRoutes.Probes) != 1) {
					t.Fatalf("positive routes require the final bound DNS and Service checks: %+v", c)
				}
			}
		})
	}
	t.Run("unsigned draft uses only pinned provider reads", func(t *testing.T) {
		namespaceUID.Store("ns-a")
		namespaceReads.Store(0)
		dnsRequests.Store(0)
		recoverNode.Store(false)
		serviceChanged.Store(false)

		policy.Members = []productioncontrol.ParticipationMember{policy.Members[0], policy.Members[2]}
		for i := range policy.Members {
			policy.Members[i].Component = "release-a"
			policy.Members[i].Front = "front"
			policy.Members[i].Workers = productioncontrol.ParticipationWorkers{A: "worker-a", B: "worker-b"}
			policy.Members[i].StableSeconds = 300
			policy.Members[i].Probes = []productioncontrol.ParticipationProbe{
				{Host: "first.fixture.invalid", Path: "/"}, {Host: "second.fixture.invalid", Path: "/health"},
			}
		}
		raw, err := json.Marshal(policy)
		if err != nil {
			t.Fatal(err)
		}
		draft, err := productioncontrol.DraftParticipationTopology("fixture", "draft-review", productioncontrol.Version{}, raw)
		if err != nil {
			t.Fatal(err)
		}
		intent, err := draft.Intent.Digest()
		if err != nil {
			t.Fatal(err)
		}
		report, err := SweepKubernetesDraft(t.Context(), draft, config, nil, time.Now)
		if err != nil || report.Kind != "participation_topology_draft_shadow" || report.ExecutionEvidence ||
			report.TopologyIntent != intent || report.TopologyApproval != "" || report.Topology == nil ||
			report.Topology.Generation != policy.Generation || report.Topology.Digest != draft.Intent.TargetDigest ||
			len(report.Members) != 2 || report.Members[0].Status != "observed" || report.Members[1].Status != "waiting" ||
			namespaceReads.Load() != 2 || dnsRequests.Load() != 0 {
			t.Fatalf("draft did not return a bound, approval-free provider preview: %+v, %v", report, err)
		}
		draft.Intent.TargetDigest = digest([]byte("another topology"))
		if _, err := SweepKubernetesDraft(t.Context(), draft, config, nil, time.Now); err == nil || namespaceReads.Load() != 2 {
			t.Fatalf("tampered draft reached the cluster: %v", err)
		}
	})
}
