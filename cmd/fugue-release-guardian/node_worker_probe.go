package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/netip"
	"os"
	"reflect"
	"time"

	"fugue/internal/releaseguardian"
	"fugue/internal/routeprobe"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
)

const nodeWorkerProbePort = 15443

// This diagnostic runs in the independent canary Pod, with its existing
// read permissions. It does not claim, arm, or finish a transaction.
func runNodeWorkerProbeReadOnly(args []string, out io.Writer) error {
	if len(args) != 3 || out == nil || os.Getenv("FUGUE_RELEASE_GUARDIAN_ROLE") != "canary-prober" ||
		len(validation.IsDNS1123Subdomain(args[1])) != 0 || args[2] == "" {
		return errors.New("node-worker-probe-readonly requires the canary prober, group, exact Front Pod and UID")
	}
	targets, err := parseTargets(os.Getenv("FUGUE_RELEASE_GUARDIAN_TARGETS"))
	if err != nil || len(targets) == 0 {
		return errors.Join(errors.New("node Worker prober has no configured namespace"), err)
	}
	ns := targets[0].Namespace
	for _, t := range targets {
		if t.Namespace != ns {
			return errors.New("node Worker prober cannot span namespaces")
		}
	}
	probes, err := parseCandidateCanaryProbes(os.Getenv("FUGUE_RELEASE_GUARDIAN_CANDIDATE_CANARY"))
	if err != nil {
		return err
	}
	for _, probe := range probes {
		if probe.GroupID != args[0] {
			continue
		}
		config, err := loadKubeConfig()
		if err != nil {
			return err
		}
		client, err := kubernetes.NewForConfig(config)
		if err != nil {
			return err
		}
		ctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		result, err := qualifyNodeWorkerProber(ctx, client, ns, args[1], args[2], probe)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(map[string]any{
			"schema": "edge-node-worker-prober-readonly/v1", "authorizes_traffic": false,
			"group": probe.GroupID, "samples": 2, "public": result[0], "probe": result[1],
		})
	}
	return errors.New("group has no installed canary profile")
}

func qualifyNodeWorkerProber(ctx context.Context, client kubernetes.Interface, ns, name, uid string, probe candidateCanaryProbe) ([2]releaseguardian.NodeWorkerConnection, error) {
	var result [2]releaseguardian.NodeWorkerConnection
	a, errA := netip.ParseAddrPort(probe.SlotAddresses[releaseguardian.AuthoritySlotA])
	b, errB := netip.ParseAddrPort(probe.SlotAddresses[releaseguardian.AuthoritySlotB])
	if errA != nil || errB != nil || a.Addr() != b.Addr() {
		return result, errors.New("installed canary does not pin one physical ingress")
	}
	pods := client.CoreV1().Pods(ns)
	initial, err := pods.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return result, err
	}
	process, err := repairPodProcess(*initial, ns, "edge-front")
	hostIP, ipErr := netip.ParseAddr(initial.Status.HostIP)
	node := initial.Spec.NodeName
	if err != nil || ipErr != nil || a.Addr().Unmap() != hostIP.Unmap() || string(initial.UID) != uid ||
		initial.Labels["fugue.io/edge-group-id"] != probe.GroupID || node == "" || initial.Labels["fugue.io/edge-node"] != node {
		return result, errors.Join(errors.New("canary is not bound to the requested physical Front"), err)
	}
	requireSameFront := func() error {
		pod, err := pods.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		current, err := repairPodProcess(*pod, ns, "edge-front")
		if err != nil || current != process || pod.UID != initial.UID || pod.Spec.NodeName != node ||
			pod.Status.PodIP != initial.Status.PodIP || pod.Status.HostIP != initial.Status.HostIP ||
			pod.Labels["fugue.io/edge-group-id"] != probe.GroupID || pod.Labels["fugue.io/edge-node"] != node {
			return errors.New("physical Front changed during canary observation")
		}
		return nil
	}
	public, err := routeprobe.OpenHeldTLS(ctx, netip.AddrPortFrom(a.Addr(), 443), probe.Host, candidateTLSRootCAs)
	if err != nil {
		return result, err
	}
	defer public.Close()
	independent, err := routeprobe.OpenHeldTLS(ctx, netip.AddrPortFrom(a.Addr(), nodeWorkerProbePort), probe.Host, candidateTLSRootCAs)
	if err != nil {
		return result, err
	}
	defer independent.Close()
	sessions := []*routeprobe.HeldTLS{public, independent}
	var route routeprobe.Proof
	for round := 0; round < 2; round++ {
		for _, s := range sessions {
			p, err := s.ActiveProof(ctx, probe.Path, node, probe.GroupID)
			if err != nil {
				return result, err
			}
			// Certificate/bundle expiry was evaluated by each observation.
			p.CheckedAt, p.ValidUntil = time.Time{}, time.Time{}
			if route.Digest == "" {
				route = p
			} else if !reflect.DeepEqual(p, route) {
				return result, errors.New("signed route proof changed across the two pinned TLS sessions")
			}
			if err := s.Serving(ctx, probe.Path, probe.ExpectedBodyDigest); err != nil {
				return result, err
			}
		}
		raw, err := readNodeWorkerConnectionInventory(ctx, initial.Status.PodIP)
		if err != nil {
			return result, err
		}
		active, ok := decodeNodeWorkerConnectionInventory(raw)
		if !ok {
			return result, errors.New("Front connection inventory is incomplete")
		}
		for i, s := range sessions {
			ref, err := nodeWorkerConnectionAtSource(active, uid, s.Source(), a.Addr(), time.Now().UTC())
			if err != nil {
				return result, err
			}
			if round == 0 {
				result[i] = ref
			} else if !ref.Same(result[i]) {
				return result, errors.New("TLS socket binding changed during canary observation")
			}
		}
		if result[0].ID == result[1].ID || result[0].Slot != result[1].Slot || result[0].Target != result[1].Target {
			return result, errors.New("the two ingress listeners did not select the same Worker on distinct sockets")
		}
		if err := requireSameFront(); err != nil {
			return result, err
		}
		if round == 0 {
			timer := time.NewTimer(3 * time.Second)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return result, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return result, nil
}

func nodeWorkerConnectionAtSource(active []nodeWorkerConnectionEntry, uid string, source netip.AddrPort, host netip.Addr, now time.Time) (releaseguardian.NodeWorkerConnection, error) {
	var match nodeWorkerConnectionEntry
	count := 0
	for _, c := range active {
		peer, err := netip.ParseAddrPort(c.Source)
		if c.Protocol != "https" || err != nil || peer.Addr().Unmap() != source.Addr() || peer.Port() != source.Port() {
			continue
		}
		match = c
		count++
	}
	target, err := netip.ParseAddrPort(match.Target)
	_, fixedPort := workerSlotPorts(match.Slot)
	if count != 1 || uid == "" || len(match.ID) == 0 || len(match.ID) > 128 || match.StartedAt.IsZero() || match.StartedAt.After(now) ||
		(match.Slot != "a" && match.Slot != "b") || err != nil || target.Addr().Unmap() != host.Unmap() ||
		(target.Port() != fixedPort && target.Port() != 38443) {
		return releaseguardian.NodeWorkerConnection{}, errors.New("TLS socket lacks a unique exact downstream tuple on the pinned Front")
	}
	return match.fact(uid), nil
}
