//go:build linux

package observability

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/testkit"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

// Run only inside a fresh, unpublished disposable K3s container.
func TestRemoteCohortOnDisposableK3s(t *testing.T) {
	if os.Getenv("FUGUE_LOG_DISPOSABLE_K3S") != "1" {
		t.Skip("requires disposable K3s fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cfg, err := clientcmd.BuildConfigFromFlags("", "/etc/rancher/k3s/k3s.yaml")
	mustNoErr(t, err)
	testkit.Require(t, cfg.Host == "https://127.0.0.1:6443", "fixture must use the private local Kubernetes endpoint")
	client, err := kubernetes.NewForConfig(cfg)
	mustNoErr(t, err)
	nodes, err := client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	testkit.Requiref(t, !(err != nil || len(nodes.Items) != 1 || !strings.HasPrefix(nodes.Items[0].Name, "fugue-log-cursor-")), "unexpected fixture node inventory: %v", err)
	node := nodes.Items[0]
	const namespace = "fugue-log-cursor-fixture"
	ns, err := client.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
	testkit.Requiref(t, !(err != nil || ns.Labels["fugue.test/log-cursor"] != "disposable"), "missing disposable namespace label: %v", err)
	api := client.CoordinationV1().Leases(namespace)
	for _, scenario := range []string{"grant", "cancel", "handback", "scoped-grant", "scoped-cancel", "scoped-handback"} {
		t.Run(scenario, func(t *testing.T) {
			privateDir := func() string {
				t.Helper()
				dir := t.TempDir()
				mustNoErr(t, os.Chmod(dir, 0700))
				return dir
			}
			now := time.Now().UTC()
			source, err := newLogCheckpoint(api, namespace, "source-"+scenario)
			mustNoErr(t, err)
			seedState, acquired, err := source.acquire(ctx, now)
			testkit.Requiref(t, !(err != nil || !acquired), "cannot initialize fixture predecessor: %v", err)
			source.directory = privateDir()
			seedState.Sources[logCheckpointKey("retained-fixture-source")] = logCheckpointPosition{
				Time: now.Add(-time.Minute).UnixNano(), Visited: now.Unix(),
			}
			mustNoErr(t, source.save(ctx, seedState, now, true))
			b := logCheckpointSeedBinding{LeaseUID: source.lease.UID, ResourceVersion: source.lease.ResourceVersion,
				Pointer: source.lease.Annotations[logCheckpointPointerAnnotation], NodeName: node.Name, NodeUID: node.UID}
			if strings.HasPrefix(scenario, "scoped-") {
				b.Scope = "fg-synthetic,fugue-log-cursor-fixture"
			}
			stage := func() error { return source.stageCohortSeed(ctx, b) }
			if scenario == "scoped-handback" {
				journal := filepath.Join(source.directory, "journal")
				mustNoErr(t, os.Mkdir(journal, 0700))
				const budget = 8 << 20
				spool, err := openLogSpool(journal, budget)
				mustNoErr(t, err)
				mustNoErr(t, errors.Join(spool.append([]byte("[]")), spool.close()))
				stage = func() error { return source.stageDrainedCohortSeed(ctx, b, journal, budget) }
				if err := stage(); err == nil {
					t.Fatal("staged a cohort with an undelivered predecessor batch")
				}
				spool, err = openLogSpool(journal, budget)
				mustNoErr(t, err)
				receipt, _, err := spool.head()
				testkit.Requiref(t, !(err != nil || receipt == ""), "missing pending source receipt: %v", err)
				mustNoErr(t, errors.Join(spool.ack(receipt), spool.close()))
			}
			mustNoErr(t, stage())
			seed, err := source.readStagedCohortSeed(b)
			mustNoErr(t, err)
			empty := ""
			lease, err := api.Create(ctx, &coordinationv1.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: "receiver-" + scenario},
				Spec:       coordinationv1.LeaseSpec{HolderIdentity: &empty},
			}, metav1.CreateOptions{})
			mustNoErr(t, err)
			receiver, err := newLogCheckpoint(api, namespace, lease.Name)
			mustNoErr(t, err)
			receiver.directory, receiver.nodeName, receiver.nodes = privateDir(), node.Name, client.CoreV1().Nodes()
			sourceView, receiverView := *source, *receiver
			sourceView.directory, receiverView.directory = "", ""
			mustNoErr(t, receiver.prepareImportedCohort(ctx, &sourceView, receiver.nodes, lease.UID, b, seed))
			if _, err := api.Update(ctx, lease, metav1.UpdateOptions{}); !apierrors.IsConflict(err) {
				t.Fatalf("real Kubernetes did not fence a stale receiver CAS: %v", err)
			}
			grant := func() error { return receiver.grantRemoteCohort(ctx, &sourceView, receiver.nodes, lease.UID, b) }
			cancel := func() error { return receiverView.cancelCohort(ctx, source, lease.UID, b, true) }
			if err := grant(); err == nil {
				t.Fatal("granted before source withdrawal")
			}
			mustNoErr(t, source.withdrawRemoteCohort(ctx, &receiverView, receiver.nodes, lease.UID, b))
			if _, acquired, err := receiver.acquire(ctx, now); err != nil || acquired {
				t.Fatalf("receiver acquired before grant: %v", err)
			}
			if strings.HasSuffix(scenario, "cancel") {
				mustNoErr(t, cancel())
				if err := grant(); err == nil {
					t.Fatal("granted a cancelled receiver")
				}
				live, err := api.Get(ctx, source.name, metav1.GetOptions{})
				mustNoErr(t, err)
				state, err := source.readCommittedCheckpoint(live)
				testkit.Requiref(t, !(err != nil || len(state.Cohorts) != 0 || !reflect.DeepEqual(seedState.Sources, state.Sources)), "cancel changed source progress: %v", err)
				return
			}
			mustNoErr(t, grant())
			receiver.requireReceiver = true
			if b.Scope != "" {
				receiver.namespaceScope = "fg-synthetic"
				if _, acquired, err := receiver.acquire(ctx, now); acquired || !errors.Is(err, errLogCheckpointOwnership) {
					t.Fatalf("receiver accepted narrower scope: %v", err)
				}
				receiver.namespaceScope, receiver.labelSelector = b.Scope, "unapproved=true"
				if _, acquired, err := receiver.acquire(ctx, now); acquired || !errors.Is(err, errLogCheckpointOwnership) {
					t.Fatalf("receiver accepted narrower label selection: %v", err)
				}
				receiver.labelSelector = ""
			}
			state, acquired, err := receiver.acquire(ctx, now)
			testkit.Requiref(t, !(err != nil || !acquired || !reflect.DeepEqual(seedState.Sources, state.Sources)), "could not reacquire exact receiver progress: %v", err)
			newKey := logCheckpointKey("new-incarnation-on-receiver")
			state.Sources[newKey] = logCheckpointPosition{Time: now.UnixNano(), Visited: now.Unix()}
			mustNoErr(t, receiver.save(ctx, state, now, true))
			if err := cancel(); err == nil {
				t.Fatal("cancelled a receiver after its grant")
			}
			// The source's original resourceVersion is now stale and the
			// old process cannot renew its unscoped ownership.
			if err := source.save(ctx, seedState, now, false); !errors.Is(err, errLogCheckpointOwnership) {
				t.Fatalf("stale predecessor could revise the checkpoint: %v", err)
			}
			if !strings.HasSuffix(scenario, "handback") {
				return
			}
			// The predecessor serves the other cohorts while the receiver is
			// active. Its latest frontier must survive the handback as well.
			incumbent, err := newLogCheckpoint(api, namespace, source.name)
			mustNoErr(t, err)
			incumbent.directory = source.directory
			parentState, acquired, err := incumbent.acquire(ctx, now)
			testkit.Requiref(t, !(err != nil || !acquired || len(parentState.Cohorts) != 1), "predecessor did not resume with its cohort fenced: %v", err)
			otherKey := logCheckpointKey("incumbent-only-incarnation")
			parentState.Sources[otherKey] = logCheckpointPosition{Time: now.Add(time.Second).UnixNano(), Visited: now.Unix()}
			mustNoErr(t, incumbent.save(ctx, parentState, now, true))
			final := handbackBinding(string(lease.UID), receiver.lease.ResourceVersion, receiver.lease.Annotations[logCheckpointPointerAnnotation], b.NodeName, string(b.NodeUID))
			final.Scope = b.Scope
			journal := filepath.Join(receiver.directory, "journal")
			mustNoErr(t, os.Mkdir(journal, 0700))
			const maxJournalBytes = 8 << 20
			retire := func() error {
				return receiver.retireForHandback(ctx, &sourceView, receiver.nodes, final, journal, maxJournalBytes)
			}
			spool, err := openLogSpool(journal, maxJournalBytes)
			mustNoErr(t, err)
			payload := []byte(`[{"message":"fixture-receiver-record"}]`)
			mustNoErr(t, errors.Join(spool.append(payload), spool.close()))
			if err := retire(); err == nil {
				t.Fatal("receiver retired with an unconfirmed durable batch")
			}
			if beforeAck, err := api.Get(ctx, receiver.name, metav1.GetOptions{}); err != nil || beforeAck.ResourceVersion != final.ResourceVersion {
				t.Fatalf("rejected retirement changed the real receiver Lease: %v", err)
			}
			spool, err = openLogSpool(journal, maxJournalBytes)
			mustNoErr(t, err)
			receipt, replay, err := spool.head()
			if err != nil || receipt == "" || !bytes.Equal(replay, payload) {
				_ = spool.close()
				t.Fatalf("journal failed to replay the pending synthetic record: %v", err)
			}
			mustNoErr(t, errors.Join(spool.ack(receipt), spool.close()))
			mustNoErr(t, retire())
			if _, err := api.Update(ctx, receiver.lease, metav1.UpdateOptions{}); !apierrors.IsConflict(err) {
				t.Fatalf("real Kubernetes accepted a stale receiver after retirement: %v", err)
			}
			capsule, err := receiver.readStagedCohortSeed(final)
			mustNoErr(t, err)
			mustNoErr(t, source.restoreHandback(ctx, &receiverView, receiver.nodes, final, capsule))
			live, err := api.Get(ctx, source.name, metav1.GetOptions{})
			mustNoErr(t, err)
			got, err := source.readCommittedCheckpoint(live)
			testkit.Requiref(t, !(err != nil || len(got.Cohorts) != 0 || got.Sources[newKey].Time != state.Sources[newKey].Time ||
				got.Sources[otherKey].Time != parentState.Sources[otherKey].Time), "handback did not preserve both collectors' final progress: %v", err)
			if _, acquired, err := receiver.acquire(ctx, now); acquired || !errors.Is(err, errLogCheckpointOwnership) {
				t.Fatalf("the retired receiver could reacquire after handback: %v", err)
			}
		})
	}
}
