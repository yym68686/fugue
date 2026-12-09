package controller

import (
	"context"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
)

// The fixture runner has a namespace-scoped service account, not cluster
// privileges. Only synthetic data in the disposable test cluster is used.
func TestColdDirectAcrossFixtureNodes(t *testing.T) {
	if os.Getenv("FUGUE_COLD_DISPOSABLE_K3S") != "1" {
		t.Skip("requires the disposable two-node K3s fixture")
	}
	runColdCopyFixture(t, coldCopyFixture{namespace: "fugue-cold-copy-fixture", targetNode: os.Getenv("FUGUE_COLD_FIXTURE_WORKER"), storageClass: "local-path"})
}

type coldCopyFixture struct {
	namespace, sourceNode, targetNode, storageClass, sourceUID, image string
}

func TestColdDirectProductionSyntheticOnly(t *testing.T) {
	if os.Getenv("FUGUE_COLD_PRODUCTION_SYNTHETIC") != "1" {
		t.Skip("requires the dedicated production synthetic CI job")
	}
	f := coldCopyFixture{
		namespace: os.Getenv("FUGUE_COLD_FIXTURE_NAMESPACE"), sourceNode: os.Getenv("FUGUE_COLD_FIXTURE_SOURCE"),
		targetNode: os.Getenv("FUGUE_COLD_FIXTURE_WORKER"), storageClass: "fugue-postgres-rwo",
		sourceUID: os.Getenv("FUGUE_COLD_FIXTURE_SOURCE_UID"), image: os.Getenv("FUGUE_COLD_FIXTURE_IMAGE"),
	}
	testkit.Require(t, !(!strings.HasPrefix(f.namespace, "fugue-cold-synthetic-") || f.sourceNode == "" ||
		f.sourceUID == "" || !strings.HasPrefix(f.image, "ghcr.io/cloudnative-pg/postgresql:") || !strings.Contains(f.image, "@sha256:")), "missing synthetic namespace, pinned source Pod or PostgreSQL image")
	runColdCopyFixture(t, f)
}

func runColdCopyFixture(t *testing.T, f coldCopyFixture) {
	t.Helper()
	ns, worker := f.namespace, f.targetNode
	const fixtureLabel = "fugue.pro/cold-copy-synthetic"
	const source = "cold-copy-source"
	const receiver = "cold-copy-receiver"
	const claim = "cold-copy-seed"
	const sourceData = "/fixture/pgdata"
	installedNamespace, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
	testkit.Require(t, !(err != nil || strings.TrimSpace(string(installedNamespace)) != ns), "the fixture is not in its isolated namespace")
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	c, err := newKubeClient(ns)
	mustNoErr(t, err)
	testkit.Require(t, worker != "", "fixture worker not specified")
	pod, found, err := c.getPod(ctx, ns, source)
	testkit.Requiref(t, !(err != nil || !found || pod.ObservedUID == "" || pod.Metadata.DeletionTimestamp != "" ||
		pod.Spec.HostNetwork || pod.Spec.NodeName == "" || pod.Spec.NodeName == worker ||
		len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Name != "postgres"), "source Pod is not on a different node: found=%v node=%s err=%v", found, pod.Spec.NodeName, err)
	testkit.Require(t, !(f.sourceUID != "" && (pod.ObservedUID != f.sourceUID || pod.Spec.NodeName != f.sourceNode ||
		pod.Metadata.Labels[fixtureLabel] != "source" || pod.Spec.Containers[0].Image != f.image ||
		len(pod.Spec.Volumes) != 1 || pod.Spec.Volumes[0].Name != "source-data" || pod.Spec.Volumes[0].PersistentVolumeClaim != nil)), "source Pod does not match the synthetic fixture")
	original, err := coldSourceEvidenceCommand(ctx, c, ns, source, []string{"python3", "-c", coldProbeProgram, "offline", sourceData})
	mustNoErr(t, err)
	plan := coldStateName("fixture")
	wanted := &coldPostgresState{ServiceID: "fixture", SeedName: claim, TargetClass: f.storageClass, TargetSize: "512Mi", Image: pod.Spec.Containers[0].Image}
	if _, err := c.doRequest(ctx, http.MethodPost, "/api/v1/namespaces/"+ns+"/persistentvolumeclaims", "application/json", coldSeedPVC(ns, wanted), nil); err != nil {
		t.Fatalf("new seed claim required: %v", err)
	}
	seedClaim, found, err := c.getPersistentVolumeClaim(ctx, ns, claim)
	testkit.Require(t, !(err != nil || !found || seedClaim.Metadata.UID == "" || seedClaim.Spec.StorageClassName != f.storageClass), "seed claim is not bound to the declared storage class and identity")
	checkClaim := func() {
		current, found, err := c.getPersistentVolumeClaim(ctx, ns, claim)
		testkit.Requiref(t, !(err != nil || !found || current.Metadata.UID != seedClaim.Metadata.UID || current.Spec.StorageClassName != f.storageClass ||
			current.Status.Phase != "Bound" || current.Spec.VolumeName == ""), "exact seed claim did not bind or changed: %v", err)
	}
	checkSource := func() {
		current, found, err := c.getPod(ctx, ns, source)
		testkit.Requiref(t, !(err != nil || !found || current.ObservedUID != pod.ObservedUID || current.Spec.NodeName != pod.Spec.NodeName ||
			current.Metadata.DeletionTimestamp != "" || current.Status.Phase != "Running"), "source Pod changed: %v", err)
	}
	grant, cert, key, err := makeColdDirectGrant(original, time.Now())
	mustNoErr(t, err)
	secret, secretUID, err := createColdDirectSecret(ctx, c, ns, plan, grant, cert, key)
	mustNoErr(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := c.deleteObjectWithUID(cleanup, "/api/v1/namespaces/"+ns+"/secrets/"+secret, secretUID); err != nil {
			t.Error("could not retire the exact synthetic copy credential")
		}
	})
	scheduling := runtimepkg.SchedulingConstraints{NodeSelector: map[string]string{kubeHostnameLabelKey: worker}}
	var created kubePod
	object := coldDirectReceiver(ns, receiver, secret, wanted, scheduling)
	object["metadata"].(map[string]any)["labels"].(map[string]string)[fixtureLabel] = "receiver"
	if _, err := c.doRequest(ctx, http.MethodPost, "/api/v1/namespaces/"+ns+"/pods", "application/json", object, &created); err != nil || created.ObservedUID == "" {
		t.Fatalf("receiver was not created with an observable identity: %v", err)
	}
	mustNoErr(t, waitForMovableRWOPodReady(ctx, c, ns, receiver, 2*time.Minute))
	selected, found, err := c.getPod(ctx, ns, receiver)
	testkit.Requiref(t, !(err != nil || !found || selected.Spec.NodeName != worker || selected.ObservedUID != created.ObservedUID), "receiver not bound to intended Pod and node: found=%v node=%s err=%v", found, selected.Spec.NodeName, err)
	address, found, err := c.getPodIP(ctx, ns, receiver)
	testkit.Requiref(t, !(err != nil || !found), "receiver IP not known: %v", err)
	checkClaim()
	checkSource()
	digest, err := execColdDirectSender(ctx, c, ns, source, sourceData, address, grant, true)
	mustNoErr(t, err)
	mustNoErr(t, waitForMovableRWOPodSucceeded(ctx, c, ns, receiver, time.Minute))
	receipt, err := movableRWOTransferDigest(ctx, c, ns, receiver, "receiver")
	testkit.Requiref(t, !(err != nil || digest != receipt), "stream receipt mismatch: %v", err)
	finalReceiver, found, err := c.getPod(ctx, ns, receiver)
	testkit.Require(t, !(err != nil || !found || finalReceiver.ObservedUID != created.ObservedUID || finalReceiver.Spec.NodeName != worker), "receiver identity changed while reading the direct stream receipt")
	checkSource()
	checkClaim()
	seed, err := verifyColdSeedFiles(ctx, c, ns, wanted, original, scheduling)
	mustNoErr(t, err)
	after, err := coldSourceEvidenceCommand(ctx, c, ns, source, []string{"python3", "-c", coldProbeProgram, "offline", sourceData})
	testkit.Requiref(t, !(err != nil || after.FileDigest != original.FileDigest || seed.FileDigest != original.FileDigest || seed.ControlDigest != original.ControlDigest || seed.SystemID != original.SystemID), "source or seed diverged: %v", err)
	checkSource()
	checkClaim()
	// Only the synthetic seed is made writable for crash recovery, after the
	// receiver is stopped and the read-only verifier proved its exact contents.
	// PostgreSQL listens on a private Unix socket, never a cluster endpoint.
	const boot = "cold-copy-replay"
	const replay = `set -eu
pg_ctl -D /seed/pgdata -l /tmp/postgres.log -o "-c listen_addresses='' -k /tmp" -w start
trap 'pg_ctl -D /seed/pgdata -m fast -w stop >/dev/null' EXIT
rows=$(psql -X -h /tmp -d postgres -v ON_ERROR_STOP=1 -Atc 'SELECT count(*), sum(id), bool_and(payload = md5(id::text)) FROM fixture_rows')
system=$(psql -X -h /tmp -d postgres -v ON_ERROR_STOP=1 -Atc 'SELECT system_identifier FROM pg_control_system()')
[ "$rows" = '1000|500500|t' ]
[ "$system" = "$EXPECTED_SYSTEM_ID" ]
printf '%s\n' 'committed rows, payload and system identity verified'
`
	bootSpec := map[string]any{
		"restartPolicy": "Never", "activeDeadlineSeconds": 100, "automountServiceAccountToken": false,
		"containers": []map[string]any{{
			"name": "postgres", "image": wanted.Image, "command": []string{"sh", "-ec", replay},
			"env":             []map[string]string{{"name": "EXPECTED_SYSTEM_ID", "value": original.SystemID}},
			"securityContext": map[string]any{"runAsUser": original.UID, "runAsGroup": original.GID, "allowPrivilegeEscalation": false},
			"resources":       map[string]any{"requests": map[string]string{"cpu": "25m", "memory": "64Mi"}, "limits": map[string]string{"cpu": "300m", "memory": "256Mi"}},
			"volumeMounts":    []map[string]string{{"name": "seed", "mountPath": "/seed"}},
		}},
		"volumes": []map[string]any{{"name": "seed", "persistentVolumeClaim": map[string]string{"claimName": claim}}},
	}
	applyMovableRWOScheduling(bootSpec, scheduling)
	var replayPod kubePod
	if _, err := c.doRequest(ctx, http.MethodPost, "/api/v1/namespaces/"+ns+"/pods", "application/json", movableRWOPodObject(ns, boot, nil, bootSpec), &replayPod); err != nil || replayPod.ObservedUID == "" {
		t.Fatalf("failed to start the disposable seed replay: %v", err)
	}
	mustNoErr(t, waitForMovableRWOPodSucceeded(ctx, c, ns, boot, 90*time.Second))
	finalPod, found, err := c.getPod(ctx, ns, boot)
	testkit.Requiref(t, !(err != nil || !found || finalPod.ObservedUID != replayPod.ObservedUID || finalPod.Spec.NodeName != worker), "seed replay identity or placement changed: %v", err)
	if out, found, err := c.getPodLogs(ctx, ns, boot, "postgres", false, 0); err != nil || !found ||
		!strings.Contains(out, "committed rows, payload and system identity verified") {
		t.Fatalf("seed replay did not verify committed rows and identity: %v", err)
	}
	checkSource()
	checkClaim()
	t.Log("direct stream digest, persisted seed, committed rows and system identity verified on distinct nodes")
}
