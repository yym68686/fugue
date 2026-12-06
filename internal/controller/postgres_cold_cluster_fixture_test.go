package controller

import (
	"context"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	runtimepkg "fugue/internal/runtime"
)

// The fixture runner has a namespace-scoped service account, not cluster
// privileges. Only synthetic data in the disposable test cluster is used.
func TestColdDirectAcrossFixtureNodes(t *testing.T) {
	if os.Getenv("FUGUE_COLD_DISPOSABLE_K3S") != "1" {
		t.Skip("requires the disposable two-node K3s fixture")
	}
	const ns = "fugue-cold-copy-fixture"
	const source = "cold-copy-source"
	const receiver = "cold-copy-receiver"
	const claim = "cold-copy-seed"
	const sourceData = "/fixture/pgdata"
	installedNamespace, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
	if err != nil || strings.TrimSpace(string(installedNamespace)) != ns {
		t.Fatal("the fixture is not in its isolated namespace")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	c, err := newKubeClient(ns)
	if err != nil {
		t.Fatal(err)
	}
	worker := os.Getenv("FUGUE_COLD_FIXTURE_WORKER")
	if worker == "" {
		t.Fatal("fixture worker not specified")
	}
	pod, found, err := c.getPod(ctx, ns, source)
	if err != nil || !found || pod.ObservedUID == "" || pod.Spec.NodeName == "" || pod.Spec.NodeName == worker {
		t.Fatalf("source Pod is not on a different node: found=%v node=%s err=%v", found, pod.Spec.NodeName, err)
	}
	original, err := coldSourceEvidenceCommand(ctx, c, ns, source, []string{"python3", "-c", coldProbeProgram, "offline", sourceData})
	if err != nil {
		t.Fatal(err)
	}
	plan := coldStateName("fixture")
	wanted := &coldPostgresState{ServiceID: "fixture", SeedName: claim, TargetClass: "local-path", TargetSize: "512Mi", Image: pod.Spec.Containers[0].Image}
	if err := c.applyObject(ctx, coldSeedPVC(ns, wanted), nil); err != nil {
		t.Fatal(err)
	}
	grant, cert, key, err := makeColdDirectGrant(original, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	secret, _, err := createColdDirectSecret(ctx, c, ns, plan, grant, cert, key)
	if err != nil {
		t.Fatal(err)
	}
	scheduling := runtimepkg.SchedulingConstraints{NodeSelector: map[string]string{kubeHostnameLabelKey: worker}}
	var created kubePod
	if _, err := c.doRequest(ctx, http.MethodPost, "/api/v1/namespaces/"+ns+"/pods", "application/json", coldDirectReceiver(ns, receiver, secret, wanted, scheduling), &created); err != nil || created.ObservedUID == "" {
		t.Fatalf("receiver was not created with an observable identity: %v", err)
	}
	if err := waitForMovableRWOPodReady(ctx, c, ns, receiver, 2*time.Minute); err != nil {
		t.Fatal(err)
	}
	selected, found, err := c.getPod(ctx, ns, receiver)
	if err != nil || !found || selected.Spec.NodeName != worker || selected.ObservedUID != created.ObservedUID {
		t.Fatalf("receiver not bound to intended Pod and node: found=%v node=%s err=%v", found, selected.Spec.NodeName, err)
	}
	address, found, err := c.getPodIP(ctx, ns, receiver)
	if err != nil || !found {
		t.Fatalf("receiver IP not known: %v", err)
	}
	digest, err := execColdDirectSender(ctx, c, ns, source, sourceData, address, grant, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := waitForMovableRWOPodSucceeded(ctx, c, ns, receiver, time.Minute); err != nil {
		t.Fatal(err)
	}
	receipt, err := movableRWOTransferDigest(ctx, c, ns, receiver, "receiver")
	if err != nil || digest != receipt {
		t.Fatalf("stream receipt mismatch: %v", err)
	}
	seed, err := verifyColdSeedFiles(ctx, c, ns, wanted, original, scheduling)
	if err != nil {
		t.Fatal(err)
	}
	after, err := coldSourceEvidenceCommand(ctx, c, ns, source, []string{"python3", "-c", coldProbeProgram, "offline", sourceData})
	if err != nil || after.FileDigest != original.FileDigest || seed.FileDigest != original.FileDigest || seed.ControlDigest != original.ControlDigest || seed.SystemID != original.SystemID {
		t.Fatalf("source or seed diverged: %v", err)
	}
	// Only the disposable seed is made writable for crash recovery, after the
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
			"volumeMounts":    []map[string]string{{"name": "seed", "mountPath": "/seed"}},
		}},
		"volumes": []map[string]any{{"name": "seed", "persistentVolumeClaim": map[string]string{"claimName": claim}}},
	}
	applyMovableRWOScheduling(bootSpec, scheduling)
	var replayPod kubePod
	if _, err := c.doRequest(ctx, http.MethodPost, "/api/v1/namespaces/"+ns+"/pods", "application/json", movableRWOPodObject(ns, boot, nil, bootSpec), &replayPod); err != nil || replayPod.ObservedUID == "" {
		t.Fatalf("failed to start the disposable seed replay: %v", err)
	}
	if err := waitForMovableRWOPodSucceeded(ctx, c, ns, boot, 90*time.Second); err != nil {
		t.Fatal(err)
	}
	finalPod, found, err := c.getPod(ctx, ns, boot)
	if err != nil || !found || finalPod.ObservedUID != replayPod.ObservedUID || finalPod.Spec.NodeName != worker {
		t.Fatalf("seed replay identity or placement changed: %v", err)
	}
	if out, found, err := c.getPodLogs(ctx, ns, boot, "postgres", false, 0); err != nil || !found ||
		!strings.Contains(out, "committed rows, payload and system identity verified") {
		t.Fatalf("seed replay did not verify committed rows and identity: %v", err)
	}
}
