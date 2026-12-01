//go:build !fugue_native_control

package participation

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"os/exec"
	"testing"
	"time"

	"fugue/internal/productioncontrol"
)

func TestParticipationPreviewMatchesLegacyPhaseAndRecoveryBoundary(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is required for cross-runtime migration parity")
	}
	testParticipationPreviewPhaseAndRecoveryBoundary(t, func(t *testing.T, policy productioncontrol.ParticipationPolicy, s ParticipationSnapshot, now time.Time, preview ParticipationPreview) {
		t.Helper()
		// Drive the actual Python dry-run against the same observations.
		// Run only the legacy dry-run, then render the isolated hold with
		// an intercepted patch. No provider client or recovery path runs.
		in, err := json.Marshal(struct {
			Policy   productioncontrol.ParticipationPolicy
			Snapshot ParticipationSnapshot
			Now      time.Time
		}{policy, s, now})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, python, "-B", "-c", legacyParticipationPreviewFixture)
		cmd.Dir, cmd.Stdin = "../../..", bytes.NewReader(in)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("legacy dry-run failed: %v: %s", err, out)
		}
		var actual struct {
			Phase  ParticipationPhase
			Review bool
			Patch  []struct {
				Op, Path string
				Value    json.RawMessage
			}
		}
		if err := json.Unmarshal(out, &actual); err != nil || actual.Phase != preview.Phase ||
			actual.Review != (preview.Action == ParticipationReviewRecovery) {
			t.Fatalf("Go and Python differ: legacy=%s native=%+v error=%v", out, preview, err)
		}
		if preview.HoldPlan == nil {
			if len(actual.Patch) != 0 {
				t.Fatal("legacy proposed an unexpected hold patch")
			}
			return
		}
		if len(actual.Patch) != 3 || actual.Patch[0].Op != "test" || actual.Patch[1].Op != "test" ||
			actual.Patch[0].Path != "/metadata/uid" || actual.Patch[1].Path != "/metadata/resourceVersion" ||
			actual.Patch[2].Op != "add" || actual.Patch[2].Path != "/metadata/annotations" {
			t.Fatalf("legacy does not propose an exact CAS: %s", out)
		}
		var uid, rv string
		var after map[string]string
		if json.Unmarshal(actual.Patch[0].Value, &uid) != nil || json.Unmarshal(actual.Patch[1].Value, &rv) != nil ||
			json.Unmarshal(actual.Patch[2].Value, &after) != nil || uid != preview.NodeUID || rv != preview.ResourceVersion ||
			!maps.Equal(after, preview.HoldPlan.After) || !maps.Equal(preview.HoldPlan.Before, s.Node.Annotations) {
			t.Fatalf("legacy patch and native proposal differ: %s; native=%+v", out, preview.HoldPlan)
		}
	})
}

const legacyParticipationPreviewFixture = `
import json, sys
from contextlib import ExitStack
from unittest.mock import patch
from scripts import reconcile_node_participation as legacy

d = json.load(sys.stdin)
p, s = d['Policy'], d['Snapshot']
member = p['members'][0]
t = s['transport']
cluster_read = None if t is None else (object(), {'spec': {'externalIPs': t['externalIPs']}})
edge_read = None if t is None else {
    'public_ipv4': t['publicIPv4'],
    'observation': {'heartbeat_fresh': t['heartbeatFresh'], 'dns_admission_intent': {
        'state': t['dnsState'], 'reason': t['dnsReason'], 'serving_evidence': t['dnsServingEvidence']}}}

class Fixture(legacy.Participant):
    patch = None
    def get(self, kind, name):
        if kind == 'node' and name == member['node']:
            return s['node']
        if kind == 'daemonset':
            return next(item for item in s['retained'] if item['metadata']['name'] == name)
        raise AssertionError((kind, name))
    def kube(self, *args, **kwargs):
        if args[:2] == ('get', 'nodes'):
            return json.dumps(s['inventory'])
        assert args[:3] == ('patch', 'node', member['node']) and self.patch is None, args
        self.patch = json.loads(args[args.index('-p') + 1])
        return json.dumps(s['node'])
    def readers(self):
        return s['validatedReaderBaseline']
    def public_service(self):
        return cluster_read
    def node_local_snapshot(self, public):
        return None
    def recovery_config(self):
        return {}

with ExitStack() as stack:
    stack.enter_context(patch.object(legacy, 'now', return_value=legacy.timestamp(d['Now'])))
    stack.enter_context(patch.object(legacy, 'read_edge_node', return_value=edge_read))
    recovery = stack.enter_context(patch.object(legacy, 'reconcile', return_value={'verified': False}))
    runner = Fixture(p, member)
    result = runner.run(False)
    assert result['changed'] is False
    node = s['node']
    raw = node['metadata']['annotations'].get(legacy.STATE)
    prior_phase = json.loads(raw)['phase'] if raw is not None else None
    if result['state'] in ('offline', 'recovering') and prior_phase != result['state']:
        runner.transition_node(node, result['state'])
    print(json.dumps(dict(phase=result['state'], review=recovery.called, patch=runner.patch)))
`
