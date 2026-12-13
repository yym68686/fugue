package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fugue/internal/edgegroupfront"
	"fugue/internal/releaseguardian"
	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"
	"strings"
	"testing"
	"time"
)

func TestNodeWorkerClaimWaitsOnlyForProvenPrewriteContention(t *testing.T) {
	ambiguous := errors.New("Lease update reply lost")
	for _, tc := range []struct {
		name            string
		first, want     error
		recent, expired bool
		calls           int
	}{
		{name: "busy then available", first: releaseguardian.ErrNodeWorkerComponentBusy, recent: true, calls: 2},
		{name: "unknown write outcome", first: ambiguous, want: ambiguous, recent: true, calls: 1},
		{name: "bounded", first: releaseguardian.ErrNodeWorkerComponentBusy, want: releaseguardian.ErrNodeWorkerComponentBusy, recent: true, expired: true, calls: 1},
		{name: "freshness lost during contention", first: releaseguardian.ErrNodeWorkerComponentBusy, calls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			wait := time.Second
			if tc.expired {
				wait = 0
			}
			_, err := waitNodeWorkerComponent(context.Background(), func() bool { return calls == 0 || tc.recent },
				wait, time.Millisecond, func() (releaseguardian.NodeWorkerComponentHold, error) {
					calls++
					if calls == 1 {
						return releaseguardian.NodeWorkerComponentHold{}, tc.first
					}
					return releaseguardian.NodeWorkerComponentHold{}, nil
				})
			testkit.Requiref(t, !(calls != tc.calls || (tc.recent && !errors.Is(err, tc.want)) || (!tc.recent && (err == nil || !strings.Contains(err.Error(), "recent observations")))), "calls=%d err=%v", calls, err)
		})
	}
}

func TestIndependentNodeWorkerClaimOnlyResumesExactJournal(t *testing.T) {
	ctx := context.Background()
	activator, client, journal := nodeWorkerRuntimeFixture(t)
	client.PrependReactor("create", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		object := action.(ktesting.CreateAction).GetObject().(*corev1.ConfigMap)
		object.UID, object.ResourceVersion = "test-"+types.UID(object.Name), "1"
		return false, nil, nil
	})
	store, err := releaseguardian.NewAuthorityStore(client, activator.config.Namespace)
	testkit.NoErr(t, err)
	digest := func(char string) string { return "sha256:" + strings.Repeat(char, 64) }
	journal.FixedTransport, journal.ProbeServiceUID = true, "00000000-0000-4000-8000-000000000008"
	journal, err = journal.Seal()
	testkit.NoErr(t, err)
	changed := journal
	changed.CreatedAt = journal.CreatedAt.Add(time.Second)
	changed, err = changed.Seal()
	testkit.Requiref(t, !(err != nil || changed.Digest == journal.Digest), "expected distinct sealed journals: %v", err)
	commit, declaration := strings.Repeat("1", 40), digest("2")
	testkit.NoErr(t, store.ReserveNodeWorkerSubmission(ctx, journal, commit, declaration))
	check := func(phase string) {
		t.Helper()
		status, err := readIndependentNodeWorkerClaim(ctx, store, journal, commit, declaration)
		testkit.Requiref(t, !(err != nil || status.Phase != phase || status.JournalDigest != journal.Digest), "exact retry lost the %s journal: %+v, %v", phase, status, err)
		if _, err := readIndependentNodeWorkerClaim(ctx, store, changed, commit, declaration); err == nil || !strings.Contains(err.Error(), "conflicts with the journal") {
			t.Fatalf("changed claim did not conflict with the %s journal: %v", phase, err)
		}
		testkit.WantErrf(t, testkit.Err(readIndependentNodeWorkerClaim(ctx, store, journal, commit, digest("3"))), "changed declaration reused the %s journal", phase)
	}
	check("reserved")
	testkit.NoErr(t, testkit.Err(store.ClaimPlannedNodeWorker(ctx, journal, releaseguardian.NodeWorkerPlan{Schema: releaseguardian.NodeWorkerPlanSchema, JournalDigest: journal.Digest, SourceCommit: commit, DeclarationDigest: declaration, Scope: releaseguardian.NodeWorkerScopeLocal, TransportDigest: digest("4"), ProbeProtocol: releaseguardian.NodeWorkerProbeIndependent})))
	check("claimed")
}

func TestNodeWorkerProgressBindsSealedJournalToFrontState(t *testing.T) {
	_, _, j := nodeWorkerRuntimeFixture(t)
	input := testkit.Must(json.Marshal(map[string]any{"journal": j, "activation": j.Expected}))(t)
	var out bytes.Buffer
	testkit.NoErr(t, runNodeWorkerProgress(nil, bytes.NewReader(input), &out))
	if out.String() != "pending" {
		t.Fatal(out.String())
	}
	bad := j.Expected
	bad.Generation++
	mismatch := testkit.Must(json.Marshal(map[string]any{"journal": j, "activation": bad}))(t)
	for _, raw := range []string{string(mismatch), `{}`, string(input) + `{}`, strings.Replace(string(input), j.Digest, "", 1),
		strings.Replace(string(input), `"activation"`, `"extra":0,"activation"`, 1), strings.Repeat(" ", 16<<10) + string(input)} {
		out.Reset()
		if err := runNodeWorkerProgress(nil, strings.NewReader(raw), &out); err == nil || out.Len() != 0 {
			t.Fatal("invalid observation returned a phase")
		}
	}
}

func TestNodeWorkerSealOutputsExactlyTheClaimWireFormat(t *testing.T) {
	_, _, journal := nodeWorkerRuntimeFixture(t)
	want := journal.Digest
	journal.Digest = ""
	unsigned, err := json.MarshalIndent(journal, "", "  ")
	testkit.NoErr(t, err)
	var output bytes.Buffer
	testkit.NoErr(t, runNodeWorkerSeal(nil, bytes.NewReader(unsigned), &output))
	parsed, err := edgegroupfront.ReadNodeWorkerJournal(output.Bytes())
	testkit.Requiref(t, !(err != nil || parsed.Digest != want), "release job cannot retain the canonical sealed claim: %v %s", err, parsed.Digest)
	for _, malformed := range []string{output.String(), string(unsigned) + "{}", strings.Replace(string(unsigned), "\"node_uid\"", "\"unexpected\"", 1), strings.Repeat(" ", (16<<10)+1) + string(unsigned)} {
		output.Reset()
		if err := runNodeWorkerSeal(nil, strings.NewReader(malformed), &output); err == nil || output.Len() != 0 {
			t.Fatal("invalid journal produced claim bytes")
		}
	}
}
