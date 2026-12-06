package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/releaseguardian"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"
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
			if calls != tc.calls || (tc.recent && !errors.Is(err, tc.want)) ||
				(!tc.recent && (err == nil || !strings.Contains(err.Error(), "recent observations"))) {
				t.Fatalf("calls=%d err=%v", calls, err)
			}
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
	if err != nil {
		t.Fatal(err)
	}
	digest := func(char string) string { return "sha256:" + strings.Repeat(char, 64) }
	journal.FixedTransport, journal.ProbeServiceUID = true, "00000000-0000-4000-8000-000000000008"
	journal, err = journal.Seal()
	if err != nil {
		t.Fatal(err)
	}
	changed := journal
	changed.CreatedAt = journal.CreatedAt.Add(time.Second)
	changed, err = changed.Seal()
	if err != nil || changed.Digest == journal.Digest {
		t.Fatalf("expected distinct sealed journals: %v", err)
	}
	commit, declaration := strings.Repeat("1", 40), digest("2")
	if err := store.ReserveNodeWorkerSubmission(ctx, journal, commit, declaration); err != nil {
		t.Fatal(err)
	}
	check := func(phase string) {
		t.Helper()
		status, err := readIndependentNodeWorkerClaim(ctx, store, journal, commit, declaration)
		if err != nil || status.Phase != phase || status.JournalDigest != journal.Digest {
			t.Fatalf("exact retry lost the %s journal: %+v, %v", phase, status, err)
		}
		if _, err := readIndependentNodeWorkerClaim(ctx, store, changed, commit, declaration); err == nil || !strings.Contains(err.Error(), "conflicts with the journal") {
			t.Fatalf("changed claim did not conflict with the %s journal: %v", phase, err)
		}
		if _, err := readIndependentNodeWorkerClaim(ctx, store, journal, commit, digest("3")); err == nil {
			t.Fatalf("changed declaration reused the %s journal", phase)
		}
	}
	check("reserved")
	_, err = store.ClaimPlannedNodeWorker(ctx, journal, releaseguardian.NodeWorkerPlan{
		Schema: releaseguardian.NodeWorkerPlanSchema, JournalDigest: journal.Digest, SourceCommit: commit,
		DeclarationDigest: declaration, Scope: releaseguardian.NodeWorkerScopeLocal, TransportDigest: digest("4"),
		ProbeProtocol: releaseguardian.NodeWorkerProbeIndependent,
	})
	if err != nil {
		t.Fatal(err)
	}
	check("claimed")
}

func TestNodeWorkerSealOutputsExactlyTheClaimWireFormat(t *testing.T) {
	_, _, journal := nodeWorkerRuntimeFixture(t)
	want := journal.Digest
	journal.Digest = ""
	unsigned, err := json.MarshalIndent(journal, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := runNodeWorkerSeal(nil, bytes.NewReader(unsigned), &output); err != nil {
		t.Fatal(err)
	}
	parsed, err := edgegroupfront.ReadNodeWorkerJournal(output.Bytes())
	if err != nil || parsed.Digest != want {
		t.Fatalf("release job cannot retain the canonical sealed claim: %v %s", err, parsed.Digest)
	}
	for _, malformed := range []string{
		output.String(),
		string(unsigned) + "{}",
		strings.Replace(string(unsigned), "\"node_uid\"", "\"unexpected\"", 1),
		strings.Repeat(" ", (16<<10)+1) + string(unsigned),
	} {
		output.Reset()
		if err := runNodeWorkerSeal(nil, strings.NewReader(malformed), &output); err == nil || output.Len() != 0 {
			t.Fatal("invalid journal produced claim bytes")
		}
	}
}
