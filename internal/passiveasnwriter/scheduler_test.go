package passiveasnwriter

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/observationstorage"
	"fugue/internal/passiveasn"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

type passiveASNWriterInputs struct {
	projected observationstorage.PassiveASNInputs
}

func (i *passiveASNWriterInputs) ReadPassiveASNInputs(context.Context) (observationstorage.PassiveASNInputs, bool, error) {
	return i.projected, true, nil
}

func (*passiveASNWriterInputs) ReadPassiveASNDNSCandidates(context.Context, string) ([]evidence.DNSCandidate, error) {
	return nil, nil
}

type writerCommit func(context.Context, time.Time) (bool, error)

func (f writerCommit) CommitPassiveASNObservation(ctx context.Context, at time.Time, _ []string, _ []model.EdgeNetworkSample,
	_ func([]byte, evidence.ClosedWindows) ([]byte, error)) (bool, error) {
	return f(ctx, at)
}

func TestPassiveASNWriterDefersTransportAndEnforcesPersistedCustody(t *testing.T) {
	now := time.Now().UTC()
	inputs := &passiveASNWriterInputs{projected: observationstorage.PassiveASNInputs{Owner: observationstorage.PassiveASNAPIWriter}}
	connected, commits := 0, 0
	var mayCommit bool
	w, err := NewScheduler(inputs, func() Backends {
		connected++
		return passTestBackends{}
	}, writerCommit(func(ctx context.Context, at time.Time) (bool, error) {
		commits++
		if _, bounded := ctx.Deadline(); !bounded || !at.Equal(now) {
			t.Fatal("writer pass lost its deadline or reference time")
		}
		return mayCommit, nil
	}))
	testkit.NoErr(t, err)
	check := func(want PassStatus, refresh bool) {
		t.Helper()
		if got := w.runPass(t.Context(), now); got != refresh || *w.status.Load() != want {
			t.Fatalf("pass status=%q refresh=%t; want %q, %t", *w.status.Load(), got, want, refresh)
		}
	}
	check(PassInactive, false)
	inputs.projected.Owner = observationstorage.PassiveASNObservationWriter
	inputs.projected.Mappings = []platformconfig.DNSClientPolicy{{NodeID: "test"}}
	check(PassNeedsRIS, true)
	testkit.Require(t, !(connected != 0 || commits != 0), "active transport or write reached before custody and mapping")
	inputs.projected.Mappings[0].Rules = []platformconfig.DNSClientRule{{CIDR: "198.51.100.0/24", ASN: "64496"}}
	check(PassContended, false)
	mayCommit = true
	check(PassCommitted, false)
	inputs.projected.Owner = observationstorage.PassiveASNAPIWriter
	w.ris.Store(&passiveasn.Index{SourceAt: now})
	check(PassInactive, false)
	testkit.Require(t, !(connected != 2 || commits != 2), "worker used a previously cached permission after handback")
}

func TestPassiveASNWriterSchedulerStopsDuringPass(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w, err := NewScheduler(&passiveASNWriterInputs{projected: observationstorage.PassiveASNInputs{
		Owner: observationstorage.PassiveASNObservationWriter,
		Mappings: []platformconfig.DNSClientPolicy{{NodeID: "test", Rules: []platformconfig.DNSClientRule{
			{CIDR: "198.51.100.0/24", ASN: "64496"},
		}}},
	}}, func() Backends { return passTestBackends{} }, writerCommit(func(ctx context.Context, _ time.Time) (bool, error) {
		cancel()
		<-ctx.Done()
		return false, ctx.Err()
	}))
	testkit.NoErr(t, err)
	done := make(chan struct{})
	go func() { defer close(done); w.Run(ctx) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("writer scheduler did not shut down")
	}
	testkit.Require(t, w.status.Load() == nil, "a shutdown-interrupted pass must not replace the previous status")
}

func TestPassiveASNWriterMetricsSeparateLocalResultAndDurableState(t *testing.T) {
	var out bytes.Buffer
	progress := Progress{Owner: observationstorage.PassiveASNAPIWriter, ObservedAt: time.Unix(1234, 0)}
	var w Scheduler
	failed := PassFailed
	w.status.Store(&failed)
	w.WriteMetrics(&out, progress, nil)
	for _, want := range []string{
		`fugue_passive_asn_writer_status{status="failed"} 1`,
		`fugue_passive_asn_writer_persisted_owner{owner="api"} 1`,
		`fugue_passive_asn_writer_committed_timestamp_seconds 1234`,
	} {
		testkit.Requiref(t, strings.Contains(out.String(), want), "metrics omitted %q: %s", want, out.String())
	}
	out.Reset()
	w.status.Store(nil)
	w.WriteMetrics(&out, progress, errors.New("private connection details"))
	testkit.Requiref(t, !(strings.Contains(out.String(), "private connection details") || strings.Contains(out.String(), "persisted_owner") ||
		!strings.Contains(out.String(), "fugue_passive_asn_writer_progress_storage_available 0")), "reported stale or sensitive data on failed progress read: %s", out.String())
}
