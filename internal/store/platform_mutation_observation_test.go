package store

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtimeobservation"

	"fugue/internal/testkit"
	"github.com/jackc/pgx/v5"
)

func TestPlatformMutationObservationStagesAndOriginalErrors(t *testing.T) {
	ctx, trace := startPlatformMutationTrace(context.Background(), "platform-release")
	at := trace.started
	trace.now = func() time.Time { return at }
	trace.advance("read-artifact")
	at = at.Add(12 * time.Millisecond)
	trace.advance("verify-members")
	at = at.Add(30 * time.Millisecond)
	trace.advance("read-artifact")
	at = at.Add(8 * time.Millisecond)
	r := &platformMutationRecorder{}
	r.record(trace, ErrConflict)
	got := r.snapshot()["receipts"].([]platformMutationReceipt)
	testkit.Require(t, !(len(got) != 1 || !got[0].Failed || got[0].Failure.ErrorClass != "conflict" || got[0].Operation != runtimeobservation.DatabaseOperationFromContext(ctx)), "missing original operation or classified failure", got)
	want := []platformMutationStage{{"setup", 0}, {"read-artifact", 20}, {"verify-members", 30}}
	testkit.Require(t, !(!reflect.DeepEqual(got[0].Stages, want) || got[0].Stage != "read-artifact"), "repeated and final stages lost their duration", got[0].Stages)
	for _, original := range []error{nil, ErrConflict, ErrNotFound, errors.New("private-error-content")} {
		_, tr := startPlatformMutationTrace(context.Background(), "platform-release")
		testkit.Require(t, tr.finish(original) == original, "diagnostic changed original ordinary error identity")
	}
}

func TestPlatformMutationPublicationWitnessRequiresNewSuccessfulCommit(t *testing.T) {
	release := model.PlatformArtifactRelease{ID: "private-release", ArtifactID: "private-parent",
		ArtifactKind: model.PlatformArtifactKindReleaseSet, ReleaseChannel: model.PlatformArtifactReleaseChannelGray, FencingToken: 11}
	for _, scenario := range []struct {
		name          string
		channel       string
		stage, commit bool
		commitErr     error
		want          bool
	}{
		{"new release", "gray", true, true, nil, true},
		{"idempotent replay", "gray", false, true, nil, false},
		{"shadow publication", "shadow", true, true, nil, false},
		{"failed commit", "gray", true, true, ErrConflict, false},
		{"never reached commit", "gray", true, false, nil, false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			_, tr := startPlatformMutationTrace(t.Context(), "platform-release")
			start := tr.started.UTC()
			at := start
			tr.now = func() time.Time { return at }
			r := release
			r.ReleaseChannel = scenario.channel
			if scenario.stage {
				tr.stagePublication(r)
			}
			calls := 0
			if scenario.commit {
				if err := tr.observePublicationCommit(func() error {
					calls++
					at = at.Add(7 * time.Millisecond)
					return scenario.commitErr
				}); err != scenario.commitErr || calls != 1 {
					t.Fatal("observer changed the original commit result or count", err, calls)
				}
			}
			recorder := &platformMutationRecorder{}
			recorder.record(tr, scenario.commitErr)
			row := recorder.snapshot()["receipts"].([]platformMutationReceipt)[0]
			if (row.Publication != nil) != scenario.want {
				t.Fatal("wrong commit witness presence", row.Publication)
			}
			if !scenario.want {
				return
			}
			tr.publication.FencingToken = 999
			if p := row.Publication; p.FencingToken != 11 || p.Channel != "gray" ||
				!p.CommitStarted.Equal(start) || !p.CommitReturned.Equal(start.Add(7*time.Millisecond)) ||
				len(p.ReleaseHash) != 71 || len(p.ReleaseSetHash) != 71 || p.ReleaseHash == p.ReleaseSetHash {
				t.Fatal("wrong bound or transaction identity", p)
			}
			body, err := json.Marshal(row)
			testkit.Require(t, !(err != nil || strings.Contains(string(body), "private-")), "observation leaked an input or failed to encode", err)
		})
	}
}

func TestPlatformMutationObservationDriverHookRetainsBoundedHeadAndTail(t *testing.T) {
	ctx, trace := startPlatformMutationTrace(context.Background(), "platform-release")
	first := time.Now().UTC()
	for i := 0; i < 100; i++ {
		fact := runtimeobservation.DatabaseQueryFact{ID: uint64(i + 1), BackendPID: 71,
			Connection: 9, ConnectionFirstObserved: first, Fingerprint: runtimeobservation.SQLFingerprint("private-query"),
			Caller: "fugue/internal/store.neutral", Started: first.Add(time.Duration(i) * time.Nanosecond)}
		queryCtx := context.WithValue(ctx, databaseQueryKey{}, fact)
		(&postgresReadTracer{}).TraceQueryEnd(queryCtx, nil, pgx.TraceQueryEndData{})
	}
	r := &platformMutationRecorder{}
	r.record(trace, nil)
	receipt := r.snapshot()["receipts"].([]platformMutationReceipt)[0]
	testkit.Require(t, !(receipt.Completed != 100 || receipt.Omitted != 52 || receipt.Dropped != 0 || len(receipt.Queries) != platformMutationQueryLimit), "query limit or coverage counters incorrect", receipt.Completed, receipt.Omitted, receipt.Dropped, len(receipt.Queries))
	for i, q := range receipt.Queries {
		index := i
		if i >= platformMutationQueryHead {
			index += 52
		}
		testkit.Require(t, !(q.Started != first.Add(time.Duration(index)*time.Nanosecond) || q.BackendPID != 71 || q.Connection != 9 || q.ConnectionFirstObserved != first || q.Failed || q.Fingerprint == ""), "driver identity or bounded head/tail lost", i, q)
	}
	encoded, err := json.Marshal(receipt)
	testkit.Require(t, !(err != nil || strings.Contains(string(encoded), "private-query")), "query content leaked or encoding failed", err)
}

func TestPlatformMutationObservationFailureRetentionAndResponseBudget(t *testing.T) {
	r := &platformMutationRecorder{}
	add := func(failed bool) {
		ctx, trace := startPlatformMutationTrace(context.Background(), "platform-release")
		for i := 0; i < platformMutationQueryLimit; i++ {
			observePlatformMutationQuery(ctx, runtimeobservation.DatabaseQueryFact{BackendPID: ^uint32(0),
				Connection: ^uint64(0), ConnectionFirstObserved: trace.started,
				Fingerprint: strings.Repeat("f", 32), Caller: strings.Repeat("c", 180), Started: trace.started}, nil)
		}
		for i := 0; i < platformMutationLockQueryLimit; i++ {
			observePlatformMutationQuery(ctx, runtimeobservation.DatabaseQueryFact{BackendPID: ^uint32(0),
				Connection: ^uint64(0), ConnectionFirstObserved: trace.started,
				Fingerprint: strings.Repeat("f", 32), Caller: "fugue/internal/store.pgLockPromotionScope", Started: trace.started}, nil)
		}
		for i := 0; i < 40; i++ {
			trace.advance("neutral-fixed-stage-" + strings.Repeat("x", i))
		}
		for i := 0; i < platformAdmissionObservationLimit; i++ {
			admission := beginPlatformAdmissionTrace(ctx, nil)
			dns := beginPlatformDNSReferenceTrace(admission)
			for phase := dnsReferenceAuthentication; phase < dnsReferencePhaseCount; phase++ {
				dns.advance(phase)
			}
			dns.finish()
			for phase := admissionSetup; phase < admissionPhaseCount; phase++ {
				admission.advance(phase)
			}
			admission.finish(nil)
		}
		guard := beginPlatformProducerGuardTrace(ctx)
		for phase := producerGuardReadLanes; phase < producerGuardPhaseCount; phase++ {
			guard.advance(phase)
		}
		guard.finish()
		var err error
		if failed {
			err = errors.New("never-retain-this-error-or-credential")
		}
		r.record(trace, err)
	}
	for i := 0; i < platformMutationReceiptLimit+2; i++ {
		add(true)
	}
	for i := 0; i < platformMutationReceiptLimit+3; i++ {
		add(false)
	}
	snapshot := r.snapshot()
	recent := snapshot["receipts"].([]platformMutationReceipt)
	failures := snapshot["failures"].([]platformMutationReceipt)
	if len(recent) != platformMutationReceiptLimit || len(failures) != platformMutationReceiptLimit || snapshot["failure_evicted"] != uint64(2) || snapshot["evicted"] != uint64(platformMutationReceiptLimit+5) {
		t.Fatal("bounded rings or explicit evictions incorrect", snapshot["evicted"], snapshot["failure_evicted"])
	}
	for _, f := range failures {
		testkit.Require(t, !(!f.Failed || f.Failure.ErrorClass != "unclassified"), "success erased or relabeled failures")
	}
	encoded, err := json.Marshal(snapshot)
	testkit.Require(t, !(err != nil || len(encoded) > 800<<10 || strings.Contains(string(encoded), "never-retain")), "owner-only observation exceeded budget or retained private errors", len(encoded), err)
}

func TestPlatformAdmissionObservationIsBoundedAndRedacted(t *testing.T) {
	ctx, trace := startPlatformMutationTrace(context.Background(), "platform-release")
	at := trace.started
	trace.now = func() time.Time { return at }
	state := &storeProjection{PlatformArtifacts: []model.PlatformArtifact{{ID: "private-artifact-marker"}},
		ExpectedConsumerSets:      []model.PlatformExpectedConsumerSet{{ID: "private-expectation-marker"}},
		PlatformConsumerInstances: []model.PlatformConsumerInstance{{ConsumerID: "private-consumer-marker"}}}
	for i := 0; i < platformAdmissionObservationLimit+1; i++ {
		observation := beginPlatformAdmissionTrace(ctx, state)
		if observation == nil {
			continue
		}
		at = at.Add(5 * time.Millisecond)
		observation.advance(admissionTopology)
		at = at.Add(7 * time.Millisecond)
		observation.value.RequiredConsumers = 2
		observation.value.CapabilityProjections = 2
		observation.value.CapabilityFacts = 5
		observation.advance(admissionCapabilityProjection)
		at = at.Add(11 * time.Millisecond)
		observation.finish(ErrConflict)
	}
	recorder := &platformMutationRecorder{}
	recorder.record(trace, nil)
	receipts := recorder.snapshot()["receipts"].([]platformMutationReceipt)
	testkit.Require(t, !(len(receipts) != 1 || len(receipts[0].Admissions) != platformAdmissionObservationLimit || receipts[0].AdmissionsOmitted != 1), "admission observation limit or omission count incorrect", receipts)
	got := receipts[0].Admissions[0]
	want := []platformMutationStage{{"setup", 5}, {"topology", 7}, {"capability_projection", 11}}
	testkit.Require(t, !(!got.Failed || got.FinalPhase != "capability_projection" || !reflect.DeepEqual(got.Stages, want) ||
		got.Artifacts != 1 || got.ExpectedSets != 1 || got.ServingFacts != 1 || got.RequiredConsumers != 2 ||
		got.CapabilityProjections != 2 || got.CapabilityFacts != 5), "fixed admission phase measurements or bounded counts incorrect", got)
	encoded, err := json.Marshal(receipts[0])
	testkit.Require(t, !(err != nil || strings.Contains(string(encoded), "private-") || len(encoded) > 800<<10), "admission receipt retained private state or exceeded budget", len(encoded), err)
}

func TestPlatformMutationObservationRetainsPromotionLocksAfterPreparationAndQueryChurn(t *testing.T) {
	ctx, trace := startPlatformMutationTrace(context.Background(), "platform-release")
	first := time.Now().UTC()
	sequence := 0
	query := func(caller string, failed bool) {
		sequence++
		fact := runtimeobservation.DatabaseQueryFact{ID: uint64(sequence), BackendPID: 71,
			Connection: 9, ConnectionFirstObserved: first, Fingerprint: runtimeobservation.SQLFingerprint("private-query"),
			Caller: caller, Started: first.Add(time.Duration(sequence) * time.Nanosecond)}
		var err error
		if failed {
			err = errors.New("private-error")
		}
		(&postgresReadTracer{}).TraceQueryEnd(context.WithValue(ctx, databaseQueryKey{}, fact), nil, pgx.TraceQueryEndData{Err: err})
	}
	// Production preparation already exceeded the ordinary first 16 facts;
	// all promotion locks can then fall between that head and the final tail.
	for i := 0; i < 40; i++ {
		query("fugue/internal/store.prepare", false)
	}
	for i := 0; i < 20; i++ {
		query("fugue/internal/store.pgLockPromotionScope", i == 19)
	}
	for i := 0; i < 60; i++ {
		query("fugue/internal/store.persist", false)
	}
	r := &platformMutationRecorder{}
	r.record(trace, ErrConflict)
	receipt := r.snapshot()["receipts"].([]platformMutationReceipt)[0]
	testkit.Require(t, !(receipt.LockCompleted != 20 || receipt.LockOmitted != 12 || len(receipt.Locks) != platformMutationLockQueryLimit || receipt.Dropped != 0), "promotion lock retention or coverage incorrect", receipt.LockCompleted, receipt.LockOmitted, len(receipt.Locks), receipt.Dropped)
	for i, lock := range receipt.Locks {
		index := 41 + i
		if i >= platformMutationLockQueryHead {
			index += 12
		}
		testkit.Require(t, !(lock.Started != first.Add(time.Duration(index)*time.Nanosecond) || lock.BackendPID != 71 || lock.Connection != 9 || lock.Failed != (index == 60)), "original lock driver identity, outcome or head/tail timing lost", i, lock)
	}
	for _, ordinary := range receipt.Queries {
		testkit.Require(t, ordinary.Caller != "fugue/internal/store.pgLockPromotionScope", "fixture did not reproduce loss from ordinary head/tail")
	}
	encoded, err := json.Marshal(receipt)
	testkit.Require(t, !(err != nil || strings.Contains(string(encoded), "private-query") || strings.Contains(string(encoded), "private-error")), "lock observation retained private data", err)
}

func TestPlatformMutationObservationNonblockingAndConcurrent(t *testing.T) {
	r := &platformMutationRecorder{}
	ctx, trace := startPlatformMutationTrace(context.Background(), "platform-release")
	trace.database.mu.Lock()
	observePlatformMutationQuery(ctx, runtimeobservation.DatabaseQueryFact{}, nil)
	trace.database.mu.Unlock()
	testkit.Require(t, trace.database.dropped.Load() == 1, "contended observer blocked instead of explicitly dropping")
	r.mu.Lock()
	r.record(trace, nil)
	r.mu.Unlock()
	testkit.Require(t, r.dropped.Load() == 1, "contended recorder did not explicitly drop")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				ctx, tr := startPlatformMutationTrace(context.Background(), "platform-release")
				observePlatformMutationQuery(ctx, runtimeobservation.DatabaseQueryFact{}, ErrConflict)
				r.record(tr, ErrConflict)
				_ = r.snapshot()
			}
		}()
	}
	wg.Wait()
	testkit.Require(t, r.recorded+r.dropped.Load() == 801, "concurrent completion coverage lost", r.recorded, r.dropped.Load())
}

func TestPlatformMutationObservationPostgresPublicationDriverAndStages(t *testing.T) {
	s, _, _ := inputActivationFixture(t, 0)
	publicationInputValidate(t, s, "activation-root")
	db, err := openPostgresDatabase(s.databaseURL)
	mustNoErr(t, err)
	defer db.Close()
	fresh := &Store{db: db, databaseURL: s.databaseURL}
	fresh.ConfigurePlatformArtifactSigning(s.platformArtifactSigningKeyring())
	ctx, trace := startPlatformMutationTrace(t.Context(), "publication-observation-test")
	trace.advance("prepare-input-admission")
	request := model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}
	proof, pins, err := fresh.prepareCompilerInputPublication(ctx, "activation-root", "", nil, request)
	mustNoErr(t, err)
	_, release, _, _, err := fresh.pgReleasePreparedPlatformArtifact(ctx, "activation-root", request, testPlatformPrincipal(), nil, proof, pins, trace)
	if err = trace.finish(err); err != nil || release.ID == "" {
		t.Fatal("observed publication failed", err)
	}
	operation := runtimeobservation.DatabaseOperationFromContext(ctx)
	var receipt *platformMutationReceipt
	for _, row := range platformMutationObservations.snapshot()["receipts"].([]platformMutationReceipt) {
		if row.Operation == operation {
			receipt = &row
			break
		}
	}
	testkit.Require(t, !(receipt == nil || receipt.Failed || receipt.Stage != "admission-commit" || len(receipt.Queries) == 0 || receipt.Dropped != 0), "real driver completion or admission context was lost", receipt)
	stages := map[string]bool{}
	for _, stage := range receipt.Stages {
		stages[stage.Stage] = true
	}
	for _, stage := range []string{"prepare-input-admission", "admission-publication-locks", "admission-barrier", "admission-verified-pins", "admission-dependencies", "admission-commit-keyring", "admission-commit"} {
		testkit.Require(t, stages[stage], "publication did not retain the original stage", stage)
	}
	for _, query := range receipt.Queries {
		testkit.Require(t, !(query.BackendPID == 0 || query.Connection == 0 || query.ConnectionFirstObserved.IsZero() || query.Fingerprint == "" || query.Finished.Before(query.Started)), "real driver identity or timing missing", query)
	}
	testkit.Require(t, !(receipt.LockCompleted == 0 || len(receipt.Locks) == 0 || receipt.LockOmitted != 0), "real publication promotion lock driver facts missing", receipt.LockCompleted, receipt.LockOmitted)
	for _, lock := range receipt.Locks {
		testkit.Require(t, !(lock.Caller != "fugue/internal/store.pgLockPromotionScope" || lock.BackendPID == 0 || lock.Connection == 0 || lock.Failed || lock.Finished.Before(lock.Started)), "real promotion lock identity or outcome missing", lock)
	}
}
