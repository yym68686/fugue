package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/platformconsumer"
	"fugue/internal/platformcontrol"
	"fugue/internal/runtimeobservation"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestConsumerUnavailableCorrelatesOnlyFinalAuthenticatedDNSFailure(t *testing.T) {
	s := &Server{}
	base := runtimeobservation.WithDatabaseOperation(t.Context(), "consumer-heartbeat")
	ctx := withConsumerFailureCorrelation(base, model.PlatformConsumerComponentDNSServer)
	busy := &pgconn.PgError{Code: "55P03", Message: "private diagnostic fixture"}
	s.retainConsumerRequestFailure(ctx, time.Now(), "assignment", "input_recheck", store.ErrConflict)
	detail := store.PlatformInputReadFailure{Phase: "admission", Check: "admission_writer_busy", ErrorClass: "database", SQLState: "55P03"}
	s.retainConsumerRequestFailure(ctx, time.Now(), "trusted_heartbeat", "store_admission", busy, detail)
	w := httptest.NewRecorder()
	writeTrustedPlatformConsumerHeartbeatError(w, busy, ctx)
	rows := s.captureSnapshot().(map[string]any)["consumer_failures"].(map[string]any)["receipts"].([]consumerRequestFailure)
	id := w.Header().Get(platformconsumer.FailureIDHeader)
	testkit.Require(t, !(len(rows) != 2 || w.Code != 503 || len(id) != 32 || rows[1].FailureID != id || rows[0].FailureID == "" || rows[0].FailureID == id ||
		rows[1].StoreAdmission == nil || rows[1].StoreAdmission.Check != detail.Check || rows[1].DatabaseOperation != runtimeobservation.DatabaseOperationFromContext(base)), "missing or ambiguous failure correlation", rows, w.Code)
	for _, test := range []struct {
		ctx context.Context
		err error
	}{
		{withConsumerFailureCorrelation(base, model.PlatformConsumerComponentEdgeWorker), busy},
		{ctx, errors.Join(store.ErrConflict, busy)},
	} {
		w = httptest.NewRecorder()
		writeTrustedPlatformConsumerHeartbeatError(w, test.err, test.ctx)
		testkit.Require(t, w.Header().Get(platformconsumer.FailureIDHeader) == "", "correlation exposed for a non-target response")
	}
}

func TestConsumerInputSelectionFailureKeepsOnlyAllowedFieldNames(t *testing.T) {
	ctx := withConsumerInputReadObservation(context.Background())
	expected := captureSelectionPublication("private-parent", "private-digest", "private-release", "gray", 11)
	observed := captureSelectionPublication("private-next-parent", "private-next-digest", "private-next-release", "full", 12)
	callerInput := observed
	comparison := capturePublicationPair{Expected: expected, Observed: &callerInput}
	observeConsumerInputSelectionFailure(ctx, &comparison,
		"selection.release_id", "selection.release_id", "private-value",
		"selection.fencing_token", "selection.projection_missing",
	)
	observeConsumerInputReadFailure(ctx, "serving_not_selected", store.PlatformInputReadFailure{}, nil, nil)
	detail := consumerInputReadFailureFromContext(ctx)
	testkit.Require(t, !(detail == nil || !reflect.DeepEqual(detail.ChangedFields, []string{
		"selection.release_id", "selection.fencing_token", "selection.projection_missing",
	})), "selection diagnostics were not bounded and deduplicated", detail)
	testkit.Require(t, reflect.DeepEqual(detail.Selection, &comparison), "comparison missing from retained observation", detail)
	detail.Selection.Expected.FencingToken = 999
	detail.Selection.Observed.FencingToken = 999
	comparison.Observed.FencingToken = 998
	observeConsumerInputSelectionFailure(ctx, &comparison, "selection.parent_id")
	detail = consumerInputReadFailureFromContext(ctx)
	testkit.Require(t, !(detail == nil || !reflect.DeepEqual(detail.ChangedFields, []string{
		"selection.release_id", "selection.fencing_token", "selection.projection_missing",
	})), "selection diagnostics changed after the terminal stage", detail)
	testkit.Require(t, reflect.DeepEqual(detail.Selection, &capturePublicationPair{Expected: expected, Observed: &observed}), "comparison changed after the terminal stage", detail)
	raw, err := json.Marshal(detail)
	testkit.Require(t, !(err != nil || strings.Contains(string(raw), "private") || !strings.Contains(string(raw), captureIdentityHash("private-release"))), "comparison exported private input or lost the fingerprint", string(raw), err)
}

func TestConsumerSelectionReadWitnessJoinsExactAssignmentAndBoundsRetention(t *testing.T) {
	ctx := withConsumerInputReadObservation(t.Context())
	at := time.Now().UTC()
	read := func(group, release string, start time.Time) consumerSelectionRead {
		return consumerSelectionRead{
			CohortHash: captureIdentityHash(group),
			Full:       consumerSelectionLaneRead{Started: start, Returned: start.Add(time.Millisecond)},
			Gray:       consumerSelectionLaneRead{Started: start.Add(time.Millisecond), Returned: start.Add(2 * time.Millisecond), ReleaseHash: captureIdentityHash(release)},
		}
	}
	match := model.PlatformConsumerAssignment{ExpectedConsumerSetID: "private-set", ArtifactReleaseID: "private-release"}
	initial := read("private-cohort", "private-prior", at)
	final := read("private-cohort", "private-next", at.Add(time.Second))
	recordConsumerSelectionRead(ctx, match, initial, false)
	for i := range 6 {
		other := model.PlatformConsumerAssignment{ExpectedConsumerSetID: model.NewID("other"), ArtifactReleaseID: match.ArtifactReleaseID}
		recordConsumerSelectionRead(ctx, other, read("other-cohort", "other-release", at.Add(time.Duration(i+1)*time.Millisecond)), false)
	}
	if detail := consumerInputReadFailureFromContext(ctx); detail != nil {
		t.Fatal("successful initial selection was retained as a failure", detail)
	}
	expected := captureSelectionPublication("parent", "digest", match.ArtifactReleaseID, "full", 1)
	observed := captureSelectionPublication("next-parent", "next-digest", "private-next", "gray", 2)
	observeConsumerInputSelectionFailure(ctx, &capturePublicationPair{Expected: expected, Observed: &observed}, "selection.release_id")
	recordConsumerSelectionRead(ctx, match, final, true)
	observeConsumerInputReadFailure(ctx, "serving_not_selected", store.PlatformInputReadFailure{}, nil, nil)
	row := consumerInputReadFailureFromContext(ctx)
	if p := row.SelectionReads; p == nil || p.Initial == nil || *p.Initial != initial || p.Recheck != final ||
		p.InitialOmitted != 3 || p.Recheck.Gray.ReleaseHash != row.Selection.Observed.ReleaseHash {
		t.Fatal("initial and final read bounds do not match the failure", row)
	}
	row.SelectionReads.Initial.CohortHash = "mutated"
	row = consumerInputReadFailureFromContext(ctx)
	raw, err := json.Marshal(row)
	testkit.Require(t, !(err != nil || row.SelectionReads.Initial.CohortHash != initial.CohortHash || strings.Contains(string(raw), "private-")), "read witness shared mutable data or retained raw input", err)
}

func TestConsumerFailurePreservesTypedCauseAndIndependentRetention(t *testing.T) {
	s := &Server{}
	ctx := runtimeobservation.WithDatabaseOperation(context.Background(), "consumer-heartbeat")
	err := errors.Join(store.ErrConflict, &pgconn.PgError{Code: "55P03", Message: "private SQL and identity"})
	s.retainConsumerRequestFailure(ctx, time.Now().UTC(), "trusted_heartbeat", "store_admission", err)
	for range captureReceiptLimit * 2 {
		_, trace := s.beginCaptureTrace(context.Background(), "dns-runtime-facts")
		s.finishCaptureTrace(trace, "ready", nil, 0, 0)
		s.retainConsumerRequestFailure(ctx, time.Now(), "assignment", "resolve", nil)
	}
	v := s.captureSnapshot().(map[string]any)["consumer_failures"].(map[string]any)
	rows := v["receipts"].([]consumerRequestFailure)
	testkit.Require(t, !(len(rows) != 1 || !rows[0].Conflict || rows[0].SQLState != "55P03" || rows[0].DatabaseOperation != runtimeobservation.DatabaseOperationFromContext(ctx) || v["total"] != uint64(1)), "original cause/lineage lost or successful reads evicted failure", v)
	for range consumerFailureLimit + 1 {
		s.retainConsumerRequestFailure(ctx, time.Now(), "private-operation", "private-stage", &pgconn.PgError{Code: "private-state", Message: "private-error"})
	}
	testkit.Require(t, rows[0].Sequence == 1, "snapshot shared eviction backing array")
	v = s.captureSnapshot().(map[string]any)["consumer_failures"].(map[string]any)
	testkit.Require(t, !(len(v["receipts"].([]consumerRequestFailure)) != consumerFailureLimit || v["evicted"] != uint64(2)), "unbounded or unaccounted failures", v)
	raw, _ := json.Marshal(v)
	testkit.Require(t, !strings.Contains(string(raw), "private"), "arbitrary failure input retained")
}

func TestConsumerFailureHeartbeatHandlerRetainsOriginalFailure(t *testing.T) {
	for _, shadow := range []bool{false, true} {
		_, s, _, _, _, _ := setupAppDomainTestServer(t)
		keys := platformcontrol.PlatformComponentIdentityKeyring{ActiveKeyID: "test", Keys: map[string]string{"test": "synthetic-consumer-credential"}}
		token, err := platformcontrol.IssuePlatformComponentIdentity(keys, platformcontrol.PlatformComponentIdentityClaims{
			CredentialID: "test", Component: model.PlatformConsumerComponentEdgeWorker, NodeID: "test-node", ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteBundle},
		}, time.Now(), time.Minute)
		mustNoErr(t, err)
		handler := (&auth.Authenticator{PlatformComponentIdentityKeyring: keys}).RequirePlatformComponent(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.handleVerifiedPlatformConsumerHeartbeat(w, r, shadow)
		}))
		// The exact failing store read is retained; malformed input is outside
		// this provider's coverage and must preserve the existing 400 response.
		for _, body := range []string{`{`, `{"expected_consumer_set_id":"missing-set"}`} {
			r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
			r.Header.Set("Authorization", "Bearer "+token)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			want := http.StatusNotFound
			if body == "{" {
				want = http.StatusBadRequest
			}
			if w.Code != want {
				t.Fatal("original heartbeat rejection changed", w.Code, w.Body.String())
			}
		}
		v := s.captureSnapshot().(map[string]any)["consumer_failures"].(map[string]any)
		rows := v["receipts"].([]consumerRequestFailure)
		wantOperation := "trusted_heartbeat"
		if shadow {
			wantOperation = "shadow_heartbeat"
		}
		testkit.Require(t, !(len(rows) != 1 || rows[0].Operation != wantOperation || rows[0].Stage != "expected_set" || rows[0].DatabaseOperation.ID == 0), "actual heartbeat failure was not observed", v)
	}
}

func TestConsumerFailureConcurrentSnapshots(t *testing.T) {
	s := &Server{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 20 {
				s.retainConsumerRequestFailure(context.Background(), time.Now(), "assignment", "input_recheck", store.ErrConflict)
				_ = s.captureSnapshot()
			}
		})
	}
	wg.Wait()
	v := s.captureSnapshot().(map[string]any)["consumer_failures"].(map[string]any)
	testkit.Require(t, !(v["total"] != uint64(160) || v["evicted"] != uint64(160-consumerFailureLimit)), "concurrent counts lost", v)
}

func TestConsumerInputReadFailureCopiesOnlyFixedFieldNames(t *testing.T) {
	s := &Server{}
	ctx := withConsumerInputReadObservation(t.Context())
	before := consumerArtifactLookup{Artifact: model.PlatformArtifact{ID: "private-artifact", Content: map[string]any{"private-map-key": "private-content"}}}
	after := before
	after.Artifact.ID = "private-other-artifact"
	after.Artifact.Content = map[string]any{"private-other-key": "private-other-content"}
	observeConsumerInputReadFailure(ctx, "assignment_changed", store.PlatformInputReadFailure{}, &before, &after)
	s.retainConsumerRequestFailure(ctx, time.Now(), "assignment", "input_recheck", store.ErrConflict)
	retained := s.captureSnapshot().(map[string]any)["consumer_failures"].(map[string]any)["receipts"].([]consumerRequestFailure)[0]
	testkit.Require(t, !(retained.InputRead == nil || len(retained.InputRead.ChangedFields) != 2), "comparison fields missing", retained)
	ctx.Value(consumerInputReadObservationKey{}).(*consumerInputReadFailure).ChangedFields[0] = "private-mutation"
	raw, _ := json.Marshal(retained)
	testkit.Require(t, !(strings.Contains(string(raw), "private") || !strings.Contains(string(raw), "artifact.content") || !strings.Contains(string(raw), "artifact.id")), "receipt retained values or caller backing memory", string(raw))
}
