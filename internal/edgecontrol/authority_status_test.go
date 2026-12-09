package edgecontrol

import (
	"bytes"
	"context"
	"encoding/json"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestAuthorityGroupReadyPreservesStrictInventoryCursorContract(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 8, 15, 1, 0, 0, 0, time.UTC)
	groupID := "edge-group-country-de"
	store, _, _, authority := groupPromotionFixture(t, groupID, now)
	handler, err := NewAuthorityStatusHandler(store, []string{groupID}, NewAuthorityRuntimeState(func() time.Time { return now }), func() time.Time { return now })
	mustNoErr(t, err)
	request := httptest.NewRequest(http.MethodGet, authorityGroupReadyPath(groupID), nil)
	request.Header.Set("Accept", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	testkit.Requiref(t, !(bytes.Contains(recorder.Body.Bytes(), []byte(`"serving_healthy"`)) ||
		bytes.Contains(recorder.Body.Bytes(), []byte(`"authority_sequence"`)) ||
		bytes.Contains(recorder.Body.Bytes(), []byte(`"candidate_epoch"`))), "inventory cursor response leaked newer fields: %s", recorder.Body.String())
	decoder := json.NewDecoder(bytes.NewReader(recorder.Body.Bytes()))
	decoder.DisallowUnknownFields()
	var cursor authorityInventoryCursorStatus
	if err := decoder.Decode(&cursor); err != nil || cursor.GroupID != groupID || cursor.InventorySequence == 0 ||
		cursor.PublicationSequence != authority.LedgerHead.Sequence {
		t.Fatalf("strict inventory cursor decode: cursor=%+v err=%v body=%s", cursor, err, recorder.Body.String())
	}
}

func TestAuthorityStatusReadsEachGroupStateExactlyOnce(t *testing.T) {
	t.Parallel()

	groups := []string{"edge-group-country-de", "edge-group-country-us", "edge-group-region-test"}
	store, err := OpenPersistentGroupStore(privateStateDir(t))
	mustNoErr(t, err)
	counted := &countingAuthorityStatusStore{AuthorityStatusStore: store, calls: make(map[string]int)}
	now := time.Date(2026, 8, 9, 7, 0, 0, 0, time.UTC)
	handler, err := NewAuthorityStatusHandler(counted, groups, NewAuthorityRuntimeState(func() time.Time { return now }), func() time.Time { return now })
	mustNoErr(t, err)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, AuthorityStatusPathV1, nil))
	testkit.Requiref(t, recorder.Code == http.StatusOK, "authority status code = %d, want %d", recorder.Code, http.StatusOK)
	for _, groupID := range groups {
		if got := counted.calls[groupID]; got != 1 {
			t.Fatalf("group %s state reads = %d, want 1", groupID, got)
		}
	}
}

func TestAuthorityStatusExposesExactWorkerCandidateStageCAS(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 8, 13, 9, 0, 0, 0, time.UTC)
	groupID := "edge-group-region-test"
	store, _, candidate, authority := groupPromotionFixture(t, groupID, now)
	handler, err := NewAuthorityStatusHandler(store, []string{groupID}, NewAuthorityRuntimeState(func() time.Time { return now }), func() time.Time { return now })
	mustNoErr(t, err)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, AuthorityStatusPathV1, nil))
	var status AuthorityStatusSnapshot
	testkit.Requiref(t, !(recorder.Code != http.StatusOK || json.Unmarshal(recorder.Body.Bytes(), &status) != nil || len(status.Groups) != 1), "status=%d body=%s", recorder.Code, recorder.Body.String())
	group := status.Groups[0]
	testkit.Requiref(t, !(group.AuthoritySequence != authority.LedgerHead.Sequence || group.PublicationSequence != authority.LedgerHead.Sequence ||
		group.CurrentPublicationSequence != authority.Published.PublicationSequence || group.CandidateEpoch != candidate.Epoch ||
		group.PublishedBundleDigest != authority.Published.Digest || group.RecoveryEpoch != authority.Published.RecoveryEpoch || !group.BootstrapEligible), "stage CAS status=%+v authority=%+v candidate=%+v", group, authority, candidate)
}

func TestAuthorityStatusSeparatesPreservedPublicationFromServingHealth(t *testing.T) {
	t.Parallel()
	created := time.Date(2026, 8, 13, 9, 0, 0, 0, time.UTC)
	now := created.Add(2 * time.Hour)
	groupID := "edge-group-region-test"
	store, _, _, authority := groupPromotionFixture(t, groupID, created)
	state, err := store.readGroupState(store.groupStatePath(groupID), groupID)
	mustNoErr(t, err)
	state.Published.Bundle.ValidUntil = created.Add(time.Hour)
	state.Published.Digest = signedGroupBundleDigest(state.Published.Bundle)
	state.AuthorityLedger[state.Published.PublicationSequence-1].PublishedBundleDigest = state.Published.Digest
	state.Digest = persistentGroupStateDigest(state)
	mustNoErr(t, validatePersistentGroupState(state, groupID))
	mustNoErr(t, store.writeGroupState(store.groupStatePath(groupID), state))
	handler, err := NewAuthorityStatusHandler(store, []string{groupID}, NewAuthorityRuntimeState(func() time.Time { return now }), func() time.Time { return now })
	mustNoErr(t, err)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, authorityGroupReadyPath(groupID), nil))
	var group AuthorityGroupStatus
	testkit.Requiref(t, !(recorder.Code != http.StatusServiceUnavailable || json.Unmarshal(recorder.Body.Bytes(), &group) != nil || group.Ready || group.ServingHealthy ||
		!group.BootstrapEligible || group.CurrentPublicationSequence != authority.Published.PublicationSequence || group.PublishedBundleDigest == ""), "expired bootstrap status=%d group=%+v", recorder.Code, group)
}

type countingAuthorityStatusStore struct {
	AuthorityStatusStore
	calls map[string]int
}

func (store *countingAuthorityStatusStore) ReadGroupAuthorityStatus(ctx context.Context, groupID string) (AuthorityGroupStoreSnapshot, error) {
	store.calls[groupID]++
	return store.AuthorityStatusStore.ReadGroupAuthorityStatus(ctx, groupID)
}
