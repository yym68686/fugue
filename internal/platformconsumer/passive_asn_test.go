package platformconsumer

import (
	"context"
	"encoding/json"
	"errors"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPassiveASNRechecksServingOnlyForPossibleAssignmentChange(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		changed bool
		reads   int
	}{{"changed", 404, true, 1}, {"unchanged", 404, false, 1}, {"conflict", 409, true, 1}, {"denied", 403, false, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			a := model.PlatformConsumerAssignment{ArtifactID: "dns", ArtifactKind: model.PlatformArtifactKindDNSAnswerBundle, ExpectedConsumerSetID: "members", ScopeKey: "global", ReleaseChannel: "full", FencingToken: 5}
			reads := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/platform-state/consumers/assignment" {
					w.WriteHeader(tc.status)
					return
				}
				reads++
				if r.URL.Query().Get("serving_only") != "true" || r.Header.Get("Authorization") != "Bearer scoped" {
					t.Error("incorrect serving recheck")
				}
				fresh := a
				if tc.changed {
					fresh.FencingToken++
				}
				_ = json.NewEncoder(w).Encode(model.PlatformConsumerAssignmentResponse{Assignments: []model.PlatformConsumerAssignment{fresh}})
			}))
			defer srv.Close()
			_, err := (Client{BaseURL: srv.URL}).PassiveASN(t.Context(), Identity{Token: "scoped"}, a)
			if err == nil || errors.Is(err, ErrAssignmentChanged) != tc.changed || reads != tc.reads {
				t.Fatalf("rechecks=%d err=%v", reads, err)
			}
		})
	}
}

func TestPassiveASNSeparatesAuthorityMetadataFromRequestURL(t *testing.T) {
	assignment := model.PlatformConsumerAssignment{ArtifactID: "dns-artifact", ExpectedConsumerSetID: "set+one"}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/platform-state/consumers/artifacts/dns-artifact/passive-asn" ||
			len(r.URL.Query()) != 1 || r.URL.Query().Get("expected_consumer_set_id") != assignment.ExpectedConsumerSetID ||
			r.Header.Get("Authorization") != "Bearer component-token" {
			t.Errorf("unexpected passive ASN request: %s %s", r.Method, r.URL)
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(model.PlatformArtifact{ID: "passive-observation"})
	}))
	defer server.Close()
	for _, suffix := range []string{"?authority_service=discovery#unused", "?"} {
		client := Client{BaseURL: server.URL + "/api/" + suffix}
		result, err := client.PassiveASN(context.Background(), Identity{Token: "component-token"}, assignment)
		testkit.Requiref(t, !(err != nil || result.ID != "passive-observation"), "passive observation unavailable: %v", err)
	}
}
