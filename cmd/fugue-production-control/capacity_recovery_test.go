package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/clientmeasurement"
	"fugue/internal/model"
)

func TestCapacityAuthorityCheckValidatesReadOnlyProviderResponse(t *testing.T) {
	for _, tc := range []struct {
		name     string
		want     int
		actual   int
		cache    string
		body     string
		wantPass bool
	}{
		{"admitted", 204, 204, "private, no-store", "", true},
		{"frozen", 503, 503, "private, no-store", `{"error":"external capacity observation is not enabled"}`, true},
		{"old credential denied", 403, 403, "private, no-store", `{"error":"capacity recovery observer authority required"}`, true},
		{"proxy denial", 403, 403, "private, no-store", `{"error":"access denied"}`, false},
		{"proxy outage", 503, 503, "private, no-store", "upstream health check failed", false},
		{"cacheable response", 204, 204, "", "", false},
		{"redirect", 204, 302, "private, no-store", "", false},
		{"unauthorized", 403, 401, "private, no-store", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != capacityRecoveryPath || r.Method != http.MethodGet ||
					r.ContentLength != 0 || r.Header.Get("Authorization") != "Bearer fixture" {
					t.Error("unexpected authority check request")
				}
				w.Header().Set("Cache-Control", tc.cache)
				w.Header().Set("Location", "/different-endpoint")
				w.WriteHeader(tc.actual)
				if tc.body != "" {
					_, _ = w.Write([]byte(tc.body))
				}
			}))
			defer server.Close()
			client := server.Client()
			client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
			got, err := checkCapacityAuthority(t.Context(), client, server.URL, "fixture", tc.want)
			if (err == nil) != tc.wantPass || got != tc.actual {
				t.Fatalf("status=%d err=%v", got, err)
			}
		})
	}
}

func TestCapacityRecoveryObserverUsesOnlyTheClaimedPair(t *testing.T) {
	for _, scenario := range []struct {
		name         string
		result       string
		measurements int
		post         bool
		wantError    bool
	}{
		{name: "no due round", result: "no_due_capacity_round"},
		{name: "blocked", result: "blocked_before_measurement"},
		{name: "exact pair", result: "recorded", measurements: 1, post: true},
		{name: "duplicate attempt", wantError: true},
		{name: "reserved probe address", wantError: true},
		{name: "insufficient remaining permit time", wantError: true},
		{name: "server denied report", wantError: true, measurements: 1, post: true},
		{name: "claim redirect", wantError: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			now := time.Now().UTC()
			expires := now.Add(time.Minute)
			if scenario.name == "insufficient remaining permit time" {
				expires = now.Add(5 * time.Second)
			}
			keys := bundleauth.NewKeyring("test only observer route key", "fixture-key", "", "", nil)
			digest := "sha256:" + strings.Repeat("a", 64)
			plan := model.EdgeClientProbePlan{Schema: "fugue.client-probe-plan/v1", RoundID: "fixture-round", ObserverLabel: "platform-capacity-recovery"}
			for index, address := range []string{"8.8.8.8", "9.9.9.9"} {
				ids := []string{"edge-a", "edge-b"}
				attempt := ids[index]
				if scenario.name == "duplicate attempt" {
					attempt = "same-attempt"
				}
				if scenario.name == "reserved probe address" && index == 1 {
					address = "100.64.0.1"
				}
				permit, err := clientmeasurement.SignPermit(model.EdgeClientProbePermit{
					Schema: "fugue.client-probe-permit/v1", RoundID: plan.RoundID, AttemptID: attempt, ObserverID: digest,
					Hostname: "example.test", Path: "/fixture", TrafficClass: "streaming", EdgeID: ids[index],
					EdgeGroupID: "edge-group-fixture", Address: address, RouteDigest: digest, BundleVersion: "fixture",
					IssuedAt: now, ExpiresAt: expires, BodyBytes: clientmeasurement.BodyBytes,
					BodySeed: strings.Repeat("a", 64), BodySHA256: digest, TargetEdgeIDs: ids,
				}, keys)
				if err != nil {
					t.Fatal(err)
				}
				plan.Permits = append(plan.Permits, permit)
			}
			report := model.EdgeClientProbeReport{Schema: "fugue.client-probe-report/v1", Plan: plan}
			for _, permit := range plan.Permits {
				report.Outcomes = append(report.Outcomes, model.EdgeClientProbeOutcome{
					AttemptID: permit.AttemptID, StartedAt: now, CompletedAt: now, Failure: "connect",
				})
			}
			const token = "fixture-observer-token"
			requests := make(chan string, 4)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests <- r.URL.Path
				if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+token {
					t.Error("observer did not use the scoped API request")
					http.Error(w, "invalid request", http.StatusBadRequest)
					return
				}
				switch r.URL.Path {
				case capacityRecoveryPath:
					if r.ContentLength != 0 {
						t.Error("claim had a caller-supplied body")
					}
					switch scenario.name {
					case "claim redirect":
						http.Redirect(w, r, "/unused", http.StatusTemporaryRedirect)
					case "no due round", "blocked":
						if scenario.name == "blocked" {
							w.Header().Set("X-Fugue-Capacity-Recovery-Blocked", "route_unavailable")
						}
						w.WriteHeader(http.StatusNoContent)
					default:
						_ = json.NewEncoder(w).Encode(plan)
					}
				case capacityRecoveryPath + "/report":
					var submitted model.EdgeClientProbeReport
					if err := json.NewDecoder(r.Body).Decode(&submitted); err != nil || !reflect.DeepEqual(report, submitted) {
						t.Errorf("report differs from the claimed plan and measured outcomes: %v", err)
					}
					if scenario.name == "server denied report" {
						w.WriteHeader(http.StatusConflict)
					} else {
						_, _ = w.Write([]byte(`{"accepted":true,"recovery_result":"capacity_unavailable"}`))
					}
				default:
					t.Error("observer followed an unintended API path")
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(server.Close)
			client := server.Client()
			client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
			measured := 0
			observe := func(ctx context.Context, got model.EdgeClientProbePlan) (model.EdgeClientProbeReport, error) {
				measured++
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 8*time.Second {
					t.Error("measurement lacks the production observer's deadline")
				}
				if !reflect.DeepEqual(plan, got) {
					t.Error("measurement received a changed plan")
				}
				return report, nil
			}
			got, err := observeCapacityRound(t.Context(), client, server.URL, token, observe)
			if (err != nil) != scenario.wantError || got.Status != scenario.result || measured != scenario.measurements {
				t.Fatalf("got %+v, error %v, measurements %d", got, err, measured)
			}
			if len(requests) == 0 || <-requests != capacityRecoveryPath {
				t.Fatal("missing initial claim")
			}
			if scenario.post && (len(requests) != 1 || <-requests != capacityRecoveryPath+"/report") || len(requests) != 0 {
				t.Fatal("unexpected report, redirect, or request replay")
			}
			if scenario.result == "recorded" && (got.RoundID != plan.RoundID || got.Result != "capacity_unavailable" || got.ReportDigest == "") {
				t.Fatalf("missing accepted report reference: %+v", got)
			}
		})
	}
}
