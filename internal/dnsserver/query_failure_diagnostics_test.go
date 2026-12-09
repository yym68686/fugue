package dnsserver

import (
	"encoding/json"
	"io"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestQueryFailureReplayKeepsV1ClassificationAndV2Boundary(t *testing.T) {
	for _, invalidOriginal := range []bool{false, true} {
		t.Run(map[bool]string{false: "recovering", true: "invalid-original"}[invalidOriginal], func(t *testing.T) {
			view, plan, policy, _, now := queryExecutionFixture()
			view.Records = view.Records[:1]
			view.Records[0].AnswerPolicy.Availability = availabilityTestPolicy()
			if invalidOriginal {
				view.Records[0].Candidates = nil
				view.Records[0].Values = nil
			}
			records, err := materializeDNSQueriesVersion(view, &plan, &policy, nil, now, false)
			testkit.Require(t, !(err != nil || len(records) != 1), "historical materialization failed", err)
			_, cause := executeDNSQueryRecordVersion(records[0], dnsGeoHint{}, now, false)
			testkit.Require(t, !(cause == nil || cause.Error() != "invalid DNS availability authorization"), "v1 error semantics changed", cause)
			w := dnsQueryFailureWitness{Schema: "fugue.dns-query-failure/v1", ObservedAt: now, View: view, Plan: plan, Policy: policy, Materialized: records[0], Error: cause.Error()}
			encode := func() []byte {
				w.Digest = ""
				w.Digest, err = platformconfig.Digest(w)
				mustNoErr(t, err)
				raw, err := json.Marshal(w)
				mustNoErr(t, err)
				return raw
			}
			if matched, err := ReplayDNSQueryFailure(encode()); err != nil || !matched {
				t.Fatal("existing v1 evidence no longer replays", matched, err)
			}
			w.Schema = dnsQueryFailureSchema
			if matched, _ := ReplayDNSQueryFailure(encode()); matched {
				t.Fatal("v2 replay used the retired classification or authorization boundary")
			}
			if invalidOriginal {
				if _, err := materializeDNSQueries(view, &plan, &policy, nil, now); err == nil {
					t.Fatal("historical replay weakened live admission")
				}
			}
		})
	}
}

func TestQueryFailureWitnessReplaysMissingRecoveryWithoutAuthorizingServing(t *testing.T) {
	for _, mode := range []string{"no-history", "expired", "failed-path"} {
		t.Run(mode, func(t *testing.T) {
			view, plan, policy, facts, now := queryExecutionFixture()
			view.Records = view.Records[:1]
			view.Records[0].AnswerPolicy.Availability = availabilityTestPolicy()
			for i := range facts {
				at := facts[i].Proof.CheckedAt
				facts[i].ProbeHistory = []time.Time{at.Add(-10 * time.Second), at}
				switch mode {
				case "no-history":
					facts[i].ProbeHistory = nil
				case "expired":
					facts[i].Proof.ValidUntil = now.Add(-time.Second)
				case "failed-path":
					facts[i].Ready = false
					facts[i].Reason = "probe_unavailable"
				}
			}
			before, _ := json.Marshal(view)
			records, err := materializeDNSQueries(view, &plan, &policy, facts, now)
			testkit.Require(t, !(err != nil || len(records) != 1 || len(records[0].Candidates) != 0), "invalid failure fixture", err)
			_, cause := executeDNSQueryRecord(records[0], dnsGeoHint{}, now)
			testkit.Require(t, cause != nil, "missing readiness accepted")
			s := &Service{Config: config.DNSConfig{CachePath: filepath.Join(t.TempDir(), "dns")}, Logger: log.New(io.Discard, "", 0)}
			s.retainDNSQueryFailure(dnsPlatformCandidate{Artifact: model.PlatformArtifact{ID: "artifact", ContentHash: "digest"}}, model.PlatformConsumerAssignment{ExpectedConsumerSetID: "expected", FencingToken: 4}, view, records[0], &plan, &policy, facts, now, dnsGeoHint{}, cause)
			raw, err := os.ReadFile(s.Config.CachePath + ".query-failure.json")
			mustNoErr(t, err)
			if matched, err := ReplayDNSQueryFailure(raw); err != nil || !matched {
				t.Fatal("exact original failure did not replay", matched, err)
			}
			after, _ := json.Marshal(view)
			testkit.Require(t, !(string(before) != string(after) || s.platformServing.Load() != nil), "capture altered authorization or serving")
			var changed dnsQueryFailureWitness
			json.Unmarshal(raw, &changed)
			testkit.Require(t, changed.Schema == dnsQueryFailureSchema, "current failure written under historical semantics")
			changed.Facts[0].Ready = !changed.Facts[0].Ready
			raw, _ = json.Marshal(changed)
			if _, err := ReplayDNSQueryFailure(raw); err == nil {
				t.Fatal("modified witness accepted")
			}
			if _, err = os.Stat(s.Config.CachePath + ".platform-serving.json"); !os.IsNotExist(err) {
				t.Fatal("diagnostics created checkpoint")
			}
		})
	}
}
