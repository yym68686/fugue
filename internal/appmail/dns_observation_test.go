package appmail

import (
	"context"
	"testing"
	"time"

	"fugue/internal/model"

	"fugue/internal/testkit"
	"github.com/miekg/dns"
)

func TestAppMailDNSMatchesExactRecordsAndRejectsConflictingPolicies(t *testing.T) {
	for _, tc := range []struct {
		kind      string
		want, got []string
		match     bool
	}{
		{"MX", []string{"10 mx.example.test."}, []string{"010 MX.EXAMPLE.TEST"}, true},
		{"MX", []string{"10 mx.example.test."}, []string{"10 mx.example.test.", "20 foreign.example.test."}, false},
		{"CNAME", []string{"relay.example.test."}, []string{"RELAY.EXAMPLE.TEST"}, true},
		{"TXT", []string{"v=spf1 -all"}, []string{"unrelated-verification", "v=spf1 -all"}, true},
		{"TXT", []string{"v=spf1 -all"}, []string{"v=spf1 -all", "v=spf1 +all"}, false},
		{"TXT", []string{"v=DKIM1; p=CaseSensitive"}, []string{"v=DKIM1; p=casesensitive"}, false},
		{"MX", []string{"10 mx.example.test."}, nil, false},
	} {
		if got := DNSMatches(tc.kind, tc.want, tc.got); got != tc.match {
			t.Fatalf("%+v: %v", tc, got)
		}
	}
}

func TestAppMailDNSAnswersJoinTXTChunksAndIgnoreCNAMEChainTargets(t *testing.T) {
	response := &dns.Msg{}
	for _, text := range []string{
		"_key.app.apps.example.test. 60 IN TXT \"v=DKIM1; \" \"p=CaseSensitive\"",
		"foreign.example.test. 60 IN TXT \"forged\"",
		"_key.app.apps.example.test. 60 IN CNAME foreign.example.test.",
	} {
		rr, err := dns.NewRR(text)
		testkit.NoErr(t, err)
		response.Answer = append(response.Answer, rr)
	}
	values, err := dnsAnswerValues(response, "_key.app.apps.example.test", "TXT")
	testkit.Require(t, !(err != nil || len(values) != 1 || values[0] != "v=DKIM1; p=CaseSensitive"), values, err)
	for len(response.Answer) < 40 {
		response.Answer = append(response.Answer, response.Answer[0])
	}
	if _, err := dnsAnswerValues(response, "_key.app.apps.example.test", "TXT"); err == nil {
		t.Fatal("unbounded answers accepted")
	}
}

func TestAppMailDNSObservationIsBoundedAndNeverTreatsResolverFailureAsReady(t *testing.T) {
	rules := []model.AppMailDNSRecord{{Name: "@", Type: "MX", Values: []string{"10 mx.example.test."}}, {Name: "_key", Type: "TXT", Values: []string{"key"}}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	records, state := ObserveDNS(ctx, "app.apps.example.test", rules, func(ctx context.Context, name, kind string) ([]string, error) {
		if kind == "MX" {
			return []string{"10 mx.example.test."}, nil
		}
		testkit.Check(t, name == "_key.app.apps.example.test", name)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	testkit.Require(t, !(state != "pending" || records[0].Status != "match" || records[1].Status != "unknown"), records, state)
	if records, state := ObserveDNS(ctx, "app.apps.example.test", nil, nil); state != "unconfigured" || len(records) != 0 {
		t.Fatal(state)
	}
}
