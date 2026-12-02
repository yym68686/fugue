package automationshadow

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestClickHouseOutcomesRequiresCompleteEvidence(t *testing.T) {
	for _, test := range []struct {
		name      string
		exception string
		suffix    string
		redirect  bool
	}{
		{name: "complete"},
		{name: "exception header", exception: "396"},
		{name: "exception after valid row", suffix: "Code: 396. DB::Exception: result limit exceeded\n"},
		{name: "redirect", redirect: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/" {
					t.Error("analytics client followed redirect")
					return
				}
				user, pass, ok := r.BasicAuth()
				params := r.URL.Query()
				if !ok || user != "shadow" || pass != "fixture" || r.Method != http.MethodPost ||
					params.Get("result_overflow_mode") != "throw" || params.Get("wait_end_of_query") != "1" ||
					params.Get("max_result_bytes") != fmt.Sprint(maxAutomationEvidenceBytes) || !strings.Contains(params.Get("query"), "FROM request_facts WHERE") {
					t.Error("did not send bounded evidence query with dedicated authentication")
				}
				if test.redirect {
					http.Redirect(w, r, "/unexpected", http.StatusFound)
					return
				}
				if test.exception != "" {
					w.Header().Set("X-ClickHouse-Exception-Code", test.exception)
				}
				fmt.Fprintln(w, `{"observation_layer":"app","status_code":503,"failure_domain":"runtime-a","request_count":"3"}`)
				fmt.Fprint(w, test.suffix)
			}))
			defer server.Close()
			target, err := url.Parse(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			target.User = url.UserPassword("shadow", "fixture")
			start := time.Date(2026, 7, 29, 3, 0, 0, 0, time.UTC)
			evidence, err := NewClickHouseEvidence(target.String())
			if err != nil {
				t.Fatal(err)
			}
			rows, layer, err := evidence.RequestOutcomes(t.Context(), "app", []int{503}, start, start.Add(time.Minute))
			if test.name != "complete" {
				if err == nil || len(rows) != 0 || layer != "" {
					t.Fatalf("unverified evidence accepted: rows=%v layer=%q err=%v", rows, layer, err)
				}
				return
			}
			want := []model.AutomationRequestOutcomeAggregate{{StatusCode: 503, Count: 3, FailureDomain: "app:runtime-a"}}
			if err != nil || layer != "app" || !reflect.DeepEqual(rows, want) {
				t.Fatalf("rows=%v layer=%q err=%v, want %v", rows, layer, err, want)
			}
		})
	}
}

func TestAutomationRequestOutcomeQueryAndLayerSelectionAreBounded(t *testing.T) {
	t.Parallel()

	startedAt := time.Date(2026, 7, 29, 3, 0, 0, 0, time.UTC)
	endedAt := startedAt.Add(2 * time.Minute)
	query, err := buildAutomationRequestOutcomesQuery(
		"app_'quoted",
		[]int{504, 503, 503},
		startedAt,
		endedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{
		"app_id = 'app_\\'quoted'",
		"ts >= parseDateTime64BestEffort",
		"ts < parseDateTime64BestEffort",
		"(request_id != '' OR trace_id != '')",
		"status_code IN (503,504)",
		"uniqExact(if(request_id != '', concat('request:', request_id), concat('trace:', trace_id)))",
		"LIMIT 514 FORMAT JSONEachRow",
	} {
		if !strings.Contains(query, expected) {
			t.Fatalf("query missing %q:\n%s", expected, query)
		}
	}

	outcomes, layer, err := automationRequestOutcomesFromClickHouseRows([]map[string]any{
		{
			"observation_layer": "edge",
			"status_code":       float64(503),
			"failure_domain":    "edge-a",
			"request_count":     float64(9),
		},
		{
			"observation_layer": "app",
			"status_code":       "504",
			"failure_domain":    "runtime-a",
			"request_count":     "3",
		},
		{
			"observation_layer": "app",
			"status_code":       float64(503),
			"failure_domain":    "",
			"request_count":     float64(2),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []model.AutomationRequestOutcomeAggregate{
		{StatusCode: 503, Count: 2},
		{StatusCode: 504, Count: 3, FailureDomain: "app:runtime-a"},
	}
	if layer != "app" || !reflect.DeepEqual(outcomes, want) {
		t.Fatalf("layer selection=%q outcomes=%+v, want app %+v", layer, outcomes, want)
	}

	tooMany := make([]map[string]any, 0, maxAutomationShadowOutcomeAggregates+1)
	for index := 0; index <= maxAutomationShadowOutcomeAggregates; index++ {
		tooMany = append(tooMany, map[string]any{
			"observation_layer": "app",
			"status_code":       503,
			"failure_domain":    fmt.Sprintf("runtime-%03d", index),
			"request_count":     1,
		})
	}
	if _, _, err := automationRequestOutcomesFromClickHouseRows(tooMany); err == nil {
		t.Fatal("outcome aggregate overflow was accepted")
	}
}

func TestStrictAutomationIntegerRejectsFloatInt64Overflow(t *testing.T) {
	t.Parallel()

	if _, err := strictAutomationInteger(float64(9223372036854775808.0)); err == nil {
		t.Fatal("float64 int64 overflow was accepted")
	}
	if got, err := strictAutomationInteger(float64(9)); err != nil || got != 9 {
		t.Fatalf("small integral float rejected: got=%d err=%v", got, err)
	}
}
