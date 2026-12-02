package automationshadow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/observability"
)

const maxAutomationShadowOutcomeAggregates = 256

// ClickHouseOutcomes adapts a dedicated analytics credential to the fixed
// automation evidence query. The caller provisions that credential with only
// the request_facts columns used below; this adapter cannot export events.
func ClickHouseOutcomes(dsn string, timeout time.Duration, maxPayloadBytes int64) OutcomeQuery {
	if timeout <= 0 || timeout > 10*time.Second {
		timeout = 10 * time.Second
	}
	if maxPayloadBytes <= 0 || maxPayloadBytes > observability.DefaultClickHouseQueryMaxPayloadBytes {
		maxPayloadBytes = observability.DefaultClickHouseQueryMaxPayloadBytes
	}
	exporter := observability.NewClickHouseExporter(dsn, &http.Client{
		Timeout: timeout,
		// The dedicated credential must never follow an endpoint redirect.
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	})
	queryRows := func(ctx context.Context, query string) ([]map[string]any, error) {
		return exporter.QueryCompleteJSONEachRow(ctx, query, maxPayloadBytes)
	}
	return func(ctx context.Context, appID string, statusCodes []int, start, end time.Time) ([]model.AutomationRequestOutcomeAggregate, string, error) {
		return RequestOutcomes(ctx, queryRows, appID, statusCodes, start, end)
	}
}

// RequestOutcomes obtains bounded application request summaries for a completed window.
func RequestOutcomes(ctx context.Context, queryRows func(context.Context, string) ([]map[string]any, error), appID string, statusCodes []int, windowStartedAt, windowEndedAt time.Time) ([]model.AutomationRequestOutcomeAggregate, string, error) {
	queryText, err := buildAutomationRequestOutcomesQuery(
		appID,
		statusCodes,
		windowStartedAt,
		windowEndedAt,
	)
	if err != nil {
		return nil, "", err
	}
	rows, err := queryRows(ctx, queryText)
	if err != nil {
		return nil, "", err
	}
	return automationRequestOutcomesFromClickHouseRows(rows)
}

func buildAutomationRequestOutcomesQuery(
	appID string,
	statusCodes []int,
	windowStartedAt time.Time,
	windowEndedAt time.Time,
) (string, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" ||
		windowStartedAt.IsZero() ||
		windowEndedAt.IsZero() ||
		!windowEndedAt.After(windowStartedAt) {
		return "", errors.New("automation request outcome query requires an app and a valid window")
	}
	codes := append([]int(nil), statusCodes...)
	sort.Ints(codes)
	normalizedCodes := codes[:0]
	previous := 0
	for _, statusCode := range codes {
		if statusCode < 500 || statusCode > 599 {
			return "", errors.New("automation request outcome query only accepts server-error status codes")
		}
		if len(normalizedCodes) > 0 && statusCode == previous {
			continue
		}
		normalizedCodes = append(normalizedCodes, statusCode)
		previous = statusCode
	}
	if len(normalizedCodes) == 0 || len(normalizedCodes) > 100 {
		return "", errors.New("automation request outcome query requires between 1 and 100 status codes")
	}
	codeValues := make([]string, 0, len(normalizedCodes))
	for _, statusCode := range normalizedCodes {
		codeValues = append(codeValues, strconv.Itoa(statusCode))
	}
	rowLimit := 2 * (maxAutomationShadowOutcomeAggregates + 1)
	return "SELECT " +
		"if(edge_id = '', 'app', 'edge') AS observation_layer, " +
		"status_code, " +
		"if(edge_id = '', runtime_id, edge_id) AS failure_domain, " +
		"uniqExact(if(request_id != '', concat('request:', request_id), concat('trace:', trace_id))) AS request_count " +
		"FROM request_facts WHERE " +
		"app_id = " + observability.QuoteClickHouseString(appID) +
		" AND ts >= " + observability.ClickHouseDateTime64Literal(windowStartedAt) +
		" AND ts < " + observability.ClickHouseDateTime64Literal(windowEndedAt) +
		" AND (request_id != '' OR trace_id != '')" +
		" AND status_code IN (" + strings.Join(codeValues, ",") + ") " +
		"GROUP BY observation_layer, status_code, failure_domain " +
		"ORDER BY observation_layer ASC, status_code ASC, failure_domain ASC " +
		"LIMIT " + strconv.Itoa(rowLimit) + " FORMAT JSONEachRow", nil
}

func automationRequestOutcomesFromClickHouseRows(
	rows []map[string]any,
) ([]model.AutomationRequestOutcomeAggregate, string, error) {
	byLayer := map[string][]model.AutomationRequestOutcomeAggregate{
		"app":  {},
		"edge": {},
	}
	for _, row := range rows {
		layer := strings.TrimSpace(strings.ToLower(fmt.Sprint(row["observation_layer"])))
		if layer != "app" && layer != "edge" {
			return nil, "", fmt.Errorf("unsupported automation observation layer %q", layer)
		}
		statusCode, err := strictAutomationInteger(row["status_code"])
		if err != nil || statusCode < 100 || statusCode > 599 {
			return nil, "", errors.New("automation outcome row has an invalid status code")
		}
		count, err := strictAutomationInteger(row["request_count"])
		if err != nil || count <= 0 {
			return nil, "", errors.New("automation outcome row has an invalid request count")
		}
		failureDomain := strings.TrimSpace(fmt.Sprint(row["failure_domain"]))
		if failureDomain == "<nil>" {
			failureDomain = ""
		}
		if failureDomain != "" {
			failureDomain = layer + ":" + failureDomain
		}
		if len(failureDomain) > 200 {
			return nil, "", errors.New("automation outcome failure domain is too long")
		}
		byLayer[layer] = append(byLayer[layer], model.AutomationRequestOutcomeAggregate{
			StatusCode:    int(statusCode),
			Count:         count,
			FailureDomain: failureDomain,
		})
	}

	layer := "none"
	outcomes := []model.AutomationRequestOutcomeAggregate{}
	if len(byLayer["app"]) > 0 {
		layer = "app"
		outcomes = byLayer["app"]
	} else if len(byLayer["edge"]) > 0 {
		layer = "edge"
		outcomes = byLayer["edge"]
	}
	if len(outcomes) > maxAutomationShadowOutcomeAggregates {
		return nil, "", fmt.Errorf(
			"automation outcome aggregate bound exceeded: got=%d max=%d",
			len(outcomes),
			maxAutomationShadowOutcomeAggregates,
		)
	}
	sort.Slice(outcomes, func(i, j int) bool {
		if outcomes[i].StatusCode != outcomes[j].StatusCode {
			return outcomes[i].StatusCode < outcomes[j].StatusCode
		}
		return outcomes[i].FailureDomain < outcomes[j].FailureDomain
	})
	return outcomes, layer, nil
}

func strictAutomationInteger(value any) (int64, error) {
	switch typed := value.(type) {
	case float64:
		if math.IsNaN(typed) ||
			math.IsInf(typed, 0) ||
			typed != math.Trunc(typed) ||
			typed < -9223372036854775808.0 ||
			typed >= 9223372036854775808.0 {
			return 0, errors.New("non-integral numeric value")
		}
		return int64(typed), nil
	case float32:
		return strictAutomationInteger(float64(typed))
	case json.Number:
		return typed.Int64()
	case int:
		return int64(typed), nil
	case int64:
		return typed, nil
	case int32:
		return int64(typed), nil
	case uint:
		if uint64(typed) > math.MaxInt64 {
			return 0, errors.New("integer overflows int64")
		}
		return int64(typed), nil
	case uint64:
		if typed > math.MaxInt64 {
			return 0, errors.New("integer overflows int64")
		}
		return int64(typed), nil
	case string:
		return strconv.ParseInt(strings.TrimSpace(typed), 10, 64)
	default:
		return 0, fmt.Errorf("unsupported integer type %T", value)
	}
}
