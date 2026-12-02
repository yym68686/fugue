package automationshadow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/observability"
)

const (
	maxAutomationShadowOutcomeAggregates = 256
	maxAutomationEvidenceBytes           = 1 << 20
)

type ClickHouseEvidence struct {
	exporter observability.ClickHouseExporter
	username string
}

// NewClickHouseEvidence restricts the worker to an authenticated read-only
// endpoint. The request helper never follows an endpoint redirect.
func NewClickHouseEvidence(dsn string) (ClickHouseEvidence, error) {
	target, err := url.Parse(strings.TrimSpace(dsn))
	if err != nil || target.User == nil || target.User.Username() == "" || target.User.Username() == "default" {
		return ClickHouseEvidence{}, errors.New("automation evidence requires a dedicated ClickHouse identity")
	}
	password, present := target.User.Password()
	if !present || password == "" {
		return ClickHouseEvidence{}, errors.New("automation evidence requires an authenticated ClickHouse identity")
	}
	return ClickHouseEvidence{
		exporter: newClickHouseEvidenceExporter(dsn, 5*time.Second),
		username: target.User.Username(),
	}, nil
}

func newClickHouseEvidenceExporter(dsn string, timeout time.Duration) observability.ClickHouseExporter {
	return observability.NewClickHouseExporter(dsn, &http.Client{
		Timeout:       timeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	})
}

func (c ClickHouseEvidence) RequestOutcomes(ctx context.Context, appID string, statusCodes []int, start, end time.Time) ([]model.AutomationRequestOutcomeAggregate, string, error) {
	return RequestOutcomes(ctx, c.queryRows, appID, statusCodes, start, end)
}

func (c ClickHouseEvidence) queryRows(ctx context.Context, query string) ([]map[string]any, error) {
	return c.exporter.QueryCompleteJSONEachRow(ctx, query, maxAutomationEvidenceBytes)
}

// CheckAccess verifies the authenticated identity and the precise columns used
// by the evidence query before the worker reports that it is ready.
func (c ClickHouseEvidence) CheckAccess(ctx context.Context) error {
	rows, err := c.queryRows(ctx, `
SELECT currentUser() AS username, toUInt8(getSetting('readonly') = 2) AS readonly FORMAT JSONEachRow`)
	if err != nil || len(rows) != 1 || rows[0]["username"] != c.username || rows[0]["readonly"] != float64(1) {
		return errors.New("automation ClickHouse read-only identity could not be verified")
	}
	rows, err = c.queryRows(ctx, `
SELECT app_id, ts, edge_id, runtime_id, request_id, trace_id, status_code
FROM request_facts LIMIT 0 FORMAT JSONEachRow`)
	if err != nil || len(rows) != 0 {
		return errors.New("automation ClickHouse evidence columns are unavailable")
	}
	return nil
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
