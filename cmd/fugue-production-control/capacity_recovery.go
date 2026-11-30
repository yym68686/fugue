package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"fugue/internal/clientmeasurement"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	kubejson "sigs.k8s.io/json"
)

const capacityRecoveryPath = "/v1/admin/edge-recovery/client-probes"
const capacityResponseLimit = 128 << 10

var capacityRecoveryReason = regexp.MustCompile(`^[a-z_]{1,64}$`)

type capacityRecoveryObservation struct {
	Status       string `json:"status"`
	RoundID      string `json:"roundId,omitempty"`
	Result       string `json:"result,omitempty"`
	ReportDigest string `json:"reportDigest,omitempty"`
}

var capacityAuthorityChecks = map[string]int{
	"check-admitted": http.StatusNoContent,
	"check-denied":   http.StatusForbidden,
	"check-frozen":   http.StatusServiceUnavailable,
}

// The worker calls the existing capacity policy's observation endpoints.
// The API alone claims intervals, verifies reports, and updates the checkpoint.
func runCapacityRecoveryObserver(ctx context.Context, args []string, emit func(any) error) error {
	if len(args) != 3 || !filepath.IsAbs(args[1]) {
		return errors.New(usage)
	}
	origin, err := url.Parse(args[0])
	if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil || origin.Opaque != "" ||
		origin.RawQuery != "" || origin.ForceQuery || strings.Contains(args[0], "#") || origin.RawPath != "" ||
		(origin.Path != "" && origin.Path != "/") {
		return errors.New("capacity recovery requires an explicit HTTPS API origin")
	}
	var interval time.Duration
	want, authorityCheck := capacityAuthorityChecks[args[2]]
	if args[2] != "once" && !authorityCheck {
		interval, err = time.ParseDuration(args[2])
		if err != nil || interval < time.Minute || interval > time.Hour {
			return errors.New("capacity recovery observation interval must be between 1m and 1h")
		}
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DisableCompression = true
	transport.MaxResponseHeaderBytes = 32 << 10
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	endpoint := strings.TrimSuffix(origin.String(), "/")
	for ctx.Err() == nil {
		raw, err := readFile(args[1], 4096, true)
		var observed capacityRecoveryObservation
		if err == nil {
			token := strings.TrimSpace(string(raw))
			clear(raw)
			if token == "" || strings.ContainsAny(token, " \t\r\n\x00") {
				err = errors.New("capacity recovery observer token is invalid")
			} else if authorityCheck {
				status, err := checkCapacityAuthority(ctx, client, endpoint, token, want)
				if err != nil {
					return err
				}
				return emit(struct {
					Check      string `json:"check"`
					HTTPStatus int    `json:"httpStatus"`
				}{Check: args[2], HTTPStatus: status})
			} else {
				observed, err = observeCapacityRound(ctx, client, endpoint, token, clientmeasurement.MeasureRound)
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			if interval == 0 {
				return err
			}
			observed = capacityRecoveryObservation{Status: "unavailable", Result: err.Error()}
		}
		if err := emit(observed); err != nil || interval == 0 {
			return err
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}

func checkCapacityAuthority(ctx context.Context, client *http.Client, origin, token string, want int) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+capacityRecoveryPath, nil)
	if err != nil {
		return 0, errors.New("invalid capacity recovery authority request")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := client.Do(req)
	if err != nil {
		return 0, errors.New("capacity recovery authority request failed")
	}
	defer res.Body.Close()
	if res.StatusCode != want || res.Header.Get("Cache-Control") != "private, no-store" {
		return res.StatusCode, fmt.Errorf("capacity recovery authority check received unconfirmed HTTP %d, expected Fugue HTTP %d", res.StatusCode, want)
	}
	// For denials, require the exact handler response. A proxy outage, denied
	// authentication, or an unrelated route is not evidence of API fencing.
	if want != http.StatusNoContent {
		var denial struct {
			Error string `json:"error"`
		}
		raw, err := io.ReadAll(io.LimitReader(res.Body, 1025))
		if err != nil || len(raw) > 1024 {
			return res.StatusCode, errors.New("invalid capacity recovery authority response")
		}
		expected := "capacity recovery observer authority required"
		if want == http.StatusServiceUnavailable {
			expected = "external capacity observation is not enabled"
		}
		if json.Unmarshal(raw, &denial) != nil || denial.Error != expected {
			return res.StatusCode, errors.New("capacity recovery authority denial did not match the Fugue handler")
		}
	}
	return res.StatusCode, nil
}

func observeCapacityRound(ctx context.Context, client *http.Client, origin, token string,
	measure func(context.Context, model.EdgeClientProbePlan) (model.EdgeClientProbeReport, error)) (capacityRecoveryObservation, error) {
	var observation capacityRecoveryObservation
	var plan model.EdgeClientProbePlan
	blocked, status, err := capacityRecoveryRequest(ctx, client, origin+capacityRecoveryPath, token, nil, &plan)
	if err != nil {
		return observation, err
	}
	if status == http.StatusNoContent {
		if blocked == "" {
			return capacityRecoveryObservation{Status: "no_due_capacity_round"}, nil
		}
		return capacityRecoveryObservation{Status: "blocked_before_measurement", Result: blocked}, nil
	}
	if err := validateCapacityPair(plan, time.Now().UTC()); err != nil {
		return observation, err
	}
	roundCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	report, err := measure(roundCtx, plan)
	cancel()
	if err != nil {
		return observation, errors.New("capacity recovery measurement could not complete")
	}
	if _, err := clientmeasurement.ValidateReport(report); err != nil {
		return observation, errors.New("capacity recovery measurement did not produce a valid paired report")
	}
	raw, err := json.Marshal(report)
	if err != nil || len(raw) > capacityResponseLimit {
		return observation, errors.New("capacity recovery report exceeds its request boundary")
	}
	var accepted struct {
		Accepted bool   `json:"accepted"`
		Result   string `json:"recovery_result"`
	}
	_, status, err = capacityRecoveryRequest(ctx, client, origin+capacityRecoveryPath+"/report", token, raw, &accepted)
	if err != nil {
		return observation, err
	}
	if status != http.StatusOK || !accepted.Accepted || !capacityRecoveryReason.MatchString(accepted.Result) {
		return observation, errors.New("capacity recovery API did not confirm the report")
	}
	return capacityRecoveryObservation{Status: "recorded", RoundID: plan.RoundID, Result: accepted.Result,
		ReportDigest: clientmeasurement.Digest(raw)}, nil
}

func validateCapacityPair(plan model.EdgeClientProbePlan, now time.Time) error {
	bad := errors.New("invalid external capacity recovery plan")
	if plan.Schema != "fugue.client-probe-plan/v1" || plan.ObserverLabel != "platform-capacity-recovery" || len(plan.Permits) != 2 {
		return bad
	}
	candidate, reference := plan.Permits[0], plan.Permits[1]
	if candidate.Address == reference.Address {
		return bad
	}
	if err := clientmeasurement.ValidatePlan(plan); err != nil {
		return bad
	}
	for _, permit := range plan.Permits {
		address, err := netip.ParseAddr(permit.Address)
		if err != nil || !address.Is4() || !platformconfig.PublicDNSFlattenIP(address) || permit.TrafficClass != "streaming" ||
			permit.IssuedAt.After(now.Add(clientmeasurement.ClientClockSkew)) || !permit.ExpiresAt.After(now.Add(10*time.Second)) {
			return bad
		}
	}
	return nil
}

func capacityRecoveryRequest(ctx context.Context, client *http.Client, endpoint, token string, payload []byte, result any) (string, int, error) {
	var body io.Reader
	if payload != nil {
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, body)
	if err != nil {
		return "", 0, errors.New("invalid capacity recovery API request")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
		// A report is submitted once per invocation. A failed response does
		// not launch another measurement or allow transport replay.
		req.GetBody = nil
	}
	res, err := client.Do(req)
	if err != nil {
		return "", 0, errors.New("capacity recovery API request failed")
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNoContent {
		blocked := res.Header.Get("X-Fugue-Capacity-Recovery-Blocked")
		if blocked != "" && !capacityRecoveryReason.MatchString(blocked) {
			return "", 0, errors.New("invalid capacity recovery API blocking reason")
		}
		return blocked, res.StatusCode, nil
	}
	if res.StatusCode != http.StatusOK {
		return "", 0, fmt.Errorf("capacity recovery API returned HTTP %d", res.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, capacityResponseLimit+1))
	if err != nil || len(raw) > capacityResponseLimit {
		return "", 0, errors.New("capacity recovery API response exceeds its boundary")
	}
	strict, err := kubejson.UnmarshalStrict(raw, result)
	if err != nil || len(strict) != 0 {
		return "", 0, errors.New("invalid capacity recovery API response")
	}
	return "", res.StatusCode, nil
}
