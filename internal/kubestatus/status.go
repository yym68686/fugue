// Package kubestatus preserves Kubernetes response status through error wrapping.
// Request details are for diagnostics only. Network errors have no HTTP status.
package kubestatus

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

type responseError struct {
	method, path string
	code         int
	detail       error
	body         string
}

func (e *responseError) Error() string { return e.detail.Error() }
func (e *responseError) Unwrap() error { return e.detail }

// New records a status with a caller-sanitized detail, e.g. for binary responses.
func New(code int, detail error) error { return &responseError{code: code, detail: detail} }

func Request(method, path string, code int, raw []byte) error {
	body := strings.TrimSpace(string(raw))
	return &responseError{method: method, path: strings.SplitN(path, "?", 2)[0], code: code, body: body, detail: fmt.Errorf("kubernetes request %s %s failed: status=%d body=%s", method, path, code, body)}
}

func Code(err error) int {
	var response *responseError
	if errors.As(err, &response) {
		return response.code
	}
	return 0
}

// ResponseBody returns only the server response. A request URL or wrapping
// error cannot stand in for the specific admission policy's rejection.
func ResponseBody(err error) string {
	var response *responseError
	if errors.As(err, &response) {
		return response.body
	}
	return ""
}

// Cause mirrors the two decision fields of metav1.StatusCause. Message
// remains in ResponseBody for diagnostics, never as recovery authority.
type Cause struct {
	Reason string
	Field  string
}

// InvalidFields requires a Status for this exact request and resource.
// A legacy unstructured response remains readable but cannot authorize repair.
func InvalidFields(err error, method, path, group, kind, name string) []Cause {
	var response *responseError
	if !errors.As(err, &response) || response.code != 422 || response.method != method || response.path != path {
		return nil
	}
	var status struct {
		Kind, APIVersion, Status, Reason string
		Code                             int
		Details                          struct {
			Group, Kind, Name string
			Causes            []Cause
		}
	}
	if json.Unmarshal([]byte(response.body), &status) != nil || status.APIVersion != "v1" || status.Kind != "Status" ||
		status.Status != "Failure" || status.Reason != "Invalid" || status.Code != response.code ||
		status.Details.Name != name || status.Details.Group != group || status.Details.Kind != kind {
		return nil
	}
	return status.Details.Causes
}
