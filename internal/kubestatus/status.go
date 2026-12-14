// Package kubestatus preserves Kubernetes response status through error wrapping.
// Request details are for diagnostics only. Network errors have no HTTP status.
package kubestatus

import (
	"errors"
	"fmt"
	"strings"
)

type responseError struct {
	code   int
	detail error
	body   string
}

func (e *responseError) Error() string { return e.detail.Error() }
func (e *responseError) Unwrap() error { return e.detail }

// New records a status with a caller-sanitized detail, e.g. for binary responses.
func New(code int, detail error) error { return &responseError{code: code, detail: detail} }

func Request(method, path string, code int, raw []byte) error {
	body := strings.TrimSpace(string(raw))
	return &responseError{code: code, body: body, detail: fmt.Errorf("kubernetes request %s %s failed: status=%d body=%s", method, path, code, body)}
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

// InvalidMessage is limited to legacy API servers that only report a validation
// message. A transport failure or an authorization refusal cannot authorize
// a resource repair, even if its text mentions an invalid field.
func InvalidMessage(err error) string {
	var response *responseError
	if !errors.As(err, &response) || response.code != 422 {
		return ""
	}
	return strings.ToLower(response.body)
}
