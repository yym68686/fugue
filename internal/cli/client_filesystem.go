package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
)

const filesystemOutcomeUnknownCode = "filesystem_outcome_unknown"

var filesystemRequestIDPattern = regexp.MustCompile(`^fsreq_[0-9a-f]{8}_[0-9a-f]{32}$`)

type filesystemClientError struct {
	err       error
	requestID string
	unknown   bool
}

func (e *filesystemClientError) Error() string {
	message := e.err.Error()
	if e.unknown {
		message = "filesystem mutation outcome is unknown; inspect the target and audit before retrying"
	}
	if e.requestID != "" {
		message += " (request ID: " + e.requestID + ")"
	}
	return message
}

func (e *filesystemClientError) Unwrap() error { return e.err }

func (e *filesystemClientError) ExitCode() int {
	if e.unknown {
		return ExitCodeIndeterminate
	}
	return ExitCodeForError(e.err)
}

func (c *Client) doFilesystemJSON(method, relativePath string, body, out any) error {
	if c == nil || c.httpClient == nil {
		return errors.New("http client is not configured")
	}
	request, err := c.newJSONRequest(method, relativePath, body)
	if err != nil {
		return err
	}
	client := *c
	httpClient := *c.httpClient
	// A redirect can resend both the mutation and credentials. Only the
	// first response is authoritative; do not retry to get another receipt.
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client.httpClient = &httpClient
	client.readRetryCount = 0
	request.GetBody = nil
	result, err := client.doWithResponse(request)
	requestID := result.Headers.Get("X-Request-ID")
	if !filesystemRequestIDPattern.MatchString(requestID) {
		requestID = ""
	}
	mutation := method != http.MethodGet
	var apiErr *apiServerError
	if err != nil {
		confirmedRejection := errors.As(err, &apiErr) && requestID != "" &&
			((apiErr.StatusCode >= 400 && apiErr.StatusCode < 500) || apiErr.StatusCode == http.StatusServiceUnavailable) &&
			apiErr.StatusCode != http.StatusRequestTimeout &&
			apiErr.Response.Code != filesystemOutcomeUnknownCode
		if result.StatusCode >= 300 && result.StatusCode < 400 {
			err = fmt.Errorf("filesystem API redirect not followed (status=%d)", result.StatusCode)
		}
		return &filesystemClientError{err: err, requestID: requestID, unknown: mutation && !confirmedRejection}
	}
	if mutation && requestID == "" {
		return &filesystemClientError{err: errors.New("missing filesystem mutation receipt"), unknown: true}
	}
	if err := json.Unmarshal(result.Payload, out); err != nil {
		return &filesystemClientError{err: fmt.Errorf("decode filesystem response: %w", err), requestID: requestID, unknown: mutation}
	}
	return nil
}
