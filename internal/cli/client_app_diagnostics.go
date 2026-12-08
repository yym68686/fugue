package cli

import (
	"encoding/base64"
	"strings"
	"time"
	"unicode/utf8"

	"fugue/internal/model"
)

type appDatabaseQueryColumn struct {
	Name         string `json:"name"`
	DatabaseType string `json:"database_type"`
}

type appDatabaseQueryResponse struct {
	Database   string                   `json:"database"`
	Host       string                   `json:"host"`
	User       string                   `json:"user"`
	Columns    []appDatabaseQueryColumn `json:"columns"`
	Rows       []map[string]any         `json:"rows"`
	RowCount   int                      `json:"row_count"`
	MaxRows    int                      `json:"max_rows"`
	Truncated  bool                     `json:"truncated,omitempty"`
	ReadOnly   bool                     `json:"read_only"`
	DurationMS int64                    `json:"duration_ms"`
}

type appRequestOptions struct {
	Method         string
	Path           string
	Query          map[string][]string
	Headers        map[string][]string
	HeadersFromEnv map[string]string
	Body           []byte
	Timeout        time.Duration
	MaxBodyBytes   int
}

type appRequestStreamOptions struct {
	Method         string
	Path           string
	Query          map[string][]string
	Headers        map[string][]string
	HeadersFromEnv map[string]string
	Body           []byte
	Timeout        time.Duration
	Accepts        []string
	MaxChunks      int
	MaxChunkBytes  int
}

func (c *Client) QueryAppDatabase(id string, statement string, maxRows int, timeout time.Duration) (appDatabaseQueryResponse, error) {
	req := map[string]any{"sql": strings.TrimSpace(statement)}
	if maxRows > 0 {
		req["max_rows"] = maxRows
	}
	if timeout > 0 {
		req["timeout_ms"] = timeout.Milliseconds()
	}
	return doOpenAPI[appDatabaseQueryResponse](c, opQueryAppDatabase, req, id)
}

func buildAppInternalHTTPPayload(method, requestPath string, query, headers map[string][]string, headersFromEnv map[string]string, body []byte, timeout time.Duration) map[string]any {
	encodedBody, encoding := encodeRequestBodyForAPI(body)
	req := map[string]any{
		"method": strings.ToUpper(strings.TrimSpace(method)),
		"path":   strings.TrimSpace(requestPath),
	}
	if len(query) > 0 {
		req["query"] = cloneStringSliceMap(query)
	}
	if len(headers) > 0 {
		req["headers"] = cloneStringSliceMap(headers)
	}
	if len(headersFromEnv) > 0 {
		req["headers_from_env"] = cloneStringMap(headersFromEnv)
	}
	if encodedBody != "" {
		req["body"] = encodedBody
		req["body_encoding"] = encoding
	}
	if timeout > 0 {
		req["timeout_ms"] = timeout.Milliseconds()
	}
	return req
}

func (c *Client) RequestAppInternalHTTP(id string, opts appRequestOptions) (rawHTTPDiagnostic, error) {
	req := buildAppInternalHTTPPayload(opts.Method, opts.Path, opts.Query, opts.Headers, opts.HeadersFromEnv, opts.Body, opts.Timeout)
	if opts.MaxBodyBytes > 0 {
		req["max_body_bytes"] = opts.MaxBodyBytes
	}
	return doOpenAPI[rawHTTPDiagnostic](c, opRequestAppInternalHTTP, req, id)
}

func (c *Client) RequestAppInternalHTTPStream(id string, opts appRequestStreamOptions) ([]model.HTTPStreamProbe, error) {
	req := buildAppInternalHTTPPayload(opts.Method, opts.Path, opts.Query, opts.Headers, opts.HeadersFromEnv, opts.Body, opts.Timeout)
	if len(opts.Accepts) > 0 {
		req["accepts"] = append([]string(nil), opts.Accepts...)
	}
	if opts.MaxChunks > 0 {
		req["max_chunks"] = opts.MaxChunks
	}
	if opts.MaxChunkBytes > 0 {
		req["max_chunk_bytes"] = opts.MaxChunkBytes
	}
	return doOpenAPI[[]model.HTTPStreamProbe](c, opRequestAppInternalHTTPStream, req, id)
}

func encodeRequestBodyForAPI(body []byte) (string, string) {
	if len(body) == 0 {
		return "", "utf-8"
	}
	if utf8.Valid(body) {
		return string(body), "utf-8"
	}
	return base64.StdEncoding.EncodeToString(body), "base64"
}

func cloneStringSliceMap(values map[string][]string) map[string][]string {
	if len(values) == 0 {
		return nil
	}
	out := make(map[string][]string, len(values))
	for key, entries := range values {
		out[key] = append([]string(nil), entries...)
	}
	return out
}
