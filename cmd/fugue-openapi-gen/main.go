package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/format"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"github.com/getkin/kin-openapi/openapi3"
)

type routeDefinition struct {
	Method        string
	Path          string
	Pattern       string
	OperationID   string
	HandlerName   string
	Auth          string
	ResponseField string
}

func main() {
	var (
		specPath     string
		routesOut    string
		specOut      string
		cliClientOut string
		checkOnly    bool
	)
	flag.StringVar(&specPath, "spec", "openapi/openapi.yaml", "path to the authoritative OpenAPI specification")
	flag.StringVar(&routesOut, "routes-out", "internal/api/routes_gen.go", "path to generated route registrations")
	flag.StringVar(&specOut, "spec-out", "internal/apispec/spec_gen.go", "path to generated embedded spec data")
	flag.StringVar(&cliClientOut, "cli-client-out", "", "optional path to generated CLI OpenAPI endpoint descriptors")
	flag.BoolVar(&checkOnly, "check", false, "verify generated files are up to date without writing them")
	flag.Parse()

	doc, rawYAML, err := loadDocument(specPath)
	if err != nil {
		exitf("load OpenAPI document: %v", err)
	}

	routes, err := collectRoutes(doc)
	if err != nil {
		exitf("collect routes: %v", err)
	}

	rawJSON, err := doc.MarshalJSON()
	if err != nil {
		exitf("marshal OpenAPI document: %v", err)
	}
	var prettyJSON bytes.Buffer
	if err := json.Indent(&prettyJSON, rawJSON, "", "  "); err != nil {
		exitf("pretty-print OpenAPI JSON: %v", err)
	}
	prettyJSON.WriteByte('\n')

	routeSource, err := renderRoutesFile(routes)
	if err != nil {
		exitf("render routes file: %v", err)
	}
	specSource, err := renderSpecFile(rawYAML, prettyJSON.Bytes(), routes)
	if err != nil {
		exitf("render spec file: %v", err)
	}

	if err := writeOrCheck(routesOut, routeSource, checkOnly); err != nil {
		exitf("%v", err)
	}
	if err := writeOrCheck(specOut, specSource, checkOnly); err != nil {
		exitf("%v", err)
	}
	if strings.TrimSpace(cliClientOut) != "" {
		cliSource, err := renderCLIClientFile(routes)
		if err != nil {
			exitf("render CLI client file: %v", err)
		}
		if err := writeOrCheck(cliClientOut, cliSource, checkOnly); err != nil {
			exitf("%v", err)
		}
	}
}

func loadDocument(specPath string) (*openapi3.T, []byte, error) {
	rawYAML, err := os.ReadFile(specPath)
	if err != nil {
		return nil, nil, err
	}

	loader := openapi3.NewLoader()
	loader.IsExternalRefsAllowed = true

	doc, err := loader.LoadFromFile(specPath)
	if err != nil {
		return nil, nil, err
	}
	if err := doc.Validate(context.Background()); err != nil {
		return nil, nil, err
	}
	return doc, rawYAML, nil
}

func collectRoutes(doc *openapi3.T) ([]routeDefinition, error) {
	if doc.Paths == nil || doc.Paths.Len() == 0 {
		return nil, errors.New("OpenAPI document does not define any paths")
	}

	seenOperationIDs := map[string]string{}
	paths := doc.Paths.Map()
	pathKeys := make([]string, 0, len(paths))
	for path := range paths {
		pathKeys = append(pathKeys, path)
	}
	sort.Strings(pathKeys)

	var routes []routeDefinition
	for _, path := range pathKeys {
		pathItem := paths[path]
		if pathItem == nil {
			return nil, fmt.Errorf("path %q is nil", path)
		}
		for _, method := range []string{"GET", "POST", "PUT", "PATCH", "DELETE"} {
			operation := pathItem.GetOperation(method)
			if operation == nil {
				continue
			}

			handlerName, err := extensionString(operation.Extensions, "x-fugue-handler")
			if err != nil {
				return nil, fmt.Errorf("%s %s: %w", method, path, err)
			}
			if strings.TrimSpace(operation.OperationID) == "" {
				return nil, fmt.Errorf("%s %s: operationId is required", method, path)
			}
			if previous, exists := seenOperationIDs[operation.OperationID]; exists {
				return nil, fmt.Errorf("duplicate operationId %q for %s and %s %s", operation.OperationID, previous, method, path)
			}
			seenOperationIDs[operation.OperationID] = method + " " + path

			authKind, err := inferAuthKind(doc, operation)
			if err != nil {
				return nil, fmt.Errorf("%s %s: %w", method, path, err)
			}

			routes = append(routes, routeDefinition{
				Method:        method,
				Path:          path,
				Pattern:       method + " " + path,
				OperationID:   operation.OperationID,
				HandlerName:   handlerName,
				Auth:          authKind,
				ResponseField: singleEnvelopeField(doc, operation),
			})
		}
	}

	if len(routes) == 0 {
		return nil, errors.New("OpenAPI document does not define any operations")
	}
	return routes, nil
}

func singleEnvelopeField(doc *openapi3.T, operation *openapi3.Operation) string {
	if doc == nil || doc.Components == nil || operation == nil || operation.Responses == nil {
		return ""
	}
	for _, code := range []int{200, 201} {
		resp := operation.Responses.Status(code)
		if resp == nil || resp.Value == nil {
			continue
		}
		mt := resp.Value.Content.Get("application/json")
		if mt == nil || mt.Schema == nil {
			continue
		}
		var schema *openapi3.Schema
		if mt.Schema.Value != nil {
			schema = mt.Schema.Value
		} else if ref := strings.TrimPrefix(mt.Schema.Ref, "#/components/schemas/"); ref != mt.Schema.Ref {
			if refSchema := doc.Components.Schemas[ref]; refSchema != nil {
				schema = refSchema.Value
			}
		}
		if schema == nil || len(schema.Properties) != 1 {
			continue
		}
		for prop := range schema.Properties {
			return prop
		}
	}
	return ""
}

func exportName(id string) string {
	var b strings.Builder
	upperNext := true
	for _, r := range id {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			upperNext = true
			continue
		}
		if upperNext {
			b.WriteRune(unicode.ToUpper(r))
			upperNext = false
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func extensionString(extensions map[string]any, name string) (string, error) {
	if extensions == nil {
		return "", fmt.Errorf("missing %s extension", name)
	}
	raw, ok := extensions[name]
	if !ok {
		return "", fmt.Errorf("missing %s extension", name)
	}
	value, ok := raw.(string)
	if !ok || strings.TrimSpace(value) == "" {
		return "", fmt.Errorf("%s extension must be a non-empty string", name)
	}
	return value, nil
}

func inferAuthKind(doc *openapi3.T, operation *openapi3.Operation) (string, error) {
	security := doc.Security
	if operation.Security != nil {
		security = *operation.Security
	}

	auth := "none"
	for _, requirement := range security {
		for scheme := range requirement {
			switch scheme {
			case "BearerAuth", "RuntimeBearerAuth", "NodeUpdaterBearerAuth", "PlatformComponentBearerAuth", "EdgeRouteIntentComponentBearerAuth":
			case "KubernetesServiceAccountBearerAuth", "EdgeNodeBearerAuth", "EdgeToken", "DownloadToken":
				// These purpose-specific tokens are validated by their handlers.
			default:
				return "", fmt.Errorf("unsupported authentication scheme %q", scheme)
			}
		}
		if _, ok := requirement["EdgeRouteIntentComponentBearerAuth"]; ok {
			if auth != "none" {
				return "", errors.New("cannot combine bearer auth schemes on the same operation")
			}
			auth = "edge-route-intent-component"
		}
		if _, ok := requirement["PlatformComponentBearerAuth"]; ok {
			if auth != "none" {
				return "", errors.New("cannot combine bearer auth schemes on the same operation")
			}
			auth = "platform-component"
		}
		if _, ok := requirement["RuntimeBearerAuth"]; ok {
			if auth != "none" {
				return "", errors.New("cannot combine bearer auth schemes on the same operation")
			}
			auth = "runtime"
		}
		if _, ok := requirement["NodeUpdaterBearerAuth"]; ok {
			if auth != "none" {
				return "", errors.New("cannot combine bearer auth schemes on the same operation")
			}
			auth = "node-updater"
		}
		if _, ok := requirement["BearerAuth"]; ok {
			if auth != "none" {
				return "", errors.New("cannot combine bearer auth schemes on the same operation")
			}
			auth = "api"
		}
	}
	return auth, nil
}

func renderRoutesFile(routes []routeDefinition) ([]byte, error) {
	var b strings.Builder
	b.WriteString("// Code generated by cmd/fugue-openapi-gen; DO NOT EDIT.\n\n")
	b.WriteString("package api\n\nimport \"net/http\"\n\n")
	b.WriteString("func (s *Server) registerGeneratedRoutes(mux *http.ServeMux) {\n")
	for _, route := range routes {
		handlerExpr := "http.HandlerFunc(s." + route.HandlerName + ")"
		switch route.Auth {
		case "api":
			handlerExpr = "s.auth.RequireAPI(" + handlerExpr + ")"
		case "runtime":
			handlerExpr = "s.auth.RequireRuntime(" + handlerExpr + ")"
		case "node-updater":
			handlerExpr = "s.auth.RequireNodeUpdater(" + handlerExpr + ")"
		case "platform-component":
			handlerExpr = "s.auth.RequirePlatformComponent(" + handlerExpr + ")"
		case "edge-route-intent-component":
			handlerExpr = "s.auth.RequireEdgeRouteIntentComponent(" + handlerExpr + ")"
		}
		fmt.Fprintf(&b, "\tmux.Handle(%q, %s)\n", route.Pattern, handlerExpr)
	}
	b.WriteString("}\n")
	return format.Source([]byte(b.String()))
}

func renderSpecFile(rawYAML, rawJSON []byte, routes []routeDefinition) ([]byte, error) {
	var b strings.Builder
	b.WriteString("// Code generated by cmd/fugue-openapi-gen; DO NOT EDIT.\n\n")
	b.WriteString("package apispec\n\n")
	b.WriteString("var openAPISpecYAML = []byte(")
	b.WriteString(strconv.Quote(string(rawYAML)))
	b.WriteString(")\n\n")
	b.WriteString("var openAPISpecJSON = []byte(")
	b.WriteString(strconv.Quote(string(rawJSON)))
	b.WriteString(")\n\n")
	b.WriteString("var openAPIRoutes = []Route{\n")
	for _, route := range routes {
		fmt.Fprintf(&b, "\t{Method: %q, Path: %q, Pattern: %q, OperationID: %q, HandlerName: %q, Auth: AuthKind(%q)},\n",
			route.Method, route.Path, route.Pattern, route.OperationID, route.HandlerName, route.Auth)
	}
	b.WriteString("}\n")
	return format.Source([]byte(b.String()))
}

func renderCLIClientFile(routes []routeDefinition) ([]byte, error) {
	var b strings.Builder
	b.WriteString("// Code generated by cmd/fugue-openapi-gen; DO NOT EDIT.\n\n")
	b.WriteString("package cli\n\n")
	b.WriteString("import (\n\t\"encoding/json\"\n\t\"fmt\"\n\t\"net/http\"\n\t\"net/url\"\n\t\"strings\"\n\t\"time\"\n)\n\n")
	b.WriteString("type openAPIEndpoint struct {\n\tMethod string\n\tPath   string\n\tField  string\n}\n\n")
	b.WriteString("func (e openAPIEndpoint) buildPath(pathArgs ...string) string {\n")
	b.WriteString("\tresolved := e.Path\n")
	b.WriteString("\tfor _, arg := range pathArgs {\n")
	b.WriteString("\t\tstart := strings.IndexByte(resolved, '{')\n")
	b.WriteString("\t\tif start < 0 {\n\t\t\tbreak\n\t\t}\n")
	b.WriteString("\t\tend := strings.IndexByte(resolved[start:], '}')\n")
	b.WriteString("\t\tif end < 0 {\n\t\t\tbreak\n\t\t}\n")
	b.WriteString("\t\tresolved = resolved[:start] + url.PathEscape(strings.TrimSpace(arg)) + resolved[start+end+1:]\n")
	b.WriteString("\t}\n")
	b.WriteString("\treturn resolved\n}\n\n")
	b.WriteString("func (e openAPIEndpoint) buildURL(query url.Values, pathArgs ...string) string {\n")
	b.WriteString("\tresolved := e.buildPath(pathArgs...)\n")
	b.WriteString("\tif encoded := query.Encode(); encoded != \"\" {\n")
	b.WriteString("\t\treturn resolved + \"?\" + encoded\n")
	b.WriteString("\t}\n")
	b.WriteString("\treturn resolved\n}\n\n")
	b.WriteString("func unmarshalOpenAPIPayload[T any](payload []byte, field string) (T, error) {\n")
	b.WriteString("\tvar zero T\n")
	b.WriteString("\tif field == \"\" {\n")
	b.WriteString("\t\tvar out T\n")
	b.WriteString("\t\tif err := json.Unmarshal(payload, &out); err != nil {\n\t\t\treturn zero, fmt.Errorf(\"decode response: %w\", err)\n\t\t}\n")
	b.WriteString("\t\treturn out, nil\n\t}\n")
	b.WriteString("\tvar raw map[string]json.RawMessage\n")
	b.WriteString("\tif err := json.Unmarshal(payload, &raw); err != nil {\n\t\treturn zero, fmt.Errorf(\"decode response: %w\", err)\n\t}\n")
	b.WriteString("\tfieldRaw, ok := raw[field]\n")
	b.WriteString("\tif !ok || len(fieldRaw) == 0 || string(fieldRaw) == \"null\" {\n\t\treturn zero, nil\n\t}\n")
	b.WriteString("\tvar out T\n")
	b.WriteString("\tif err := json.Unmarshal(fieldRaw, &out); err != nil {\n\t\treturn zero, fmt.Errorf(\"decode response %s: %w\", field, err)\n\t}\n")
	b.WriteString("\treturn out, nil\n}\n\n")
	b.WriteString("func doOpenAPI[T any](c *Client, op openAPIEndpoint, requestBody any, pathArgs ...string) (T, error) {\n")
	b.WriteString("\treturn doOpenAPIQueryWithTimeout[T](c, op, nil, requestBody, 0, pathArgs...)\n}\n\n")
	b.WriteString("func doOpenAPIQuery[T any](c *Client, op openAPIEndpoint, query url.Values, requestBody any, pathArgs ...string) (T, error) {\n")
	b.WriteString("\treturn doOpenAPIQueryWithTimeout[T](c, op, query, requestBody, 0, pathArgs...)\n}\n\n")
	b.WriteString("func doOpenAPIQueryWithTimeout[T any](c *Client, op openAPIEndpoint, query url.Values, requestBody any, timeout time.Duration, pathArgs ...string) (T, error) {\n")
	b.WriteString("\treturn doOpenAPIQueryFieldWithTimeout[T](c, op, query, requestBody, op.Field, timeout, pathArgs...)\n}\n\n")
	b.WriteString("func doOpenAPIEnvelope[T any](c *Client, op openAPIEndpoint, requestBody any, pathArgs ...string) (T, error) {\n")
	b.WriteString("\treturn doOpenAPIQueryFieldWithTimeout[T](c, op, nil, requestBody, \"\", 0, pathArgs...)\n}\n\n")
	b.WriteString("func doOpenAPIEnvelopeQuery[T any](c *Client, op openAPIEndpoint, query url.Values, requestBody any, pathArgs ...string) (T, error) {\n")
	b.WriteString("\treturn doOpenAPIQueryFieldWithTimeout[T](c, op, query, requestBody, \"\", 0, pathArgs...)\n}\n\n")
	b.WriteString("func doOpenAPIQueryField[T any](c *Client, op openAPIEndpoint, query url.Values, requestBody any, field string, pathArgs ...string) (T, error) {\n")
	b.WriteString("\treturn doOpenAPIQueryFieldWithTimeout[T](c, op, query, requestBody, field, 0, pathArgs...)\n}\n\n")
	b.WriteString("func doOpenAPIQueryFieldWithTimeout[T any](c *Client, op openAPIEndpoint, query url.Values, requestBody any, field string, timeout time.Duration, pathArgs ...string) (T, error) {\n")
	b.WriteString("\tvar zero T\n")
	b.WriteString("\trelativePath := op.buildURL(query, pathArgs...)\n")
	b.WriteString("\tif field == \"\" {\n\t\treturn doJSONValueWithTimeout[T](c, op.Method, relativePath, requestBody, timeout)\n\t}\n")
	b.WriteString("\traw, err := doJSONValueWithTimeout[map[string]json.RawMessage](c, op.Method, relativePath, requestBody, timeout)\n")
	b.WriteString("\tif err != nil {\n\t\treturn zero, err\n\t}\n")
	b.WriteString("\tfieldRaw, ok := raw[field]\n")
	b.WriteString("\tif !ok || len(fieldRaw) == 0 || string(fieldRaw) == \"null\" {\n\t\treturn zero, nil\n\t}\n")
	b.WriteString("\tvar out T\n")
	b.WriteString("\tif err := json.Unmarshal(fieldRaw, &out); err != nil {\n\t\treturn zero, fmt.Errorf(\"decode response %s: %w\", field, err)\n\t}\n")
	b.WriteString("\treturn out, nil\n}\n\n")
	b.WriteString("func tryOpenAPI[T any](c *Client, op openAPIEndpoint, query url.Values, pathArgs ...string) (*T, error) {\n")
	b.WriteString("\thttpReq, err := c.newJSONRequest(op.Method, op.buildURL(query, pathArgs...), nil)\n")
	b.WriteString("\tif err != nil {\n\t\treturn nil, err\n\t}\n")
	b.WriteString("\tresult, err := c.doPrepared(httpReq)\n")
	b.WriteString("\tif err != nil {\n\t\treturn nil, err\n\t}\n")
	b.WriteString("\tif result.StatusCode == http.StatusNotFound {\n\t\treturn nil, nil\n\t}\n")
	b.WriteString("\tif result.StatusCode < 200 || result.StatusCode >= 300 {\n")
	b.WriteString("\t\tvar apiErr apiError\n")
	b.WriteString("\t\tif err := json.Unmarshal(result.Payload, &apiErr); err == nil && strings.TrimSpace(apiErr.Error) != \"\" {\n")
	b.WriteString("\t\t\treturn nil, &apiServerError{StatusCode: result.StatusCode, Response: apiErr}\n\t\t}\n")
	b.WriteString("\t\tif trimmed := strings.TrimSpace(string(result.Payload)); trimmed != \"\" {\n")
	b.WriteString("\t\t\treturn nil, fmt.Errorf(\"request failed: status=%d body=%s\", result.StatusCode, trimmed)\n\t\t}\n")
	b.WriteString("\t\treturn nil, fmt.Errorf(\"request failed: status=%d\", result.StatusCode)\n\t}\n")
	b.WriteString("\tout, err := unmarshalOpenAPIPayload[T](result.Payload, op.Field)\n")
	b.WriteString("\tif err != nil {\n\t\treturn nil, err\n\t}\n")
	b.WriteString("\treturn &out, nil\n}\n\n")
	b.WriteString("func doJSONField[T any](c *Client, method, relativePath string, requestBody any, field string) (T, error) {\n")
	b.WriteString("\treturn doOpenAPIQueryFieldWithTimeout[T](c, openAPIEndpoint{Method: method, Path: relativePath}, nil, requestBody, field, 0)\n}\n\n")
	b.WriteString("var (\n")
	for _, route := range routes {
		varName := "op" + exportName(route.OperationID)
		fmt.Fprintf(&b, "\t%s = openAPIEndpoint{Method: %q, Path: %q, Field: %q}\n",
			varName, route.Method, route.Path, route.ResponseField)
	}
	b.WriteString(")\n")
	return format.Source([]byte(b.String()))
}
func writeOrCheck(path string, want []byte, checkOnly bool) error {
	current, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if bytes.Equal(current, want) {
		return nil
	}
	if checkOnly {
		return fmt.Errorf("generated file is out of date: %s", path)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create output directory for %s: %w", path, err)
	}
	if err := os.WriteFile(path, want, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}

func exitf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
