package api

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"

	"fugue/internal/httpx"
	"fugue/internal/model"
)

// The start record is committed before any remote mutation. A missing
// terminal record means an unresolved outcome, not permission to retry.
type filesystemAudit struct {
	writer                                          http.ResponseWriter
	server                                          *Server
	principal                                       model.Principal
	action, targetID, tenantID, requestID           string
	authorization, pathDigest, projectID            string
	dispatched, outcomeKnown, written, suppressBody bool
}

func (s *Server) newFilesystemAudit(w http.ResponseWriter, r *http.Request, action string) *filesystemAudit {
	return s.newFilesystemAuditFor(w, r, action, mustPrincipal(r))
}

func (s *Server) auditFilesystemAuthorizationDenial(w http.ResponseWriter, r *http.Request, p model.Principal) {
	var action string
	switch r.Pattern {
	case "GET /v1/apps/{id}/filesystem/tree":
		action = "app.filesystem.tree.read"
	case "GET /v1/apps/{id}/filesystem/file":
		action = "app.filesystem.file.read"
	case "PUT /v1/apps/{id}/filesystem/file":
		action = "app.filesystem.file.write"
	case "POST /v1/apps/{id}/filesystem/directory":
		action = "app.filesystem.directory.create"
	case "DELETE /v1/apps/{id}/filesystem":
		action = "app.filesystem.path.delete"
	default:
		return
	}
	a := s.newFilesystemAuditFor(w, r, action, p)
	_ = a.append(action+".denied", "denied", http.StatusForbidden)
}

func validAuditRequestID(id string) bool {
	return id != "" && len(id) <= 128 && strings.IndexFunc(id, func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.')
	}) < 0
}

func (s *Server) newFilesystemAuditFor(w http.ResponseWriter, r *http.Request, action string, p model.Principal) *filesystemAudit {
	targetID := r.PathValue("id")
	if len(targetID) > 128 || strings.IndexFunc(targetID, func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-')
	}) >= 0 {
		targetID = ""
	}
	a := &filesystemAudit{
		writer: w, server: s, principal: p, action: action, targetID: targetID, tenantID: p.TenantID, projectID: p.ProjectID,
		requestID: model.NewSecret("fsreq"), authorization: "not_granted",
	}
	w.Header().Set("X-Request-ID", a.requestID)
	return a
}

func (a *filesystemAudit) authorized(app model.App) {
	a.targetID, a.tenantID, a.projectID = app.ID, app.TenantID, app.ProjectID
	switch {
	case a.principal.IsPlatformAdmin():
		a.authorization = "platform_admin"
	case a.principal.ActorType == model.ActorTypeWorkload && a.principal.AppID == app.ID:
		a.authorization = "workload_self"
	case a.principal.ActorType == model.ActorTypeWorkload:
		a.authorization = "workload_child_manager"
	case a.principal.ProjectID != "":
		a.authorization = "tenant_project_scope"
	default:
		a.authorization = "tenant_scope"
	}
	if a.action == "app.filesystem.file.write" || a.action == "app.filesystem.directory.create" || a.action == "app.filesystem.path.delete" {
		if !a.principal.IsPlatformAdmin() {
			if a.principal.HasScope("app.write") {
				a.authorization += ":app.write"
			} else {
				a.authorization += ":app.deploy"
			}
		}
	}
}

func (a *filesystemAudit) setTarget(path string) {
	sum := sha256.Sum256([]byte(path))
	a.pathDigest = hex.EncodeToString(sum[:])
}

func (a *filesystemAudit) append(action, outcome string, status int) error {
	event := model.AuditEvent{
		TenantID: a.tenantID, ActorType: a.principal.ActorType, ActorID: a.principal.ActorID,
		Action: action, TargetType: "app", TargetID: a.targetID,
		Metadata: map[string]string{
			"request_id": a.requestID, "authorization": a.authorization, "outcome": outcome, "project_id": a.projectID,
		},
	}
	if a.pathDigest != "" {
		event.Metadata["path_sha256"] = a.pathDigest
	}
	if status != 0 {
		event.Metadata["http_status"] = strconv.Itoa(status)
	}
	appendEvent := a.server.store.AppendAuditEvent
	if a.server.filesystemAuditAppend != nil {
		appendEvent = a.server.filesystemAuditAppend
	}
	if err := appendEvent(event); err != nil {
		// Avoid putting arbitrary request metadata, credentials, paths, or file
		// contents in fallback logs, including via a wrapped backend error.
		a.server.log.Printf("filesystem audit persistence failed request_id=%s action=%s outcome=%s", a.requestID, action, outcome)
		return err
	}
	return nil
}

func (a *filesystemAudit) beginMutation() bool {
	if a.append(a.action+".started", "pending", 0) != nil {
		httpx.WriteError(a, http.StatusServiceUnavailable, "filesystem mutation unavailable: audit could not be persisted")
		return false
	}
	a.dispatched = true
	return true
}

func (a *filesystemAudit) Header() http.Header { return a.writer.Header() }

func (a *filesystemAudit) WriteHeader(status int) {
	if a.written {
		return
	}
	a.written = true
	action, outcome := a.action, "succeeded"
	switch {
	case a.dispatched && !a.outcomeKnown:
		action, outcome = a.action+".outcome_unknown", "unknown"
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		action, outcome = a.action+".denied", "denied"
	case status >= 400:
		action, outcome = a.action+".failed", "failed"
	}
	if a.append(action, outcome, status) != nil {
		a.suppressBody = true
		if a.dispatched {
			httpx.WriteJSON(a.writer, http.StatusConflict, httpx.ErrorResponse{
				Error: "filesystem change may have happened; audit completion is unavailable; inspect before retrying",
				Code:  "filesystem_outcome_unknown", Category: "conflict",
			})
		} else if status < 400 {
			httpx.WriteError(a.writer, http.StatusServiceUnavailable, "filesystem result unavailable: audit could not be persisted")
		} else {
			a.suppressBody = false
			a.writer.WriteHeader(status)
		}
		return
	}
	a.writer.WriteHeader(status)
}

func (a *filesystemAudit) Write(p []byte) (int, error) {
	if !a.written {
		a.WriteHeader(http.StatusOK)
	}
	if a.suppressBody {
		return len(p), nil
	}
	return a.writer.Write(p)
}
