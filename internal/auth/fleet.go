package auth

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"fugue/internal/hostenrollment"
	"fugue/internal/model"
)

// Use the pattern selected by ServeMux. Matching a raw URL prefix would
// authorize sibling routes and fail to distinguish the sender from its peer.
func fleetRequestAllowed(g hostenrollment.FleetGrant, r *http.Request) bool {
	if !g.Active() || !strings.HasPrefix(r.Pattern, r.Method+" ") {
		return false
	}
	if r.Pattern == "GET /v1/node-update-tasks" {
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return false
		}
		for _, values := range q {
			if len(values) != 1 {
				return false
			}
		}
		if len(q) == 2 && q.Get("limit") == "1" && strings.TrimSpace(q.Get("task_id")) != "" {
			return true
		}
		limit, err := strconv.Atoi(q.Get("limit"))
		return err == nil && limit > 0 && limit <= 1000 && len(q) == 3 && q.Get("details") == "false" && q.Get("node_updater_id") == g.Updater
	}
	if r.URL.RawQuery != "" {
		return false
	}
	edge := r.PathValue("edge_id")
	switch r.Pattern {
	case "GET /v1/node-updaters", "POST /v1/node-update-tasks", "GET /v1/dns/nodes",
		"GET /v1/admin/artifacts/{artifact_id}", "GET /v1/admin/platform-state/dns-runtime-facts/{node_id}":
		return true
	case "GET /v1/edge/nodes/{edge_id}", "GET /v1/admin/edge/nodes/{edge_id}/desired-state",
		"GET /v1/admin/ssh/front-acknowledgements/{edge_id}/{instance_uid}":
		return edge == g.Sender || edge == g.Receiver
	case "GET /v1/admin/edge/nodes/{edge_id}/dns-maintenance", "POST /v1/admin/edge/nodes/{edge_id}/dns-maintenance",
		"POST /v1/admin/edge/nodes/{edge_id}/drain", "POST /v1/admin/edge/nodes/{edge_id}/undrain":
		return edge == g.Sender
	}
	return false
}

// FleetRequest reports only a fully scoped request. Handlers retain their
// resource checks for tasks, updater inventory and DNS artifacts.
func FleetRequest(r *http.Request, p model.Principal) bool {
	g, err := hostenrollment.FleetAccess(p)
	return err == nil && fleetRequestAllowed(g, r)
}
