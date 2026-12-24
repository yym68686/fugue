package api

import (
	"net/http"

	"fugue/internal/auth"
	"fugue/internal/hostenrollment"
	"fugue/internal/model"
	"fugue/internal/store"
)

func requireAdminOrFleet(w http.ResponseWriter, r *http.Request, message string) (model.Principal, bool) {
	p := mustPrincipal(r)
	if auth.FleetRequest(r, p) {
		return p, true
	}
	return requirePlatformAdminMessage(w, r, message)
}

func fleetUpdater(g hostenrollment.FleetGrant, rows []model.NodeUpdater) ([]model.NodeUpdater, error) {
	match := []model.NodeUpdater{}
	for _, row := range rows {
		if row.Status != "active" {
			continue
		}
		if row.ID != g.Updater && row.ClusterNodeName != g.Sender && row.MachineID != g.Machine {
			continue
		}
		if !g.Matches(row.ID, row.MachineID, row.ClusterNodeName) || len(match) != 0 {
			return nil, store.ErrConflict
		}
		match = append(match, row)
	}
	return match, nil
}

func fleetTaskResults(g hostenrollment.FleetGrant, tasks []model.NodeUpdateTask, summary bool) error {
	for i, t := range tasks {
		if !g.Matches(t.NodeUpdaterID, t.MachineID, t.ClusterNodeName) {
			return store.ErrConflict
		}
		if summary {
			// Keep all task kinds in their original order. Skipping an intervening
			// operation could turn an interrupted withdrawal into a false success.
			tasks[i] = model.NodeUpdateTask{ID: t.ID, NodeUpdaterID: t.NodeUpdaterID, MachineID: t.MachineID, ClusterNodeName: t.ClusterNodeName, Type: t.Type, Status: t.Status, CreatedAt: t.CreatedAt, UpdatedAt: t.UpdatedAt}
		} else if t.Type != hostenrollment.Operation {
			return store.ErrNotFound
		}
	}
	return nil
}
