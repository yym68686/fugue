package contract

import "fugue/internal/model"

// ProjectHostRouteInputs is read from one snapshot, or under write locks for apply.
// Table is the actual stored table, not the synthetic legacy API view.
type ProjectHostRouteInputs struct {
	Project model.Project
	Domain  model.AppDomain
	DNS     model.DNSRecord
	Zone    model.HostedZone
	Apps    []model.App
	Table   model.ProjectRouteTable
}
