package model

type DatabaseIsolationRestore struct {
	Policy  string `json:"policy"`
	Confirm string `json:"confirm"`
}

type DatabaseIsolation struct {
	AppID            string   `json:"app_id"`
	ServiceID        string   `json:"service_id"`
	Cluster          string   `json:"cluster"`
	ClusterUID       string   `json:"cluster_uid"`
	State            string   `json:"state"`
	ManagedPolicy    string   `json:"managed_policy"`
	ExternalPolicies []string `json:"external_policies"`
	MissingGrants    []string `json:"missing_grants"`
	RestoreScope     string   `json:"restore_scope"`
	Reason           string   `json:"reason,omitempty"`
	Confirmation     string   `json:"confirmation,omitempty"`
}
