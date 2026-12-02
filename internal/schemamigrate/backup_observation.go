package schemamigrate

import _ "embed"

// BackupExecutionObservationSQL installs the read-only Worker scan view.
//
//go:embed backup_execution_observation.sql
var BackupExecutionObservationSQL string

// BackupMaintenanceObservationSQL installs the read-only queue view.
//
//go:embed backup_maintenance_observation.sql
var BackupMaintenanceObservationSQL string
