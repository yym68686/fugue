package schemamigrate

import _ "embed"

// PlatformRecoveryCheckpointSQL prepares an unassigned PostgreSQL capability
// for route-only recovery. The release proves the exact declarations before
// arming them and grants runtime access to only the required functions.
//
//go:embed platform_recovery_checkpoint.sql
var PlatformRecoveryCheckpointSQL string
