package schemamigrate

import _ "embed"

// PlatformRecoveryProjectionSQL installs a read-only scheduling projection
// for Guardian. Installation does not create a projection or grant access.
//
//go:embed platform_recovery_projection.sql
var PlatformRecoveryProjectionSQL string
