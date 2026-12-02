package schemamigrate

import _ "embed"

// PassiveASNWorkerSQL installs restricted entry points without granting roles
// or transferring the durable writer.
//
//go:embed passive_asn_worker.sql
var PassiveASNWorkerSQL string
