package schemamigrate

import _ "embed"

// PlatformProducerWriterSQL installs the unassigned platform ownership gate.
// A release must verify database identity and binary compatibility before
// enrolling either runtime login or granting any capability.
//
//go:embed platform_producer_writer.sql
var PlatformProducerWriterSQL string
