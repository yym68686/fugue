// Package eventassets supplies only the isolated loopback test binary.
package eventassets

import _ "embed"

//go:embed event_meter.lua
var Meter []byte
