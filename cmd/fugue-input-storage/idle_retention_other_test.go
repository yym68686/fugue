//go:build !linux

package main

import "testing"
import "fugue/internal/testkit"

func TestIdleRetentionUnsupportedPlatform(t *testing.T) {
	testkit.Require(t, enterIdleRetention() != nil, "unsupported scheduling contract accepted")
}
