package observability

import (
	"strings"
	"time"
)

// QuoteClickHouseString escapes a string literal for a ClickHouse query.
func QuoteClickHouseString(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, `'`, `\'`)
	return "'" + value + "'"
}

// ClickHouseDateTime64Literal represents an instant with subsecond precision.
func ClickHouseDateTime64Literal(value time.Time) string {
	return "parseDateTime64BestEffort(" + QuoteClickHouseString(value.UTC().Format(time.RFC3339Nano)) + ")"
}
