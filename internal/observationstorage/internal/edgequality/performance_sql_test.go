package edgequality

import (
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func TestPerformanceWritesBindEveryColumn(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ table, query string }{
		{"fugue_edge_performance_samples", pgRecordEdgePerformanceSampleInsertSQL},
		{"fugue_edge_quality_rollups", pgUpsertEdgeQualityRollupSQL},
	} {
		t.Run(tc.table, func(t *testing.T) {
			_, definition, ok := strings.Cut(tc.query, "INSERT INTO "+tc.table+" (")
			if !ok {
				t.Fatal("missing INSERT definition")
			}
			columns, values, ok := strings.Cut(definition, ") VALUES (")
			if !ok {
				t.Fatal("missing VALUES definition")
			}
			values, _, ok = strings.Cut(values, ")\nON CONFLICT")
			if !ok {
				t.Fatal("missing ON CONFLICT clause")
			}
			count := len(strings.Split(columns, ","))
			matches := regexp.MustCompile(`\$(\d+)`).FindAllStringSubmatch(values, -1)
			if count != len(matches) {
				t.Fatalf("%d insert columns have %d placeholders", count, len(matches))
			}
			seen := make(map[int]bool, count)
			for _, match := range matches {
				value, err := strconv.Atoi(match[1])
				if err != nil {
					t.Fatalf("parse placeholder %q: %v", match[0], err)
				}
				seen[value] = true
			}
			for index := 1; index <= count; index++ {
				if !seen[index] {
					t.Errorf("missing placeholder $%d", index)
				}
			}
		})
	}
}
