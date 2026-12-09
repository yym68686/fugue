package main

import (
	"fmt"
	"fugue/internal/testkit"
	"strings"
	"testing"
)

func TestStackPathsKeepCallerOrderAndCountEachRecursiveFrameOncePerSample(t *testing.T) {
	stack := " 10 leaf (/app/worker)\n 20 wrapper (/app/worker)\n 30 wrapper (/app/worker)\n 40 caller (/app/worker)\n\n"
	raw := []byte(stack + stack + " 10 leaf (/app/worker)\n 50 other (/app/worker)\n")
	_, cumulative, samples, _, _ := sampledFunctions(raw)
	counts := map[string]int{}
	for _, row := range cumulative {
		counts[row.Function] = row.Samples
		testkit.Require(t, row.Samples <= samples, "recursive frame inflated samples")
	}
	testkit.Require(t, !(samples != 3 || counts["wrapper (/app/worker)"] != 2), "sample counts changed", counts)
	result := summarizeStackPaths(raw)
	testkit.Requiref(t, !(result.ObservedSamples != 3 || result.OmittedSamples != 0 || len(result.Paths) != 2 || result.Paths[0].Samples != 2), "lost paths: %+v", result)
	path := result.Paths[0].Frames
	testkit.Require(t, !(len(path) != 4 || path[1] != path[2] || result.Frames[path[3]] != "caller (/app/worker)"), "caller order/recursion lost")
}

func TestStackPathsDeclareOmittedSamplesAtBudget(t *testing.T) {
	var raw strings.Builder
	for i := 0; i < 520; i++ {
		fmt.Fprintf(&raw, " 10 leaf-%d (/app/worker)\n\n", i)
	}
	result := summarizeStackPaths([]byte(raw.String()))
	testkit.Requiref(t, !(!result.Truncated || result.ObservedSamples != 520 || result.OmittedSamples != 8 || len(result.Paths) != 512), "missing sample accounting: %+v", result)
}
