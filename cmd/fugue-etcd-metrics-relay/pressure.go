package main

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
)

var pressureResources = [...]string{"cpu", "memory", "io"}

func readLinuxPressure() ([]byte, error) {
	return renderLinuxPressure(func(resource string) ([]byte, error) {
		file, err := os.Open("/proc/pressure/" + resource)
		if err != nil {
			return nil, err
		}
		defer file.Close()
		return io.ReadAll(io.LimitReader(file, 1025))
	})
}

func renderLinuxPressure(read func(resource string) ([]byte, error)) ([]byte, error) {
	var stalls, ratios bytes.Buffer
	stalls.WriteString("# TYPE fugue_host_pressure_stall_seconds_total counter\n")
	ratios.WriteString("# TYPE fugue_host_pressure_stall_ratio gauge\n")
	for _, resource := range pressureResources {
		body, err := read(resource)
		if err != nil || len(body) == 0 || len(body) > 1024 {
			return nil, fmt.Errorf("invalid %s pressure sample", resource)
		}
		seen := map[string]bool{}
		for _, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
			fields := strings.Fields(line)
			if len(fields) != 5 || (fields[0] != "some" && fields[0] != "full") || seen[fields[0]] {
				return nil, fmt.Errorf("invalid %s pressure record", resource)
			}
			scope := fields[0]
			seen[scope] = true
			for i, period := range []string{"10", "60", "300"} {
				value, ok := strings.CutPrefix(fields[i+1], "avg"+period+"=")
				ratio, err := strconv.ParseFloat(value, 64)
				if !ok || err != nil || math.IsNaN(ratio) || ratio < 0 || ratio > 100 {
					return nil, fmt.Errorf("invalid %s pressure ratio", resource)
				}
				fmt.Fprintf(&ratios, "fugue_host_pressure_stall_ratio{resource=%q,scope=%q,window_seconds=%q} %.6f\n", resource, scope, period, ratio/100)
			}
			value, ok := strings.CutPrefix(fields[4], "total=")
			micros, err := strconv.ParseUint(value, 10, 64)
			if !ok || err != nil {
				return nil, fmt.Errorf("invalid %s pressure total", resource)
			}
			fmt.Fprintf(&stalls, "fugue_host_pressure_stall_seconds_total{resource=%q,scope=%q} %d.%06d\n",
				resource, scope, micros/1_000_000, micros%1_000_000)
		}
		// Older kernels omit the CPU full counter. Do not fabricate it.
		if !seen["some"] || (resource != "cpu" && !seen["full"]) {
			return nil, fmt.Errorf("incomplete %s pressure sample", resource)
		}
	}
	return append(stalls.Bytes(), ratios.Bytes()...), nil
}
