package observationstorage

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

const (
	NetworkSampleRetention       = "network"
	PerformanceSampleRetention   = "performance"
	ResourceUsageSampleRetention = "resource-usage"
)

// The closed allowlist is deliberately not configurable: configuration cannot
// turn retention into deletion of intent, artifacts, uploads or business state.
type ObservationRetentionPolicy struct {
	Version               int  `json:"version"`
	Enabled               bool `json:"enabled"`
	IntervalSeconds       int  `json:"interval_seconds"`
	BatchRows             int  `json:"batch_rows"`
	HeartbeatDays         int  `json:"heartbeat_days"`
	HeartbeatRowsPerChain int  `json:"heartbeat_rows_per_chain"`
	ProbeDays             int  `json:"probe_days"`
	ProbeRowsPerTable     int  `json:"probe_rows_per_table"`
}

func ParseObservationRetentionPolicy(raw []byte) (ObservationRetentionPolicy, error) {
	var p ObservationRetentionPolicy
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if len(raw) > 4096 || d.Decode(&p) != nil || d.Decode(new(any)) != io.EOF || p.Version != 1 ||
		p.IntervalSeconds < 30 || p.IntervalSeconds > 3600 || p.BatchRows < 1 || p.BatchRows > 1000 ||
		p.HeartbeatDays < 1 || p.HeartbeatDays > 90 || p.HeartbeatRowsPerChain < 1000 || p.HeartbeatRowsPerChain > 100000 ||
		p.ProbeDays < 7 || p.ProbeDays > 90 || p.ProbeRowsPerTable < 10000 || p.ProbeRowsPerTable > 10000000 {
		return p, errors.New("invalid observation retention policy")
	}
	return p, nil
}
