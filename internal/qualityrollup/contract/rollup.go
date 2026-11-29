package contract

import (
	"time"

	"fugue/internal/model"
)

type EdgeQualityPercentileMetric int16

const (
	EdgeQualityPercentileTTFB EdgeQualityPercentileMetric = iota + 1
	EdgeQualityPercentileUpload
	EdgeQualityPercentileMinWindow
	EdgeQualityPercentileMaxReadGap
	EdgeQualityPercentileResponseEgress
	EdgeQualityPercentileResponseWrite
)

type EdgeQualityPercentileValueKey struct {
	BucketKey string
	Metric    EdgeQualityPercentileMetric
	Value     int64
}

type EdgeQualityPercentiles struct {
	P10 float64
	P50 float64
	P95 float64
	P99 float64
}

type EdgeQualityPercentileSet [EdgeQualityPercentileResponseWrite + 1]EdgeQualityPercentiles

type EdgeQualityPercentileWindow struct {
	ID        int64
	Window    string
	StartedAt time.Time
	EndedAt   time.Time
}

// BuildSession is a rollup read snapshot paired with an authorized write
// transaction. Commit publishes aggregates, retention, and watermarks together.
type BuildSession interface {
	SetPercentileWindows([]EdgeQualityPercentileWindow)
	Watermarks() (map[string]time.Time, error)
	ForEachSampleChunk(since, before time.Time, chunkSize int, visit func([]model.EdgePerformanceSample) error) error
	Percentiles() (map[string]EdgeQualityPercentileSet, error)
	Commit(rollups []model.EdgeQualityRollup, retentionBefore, watermarks map[string]time.Time) error
	Rollback()
}
