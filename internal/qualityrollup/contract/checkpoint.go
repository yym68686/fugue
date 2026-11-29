package contract

import (
	"crypto/sha256"
	"encoding/hex"
)

const EdgeQualityRollupWriterCheckpoint = "edge-quality-rollup-writer/v1"

func ObservationCheckpointKey(key string) string {
	h := sha256.Sum256([]byte(key))
	return "observation/v1/" + hex.EncodeToString(h[:])
}
