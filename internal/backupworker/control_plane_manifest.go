package backupworker

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"

	"fugue/internal/model"
)

func StoreFingerprint(invariants []model.StoreInvariantCheck, backend string) string {
	raw, _ := json.Marshal(struct {
		Backend    string                      `json:"backend"`
		Invariants []model.StoreInvariantCheck `json:"invariants"`
	}{backend, invariants})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func DescribeControlPlaneManifest(manifest *model.BackupManifest, backend, cnpgBackupName string, cnpgBackupEnabled bool, invariants []model.StoreInvariantCheck, statusErr error) {
	status := "passed"
	for _, check := range invariants {
		if !check.Pass {
			status = "failed"
			break
		}
	}
	statusMessage := ""
	if statusErr == nil {
		fingerprint := StoreFingerprint(invariants, backend)
		manifest.StoreFingerprint = fingerprint
		manifest.Invariants = map[string]string{
			"store_generation":               "store_" + fingerprint[:16],
			"restore_readiness":              status,
			"permission_verification_status": status,
		}
	} else {
		statusMessage = statusErr.Error()
	}
	cnpgIntegration := "logical-pg-dump"
	if cnpgBackupEnabled || strings.TrimSpace(cnpgBackupName) != "" {
		cnpgIntegration = "cnpg-scheduled-backup:" + strings.TrimSpace(cnpgBackupName)
	}
	manifest.Metadata = map[string]string{
		"backend_kind":      backend,
		"status_error":      statusMessage,
		"cnpg_integration":  cnpgIntegration,
		"cnpg_backup_name":  cnpgBackupName,
		"restore_drill":     "plan-available",
		"offline_restore":   "supported",
		"online_restore":    "plan-only",
		"retention_default": strconv.Itoa(model.BackupDefaultRetainCount),
	}
}
