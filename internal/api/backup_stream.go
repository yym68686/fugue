package api

import (
	"os"
	"strings"
	"time"
)

func configuredBackupRunTimeout() time.Duration {
	value, err := time.ParseDuration(strings.TrimSpace(os.Getenv("FUGUE_BACKUP_RUN_TIMEOUT")))
	if err != nil || value <= 0 {
		return backupRunTimeout
	}
	return value
}
