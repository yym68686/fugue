package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/observationstorage"
	"fugue/internal/platformsafety"
)

func readHeartbeatAuditKeys(path string) (bundleauth.Keyring, error) {
	f, err := os.Open(path)
	if err != nil {
		return bundleauth.Keyring{}, err
	}
	defer f.Close()
	var source struct {
		PrimaryKey    string   `json:"primaryKey"`
		PrimaryKeyID  string   `json:"primaryKeyID"`
		PreviousKey   string   `json:"previousKey"`
		PreviousKeyID string   `json:"previousKeyID"`
		RevokedKeyIDs []string `json:"revokedKeyIDs"`
	}
	raw, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil || len(raw) > 4096 {
		return bundleauth.Keyring{}, errors.New("invalid heartbeat audit verification credential size")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&source) != nil || decoder.Decode(new(any)) != io.EOF {
		return bundleauth.Keyring{}, errors.New("invalid heartbeat audit verification credential")
	}
	keys := bundleauth.NewKeyring(source.PrimaryKey, source.PrimaryKeyID, source.PreviousKey, source.PreviousKeyID, source.RevokedKeyIDs)
	if keys.PrimaryKey == "" || keys.PrimaryKeyID == "" || (keys.PreviousKey == "") != (keys.PreviousKeyID == "") {
		return bundleauth.Keyring{}, errors.New("incomplete heartbeat audit verification credential")
	}
	return keys, nil
}

func runHeartbeatRetention(ctx context.Context, storage *observationstorage.Worker, policyPath, keysPath string, logger *log.Logger) {
	var policy observationstorage.ObservationRetentionPolicy
	for ctx.Err() == nil {
		if current, err := readSampleRetentionPolicy(policyPath); err == nil {
			policy = current
		}
		delay := 30 * time.Second
		keys, keyErr := readHeartbeatAuditKeys(keysPath)
		if policy.Enabled && keyErr == nil {
			pass, err := storage.RunHeartbeatRetentionPass(ctx, policy, func(event model.AuditEvent) error {
				return platformsafety.VerifyTamperEvidentAuditEvent(event, keys)
			})
			if err != nil && ctx.Err() == nil {
				logger.Print("signed heartbeat retention pass reported a failure; will retry")
			}
			delay = time.Duration(policy.IntervalSeconds) * time.Second
			switch pass.State {
			case "standby":
				delay = min(delay, 30*time.Second)
			case "ready", "busy", "chain_busy":
				delay = 5 * time.Second
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func heartbeatRetentionMetrics(storage *observationstorage.Worker, policyPath, keysPath string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		policy, policyErr := readSampleRetentionPolicy(policyPath)
		_, keyErr := readHeartbeatAuditKeys(keysPath)
		policyValid, enabled, credentialValid := 0.0, 0.0, 0.0
		if policyErr == nil {
			policyValid = 1
			if policy.Enabled {
				enabled = 1
			}
		}
		if keyErr == nil {
			credentialValid = 1
		}
		observability.WriteGaugeMetric(w, "fugue_observation_heartbeat_retention_policy_valid", "Whether the projected heartbeat retention policy is valid.", nil, policyValid)
		observability.WriteGaugeMetric(w, "fugue_observation_heartbeat_retention_enabled", "Whether the projected heartbeat retention policy is enabled.", nil, enabled)
		observability.WriteGaugeMetric(w, "fugue_observation_heartbeat_retention_interval_seconds", "Configured heartbeat retention interval.", nil, float64(policy.IntervalSeconds))
		observability.WriteGaugeMetric(w, "fugue_observation_heartbeat_retention_credential_valid", "Whether the heartbeat audit verification credential is valid.", nil, credentialValid)
		progress, err := storage.ReadHeartbeatRetentionProgress(r.Context())
		const available = "fugue_observation_heartbeat_retention_storage_available"
		const help = "Whether the signed heartbeat retention capability and its progress can be read."
		if err != nil {
			observability.WriteGaugeMetric(w, available, help, nil, 0)
			return
		}
		observability.WriteGaugeMetric(w, available, help, nil, 1)
		observability.WriteGaugeMetric(w, "fugue_observation_heartbeat_retention_writer_owner", "Durable signed heartbeat retention writer.", map[string]string{"owner": progress.Owner}, 1)
		observability.WriteGaugeMetric(w, "fugue_observation_heartbeat_retention_completed_passes", "Durably recorded heartbeat retention batches.", nil, float64(progress.CompletedPasses))
		observability.WriteGaugeMetric(w, "fugue_observation_heartbeat_retention_deleted_rows", "Durably deleted heartbeat events.", nil, float64(progress.TotalDeleted))
		observability.WriteGaugeMetric(w, "fugue_observation_heartbeat_retention_integrity_failures", "Heartbeat chains skipped following integrity failure.", nil, float64(progress.IntegrityFailures))
		if !progress.CompletedAt.IsZero() {
			observability.WriteGaugeMetric(w, "fugue_observation_heartbeat_retention_completed_timestamp_seconds", "Last durably committed heartbeat retention batch.", nil, float64(progress.CompletedAt.Unix()))
		}
	}
}
