package main

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"time"

	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian"
	"fugue/internal/releaseguardian/participation"
)

func observeBackupExecution(ctx context.Context, args []string, out io.Writer) error {
	var started, after time.Time
	if len(args) >= 3 {
		var err error
		started, err = time.Parse(time.RFC3339Nano, args[2])
		if err != nil {
			return errors.New("invalid Worker container start time")
		}
	}
	if len(args) == 4 {
		var err error
		after, err = time.Parse(time.RFC3339Nano, args[3])
		if err != nil {
			return errors.New("invalid previous Worker scan time")
		}
	}
	provider, db, err := openBackupExecutionObserver(args[0])
	if err != nil {
		return err
	}
	defer db.Close()
	observation, err := provider.Observe(ctx, db)
	if err != nil {
		return err
	}
	if len(args) >= 3 {
		if err := observation.RequireWorkerProgress(args[1], started, after); err != nil {
			return err
		}
	}
	return json.NewEncoder(out).Encode(observation)
}

func observeBackupPostgresArtifact(ctx context.Context, args []string, out io.Writer) error {
	started, err := time.Parse(time.RFC3339Nano, args[3])
	if err != nil {
		return errors.New("invalid Worker container start time")
	}
	provider, db, err := openBackupExecutionObserver(args[0])
	if err != nil {
		return err
	}
	defer db.Close()
	observation, err := provider.ObservePostgresArtifact(ctx, db, args[1], args[2], started)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(observation)
}

func observeBackupMaintenance(ctx context.Context, args []string, out io.Writer) error {
	var transferredAt, floor time.Time
	if len(args) >= 2 {
		var err error
		transferredAt, err = time.Parse(time.RFC3339Nano, args[1])
		if err != nil || transferredAt.IsZero() {
			return errors.New("invalid backup maintenance transfer time")
		}
	}
	if len(args) == 3 {
		var err error
		floor, err = time.Parse(time.RFC3339Nano, args[2])
		if err != nil || floor.Before(transferredAt) {
			return errors.New("invalid backup maintenance observation floor")
		}
	}
	provider, db, err := openBackupExecutionObserver(args[0])
	if err != nil {
		return err
	}
	defer db.Close()
	report, err := provider.ObserveMaintenance(ctx, db)
	if err != nil {
		return err
	}
	if len(args) == 2 {
		if err := report.RequireHandoffPreview(transferredAt); err != nil {
			return err
		}
	}
	if len(args) == 3 {
		if err := report.RequireRetentionAfter(transferredAt, floor); err != nil {
			return err
		}
	}
	return json.NewEncoder(out).Encode(report)
}

func observeBackupMaintenanceFreeze(ctx context.Context, profile, cluster, shadow string, out io.Writer) error {
	provider, db, err := openBackupExecutionObserver(profile)
	if err != nil {
		return err
	}
	defer db.Close()
	report, err := provider.ObserveMaintenanceFreeze(ctx, db, cluster, shadow)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(report)
}

func observeBackupMaintenanceDrainage(ctx context.Context, profile, witnessDirectory, cluster, shadow, revocation string, out io.Writer) error {
	source, err := productioncontrol.OpenWitnessDirectory(witnessDirectory)
	if err != nil {
		return err
	}
	defer source.Close()
	provider, db, err := openBackupExecutionObserver(profile)
	if err != nil {
		return err
	}
	defer db.Close()
	report, err := provider.ObserveMaintenanceDrainage(ctx, db, source, cluster, shadow, revocation)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(report)
}

func draftBackupMaintenanceFreeze(ctx context.Context, profile, cluster, request, shadowFile string, out io.Writer) error {
	shadow, err := readFile(shadowFile, productioncontrol.MaxPayloadBytes, false)
	if err != nil {
		return err
	}
	provider, db, err := openBackupExecutionObserver(profile)
	if err != nil {
		return err
	}
	defer db.Close()
	observation, err := provider.ObserveMaintenance(ctx, db)
	if err != nil {
		return err
	}
	submission, err := productioncontrol.DraftBackupMaintenanceFreeze(cluster, request, observation, shadow)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(submission)
}

func runBackupMaintenanceBaseline(ctx context.Context, path, evidence string, out io.Writer, now func() time.Time) error {
	var settings struct {
		JournalFile       string                                              `json:"journalFile"`
		ObserverFile      string                                              `json:"observerFile"`
		WitnessDirectory  string                                              `json:"witnessDirectory"`
		ObserverKeyID     string                                              `json:"observerKeyId"`
		ObserverPublicKey ed25519.PublicKey                                   `json:"observerPublicKey"`
		Authority         productioncontrol.BackupMaintenanceBaselineEvidence `json:"authority"`
	}
	raw, err := readFile(path, 16<<10, true)
	if err != nil {
		return err
	}
	defer clear(raw)
	if decodePostgresObservationConfig(raw, &settings) != nil || !filepath.IsAbs(settings.ObserverFile) ||
		!filepath.IsAbs(settings.JournalFile) || !filepath.IsAbs(settings.WitnessDirectory) {
		return errors.New("backup maintenance baseline requires an independent observer and retained evidence")
	}
	source, err := productioncontrol.OpenWitnessDirectory(settings.WitnessDirectory)
	if err != nil {
		return err
	}
	defer source.Close()
	provider, db, err := openBackupExecutionObserver(settings.ObserverFile)
	if err != nil {
		return err
	}
	defer db.Close()
	return withJournalDeadline(ctx, settings.JournalFile, evidence == "", 20*time.Second,
		func(ctx context.Context, j *productioncontrol.Journal, cluster string) error {
			if err := j.VerifyIndependentObserverKey(settings.ObserverPublicKey); err != nil {
				return err
			}
			scope := productioncontrol.Scope{ClusterID: cluster, ResourceID: productioncontrol.BackupMaintenanceQueueResource}
			if evidence == "" {
				draft, err := productioncontrol.DraftBackupMaintenanceBaseline(ctx, scope, provider, db, settings.Authority,
					source, settings.ObserverKeyID, now())
				if err != nil {
					return err
				}
				return json.NewEncoder(out).Encode(draft)
			}
			envelope, err := source.ReadExecutionWitness(ctx, evidence)
			if err != nil {
				return err
			}
			var witness productioncontrol.ExecutionWitness
			if err := decodePostgresObservationConfig(envelope, &witness); err != nil {
				return err
			}
			baseline := productioncontrol.Baseline{Scope: scope, EvidenceDigest: evidence,
				Verified: productioncontrol.Version{Generation: witness.Generation, Digest: witness.VerifiedDigest}}
			created, err := j.ImportBackupMaintenanceBaseline(ctx, baseline, provider, db, settings.Authority, source,
				settings.ObserverKeyID, settings.ObserverPublicKey)
			if err != nil {
				return err
			}
			return json.NewEncoder(out).Encode(productioncontrol.Recorded{Digest: evidence, Created: created})
		})
}

func observeBackupWorkerContinuity(ctx context.Context, args []string, out io.Writer, compare bool) error {
	var enrollment struct {
		Kubernetes productioncontrol.ParticipationKubernetesBinding `json:"kubernetes"`
		Database   productioncontrol.BackupExecutionObserver        `json:"database"`
	}
	if !filepath.IsAbs(args[2]) || !filepath.IsAbs(args[5]) || !filepath.IsAbs(args[6]) {
		return errors.New("backup Worker continuity requires absolute archive, enrollment and private database profile paths")
	}
	var retained []byte
	if compare {
		if !filepath.IsAbs(args[7]) {
			return errors.New("backup Worker continuity requires an absolute private baseline report path")
		}
		var err error
		retained, err = readFile(args[7], releaseguardian.MaxBackupWorkerContinuityReportBytes, true)
		if err != nil {
			return err
		}
		defer clear(retained)
	}
	settings, err := readFile(args[5], 16<<10, false)
	if err != nil {
		return err
	}
	if decodeRecoveryMirrorJSON(settings, &enrollment) != nil ||
		enrollment.Kubernetes.Validate() != nil || enrollment.Database.Validate() != nil {
		return errors.New("invalid independent backup Worker continuity enrollment")
	}
	raw, err := readFile(args[2], releaseguardian.MaxReleaseArchiveBytes, true)
	if err != nil {
		return err
	}
	defer clear(raw)
	kube, err := readKubeObservationConfig(args[0], args[1])
	if err != nil {
		return err
	}
	kube, err = participation.BindKubernetesConfig(kube, enrollment.Kubernetes)
	if err != nil {
		return err
	}
	client, err := sealedRecoveryObserver(kube)
	if err != nil {
		return err
	}
	provider, db, err := openBackupExecutionObserver(args[6])
	if err != nil {
		return err
	}
	defer db.Close()
	if provider != enrollment.Database {
		return errors.New("backup Worker continuity profile differs from its enrolled PostgreSQL provider")
	}
	if compare {
		result, err := releaseguardian.CompareBackupWorkerContinuity(ctx, client, enrollment.Kubernetes, provider, db,
			raw, args[3], args[4], retained, args[8])
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(result)
	}
	result, err := releaseguardian.ObserveBackupWorkerContinuity(ctx, client, enrollment.Kubernetes, provider, db, raw, args[3], args[4])
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(result)
}

func openBackupExecutionObserver(path string) (productioncontrol.BackupExecutionObserver, *sql.DB, error) {
	var settings struct {
		Provider productioncontrol.BackupExecutionObserver `json:"provider"`
		Database string                                    `json:"databaseUrl"`
		Loopback string                                    `json:"loopbackAddress,omitempty"`
	}
	raw, err := readFile(path, 16<<10, true)
	if err != nil {
		return settings.Provider, nil, err
	}
	defer clear(raw)
	if decodePostgresObservationConfig(raw, &settings) != nil || settings.Provider.Validate() != nil || settings.Database == "" {
		return settings.Provider, nil, errors.New("invalid private backup execution observer configuration")
	}
	db, err := openReadOnlyPostgresObserverAt(settings.Database, settings.Provider.Database, settings.Provider.Role, settings.Loopback)
	return settings.Provider, db, err
}
