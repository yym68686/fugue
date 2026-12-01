package main

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian"
	"fugue/internal/releaseguardian/participation"
	kubejson "sigs.k8s.io/json"
)

const registryRehomeRecoveryFilename = "registry-rehome-recovery.json"

func previewRegistryRehomeAdmission(ctx context.Context, args []string, out io.Writer, installed bool) error {
	if len(args) != 8 || !filepath.IsAbs(args[2]) || !filepath.IsAbs(args[6]) || !filepath.IsAbs(args[7]) {
		return errors.New(usage)
	}
	var enrollment releaseguardian.RegistryRehomeKubeEnrollment
	profile, err := readFile(args[6], 32<<10, true)
	if err != nil {
		return err
	}
	if strict, err := kubejson.UnmarshalStrict(profile, &enrollment); err != nil || len(strict) != 0 || len(enrollment.AdmissionCABundle) != 0 {
		return errors.New("invalid registry rehome admission preview enrollment")
	}
	enrollment.AdmissionCABundle, err = readFile(args[7], 16<<10, false)
	if err != nil {
		return err
	}
	archive, err := readFile(args[2], releaseguardian.MaxReleaseArchiveBytes, true)
	if err != nil {
		return err
	}
	defer clear(archive)
	submission, err := readSubmission(args[4])
	if err != nil {
		return err
	}
	kube, err := readKubeObservationConfig(args[0], args[1])
	if err != nil {
		return err
	}
	kube, err = participation.BindKubernetesConfig(kube, enrollment.Provider)
	if err != nil {
		return err
	}
	client, err := sealedRecoveryObserver(kube)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	observe := releaseguardian.ObserveRegistryRehomeAdmissionPreview
	if installed {
		observe = releaseguardian.ObserveInstalledRegistryRehomeAdmission
	}
	preview, err := observe(ctx, client, enrollment, submission, args[5], archive, args[3])
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(preview)
}

func pendingRegistryRehomeCommand(ctx context.Context, args []string, out io.Writer, mode string) error {
	settleNoWrite := mode == "settle-registry-rehome-no-write"
	settleApplied := mode == "settle-registry-rehome-applied"
	settle := settleNoWrite || settleApplied
	compare := mode == "compare-release-registry-rehome-serving"
	serving := mode == "observe-release-registry-rehome-serving" || compare
	successorServing := mode == "observe-release-registry-rehome-successor"
	routeReadback := serving || successorServing || settleApplied
	successor := mode == "preflight-release-registry-rehome-successor"
	cutoverReadback := routeReadback || successor || mode == "observe-release-registry-rehome-cutover"
	count := 7
	if settleApplied {
		count = 12
	} else if compare {
		count = 11
	} else if settle || routeReadback || successor {
		count = 9
	} else if cutoverReadback {
		count = 8
	}
	if len(args) != count || !filepath.IsAbs(args[3]) || !filepath.IsAbs(args[6]) ||
		((settle || routeReadback || successor) && !filepath.IsAbs(args[8])) || (cutoverReadback && !filepath.IsAbs(args[7])) ||
		((compare || settleApplied) && !filepath.IsAbs(args[9])) || (settleApplied && !filepath.IsAbs(args[11])) {
		return errors.New(usage)
	}
	var files map[string][]byte
	if successor {
		var err error
		files, err = readRegistryRehomeSuccessorFiles(args[8])
		if err != nil {
			return err
		}
		defer clearRegistryRehomeSuccessorFiles(files)
	}
	var retained []byte
	if compare || settleApplied {
		var err error
		retained, err = readFile(args[9], releaseguardian.MaxRegistryRehomeServingReportBytes, true)
		if err != nil {
			return err
		}
		defer clear(retained)
	}
	var cfg struct {
		Cutover          releaseguardian.KubeDeploymentCutover            `json:"cutover"`
		Provider         productioncontrol.ParticipationKubernetesBinding `json:"provider"`
		Observer         ed25519.PublicKey                                `json:"observerPublicKey"`
		WitnessDirectory string                                           `json:"witnessDirectory,omitempty"`
		ImportObserver   string                                           `json:"importObserverProfile,omitempty"`
		TLSObserver      string                                           `json:"tlsIssuerObserverProfile,omitempty"`
		BackupObserver   string                                           `json:"backupExecutionObserverProfile,omitempty"`
	}
	config, err := readFile(args[6], 16<<10, false)
	if err != nil {
		return err
	}
	if decodeRecoveryMirrorJSON(config, &cfg) != nil || len(cfg.Observer) != ed25519.PublicKeySize || cfg.Cutover.Phase != releaseguardian.KubeCutoverFrozen {
		return errors.New("invalid frozen registry rehome observation enrollment")
	}
	var witnesses productioncontrol.WitnessReader
	if successorServing && cfg.WitnessDirectory != "" {
		source, err := productioncontrol.OpenWitnessDirectory(cfg.WitnessDirectory)
		if err != nil {
			return err
		}
		defer source.Close()
		witnesses = source
	}
	limit, timeout := int64(releaseguardian.MaxReleaseArchiveBytes), 30*time.Second
	if cutoverReadback {
		limit, timeout = releaseguardian.MaxRegistryRehomeRecoveryBytes, 4*time.Minute
	}
	archive, err := readFile(args[3], limit, true)
	if err != nil {
		return err
	}
	defer clear(archive)
	var registry *releaseguardian.IndependentRegistry
	var route releaseguardian.RegistryRehomeRoute
	if routeReadback {
		raw, err := readFile(args[8], 16<<10, false)
		if err != nil {
			return err
		}
		if decodeRecoveryMirrorJSON(raw, &route) != nil || route.Validate() != nil {
			return errors.New("invalid registry rehome serving route enrollment")
		}
		if cfg.BackupObserver != "" && cfg.Cutover.Key.Component != productioncontrol.BackupExecutionReleaseComponent {
			return errors.New("backup execution observer profile is confined to the backup execution Worker")
		}
		switch cfg.Cutover.Key.Component {
		case productioncontrol.DatabaseImportReleaseComponent:
			if !filepath.IsAbs(cfg.ImportObserver) {
				return errors.New("database import Worker health requires a private absolute observer profile")
			}
			provider, db, err := openDatabaseImportObserver(cfg.ImportObserver)
			if err != nil {
				return err
			}
			defer db.Close()
			if provider != route.ImportDatabase {
				return errors.New("database import profile differs from the enrolled PostgreSQL primary and observer")
			}
			route = route.WithWorkerDatabase(db)
		case productioncontrol.TLSIssuerReleaseComponent:
			if !filepath.IsAbs(cfg.TLSObserver) {
				return errors.New("TLS issuer Worker health requires a private absolute observer profile")
			}
			provider, db, err := openTLSIssuerObserver(cfg.TLSObserver)
			if err != nil {
				return err
			}
			defer db.Close()
			if provider != route.TLSDatabase {
				return errors.New("TLS issuer profile differs from the enrolled PostgreSQL primary and observer")
			}
			route = route.WithWorkerDatabase(db)
		case productioncontrol.BackupExecutionReleaseComponent:
			if !filepath.IsAbs(cfg.BackupObserver) {
				return errors.New("backup execution Worker health requires a private absolute observer profile")
			}
			provider, db, err := openBackupExecutionObserver(cfg.BackupObserver)
			if err != nil {
				return err
			}
			defer db.Close()
			if provider != route.BackupDatabase {
				return errors.New("backup execution profile differs from the enrolled PostgreSQL primary and observer")
			}
			route = route.WithWorkerDatabase(db)
		}
	}
	if cutoverReadback {
		var endpoint struct {
			Registry         string `json:"registry"`
			RegistryAuthFile string `json:"registryAuthFile,omitempty"`
		}
		raw, err := readFile(args[7], 16<<10, false)
		if err != nil {
			return err
		}
		if err := decodeRecoveryMirrorJSON(raw, &endpoint); err != nil {
			return err
		}
		registry, err = newRecoveryRegistry(endpoint.Registry, endpoint.RegistryAuthFile)
		if err != nil {
			return err
		}
	} else {
		if _, err := releaseguardian.VerifyReleaseRecoveryArchive(archive, args[4]); err != nil {
			return err
		}
	}
	kube, err := readKubeObservationConfig(args[1], args[2])
	if err != nil {
		return err
	}
	kube, err = participation.BindKubernetesConfig(kube, cfg.Provider)
	if err != nil {
		return err
	}
	client, err := sealedRecoveryObserver(kube)
	if err != nil {
		return err
	}
	var evidence []byte
	if settle {
		if !filepath.IsAbs(args[0]) {
			return errors.New("registry rehome settlement requires a private absolute journal profile")
		}
		profile, err := readFile(args[0], 32<<10, true)
		clear(profile)
		if err != nil {
			return err
		}
		evidencePath := args[8]
		if settleApplied {
			evidencePath = args[11]
		}
		evidence, err = readFile(evidencePath, productioncontrol.MaxWitnessBytes, true)
		if err != nil {
			return err
		}
		defer clear(evidence)
	}
	return withJournalDeadline(ctx, args[0], !settle, timeout, func(ctx context.Context, j *productioncontrol.Journal, cluster string) error {
		if settleApplied {
			result, err := releaseguardian.SettleRegistryRehomeApplied(ctx, client, j, cluster, args[10], args[5],
				cfg.Cutover, cfg.Provider, cfg.Observer, archive, args[4], registry, route, retained, evidence)
			if err != nil {
				return err
			}
			return json.NewEncoder(out).Encode(result)
		}
		if settleNoWrite {
			result, err := releaseguardian.SettleRegistryRehomeWithoutWrite(ctx, client, j, cluster, args[7], args[5],
				cfg.Cutover, cfg.Provider, cfg.Observer, archive, args[4], evidence)
			if err != nil {
				return err
			}
			return json.NewEncoder(out).Encode(result)
		}
		if successorServing {
			enrollment := releaseguardian.RegistryRehomeSuccessorEnrollment{Cutover: cfg.Cutover, Provider: cfg.Provider}
			observation, err := releaseguardian.ObserveRegistryRehomeSuccessorServing(ctx, client, j, cluster,
				args[5], enrollment, cfg.Observer, archive, args[4], registry, route, witnesses)
			if err != nil {
				return err
			}
			return json.NewEncoder(out).Encode(observation)
		}
		if serving {
			observation, err := releaseguardian.ObserveRegistryRehomeServing(ctx, client, j, cluster, args[5],
				cfg.Cutover, cfg.Provider, cfg.Observer, archive, args[4], registry, route)
			if err != nil {
				return err
			}
			if compare {
				if err := releaseguardian.VerifyRetainedRegistryRehomeServing(retained, args[10], observation); err != nil {
					return err
				}
			}
			return json.NewEncoder(out).Encode(observation)
		}
		if successor {
			result, err := releaseguardian.ObserveRegistryRehomeSuccessorPreflight(ctx, client, j, cluster, args[5],
				cfg.Cutover, cfg.Provider, cfg.Observer, archive, args[4], registry, files)
			if err != nil {
				return err
			}
			return json.NewEncoder(out).Encode(result)
		}
		if cutoverReadback {
			observed, err := releaseguardian.ObserveRegistryRehomeCutover(ctx, client, j, cluster, args[5],
				cfg.Cutover, cfg.Provider, cfg.Observer, archive, args[4], registry)
			if err != nil {
				return err
			}
			return json.NewEncoder(out).Encode(observed)
		}
		observed, err := releaseguardian.ObserveFrozenRegistryRehomePending(ctx, client, j, cluster, args[5], cfg.Cutover, cfg.Provider, cfg.Observer, archive, args[4])
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(observed)
	})
}

func signRegistryRehomeEvidence(args []string, out io.Writer, now func() time.Time, command string) error {
	if len(args) != 4 {
		return errors.New(usage)
	}
	raw, err := readFile(args[0], productioncontrol.MaxWitnessBytes, true)
	if err != nil {
		return err
	}
	defer clear(raw)
	if fmt.Sprintf("sha256:%x", sha256.Sum256(raw)) != args[1] {
		return errors.New("registry rehome evidence differs from the reviewed file digest")
	}
	ttl, err := time.ParseDuration(args[3])
	if err != nil || ttl < time.Second || ttl > productioncontrol.MaxWitnessAge || ttl%time.Second != 0 {
		return errors.New("invalid registry rehome evidence lifetime in whole seconds")
	}
	sign := func(proof interface{ SigningInput() ([]byte, error) }, observed, expires *int64, signature *[]byte) error {
		if strict, err := kubejson.UnmarshalStrict(raw, proof); err != nil || len(strict) != 0 || len(*signature) != 0 || *expires != 0 {
			return errors.New("registry rehome evidence draft must be a single unsigned observation")
		}
		at := now().Unix()
		seconds := int64(ttl / time.Second)
		if *observed <= 0 || *observed > at || *observed <= at-seconds {
			return errors.New("registry rehome observation falls outside the signing window")
		}
		*expires = *observed + seconds
		input, err := proof.SigningInput()
		if err != nil {
			return err
		}
		key, err := readSigningKey(args[2])
		if err != nil {
			return err
		}
		defer clear(key)
		*signature = ed25519.Sign(key, input)
		return nil
	}
	var canonical []byte
	switch command {
	case "sign-registry-rehome-admission":
		var e productioncontrol.RegistryRehomeAdmission
		if err := sign(&e, &e.ObservedAt, &e.ExpiresAt, &e.Signature); err != nil {
			return err
		}
		canonical, _, err = productioncontrol.EncodeRegistryRehomeAdmission(e)
	case "sign-registry-rehome-applied":
		var e productioncontrol.RegistryRehomeAppliedEvidence
		if err := sign(&e, &e.ObservedAt, &e.ExpiresAt, &e.Signature); err != nil {
			return err
		}
		canonical, _, err = productioncontrol.EncodeRegistryRehomeAppliedEvidence(e)
	case "sign-registry-rehome-no-write":
		var e productioncontrol.RegistryRehomeNoWriteEvidence
		if err := sign(&e, &e.ObservedAt, &e.ExpiresAt, &e.Signature); err != nil {
			return err
		}
		canonical, _, err = productioncontrol.EncodeRegistryRehomeNoWriteEvidence(e)
	default:
		return errors.New(usage)
	}
	if err != nil {
		return err
	}
	n, err := out.Write(canonical)
	if err == nil && n != len(canonical) {
		return io.ErrShortWrite
	}
	return err
}

func signDeploymentCutover(args []string, out io.Writer, now func() time.Time) error {
	if len(args) != 4 {
		return errors.New(usage)
	}
	raw, err := readFile(args[0], releaseguardian.MaxCutoverAttestationBytes, true)
	if err != nil {
		return err
	}
	if fmt.Sprintf("sha256:%x", sha256.Sum256(raw)) != args[1] {
		return errors.New("deployment cutover draft differs from the reviewed file digest")
	}
	var draft releaseguardian.DeploymentCutoverAttestation
	if strict, err := kubejson.UnmarshalStrict(raw, &draft); err != nil || len(strict) != 0 || len(draft.Signature) != 0 || draft.ExpiresAt != 0 {
		return errors.New("deployment cutover draft must be a single unsigned observation")
	}
	ttl, err := time.ParseDuration(args[3])
	if err != nil || ttl < time.Second || ttl > productioncontrol.MaxWitnessAge || ttl%time.Second != 0 {
		return errors.New("invalid deployment cutover lifetime in whole seconds")
	}
	at, seconds := now().Unix(), int64(ttl/time.Second)
	if draft.ObservedAt <= 0 || draft.ObservedAt > at || draft.ObservedAt <= at-seconds {
		return errors.New("deployment cutover observation falls outside the signing window")
	}
	draft.ExpiresAt = draft.ObservedAt + seconds
	message, err := draft.SigningInput()
	if err != nil {
		return err
	}
	key, err := readSigningKey(args[2])
	if err != nil {
		return err
	}
	defer clear(key)
	draft.Signature = ed25519.Sign(key, message)
	wire, err := declarativerelease.CanonicalJSON(draft)
	if err != nil {
		return err
	}
	n, err := out.Write(wire)
	if err == nil && n != len(wire) {
		return io.ErrShortWrite
	}
	return err
}

func packRegistryRehomeRecovery(args []string, out io.Writer) error {
	if len(args) != 4 || !filepath.IsAbs(args[0]) || !filepath.IsAbs(args[2]) {
		return errors.New(usage)
	}
	archive, err := readFile(args[0], releaseguardian.MaxReleaseArchiveBytes, true)
	if err != nil {
		return err
	}
	defer clear(archive)
	review, err := readFile(args[2], productioncontrol.MaxSubmissionBytes, false)
	if err != nil {
		return err
	}
	submission, err := productioncontrol.DecodeSubmission(review)
	if err != nil {
		return err
	}
	raw, report, err := releaseguardian.BuildRegistryRehomeRecoveryBundle(archive, args[1], submission)
	if err != nil {
		return err
	}
	defer clear(raw)
	if err := writePrivateReleaseRecovery(args[3], registryRehomeRecoveryFilename, raw); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(report)
}

func stageRegistryRehomeReleaseInput(args []string, out io.Writer) error {
	if len(args) != 4 || !filepath.IsAbs(args[0]) {
		return errors.New(usage)
	}
	bundle, err := readFile(args[0], releaseguardian.MaxRegistryRehomeRecoveryBytes, true)
	if err != nil {
		return err
	}
	defer clear(bundle)
	manifest, report, err := releaseguardian.ExportRegistryRehomeReleaseInput(bundle, args[1], args[2])
	if err != nil {
		return err
	}
	defer clear(manifest)
	if err := writePrivateReleaseRecovery(args[3], "manifest.json", manifest); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(report)
}

func registryRehomeBaselineCommand(args []string, out io.Writer, stage bool) error {
	if stage {
		if len(args) != 3 || !filepath.IsAbs(args[0]) {
			return errors.New(usage)
		}
		bundle, err := readFile(args[0], releaseguardian.MaxRegistryRehomeRecoveryBytes, true)
		if err != nil {
			return err
		}
		defer clear(bundle)
		raw, report, err := releaseguardian.BuildRegistryRehomeBaseline(bundle, args[1])
		if err != nil {
			return err
		}
		if err := writePrivateReleaseRecovery(args[2], "baseline.json", raw); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(report)
	}
	if len(args) != 4 || !filepath.IsAbs(args[0]) || !filepath.IsAbs(args[2]) {
		return errors.New(usage)
	}
	raw, err := readFile(args[0], releaseguardian.MaxRegistryRehomeBaselineBytes, true)
	if err != nil {
		return err
	}
	bundle, err := readFile(args[2], releaseguardian.MaxRegistryRehomeRecoveryBytes, true)
	if err != nil {
		return err
	}
	defer clear(bundle)
	report, err := releaseguardian.VerifyRegistryRehomeBaseline(raw, args[1], bundle, args[3])
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(report)
}

func shadowRegistryRehomeSuccessor(args []string, out io.Writer) error {
	if len(args) != 3 || !filepath.IsAbs(args[0]) || !filepath.IsAbs(args[2]) || filepath.Clean(args[2]) != args[2] {
		return errors.New(usage)
	}
	bundle, err := readFile(args[0], releaseguardian.MaxRegistryRehomeRecoveryBytes, true)
	if err != nil {
		return err
	}
	defer clear(bundle)
	files, err := readRegistryRehomeSuccessorFiles(args[2])
	if err != nil {
		return err
	}
	defer clearRegistryRehomeSuccessorFiles(files)
	report, err := releaseguardian.ShadowRegistryRehomeSuccessor(bundle, args[1], files)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(report)
}

func readRegistryRehomeSuccessorFiles(dir string) (map[string][]byte, error) {
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
		return nil, errors.New("registry rehome successor requires a clean absolute execution directory")
	}
	files := make(map[string][]byte, 5)
	for _, name := range []string{"release-plan.json", "artifact-receipt.json", "execution-plan.json", "forward.json", "lkg.json"} {
		raw, err := readFile(filepath.Join(dir, name), 4<<20, true)
		if err != nil {
			clearRegistryRehomeSuccessorFiles(files)
			return nil, fmt.Errorf("read registry rehome successor %s: %w", name, err)
		}
		files[name] = raw
	}
	return files, nil
}

func clearRegistryRehomeSuccessorFiles(files map[string][]byte) {
	for _, raw := range files {
		clear(raw)
	}
}

func registryRehomeCompanionFreezeCommand(ctx context.Context, args []string, emit func(any) error) error {
	observe := args[0] == "observe-registry-rehome-permissions-freeze"
	if ((!observe && len(args) != 5) || (observe && len(args) != 7)) || !filepath.IsAbs(args[1]) {
		return errors.New(usage)
	}
	raw, err := readFile(args[1], releaseguardian.MaxReleaseArchiveBytes, true)
	if err != nil {
		return err
	}
	defer clear(raw)
	submission, err := readSubmission(args[3])
	if err != nil {
		return err
	}
	if !observe {
		pairs, err := releaseguardian.RegistryRehomeCompanionFreeze(raw, args[2], submission, args[4])
		if err != nil {
			return err
		}
		return emit(deploymentFreezeObjects(pairs))
	}
	client, err := sealedRecoveryProvider(args[5], args[6])
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	pairs, err := releaseguardian.ObserveRegistryRehomeCompanionFreeze(ctx, client, raw, args[2], submission, args[4])
	if err != nil {
		return err
	}
	encoded, err := declarativerelease.CanonicalJSON(deploymentFreezeObjects(pairs))
	if err != nil {
		return err
	}
	pin := sha256.Sum256(encoded)
	return emit(struct {
		Intent          string `json:"intentDigest"`
		PoliciesDigest  string `json:"policyObjectsDigest"`
		PermissionCount int    `json:"namedPermissions"`
	}{args[4], fmt.Sprintf("sha256:%x", pin), len(pairs)})
}

func planRegistryRehomeObserver(args []string, emit func(any) error) error {
	if (len(args) != 3 && len(args) != 4) || !filepath.IsAbs(args[0]) {
		return errors.New(usage)
	}
	raw, err := readFile(args[0], releaseguardian.MaxReleaseArchiveBytes, true)
	if err != nil {
		return err
	}
	defer clear(raw)
	var alias string
	if len(args) == 4 {
		alias = args[3]
		if alias == "" {
			return errors.New("empty legacy alias digest")
		}
	}
	plan, err := releaseguardian.PlanRegistryRehomeSourceReads(raw, args[1], args[2], alias)
	if err != nil {
		return err
	}
	return emit(plan)
}

func registryRehomeReviewCommand(ctx context.Context, args []string, out io.Writer) error {
	draft := args[0] == "draft-release-registry-rehome"
	shadow := args[0] == "shadow-release-registry-rehome"
	if (!(draft || shadow) && len(args) != 6) || ((draft || shadow) && len(args) != 9) {
		return errors.New(usage)
	}
	archivePath, pin, group, kubeconfig, kubeContext := args[1], args[2], args[3], args[4], args[5]
	if draft {
		archivePath, pin, group, kubeconfig, kubeContext = args[4], args[5], args[6], args[2], args[3]
	}
	if shadow {
		archivePath, pin, group, kubeconfig, kubeContext = args[3], args[4], args[5], args[1], args[2]
	}
	if !filepath.IsAbs(archivePath) {
		return errors.New("registry rehome requires a private absolute archive path")
	}
	raw, err := readFile(archivePath, releaseguardian.MaxReleaseArchiveBytes, true)
	if err != nil {
		return err
	}
	defer clear(raw)
	client, err := sealedRecoveryProvider(kubeconfig, kubeContext)
	if err != nil {
		return err
	}
	emit := json.NewEncoder(out).Encode
	if !(draft || shadow) {
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		source, err := releaseguardian.ObserveRegistryRehomeSource(ctx, client, raw, pin, group)
		if err != nil {
			return err
		}
		return emit(source)
	}
	var cfg struct {
		Registry           string `json:"registry"`
		RegistryAuthFile   string `json:"registryAuthFile,omitempty"`
		ForwardRepository  string `json:"forwardRepository"`
		RollbackRepository string `json:"rollbackRepository"`
	}
	configuration, err := readFile(args[8], 16<<10, false)
	if err != nil {
		return err
	}
	if decodeRecoveryMirrorJSON(configuration, &cfg) != nil || cfg.ForwardRepository == "" || cfg.ForwardRepository != cfg.RollbackRepository {
		return errors.New("registry rehome requires one independent repository for both images")
	}
	registry, err := newRecoveryRegistry(cfg.Registry, cfg.RegistryAuthFile)
	if err != nil {
		return err
	}
	if shadow {
		ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
		defer cancel()
		report, err := releaseguardian.ObserveRegistryRehomeShadow(ctx, client, registry, raw, pin, group, args[6], args[7], cfg.ForwardRepository)
		if err != nil {
			return err
		}
		return emit(report)
	}
	return withJournalDeadline(ctx, args[1], true, 4*time.Minute, func(ctx context.Context, j *productioncontrol.Journal, cluster string) error {
		submission, err := releaseguardian.DraftRegistryRehomeSubmission(ctx, client, j, registry, raw, pin, group, cluster, args[7], cfg.ForwardRepository)
		if err != nil {
			return err
		}
		return emit(submission)
	})
}
