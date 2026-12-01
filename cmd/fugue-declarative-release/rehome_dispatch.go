package main

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian"
	"fugue/internal/releaseguardian/participation"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/jackc/pgx/v5/stdlib"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type rehomeDispatchConfig struct {
	rehomePrepareConfig
	Cutover         releaseguardian.KubeDeploymentCutover `json:"cutover"`
	ReadKubeconfig  string                                `json:"readKubeconfig,omitempty"`
	ReadKubeContext string                                `json:"readKubeContext,omitempty"`
}

func runRegistryRehomeSuccessor(parent context.Context, args []string, out io.Writer, dispatch bool) error {
	if (!dispatch && len(args) != 4) || (dispatch && len(args) != 6) || !filepath.IsAbs(args[1]) {
		return errors.New("usage: fugue-declarative-release rehome-successor-boundary CONFIG INTENT_DIGEST APPROVAL_DIGEST | dispatch-rehome-successor CONFIG INTENT_DIGEST APPROVAL_DIGEST ACTOR SIGNED_ATTESTATION")
	}
	raw, err := readRehomePrepareFile(args[1], 16<<10, true)
	defer clear(raw)
	var cfg rehomeDispatchConfig
	if err != nil || decodeStrictJSON(raw, &cfg) != nil || len(cfg.Observer) != ed25519.PublicKeySize ||
		!filepath.IsAbs(cfg.JournalConfig) || !filepath.IsAbs(cfg.RecoveryBundle) || cfg.Provider.Validate() != nil ||
		cfg.Cutover.Phase != releaseguardian.KubeCutoverJournal {
		return errors.New("invalid private journal-owned Deployment profile")
	}
	dsn, owners, cluster, err := productioncontrol.LoadJournalEndpoint(cfg.JournalConfig)
	if err != nil {
		return err
	}
	scope, err := releaseguardian.DeploymentCutoverScope(cfg.Cutover, cluster)
	if err != nil || cfg.ResourceID != scope.ResourceID {
		return errors.New("successor profile does not bind the enrolled resource")
	}
	if !dispatch {
		dsn.RuntimeParams["default_transaction_read_only"] = "on"
	}
	db := stdlib.OpenDB(*dsn)
	defer db.Close()
	db.SetMaxOpenConns(1)
	journal, err := productioncontrol.NewJournal(db, owners)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 12*time.Minute)
	defer cancel()
	backup, err := readRehomePrepareFile(cfg.RecoveryBundle, releaseguardian.MaxRegistryRehomeRecoveryBytes, true)
	if err != nil {
		return err
	}
	defer clear(backup)
	var witnesses productioncontrol.WitnessReader
	if cfg.WitnessDirectory != "" {
		source, err := productioncontrol.OpenWitnessDirectory(cfg.WitnessDirectory)
		if err != nil {
			return err
		}
		defer source.Close()
		witnesses = source
	}
	emit := json.NewEncoder(out).Encode
	enrollment := releaseguardian.RegistryRehomeSuccessorEnrollment{Cutover: cfg.Cutover, Provider: cfg.Provider}
	if !dispatch {
		v, err := releaseguardian.LoadRegistryRehomeReleaseHead(ctx, journal, scope, cfg.Observer, backup, cfg.RecoveryBundlePin, witnesses)
		if err != nil {
			return err
		}
		boundary, err := v.ReviewRegistryRehomeSuccessorBoundary(ctx, journal, enrollment, args[2], args[3])
		if err != nil {
			return err
		}
		return emit(boundary)
	}
	if !filepath.IsAbs(args[5]) || cfg.Kubeconfig == cfg.ReadKubeconfig || cfg.Registry == "" ||
		(cfg.RegistryAuthFile != "" && !filepath.IsAbs(cfg.RegistryAuthFile)) {
		return errors.New("journal dispatch requires separate provider identities and an independent registry")
	}
	proof, err := readRehomePrepareFile(args[5], releaseguardian.MaxCutoverAttestationBytes, true)
	if err != nil {
		return err
	}
	defer clear(proof)
	writer, err := loadRehomeDispatchKubeconfig(cfg.Kubeconfig, cfg.KubeContext)
	if err != nil {
		return err
	}
	reader, err := loadRehomeDispatchKubeconfig(cfg.ReadKubeconfig, cfg.ReadKubeContext)
	if err != nil {
		return err
	}
	reader, err = participation.BindKubernetesConfig(reader, cfg.Provider)
	if err != nil {
		return err
	}
	reads, err := newRehomeSuccessorReads(reader)
	if err != nil {
		return err
	}
	if err := reads.checkNamespace(ctx, cfg.Cutover.Namespace, cfg.Provider.NamespaceUID); err != nil {
		return err
	}
	var auth authn.Authenticator
	if cfg.RegistryAuthFile != "" {
		auth, err = readNativeRegistryAuth(cfg.RegistryAuthFile)
		if err != nil {
			return err
		}
	}
	registry, err := releaseguardian.NewIndependentRegistry(cfg.Registry, auth, nil)
	if err != nil {
		return err
	}
	result, err := releaseguardian.DispatchRegistryRehomeSuccessor(ctx, journal, cluster, enrollment, writer, registry,
		&rehomeSuccessorRuntime{reads.cluster, reads}, cfg.Observer, backup, proof, cfg.RecoveryBundlePin, args[4], args[2], args[3], witnesses)
	if result.Claim.Fence != 0 {
		if emitErr := emit(result); emitErr != nil {
			return errors.Join(err, emitErr)
		}
		if result.Result != nil && result.Result.Status != "verified" {
			return errors.New("Guardian successor did not verify the candidate: " + result.Result.Reason)
		}
	}
	return err
}

func loadRehomeDispatchKubeconfig(path, contextName string) (*rest.Config, error) {
	if !filepath.IsAbs(path) || contextName == "" {
		return nil, errors.New("successor provider requires an absolute kubeconfig and named context")
	}
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		&clientcmd.ClientConfigLoadingRules{ExplicitPath: path}, &clientcmd.ConfigOverrides{CurrentContext: contextName}).ClientConfig()
	if err != nil {
		return nil, errors.New("enrolled successor Kubernetes context is unavailable")
	}
	return config, nil
}

type rehomeSuccessorRuntime struct {
	*kubectlCluster
	reads *rehomeSuccessorReads
}

func (r *rehomeSuccessorRuntime) ObservePredecessor(ctx context.Context, release declarativerelease.PlanRelease,
	target declarativerelease.TargetIdentity, image declarativerelease.RegistryVerification, raw []byte, companions releaseguardian.RegistryRehomeStaticCompanions) (declarativerelease.Observation, error) {
	return r.reads.ObservePredecessor(ctx, release, target, image, raw, companions)
}

func (r *rehomeSuccessorRuntime) VerifyReferencedSecrets(ctx context.Context, release declarativerelease.PlanRelease, raw []byte) error {
	return r.reads.VerifyReferencedSecrets(ctx, release, raw)
}

func (r *rehomeSuccessorRuntime) BindSuccessorArtifacts(artifacts releaseguardian.RegistryRehomeSuccessorArtifacts) error {
	if r.nativeArtifacts == nil {
		return errors.New("successor runtime lacks the verified predecessor")
	}
	for _, proof := range []declarativerelease.RegistryVerification{artifacts.Forward, artifacts.Rollback} {
		r.cacheRegistryVerification(proof.Image+"\x00"+proof.OCIRevision, proof)
	}
	return nil
}

func (r *rehomeSuccessorRuntime) BindManifestTransition(release declarativerelease.PlanRelease, forward, lkg []byte) error {
	if err := r.kubectlCluster.BindManifestTransition(release, forward, lkg); err != nil {
		return err
	}
	if len(r.envRetirements) != 0 {
		return errors.New("journal successor cannot delegate environment retirement writes")
	}
	return nil
}
