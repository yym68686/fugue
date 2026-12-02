package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian"
	"fugue/internal/releaseguardian/participation"
)

const (
	legacyKubeCredentialSetSchema = "fugue.legacy-kubernetes-credential-set/v1"
	legacyKubeCredentialSetLimit  = 32
)

type legacyKubeCredentialSetProfile struct {
	Schema    string `json:"schema"`
	Endpoints []struct {
		EnrollmentFile   string `json:"enrollmentFile"`
		ReaderKubeconfig string `json:"readerKubeconfig"`
		ReaderContext    string `json:"readerContext"`
	} `json:"endpoints"`
	Credentials []struct {
		Kubeconfig        string `json:"kubeconfig"`
		Context           string `json:"context"`
		CertificateDigest string `json:"certificateDigest"`
	} `json:"credentials"`
}

type legacyKubeCredentialScope struct {
	Namespace                 string `json:"namespace"`
	NamespaceUID              string `json:"namespaceUID"`
	Deployment                string `json:"deployment"`
	DeploymentUID             string `json:"deploymentUID"`
	DeploymentResourceVersion string `json:"deploymentResourceVersion"`
	DeploymentGeneration      int64  `json:"deploymentGeneration"`
}

func legacyKubeScope(enrollment releaseguardian.RegistryRehomeKubeEnrollment) legacyKubeCredentialScope {
	return legacyKubeCredentialScope{enrollment.Cutover.Namespace, enrollment.Provider.NamespaceUID,
		enrollment.Cutover.Deployment, enrollment.DeploymentUID, enrollment.DeploymentResourceVersion, enrollment.DeploymentGeneration}
}

type legacyKubeCredentialInventory struct {
	Scope        legacyKubeCredentialScope                          `json:"scope"`
	Endpoints    []productioncontrol.ParticipationKubernetesBinding `json:"endpoints"`
	Certificates []string                                           `json:"certificateDigests"`
}

type legacyKubeCredentialSetReport struct {
	Schema              string                            `json:"schema"`
	Inventory           legacyKubeCredentialInventory     `json:"inventory"`
	InventoryDigest     string                            `json:"inventoryDigest"`
	Checks              []legacyKubeCredentialObservation `json:"checks"`
	AllInventoriedPairs bool                              `json:"allInventoriedPairsRejected"`
}

func observeLegacyKubeCredentialSet(ctx context.Context, path string, out io.Writer, now func() time.Time) error {
	if !filepath.IsAbs(path) {
		return errors.New("legacy Kubernetes credential set requires an absolute private profile path")
	}
	raw, err := readFile(path, 64<<10, true)
	if err != nil {
		return err
	}
	defer clear(raw)
	var profile legacyKubeCredentialSetProfile
	if decodeRecoveryMirrorJSON(raw, &profile) != nil || profile.Schema != legacyKubeCredentialSetSchema ||
		!validLegacyKubeCredentialSetDimensions(len(profile.Endpoints), len(profile.Credentials)) {
		return errors.New("invalid or unbounded legacy Kubernetes credential set")
	}
	var targets []legacyKubeCredentialTarget
	bindings := make(map[string]productioncontrol.ParticipationKubernetesBinding, len(profile.Endpoints))
	for _, endpoint := range profile.Endpoints {
		if !filepath.IsAbs(endpoint.EnrollmentFile) {
			return errors.New("legacy Kubernetes credential set requires absolute enrollment paths")
		}
		enrollment, err := readFrozenDeploymentEnrollment(endpoint.EnrollmentFile)
		if err != nil {
			return err
		}
		if _, err := releaseguardian.DeploymentCutoverPolicies(enrollment.Cutover); err != nil {
			return err
		}
		if _, exists := bindings[enrollment.Provider.Endpoint]; exists {
			return errors.New("duplicate legacy Kubernetes provider endpoint in the inventory")
		}
		bindings[enrollment.Provider.Endpoint] = enrollment.Provider
		reader, err := readKubeObservationConfig(endpoint.ReaderKubeconfig, endpoint.ReaderContext)
		if err != nil {
			return err
		}
		target, err := prepareLegacyKubeCredentialTarget(enrollment, reader)
		if err != nil {
			return err
		}
		targets = append(targets, target)
	}
	var credentials []legacyKubeCredentialMaterial
	for _, credential := range profile.Credentials {
		legacy, err := readKubeObservationConfig(credential.Kubeconfig, credential.Context)
		if err != nil {
			return err
		}
		legacy, err = participation.BindKubernetesConfig(legacy, bindings[legacy.Host])
		if err != nil {
			return errors.New("each legacy Kubernetes credential must come from a context pinned to an inventoried endpoint")
		}
		material, err := inventoriedLegacyKubeCredential(legacy, credential.CertificateDigest)
		if err != nil {
			return err
		}
		credentials = append(credentials, material)
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	report, err := checkLegacyKubeCredentialSet(ctx, targets, credentials, now)
	if report.InventoryDigest == "" {
		return err
	}
	return errors.Join(err, json.NewEncoder(out).Encode(report))
}

func validLegacyKubeCredentialSetDimensions(endpointCount, credentialCount int) bool {
	return endpointCount > 0 && credentialCount > 0 && endpointCount <= legacyKubeCredentialSetLimit &&
		credentialCount <= legacyKubeCredentialSetLimit/endpointCount
}

func checkLegacyKubeCredentialSet(ctx context.Context, targets []legacyKubeCredentialTarget, credentials []legacyKubeCredentialMaterial,
	now func() time.Time) (legacyKubeCredentialSetReport, error) {
	var report legacyKubeCredentialSetReport
	if !validLegacyKubeCredentialSetDimensions(len(targets), len(credentials)) {
		return report, errors.New("legacy Kubernetes credential set is empty or exceeds the probe limit")
	}
	targets, credentials = slices.Clone(targets), slices.Clone(credentials)
	slices.SortFunc(targets, func(a, b legacyKubeCredentialTarget) int {
		return strings.Compare(a.enrollment.Provider.Endpoint, b.enrollment.Provider.Endpoint)
	})
	slices.SortFunc(credentials, func(a, b legacyKubeCredentialMaterial) int { return strings.Compare(a.fingerprint, b.fingerprint) })
	scope := legacyKubeScope(targets[0].enrollment)
	if scope.DeploymentResourceVersion == "" || scope.DeploymentGeneration <= 0 {
		return report, errors.New("legacy Kubernetes credential set requires the exact reviewed Deployment revision")
	}
	inventory := legacyKubeCredentialInventory{Scope: scope}
	for i, target := range targets {
		if target.enrollment.Cutover.Phase != releaseguardian.KubeCutoverFrozen ||
			legacyKubeScope(target.enrollment) != scope ||
			i > 0 && target.enrollment.Provider.Endpoint == targets[i-1].enrollment.Provider.Endpoint {
			return report, errors.New("legacy Kubernetes API endpoints must be distinct and bound to the same frozen resource and revision")
		}
		inventory.Endpoints = append(inventory.Endpoints, target.enrollment.Provider)
	}
	for i, credential := range credentials {
		if i > 0 && credential.fingerprint == credentials[i-1].fingerprint {
			return report, errors.New("duplicate legacy Kubernetes certificate in the inventory")
		}
		inventory.Certificates = append(inventory.Certificates, credential.fingerprint)
	}
	raw, err := json.Marshal(inventory)
	if err != nil {
		return report, err
	}
	report = legacyKubeCredentialSetReport{
		Schema: legacyKubeCredentialSetSchema, Inventory: inventory,
		InventoryDigest: fmt.Sprintf("sha256:%x", sha256.Sum256(raw)),
		Checks:          make([]legacyKubeCredentialObservation, 0, len(targets)*len(credentials)),
	}
	// Positively confirm every target using independent GET-only credentials
	// before presenting any legacy private-key identity.
	for _, target := range targets {
		if err := target.readProtected(ctx); err != nil {
			return report, fmt.Errorf("preflight %s: %w", target.enrollment.Provider.Endpoint, err)
		}
	}
	var failures []error
	for _, target := range targets {
		for _, credential := range credentials {
			if err := ctx.Err(); err != nil {
				return report, errors.Join(append(failures, err)...)
			}
			observation, err := target.observe(ctx, credential)
			if err == nil {
				observation.ObservedAt = now().UTC()
				report.Checks = append(report.Checks, observation)
				if observation.RejectionObserved {
					continue
				}
				err = errors.New("did not observe a Kubernetes authentication rejection")
			}
			failures = append(failures, fmt.Errorf("endpoint %s, certificate %s: %w",
				target.enrollment.Provider.Endpoint, credential.fingerprint, err))
		}
	}
	if len(failures) != 0 {
		return report, errors.Join(failures...)
	}
	for _, target := range targets {
		if err := target.readProtected(ctx); err != nil {
			return report, fmt.Errorf("final readback %s: %w", target.enrollment.Provider.Endpoint, err)
		}
	}
	report.AllInventoriedPairs = true
	return report, nil
}
