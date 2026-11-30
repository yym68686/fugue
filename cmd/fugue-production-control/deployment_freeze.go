package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"fugue/internal/releaseguardian"
	"fugue/internal/releaseguardian/participation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func readFrozenDeploymentEnrollment(path string) (releaseguardian.RegistryRehomeKubeEnrollment, error) {
	var enrollment releaseguardian.RegistryRehomeKubeEnrollment
	raw, err := readFile(path, 32<<10, false)
	if err != nil {
		return enrollment, err
	}
	if decodeRecoveryMirrorJSON(raw, &enrollment) != nil || enrollment.DeploymentUID == "" ||
		enrollment.Cutover.Phase != releaseguardian.KubeCutoverFrozen || enrollment.Provider.Validate() != nil {
		return enrollment, errors.New("a frozen cutover enrollment must identify the exact protected Deployment and provider")
	}
	return enrollment, nil
}

type deploymentFreezeList struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Items      []any  `json:"items"`
}

func deploymentFreezeObjects(pairs []releaseguardian.KubeCutoverPolicy) deploymentFreezeList {
	list := deploymentFreezeList{APIVersion: "v1", Kind: "List", Items: make([]any, 0, 2*len(pairs))}
	for _, pair := range pairs {
		list.Items = append(list.Items, pair.Policy, pair.Binding)
	}
	return list
}

func deploymentFreezeCommand(ctx context.Context, args []string, out io.Writer, now func() time.Time) error {
	if (args[0] == "render-deployment-freeze" && len(args) != 2) ||
		(args[0] == "observe-deployment-freeze" && len(args) != 4) {
		return errors.New(usage)
	}
	enrollment, err := readFrozenDeploymentEnrollment(args[1])
	if err != nil {
		return err
	}
	if enrollment.DeploymentResourceVersion == "" || enrollment.DeploymentGeneration <= 0 {
		return errors.New("freeze enrollment requires the reviewed Deployment resourceVersion and generation")
	}
	pairs, err := releaseguardian.DeploymentCutoverPolicies(enrollment.Cutover)
	if err != nil {
		return err
	}
	list := deploymentFreezeObjects(pairs)
	if args[0] == "render-deployment-freeze" {
		return json.NewEncoder(out).Encode(list)
	}
	cfg, err := readKubeObservationConfig(args[2], args[3])
	if err != nil {
		return err
	}
	cfg, err = participation.BindKubernetesConfig(cfg, enrollment.Provider)
	if err != nil {
		return err
	}
	kube, err := sealedRecoveryObserver(cfg)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	target := enrollment.Cutover
	readTarget := func() error {
		ns, err := kube.CoreV1().Namespaces().Get(ctx, target.Namespace, metav1.GetOptions{})
		if err != nil || ns.DeletionTimestamp != nil || ns.Name != target.Namespace || string(ns.UID) != enrollment.Provider.NamespaceUID {
			return errors.New("provider namespace differs from the freeze enrollment")
		}
		d, err := kube.AppsV1().Deployments(target.Namespace).Get(ctx, target.Deployment, metav1.GetOptions{})
		if err != nil || d.DeletionTimestamp != nil || d.Namespace != target.Namespace || d.Name != target.Deployment ||
			string(d.UID) != enrollment.DeploymentUID || d.ResourceVersion != enrollment.DeploymentResourceVersion ||
			d.Generation != enrollment.DeploymentGeneration {
			return errors.New("live Deployment differs from the freeze enrollment")
		}
		return nil
	}
	if err := readTarget(); err != nil {
		return err
	}
	if err := releaseguardian.VerifyKubeCutoverPolicyPairs(ctx, kube, pairs); err != nil {
		return err
	}
	if err := readTarget(); err != nil {
		return err
	}
	raw, err := json.Marshal(list)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		Endpoint            string    `json:"endpoint"`
		ServerCADigest      string    `json:"serverCADigest"`
		NamespaceUID        string    `json:"namespaceUID"`
		DeploymentUID       string    `json:"deploymentUID"`
		ResourceVersion     string    `json:"deploymentResourceVersion"`
		Generation          int64     `json:"deploymentGeneration"`
		PolicyObjectsDigest string    `json:"policyObjectsDigest"`
		ObservedAt          time.Time `json:"observedAt"`
		PersistedReadback   bool      `json:"persistedReadback"`
	}{
		enrollment.Provider.Endpoint, enrollment.Provider.CADigest, enrollment.Provider.NamespaceUID,
		enrollment.DeploymentUID, enrollment.DeploymentResourceVersion, enrollment.DeploymentGeneration,
		fmt.Sprintf("sha256:%x", sha256.Sum256(raw)), now().UTC(), true,
	})
}
