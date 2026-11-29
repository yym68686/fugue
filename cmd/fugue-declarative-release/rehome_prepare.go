package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian"
	"fugue/internal/releaseguardian/participation"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/jackc/pgx/v5/stdlib"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	metadataclient "k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type rehomePrepareConfig struct {
	JournalConfig     string                                           `json:"journalConfig"`
	ResourceID        string                                           `json:"resourceId"`
	Observer          ed25519.PublicKey                                `json:"observerPublicKey"`
	RecoveryBundle    string                                           `json:"recoveryBundle"`
	RecoveryBundlePin string                                           `json:"recoveryBundlePin"`
	Kubeconfig        string                                           `json:"kubeconfig"`
	KubeContext       string                                           `json:"kubeContext"`
	Provider          productioncontrol.ParticipationKubernetesBinding `json:"provider"`
	Registry          string                                           `json:"registry"`
	RegistryAuthFile  string                                           `json:"registryAuthFile,omitempty"`
	WitnessDirectory  string                                           `json:"witnessDirectory,omitempty"`
}

func runPrepareRehomeSuccessor(parent context.Context, args []string, output io.Writer) error {
	planOnly := args[0] == "plan-rehome-successor"
	restore := args[0] == "draft-rehome-rollback"
	switch {
	case planOnly:
		if len(args) != 3 {
			return errors.New("usage: fugue-declarative-release plan-rehome-successor READER_CONFIG SOURCE_REVISION")
		}
	case restore:
		if len(args) != 3 {
			return errors.New("usage: fugue-declarative-release draft-rehome-rollback READER_CONFIG REQUEST_ID")
		}
	default:
		if len(args) != 6 && len(args) != 7 {
			return errors.New("usage: fugue-declarative-release prepare-rehome-successor READER_CONFIG PLAN ARTIFACT_RECEIPT MANIFEST PLAN_DIR [REQUEST_ID]")
		}
	}
	if !filepath.IsAbs(args[1]) || (!planOnly && !restore && !filepath.IsAbs(args[5])) {
		return errors.New("successor reader configuration and output directory must be absolute paths")
	}
	raw, err := readRehomePrepareFile(args[1], 16<<10, true)
	var cfg rehomePrepareConfig
	if err != nil || decodeStrictJSON(raw, &cfg) != nil || len(cfg.Observer) != ed25519.PublicKeySize || cfg.ResourceID == "" ||
		!filepath.IsAbs(cfg.JournalConfig) || !filepath.IsAbs(cfg.RecoveryBundle) || cfg.Registry == "" {
		return errors.New("invalid independently enrolled successor reader configuration")
	}
	if !planOnly && (!filepath.IsAbs(cfg.Kubeconfig) || cfg.KubeContext == "" || cfg.Provider.Validate() != nil ||
		(cfg.RegistryAuthFile != "" && !filepath.IsAbs(cfg.RegistryAuthFile))) {
		return errors.New("invalid independently enrolled successor provider configuration")
	}
	backup, err := readRehomePrepareFile(cfg.RecoveryBundle, releaseguardian.MaxRegistryRehomeRecoveryBytes, true)
	if err != nil {
		return errors.New("pinned independent recovery bundle requires an absolute, private file")
	}
	defer clear(backup)
	dsn, approvers, cluster, err := productioncontrol.LoadJournalEndpoint(cfg.JournalConfig)
	if err != nil {
		return err
	}
	dsn.RuntimeParams["default_transaction_read_only"] = "on"
	db := stdlib.OpenDB(*dsn)
	defer db.Close()
	db.SetMaxOpenConns(1)
	journal, err := productioncontrol.NewJournal(db, approvers)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Minute)
	defer cancel()
	scope := productioncontrol.Scope{ClusterID: cluster, ResourceID: cfg.ResourceID}
	var witnesses productioncontrol.WitnessReader
	if cfg.WitnessDirectory != "" {
		source, err := productioncontrol.OpenWitnessDirectory(cfg.WitnessDirectory)
		if err != nil {
			return err
		}
		defer source.Close()
		witnesses = source
	}
	baseline, err := releaseguardian.LoadRegistryRehomeReleaseHead(ctx, journal, scope, cfg.Observer, backup, cfg.RecoveryBundlePin, witnesses)
	if err != nil {
		return err
	}
	if planOnly {
		plan, err := baseline.PlanSuccessor(ctx, journal, args[2], cfg.Registry)
		if err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(plan)
	}
	if err := baseline.CheckPreparationHead(ctx, journal); err != nil {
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
	kube, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		&clientcmd.ClientConfigLoadingRules{ExplicitPath: cfg.Kubeconfig}, &clientcmd.ConfigOverrides{CurrentContext: cfg.KubeContext}).ClientConfig()
	if err != nil {
		return errors.New("enrolled successor Kubernetes context is unavailable")
	}
	kube, err = participation.BindKubernetesConfig(kube, cfg.Provider)
	if err != nil {
		return err
	}
	reads, err := newRehomeSuccessorReads(kube)
	if err != nil {
		return err
	}
	if err := reads.checkNamespace(ctx, baseline.Baseline.Workload.Namespace, cfg.Provider.NamespaceUID); err != nil {
		return err
	}
	if restore {
		submission, err := baseline.DraftVerifiedRollback(ctx, journal, reads, registry, args[2])
		if err != nil {
			return err
		}
		if err := reads.checkNamespace(ctx, baseline.Baseline.Workload.Namespace, cfg.Provider.NamespaceUID); err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(submission)
	}
	planRaw, err := readRehomePrepareFile(args[2], 4<<20, false)
	if err != nil {
		return err
	}
	plan, err := declarativerelease.DecodePlan(bytes.NewReader(planRaw))
	if err != nil || len(plan.Releases) != 1 {
		return errors.Join(errors.New("successor preparation requires one bound release"), err)
	}
	receiptRaw, err := readRehomePrepareFile(args[3], 4<<20, false)
	if err != nil {
		return err
	}
	receipt, err := declarativerelease.DecodeArtifactReceipt(bytes.NewReader(receiptRaw))
	if err != nil {
		return err
	}
	manifest, err := readRehomePrepareFile(args[4], 4<<20, false)
	if err != nil {
		return err
	}
	manifest, err = declarativerelease.MaterializeManifestTemplate(manifest, plan.Releases[0].ManifestVariables)
	if err != nil {
		return err
	}
	bundle, err := baseline.PrepareSuccessor(ctx, reads, registry, plan, receipt, manifest)
	if err != nil {
		return err
	}
	if err := baseline.CheckPreparationHead(ctx, journal); err != nil {
		return err
	}
	if err := reads.checkNamespace(ctx, baseline.Baseline.Workload.Namespace, cfg.Provider.NamespaceUID); err != nil {
		return err
	}
	var submission productioncontrol.Submission
	if len(args) == 7 {
		submission, err = baseline.DraftSuccessor(ctx, journal, args[6], bundle.Files)
		if err != nil {
			return err
		}
	}
	rendered := declarativerelease.RenderedManifests{Forward: bundle.Forward, LKG: bundle.LKG}
	if err := writePlanDirectory(args[5], bundle.Plan, bundle.Artifact, rendered, bundle.Prepared); err != nil {
		return err
	}
	if len(args) == 7 {
		return json.NewEncoder(output).Encode(submission)
	}
	return json.NewEncoder(output).Encode(struct {
		Rollback releaseguardian.RegistryRehomeRollbackAnchor `json:"verifiedRollbackAnchor"`
		Plan     string                                       `json:"executionPlanDigest"`
	}{baseline.RollbackAnchor(), bundle.Prepared.PlanDigest})
}

func readRehomePrepareFile(path string, limit int64, private bool) ([]byte, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, errors.New("could not open successor input")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || (private && info.Mode().Perm()&0077 != 0) || info.Size() < 1 || info.Size() > limit {
		return nil, errors.New("successor input size, type or permissions are invalid")
	}
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || len(raw) == 0 || int64(len(raw)) > limit {
		return nil, errors.New("could not read bounded successor input")
	}
	return raw, nil
}

type rehomeReadTransport struct {
	origin string
	next   http.RoundTripper
}

func (t rehomeReadTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodGet || req.URL.Scheme != "https" || req.URL.Host != t.origin || req.URL.User != nil || req.URL.RawPath != "" {
		return nil, errors.New("successor preparation attempted a non-read or crossed its enrolled Kubernetes endpoint")
	}
	return t.next.RoundTrip(req)
}

type rehomeSuccessorReads struct {
	cluster *kubectlCluster
	client  kubernetes.Interface
}

func newRehomeSuccessorReads(config *rest.Config) (*rehomeSuccessorReads, error) {
	if config == nil || config.Transport != nil || config.WrapTransport != nil {
		return nil, errors.New("successor reader requires an enrolled cluster")
	}
	endpoint, err := url.Parse(config.Host)
	if err != nil || endpoint.Scheme != "https" || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" ||
		(endpoint.Path != "" && endpoint.Path != "/") || config.TLSClientConfig.Insecure ||
		config.ExecProvider != nil || config.AuthProvider != nil || config.Dial != nil ||
		config.Impersonate.UserName != "" || config.Impersonate.UID != "" || len(config.Impersonate.Groups) != 0 || len(config.Impersonate.Extra) != 0 {
		return nil, errors.New("successor reader requires one verified HTTPS endpoint with mounted credentials")
	}
	direct := rest.CopyConfig(config)
	// Do not let environment or kubeconfig proxy settings receive credentials
	// or redirect an otherwise read-only request through another endpoint.
	direct.Proxy = func(*http.Request) (*url.URL, error) { return nil, nil }
	httpClient, err := rest.HTTPClientFor(direct)
	if err != nil {
		return nil, errors.New("successor Kubernetes transport is unavailable")
	}
	transport := httpClient.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	locked := *httpClient
	locked.Transport = rehomeReadTransport{endpoint.Host, transport}
	locked.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client, err := kubernetes.NewForConfigAndClient(direct, &locked)
	if err != nil {
		return nil, err
	}
	resources, err := dynamic.NewForConfigAndClient(direct, &locked)
	if err != nil {
		return nil, err
	}
	metadata, err := metadataclient.NewForConfigAndClient(direct, &locked)
	if err != nil {
		return nil, err
	}
	reads := &rehomeSuccessorReads{client: client, cluster: &kubectlCluster{resources: resources, metadata: metadata, timeout: 30 * time.Second}}
	reads.cluster.readCommand = reads.readProvider
	return reads, nil
}

func (r *rehomeSuccessorReads) checkNamespace(ctx context.Context, namespace, namespaceUID string) error {
	ns, err := r.client.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
	if err != nil || ns == nil || ns.Name != namespace || ns.DeletionTimestamp != nil || string(ns.UID) != namespaceUID {
		return errors.New("successor Kubernetes namespace differs from the independent enrollment")
	}
	return nil
}

func (r *rehomeSuccessorReads) readProvider(ctx context.Context, input []byte, _ string, args ...string) ([]byte, error) {
	if len(input) == 0 && len(args) == 8 && args[0] == "get" && args[1] == "pods" && args[2] == "--namespace" && args[3] != "" &&
		args[4] == "--selector" && args[5] != "" && args[6] == "--output" && args[7] == "json" {
		pods, err := r.client.CoreV1().Pods(args[3]).List(ctx, metav1.ListOptions{LabelSelector: args[5], Limit: 101})
		if err != nil {
			return nil, err
		}
		if pods.Continue != "" || len(pods.Items) > 100 {
			return nil, errors.New("successor reader Pod inventory exceeds the observation limit")
		}
		return json.Marshal(pods)
	}
	if len(input) != 0 || len(args) != 7 || args[0] != "get" || args[2] == "" || args[3] == "" ||
		args[4] == "" || args[5] != "--output" || args[6] != "json" {
		return nil, errors.New("successor reader does not permit this health operation")
	}
	switch {
	case args[1] == "deployment" && args[3] == "--namespace":
		return r.cluster.getResource(ctx, declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "Deployment", Namespace: args[4], Name: args[2]})
	case args[1] == "lease" && args[3] == "--namespace":
		lease, err := r.client.CoordinationV1().Leases(args[4]).Get(ctx, args[2], metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		return json.Marshal(lease)
	default:
		return nil, errors.New("successor reader does not permit this health operation")
	}
}

func (r *rehomeSuccessorReads) ObserveCAS(ctx context.Context, release declarativerelease.PlanRelease, raw []byte) (declarativerelease.Observation, error) {
	return r.cluster.ObserveCAS(ctx, release, raw)
}

func (r *rehomeSuccessorReads) VerifyReferencedSecrets(ctx context.Context, release declarativerelease.PlanRelease, raw []byte) error {
	return r.cluster.requireReferencedSecrets(ctx, release, raw)
}

func (r *rehomeSuccessorReads) ObservePredecessor(ctx context.Context, release declarativerelease.PlanRelease, target declarativerelease.TargetIdentity,
	image declarativerelease.RegistryVerification, raw []byte, services []releaseguardian.NativeStaticService) (declarativerelease.Observation, error) {
	var none declarativerelease.Observation
	for _, probe := range release.Health {
		switch probe.Type {
		case "deployment", "pod-http":
			if probe.Name != release.Workload.Name {
				return none, errors.New("successor predecessor probe names a different workload")
			}
		case "leader-lease", "public-route-http":
		default:
			return none, fmt.Errorf("successor predecessor probe %q is not supported by the read-only adapter", probe.Type)
		}
	}
	if image.Image != target.ImageRef || image.OCIRevision != target.OCIRevision || !strings.HasPrefix(image.ManifestDigest, "sha256:") {
		return none, errors.New("successor reader lacks the exact verified predecessor image")
	}
	r.cluster.registryVerified = make(map[string]declarativerelease.RegistryVerification)
	r.cluster.cacheRegistryVerification(image.Image+"\x00"+image.OCIRevision, image)
	// An empty native verifier denies every image not in this operation's
	// verified cache. No Python or legacy registry fallback is installed.
	r.cluster.nativeArtifacts = &nativeKubectlArtifacts{services: services, serviceReader: r.client.CoreV1(), serviceManifest: raw}
	if err := r.cluster.Converged(ctx, release, raw); err != nil {
		return none, err
	}
	observed, err := r.cluster.WaitHealthy(ctx, release, target, raw)
	if err != nil {
		return none, err
	}
	if err := r.cluster.Converged(ctx, release, raw); err != nil {
		return none, err
	}
	return observed, nil
}
