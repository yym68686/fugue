package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/sourceimport"
	"fugue/internal/testkit"
)

func TestSharedBuildKeyIsolatesInputsAndManualBuilds(t *testing.T) {
	source := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/service", RepoBranch: "main", CommitSHA: strings.Repeat("a", 40), DockerfilePath: "Dockerfile", BuildContextDir: ".", ComposeService: "site", BuildStrategy: model.AppBuildStrategyDockerfile}
	spec := model.AppSpec{Env: map[string]string{"MODE": "release"}, Files: []model.AppFile{{Path: "/data/setting", Content: "original"}}}
	op := model.Operation{TenantID: "tenant", ID: "consumer", AppID: "app", Type: model.OperationTypeImport, RequestedByID: model.OperationRequestedByGitHubSyncController, DesiredSource: &source, DesiredSpec: &spec}
	svc := &Service{Config: config.ControllerConfig{ImageStoreMode: "distributed"}, verifyDestinationImageCache: newDestinationImageCacheVerifier("fixture")}
	testkit.Require(t, svc.shareGitHubBuild(op), "automatic build not eligible")
	key := func(op model.Operation) sharedBuildKey {
		k, ok := sharedImageKey(op, sourceimport.BuilderPodPolicy{}, "recipe", "registry.example/apps/service:git-short-build-"+op.ID, "registry")
		testkit.Require(t, ok, "missing key")
		return k
	}
	want := key(op)
	for _, change := range []string{"tenant", "commit", "repo", "branch", "source", "service", "context", "dockerfile", "strategy", "env", "file", "suffix", "public/private", "runtime", "manual", "unpinned"} {
		t.Run(change, func(t *testing.T) {
			next := op
			next.DesiredSource = model.CloneAppSource(op.DesiredSource)
			nextSpec := cloneImportSpec(spec)
			next.DesiredSpec = &nextSpec
			switch change {
			case "tenant":
				next.TenantID = "other"
			case "commit":
				next.DesiredSource.CommitSHA = strings.Repeat("b", 40)
			case "repo":
				next.DesiredSource.RepoURL += "-next"
			case "branch":
				next.DesiredSource.RepoBranch = "next"
			case "source":
				next.DesiredSource.SourceDir = "src"
			case "service":
				next.DesiredSource.ComposeService = "worker"
			case "context":
				next.DesiredSource.BuildContextDir = "service"
			case "dockerfile":
				next.DesiredSource.DockerfilePath = "service/Dockerfile"
			case "strategy":
				next.DesiredSource.BuildStrategy = model.AppBuildStrategyAuto
			case "env":
				nextSpec.Env["MODE"] = "debug"
			case "file":
				nextSpec.Files[0].Content = "modified"
			case "suffix":
				next.DesiredSource.ImageNameSuffix = "other"
			case "public/private":
				next.DesiredSource.Type = model.AppSourceTypeGitHubPrivate
			case "runtime":
				next.AppID = "other"
				next.ID = "another"
				nextSpec.Replicas = 3
				nextSpec.ComposeRuntime = &model.AppComposeRuntime{GitHubTopologyManaged: true, GitHubDependencyApps: map[string]string{"db": "local-binding"}}
				testkit.Require(t, key(next) == want, "runtime identity blocked identical build")
				return
			case "manual":
				next.RequestedByID = "actor"
			case "unpinned":
				next.DesiredSource.CommitSHA = ""
			}
			if svc.shareGitHubBuild(next) && key(next) == want {
				t.Fatal("different inputs reused")
			}
		})
	}
}

func TestSharedBuildLifecycle(t *testing.T) {
	key := sharedBuildKey{tenant: "tenant", inputs: "same"}
	var group sharedBuilds
	entry, owner, err := group.acquire(t.Context(), key)
	testkit.NoErr(t, err)
	testkit.Require(t, owner, "no producer")
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err = group.acquire(canceled, key)
	testkit.Require(t, errors.Is(err, context.Canceled), "cancelled waiter was retained")
	group.finish(key, entry, model.BuildArtifact{}, errors.New("build failed"))
	next, owner, err := group.acquire(t.Context(), key)
	testkit.NoErr(t, err)
	testkit.Require(t, owner && next != entry, "failed producer poisoned cache")
	expired := time.Now().Add(-sharedBuildLifetime)
	group.finish(key, next, model.BuildArtifact{TenantID: key.tenant, VerifiedAt: &expired, Digest: "digest", CacheEndpoint: "cache"}, nil)
	last, owner, err := group.acquire(t.Context(), key)
	testkit.NoErr(t, err)
	testkit.Require(t, owner && last != next, "expired result was served")
	group.finish(key, last, model.BuildArtifact{}, sourceimport.ErrBuilderCapacityPending)
	testkit.Require(t, len(group.entries) == 0, "capacity wait blocked later placement")
}

// Exercise the controller's real attempt fences, receipts, image ownership,
// pins and evidence on PostgreSQL. The local registry admits manifests only.
func TestSharedBuildFourProjectsRetainIndependentVerifiedImages(t *testing.T) {
	state := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, state, "Tenant")
	body := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json"}`)
	digest := fmt.Sprintf("sha256:%x", sha256.Sum256(body))
	const repo = "apps/example-service"
	const path = "/v2/" + repo + "/manifests/"
	const mime = "application/vnd.oci.image.manifest.v1+json"
	var builds, puts atomic.Int32
	var tags sync.Map
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, path) {
			t.Errorf("unexpected layer or repository: %s", r.URL.Path)
			w.WriteHeader(400)
			return
		}
		tag := strings.TrimPrefix(r.URL.Path, path)
		if r.Method != "PUT" && r.Header.Get("X-Fugue-Image-Cache-Local-Only") != "1" {
			t.Error("peer lookup allowed")
		}
		switch r.Method {
		case "GET":
			if tag != digest {
				t.Errorf("mutable source read: %s", tag)
			}
			w.Header().Set("Content-Type", mime)
			w.Write(body)
		case "HEAD":
			if _, exists := tags.Load(tag); !exists {
				w.WriteHeader(404)
				return
			}
			w.Header().Set("Docker-Content-Digest", digest)
		case "PUT":
			data, err := io.ReadAll(r.Body)
			if err != nil || !bytes.Equal(data, body) || r.Header.Get("Content-Type") != mime {
				t.Errorf("wrong manifest: %v", err)
			}
			if _, exists := tags.LoadOrStore(tag, true); exists {
				t.Error("tag overwritten")
			}
			puts.Add(1)
			w.WriteHeader(201)
		default:
			t.Errorf("unexpected request: %s", r.Method)
			w.WriteHeader(400)
		}
	}))
	defer server.Close()
	svc := &Service{Store: state, Config: config.ControllerConfig{ImageStoreMode: "distributed"}, Logger: log.New(io.Discard, "", 0), registryPushBase: "registry.example", registryPullBase: "runtime.example"}
	target := importImageDestination{RegistryPushBase: strings.TrimPrefix(server.URL, "http://"), CacheEndpoint: server.URL, Target: deployImageTarget{RuntimeID: model.DefaultManagedRuntimeID, ClusterNodeName: "worker"}}
	svc.verifyDestinationImageCache = func(_ context.Context, endpoint, ref string) (destinationImageCacheVerification, error) {
		name, tag, ok := managedImageRepoTarget(ref)
		_, exists := tags.Load(tag)
		if !ok || name != repo || endpoint != server.URL || (tag != digest && !exists) {
			return destinationImageCacheVerification{}, fmt.Errorf("unknown image %s", ref)
		}
		return destinationImageCacheVerification{Repo: name, Target: tag, Available: true, CanonicalDigest: digest, ReferencedBlobs: []string{"sha256:" + strings.Repeat("b", 64)}, ReferencedBlobBytes: 64}, nil
	}
	var ops []model.Operation
	var apps []model.App
	for i := 0; i < 4; i++ {
		project := mustCreateProject(t, state, tenant.ID, fmt.Sprintf("project-%d", i), "")
		source := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/service", RepoBranch: "main", CommitSHA: strings.Repeat("a", 40), DockerfilePath: "Dockerfile", BuildStrategy: model.AppBuildStrategyDockerfile}
		spec := model.AppSpec{Image: "registry.example/" + repo + ":old", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID, Env: map[string]string{"MODE": "release"}}
		app := testkit.Must(state.CreateImportedApp(tenant.ID, project.ID, "service", "", spec, source, model.AppRoute{}))(t)
		op := testkit.Must(svc.queueGitHubAutoRebuildWithInputs(app, spec, source))(t)
		ops = append(ops, queuetest.MustStart(t, state.OperationQueue(), op))
		apps = append(apps, app)
	}
	var wg sync.WaitGroup
	for i, op := range ops {
		wg.Go(func() {
			tag := "git-aaaaaaaaaaaa-build-" + op.ID
			ref := svc.registryPushBase + "/" + repo + ":" + tag
			results := importArtifacts{destination: target}
			err := svc.buildOrReuse(t.Context(), apps[i], op, &results, "recipe", ref, sourceimport.BuilderPodPolicy{}, func() error {
				builds.Add(1)
				_, err := svc.recordBuildArtifact(t.Context(), apps[i], op, "job", ref, false, target)
				if err != nil {
					return err
				}
				tags.Store(tag, true)
				results.receipt, err = svc.recordBuildArtifact(t.Context(), apps[i], op, "job", ref, true, target)
				return err
			})
			if err != nil {
				t.Errorf("build %d: %v", i, err)
				return
			}
			if results.reusedRef != "" && results.reusedRef != ref {
				t.Errorf("wrong output tag %q", results.reusedRef)
			}
			if err = svc.recordImportedDistributedImage(t.Context(), apps[i], op, ref, svc.registryPullBase+"/"+repo+":"+tag, target); err != nil {
				t.Errorf("publish %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	testkit.Requiref(t, builds.Load() == 1 && puts.Load() == 3, "builds=%d manifest copies=%d", builds.Load(), puts.Load())
	artifacts := testkit.Must(state.ListBuildArtifacts())(t)
	testkit.Require(t, len(artifacts) == 4, "missing independent receipts", len(artifacts))
	for _, a := range artifacts {
		testkit.Require(t, a.VerifiedAt != nil && a.Digest == digest && strings.HasSuffix(a.ImageRef, "-build-"+a.OperationID), "invalid receipt")
	}
	hits := 0
	for i, op := range ops {
		images := testkit.Must(state.ListImages(model.ImageFilter{TenantID: tenant.ID, AppID: apps[i].ID}))(t)
		if len(images) != 1 || images[0].SourceOperationID != op.ID || images[0].CanonicalDigest != digest {
			t.Fatalf("wrong image ownership for project %d: %d images", i, len(images))
		}
		hits += len(testkit.Must(state.ListOperationEvidence(model.OperationEvidenceFilter{OperationID: op.ID, PlatformAdmin: true, Types: []string{"build_image_reused"}}))(t))
	}
	testkit.Require(t, hits == 3, "missing reuse evidence", hits)
}

func TestSharedBuildRejectsMissingGraphChangedManifestAndTagConflict(t *testing.T) {
	for _, scenario := range []string{"source-missing", "bad-content", "redirect", "tag-conflict", "different-tenant", "different-repo"} {
		t.Run(scenario, func(t *testing.T) {
			const body = "manifest"
			digest := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(body)))
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodHead:
					if scenario != "tag-conflict" {
						t.Errorf("unverified source reached tag lookup")
					}
					w.Header().Set("Docker-Content-Digest", "sha256:"+strings.Repeat("c", 64))
				case http.MethodGet:
					w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
					switch scenario {
					case "bad-content":
						io.WriteString(w, "changed")
					case "redirect":
						if r.URL.Path == "/redirect" {
							t.Error("registry followed redirect")
						}
						http.Redirect(w, r, "/redirect", http.StatusFound)
					case "tag-conflict":
						io.WriteString(w, body)
					default:
						t.Error("unverified source reached registry")
					}
				default:
					t.Errorf("unexpected registry mutation: %s", r.Method)
				}
			}))
			defer server.Close()
			now := time.Now()
			source := model.BuildArtifact{TenantID: "tenant", OperationID: "producer", ImageRef: "registry.example/apps/demo:git-old-build-producer", CacheEndpoint: server.URL, ClusterNodeName: "worker", Digest: digest, VerifiedAt: &now}
			app := model.App{TenantID: "tenant", ID: "app"}
			op := model.Operation{ID: "consumer", TenantID: app.TenantID, AppID: app.ID}
			if scenario == "different-tenant" {
				source.TenantID = "other"
			}
			if scenario == "different-repo" {
				source.ImageRef = "registry.example/apps/other:git-old-build-producer"
			}
			dest := importImageDestination{CacheEndpoint: server.URL, Target: deployImageTarget{ClusterNodeName: "worker"}}
			svc := &Service{verifyDestinationImageCache: func(_ context.Context, _, ref string) (destinationImageCacheVerification, error) {
				if scenario == "source-missing" {
					return destinationImageCacheVerification{}, errors.New("unavailable")
				}
				if scenario == "different-tenant" || scenario == "different-repo" {
					t.Error("wrong source reached verifier")
				}
				repo, target, _ := managedImageRepoTarget(ref)
				return destinationImageCacheVerification{Repo: repo, Target: target, Available: true, CanonicalDigest: digest, ReferencedBlobs: []string{"sha256:" + strings.Repeat("b", 64)}, ReferencedBlobBytes: 64}, nil
			}}
			reused, err := svc.reuseBuildManifest(t.Context(), app, op, source, "registry.example/apps/demo:git-old-build-consumer", dest)
			if reused || (err != nil) != (scenario == "tag-conflict") {
				t.Fatalf("unsafe reuse or fallback: reused=%v err=%v", reused, err)
			}
		})
	}
}
