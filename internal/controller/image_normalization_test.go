package controller

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestNormalizeManagedAppRuntimeImageRefsMapsLegacyManagedImage(t *testing.T) {
	t.Parallel()

	svc := &Service{
		registryPushBase: "registry.push.example",
		registryPullBase: "registry.fugue.internal:5000",
	}
	app := model.App{
		Spec: model.AppSpec{
			Image: "10.128.0.2:30500/fugue-apps/demo@sha256:abc123",
		},
		Source: &model.AppSource{
			Type:             model.AppSourceTypeGitHubPublic,
			RepoURL:          "https://github.com/example/demo",
			CommitSHA:        "abcdef123456",
			ResolvedImageRef: "registry.push.example/fugue-apps/demo:git-abcdef123456",
		},
	}

	got, changed := svc.normalizeManagedAppRuntimeImageRefs(app)
	testkit.Require(t, changed, "expected legacy runtime image ref to be normalized")
	want := "registry.fugue.internal:5000/fugue-apps/demo@sha256:abc123"
	testkit.Requiref(t, got.Spec.Image == want, "expected image %q, got %q", want, got.Spec.Image)
}

func TestNormalizeManagedAppRuntimeImageRefsMapsPrivateLegacyHostWithoutSource(t *testing.T) {
	t.Parallel()

	svc := &Service{
		registryPushBase: "registry.push.example",
		registryPullBase: "registry.fugue.internal:5000",
	}
	app := model.App{
		Spec: model.AppSpec{
			Image: "10.128.0.2:30500/fugue-apps/demo:upload-abcdef123456",
		},
	}

	got, changed := svc.normalizeManagedAppRuntimeImageRefs(app)
	testkit.Require(t, changed, "expected private legacy host to be normalized")
	want := "registry.fugue.internal:5000/fugue-apps/demo:upload-abcdef123456"
	testkit.Requiref(t, got.Spec.Image == want, "expected image %q, got %q", want, got.Spec.Image)
}

func TestNormalizeManagedAppRuntimeImageRefsKeepsExternalDockerImage(t *testing.T) {
	t.Parallel()

	svc := &Service{
		registryPushBase: "registry.push.example",
		registryPullBase: "registry.fugue.internal:5000",
	}
	imageRef := "ghcr.io/example/fugue-apps/demo@sha256:abc123"
	app := model.App{
		Spec: model.AppSpec{
			Image: imageRef,
		},
		Source: &model.AppSource{
			Type:     model.AppSourceTypeDockerImage,
			ImageRef: imageRef,
		},
	}

	got, changed := svc.normalizeManagedAppRuntimeImageRefs(app)
	testkit.Require(t, !changed, "expected external docker image to remain unchanged")
	testkit.Requiref(t, got.Spec.Image == imageRef, "expected image %q, got %q", imageRef, got.Spec.Image)
}
