package cli

import (
	"bytes"
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/platformsafety"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestAdminArtifactReleaseSerializesKernelBreakGlassAuthorization(t *testing.T) {
	t.Parallel()
	var got model.PlatformArtifactReleaseRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, !(r.Method != http.MethodPost || r.URL.Path != "/v1/admin/artifacts/artifact-1/release"), "unexpected request %s %s", r.Method, r.URL.Path)
		mustNoErr(t, json.NewDecoder(r.Body).Decode(&got))
		writeJSONResponse(t, w, platformArtifactReleaseEnvelope{Artifact: model.PlatformArtifact{ID: "artifact-1", Generation: "generation-1"}, Release: model.PlatformArtifactRelease{ID: "release-1", ArtifactID: "artifact-1", Generation: "generation-1", ReleaseChannel: model.PlatformArtifactReleaseChannelFull, OverrideMode: model.PlatformArtifactOverrideModeKernelBreakGlass, OverrideExpiresAt: &got.KernelBreakGlass.ExpiresAt, ReleasedAt: time.Now().UTC()}})
	}))
	defer server.Close()
	before := time.Now().UTC()
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := runWithStreams([]string{"--base-url", server.URL, "--token", "token", "-o", "json", "admin", "artifact", "release", "artifact-1", "--channel", "full", "--kernel-break-glass", "--break-glass-ttl", "5m", "--confirm-kernel-bypass", platformsafety.KernelBreakGlassConfirmation, "--confirm-target", "artifact-1", "--reason", "emergency recovery test"}, &stdout, &stderr)
	after := time.Now().UTC()
	mustNoErr(t, err)
	testkit.Requiref(t, !(got.KernelBreakGlass == nil || got.KernelBreakGlass.Confirmation != platformsafety.KernelBreakGlassConfirmation || got.KernelBreakGlass.TargetConfirmation != "artifact-1" || got.SoftOverride || got.ForcePublish), "unexpected serialized kernel break-glass request: %+v", got)
	testkit.Requiref(t, !(got.KernelBreakGlass.ExpiresAt.Before(before.Add(5*time.Minute-time.Second)) || got.KernelBreakGlass.ExpiresAt.After(after.Add(5*time.Minute+time.Second))), "unexpected break-glass expiry: %s", got.KernelBreakGlass.ExpiresAt)
}

func TestAdminArtifactReleaseUsesSoftOverride(t *testing.T) {
	t.Parallel()
	var got model.PlatformArtifactReleaseRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustNoErr(t, json.NewDecoder(r.Body).Decode(&got))
		writeJSONResponse(t, w, platformArtifactReleaseEnvelope{Artifact: model.PlatformArtifact{ID: "artifact-1", Generation: "generation-1"}, Release: model.PlatformArtifactRelease{ID: "release-1", ArtifactID: "artifact-1", Generation: "generation-1", ReleaseChannel: model.PlatformArtifactReleaseChannelShadow, OverrideMode: model.PlatformArtifactOverrideModeSoft, ReleasedAt: time.Now().UTC()}})
	}))
	defer server.Close()
	_, _ = mustRunCLI(t, "--base-url", server.URL, "--token", "token", "-o", "json", "admin", "artifact", "release", "artifact-1", "--channel", "shadow", "--soft-override", "--reason", "legacy compatibility")
	testkit.Requiref(t, !(!got.SoftOverride || got.ForcePublish || got.KernelBreakGlass != nil), "legacy force publish was not normalized to canonical soft override: %+v", got)
}

func TestAdminArtifactReleaseRejectsInvalidBreakGlassLocally(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "request should not be sent", http.StatusInternalServerError)
	}))
	defer server.Close()
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "missing-confirmations", args: []string{"--kernel-break-glass"}, want: "--confirm-kernel-bypass and --confirm-target are required"},
		{name: "ttl-too-long", args: []string{"--kernel-break-glass", "--break-glass-ttl", "16m", "--confirm-kernel-bypass", platformsafety.KernelBreakGlassConfirmation, "--confirm-target", "artifact-1"}, want: "--break-glass-ttl must be positive"},
		{name: "wrong-safety-confirmation", args: []string{"--kernel-break-glass", "--confirm-kernel-bypass", "BYPASS", "--confirm-target", "artifact-1"}, want: "--confirm-kernel-bypass must exactly equal"},
		{name: "wrong-target-confirmation", args: []string{"--kernel-break-glass", "--confirm-kernel-bypass", platformsafety.KernelBreakGlassConfirmation, "--confirm-target", "artifact-2"}, want: "--confirm-target must exactly match"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			args := []string{"--base-url", server.URL, "--token", "token", "admin", "artifact", "release", "artifact-1", "--channel", "full", "--reason", "test invalid local authorization"}
			args = append(args, test.args...)
			var stdout bytes.Buffer
			var stderr bytes.Buffer
			err := runWithStreams(args, &stdout, &stderr)
			testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), test.want)), "expected local error containing %q, got %v", test.want, err)
		})
	}
	testkit.Requiref(t, requests.Load() == 0, "invalid break-glass commands sent %d HTTP requests", requests.Load())
}

func TestArtifactInventoryRequestsOnlyDisplayedFields(t *testing.T) {
	for _, tc := range []struct {
		name        string
		flags       []string
		view        string
		wantContent bool
	}{
		{"table", nil, "metadata", false},
		{"json", []string{"--json"}, "", true},
		{"explicit metadata", []string{"--metadata-only", "--json"}, "metadata", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				if r.Method != "GET" || r.URL.Path != "/v1/admin/artifacts" || q.Get("view") != tc.view || q.Get("kind") != "dns_answer_bundle" || q.Get("limit") != "7" {
					t.Errorf("unexpected list request %s %s", r.Method, r.URL)
				}
				// An older API may ignore the view. Keep the metadata output contract.
				writeJSONResponse(t, w, model.PlatformArtifactListResponse{Artifacts: []model.PlatformArtifact{{ID: "a-1", Generation: "generation-1", Content: map[string]any{"body_fixture": "hidden"}}}})
			}))
			defer s.Close()
			args := []string{"--base-url", s.URL, "--token", "token", "admin", "artifact", "ls", "--kind", "dns_answer_bundle", "--limit", "7"}
			var out, stderr bytes.Buffer
			mustNoErr(t, runWithStreams(append(args, tc.flags...), &out, &stderr))
			if !strings.Contains(out.String(), "generation-1") || strings.Contains(out.String(), "body_fixture") != tc.wantContent {
				t.Fatalf("wrong artifact projection: %s", out.String())
			}
		})
	}
}
