package appobservation

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"fugue/internal/runtime"
)

func TestManagedAppAbsenceRequiresEveryPage(t *testing.T) {
	const page1 = `{"items":[{"metadata":{"name":"one","namespace":"tenant"},"spec":{"appID":"one","tenantID":"tenant"}}],"metadata":{"continue":"a+ b"}}`
	const page2 = `{"items":[{"metadata":{"name":"target","namespace":"tenant"},"spec":{"appID":"target","tenantID":"tenant"}}]}`
	base := "/apis/" + runtime.ManagedAppAPIGroup + "/v1alpha1/" + runtime.ManagedAppPlural
	for _, tc := range []struct {
		name, target, last string
		found              bool
		wantErr            string
	}{
		{name: "target on final page", target: "target", last: page2, found: true},
		{name: "absent after last page", target: "elsewhere", last: page2},
		{name: "duplicate identity", target: "elsewhere", last: strings.Replace(page2, `"appID":"target"`, `"appID":"one"`, 1), wantErr: "duplicate appID"},
		{name: "repeated token", target: "elsewhere", last: strings.TrimSuffix(page2, "}") + `,"metadata":{"continue":" a+ b "}}`, wantErr: "repeated continue token"},
		{name: "incomplete identity", target: "elsewhere", last: strings.Replace(page2, `"tenantID":"tenant"`, `"tenantID":" "`, 1), wantErr: "spec identity is incomplete"},
		{name: "bad final page after finding target", target: "one", last: `{"items": [`, wantErr: "decode kubernetes response"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			read := func(_ context.Context, path string, out any) error {
				calls++
				switch path {
				case base:
					return DecodeResponse(strings.NewReader(page1), out)
				case base + "?continue=a%2B+b":
					return DecodeResponse(strings.NewReader(tc.last), out)
				default:
					t.Fatalf("unexpected inventory request %q", path)
					return nil
				}
			}
			app, found, err := ConfirmManagedAppAfterNotFound(context.Background(), read, tc.target)
			if found != tc.found || (found && app.Spec.AppID != tc.target) || calls != 2 {
				t.Fatalf("found=%v appID=%q calls=%d err=%v", found, app.Spec.AppID, calls, err)
			}
			if tc.wantErr == "" && err != nil || tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("got %v, wanted %q", err, tc.wantErr)
			}
		})
	}
}

func TestLegacyManagedAppReadDoesNotEstablishIdentity(t *testing.T) {
	read := func(_ context.Context, _ string, out any) error {
		return DecodeResponse(strings.NewReader(`{"items":[{"metadata":{"name":"old","namespace":"tenant"}}]}`), out)
	}
	if apps, err := ReadLegacyManagedApps(context.Background(), read); err != nil || len(apps) != 0 {
		t.Fatalf("compatibility read: %v, %v", apps, err)
	}
	if _, found, err := ConfirmManagedAppAfterNotFound(context.Background(), read, "unknown"); err == nil || found {
		t.Fatalf("legacy object was used as evidence of absence: found=%v err=%v", found, err)
	}
}

func TestRuntimeObservationRejectsIncompleteOrTrailingJSON(t *testing.T) {
	for _, body := range []string{"", `{"items":[]}`, `{"items":[]} {"items":[]}`, `{"items":[`} {
		t.Run(body, func(t *testing.T) {
			var out ResourceList[string]
			if err := DecodeResponse(io.MultiReader(strings.NewReader(body), brokenBody{}), &out); err == nil {
				t.Fatal("incomplete transport accepted as complete observation")
			}
		})
	}
	if err := DecodeResponse(strings.NewReader(`{"items":[]} {}`), &ResourceList[string]{}); err == nil {
		t.Fatal("trailing JSON accepted")
	}
}

type brokenBody struct{}

func (brokenBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestListResourcesDoesNotReturnPartialResultsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	read := func(ctx context.Context, path string, out any) error {
		if path == "/api/v1/namespaces" {
			cancel()
			return DecodeResponse(strings.NewReader(`{"items":["one"],"metadata":{"continue":"next"}}`), out)
		}
		return ctx.Err()
	}
	items, err := ListResources[string](ctx, read, "/api/v1/namespaces")
	if !errors.Is(err, context.Canceled) || items != nil {
		t.Fatalf("incomplete observation was accepted: items=%v err=%v", items, err)
	}
}
