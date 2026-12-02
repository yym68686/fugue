package appobservation

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strings"

	"fugue/internal/runtime"
)

// ReadJSON is the read-only Kubernetes transport used to collect evidence.
type ReadJSON func(ctx context.Context, path string, out any) error

type ResourceList[T any] struct {
	Items    []T `json:"items"`
	Metadata struct {
		Continue string `json:"continue"`
	} `json:"metadata"`
}

func ListResources[T any](ctx context.Context, read ReadJSON, path string) ([]T, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, fmt.Errorf("kubernetes resource list path is empty")
	}
	items := make([]T, 0)
	err := visitResources(ctx, read, path, "kubernetes resource inventory pagination repeated continue token for "+path, func(page []T) error {
		items = append(items, page...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return items, nil
}

func ReadManagedApps(ctx context.Context, read ReadJSON) (map[string]runtime.ManagedAppObject, error) {
	return listManagedApps(ctx, read, true)
}

// ReadLegacyManagedApps omits objects that predate app IDs for backing-service
// reads. It cannot establish that a managed app is absent from the cluster.
func ReadLegacyManagedApps(ctx context.Context, read ReadJSON) (map[string]runtime.ManagedAppObject, error) {
	return listManagedApps(ctx, read, false)
}

func listManagedApps(ctx context.Context, read ReadJSON, requireIdentity bool) (map[string]runtime.ManagedAppObject, error) {
	path := "/apis/" + runtime.ManagedAppAPIGroup + "/v1alpha1/" + runtime.ManagedAppPlural
	items := make(map[string]runtime.ManagedAppObject)
	err := visitResources(ctx, read, path, "managed app inventory pagination repeated continue token", func(page []runtime.ManagedAppObject) error {
		for _, managed := range page {
			if requireIdentity {
				if err := ValidateManagedApp(managed); err != nil {
					return err
				}
			}
			appID := strings.TrimSpace(managed.Spec.AppID)
			if appID == "" {
				continue
			}
			if _, exists := items[appID]; exists {
				return fmt.Errorf("managed app inventory contains duplicate appID %q", appID)
			}
			items[appID] = managed
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return items, nil
}

// ConfirmManagedAppAfterNotFound distinguishes a missing object from a
// missing ManagedApp CRD. Only a complete, validated inventory proves absence.
func ConfirmManagedAppAfterNotFound(ctx context.Context, read ReadJSON, appID string) (runtime.ManagedAppObject, bool, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return runtime.ManagedAppObject{}, false, fmt.Errorf("cannot confirm managed app absence without app id")
	}
	items, err := ReadManagedApps(ctx, read)
	if err != nil {
		return runtime.ManagedAppObject{}, false, fmt.Errorf("confirm managed app absence from inventory: %w", err)
	}
	managed, found := items[appID]
	return managed, found, nil
}

func ValidateManagedApp(managed runtime.ManagedAppObject) error {
	if strings.TrimSpace(managed.Metadata.Name) == "" || strings.TrimSpace(managed.Metadata.Namespace) == "" {
		return fmt.Errorf("managed app object identity is incomplete")
	}
	if strings.TrimSpace(managed.Spec.AppID) == "" || strings.TrimSpace(managed.Spec.TenantID) == "" {
		return fmt.Errorf("managed app spec identity is incomplete")
	}
	return nil
}

func visitResources[T any](ctx context.Context, read ReadJSON, basePath, repeatedTokenError string, visit func([]T) error) error {
	seen := make(map[string]struct{})
	path := basePath
	resource, err := url.Parse(basePath)
	if err != nil {
		return err
	}
	query := resource.Query()
	for {
		var page ResourceList[T]
		if err := read(ctx, path, &page); err != nil {
			return err
		}
		if err := visit(page.Items); err != nil {
			return err
		}
		continuation := strings.TrimSpace(page.Metadata.Continue)
		if continuation == "" {
			return nil
		}
		if _, repeated := seen[continuation]; repeated {
			return fmt.Errorf("%s", repeatedTokenError)
		}
		seen[continuation] = struct{}{}
		query.Set("continue", continuation)
		resource.RawQuery = query.Encode()
		path = resource.String()
	}
}

// DecodeResponse accepts only a complete JSON document within the response
// budget. A valid prefix followed by a transport error is not evidence.
func DecodeResponse(body io.Reader, out any) error {
	limited := &io.LimitedReader{R: body, N: (32 << 20) + 1}
	decoder := json.NewDecoder(limited)
	if err := decoder.Decode(out); err != nil {
		return fmt.Errorf("decode kubernetes response: %w", err)
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return fmt.Errorf("kubernetes response contains trailing data or read error: %v", err)
	}
	if limited.N <= 0 {
		return fmt.Errorf("kubernetes response exceeds 32 MiB")
	}
	return nil
}
