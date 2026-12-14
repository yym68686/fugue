package declarativerelease

import (
	"bytes"
	_ "embed"
	"fmt"
)

// This grant is independent of the forward manifest. Both the live and
// predecessor resource sets may reference these exact public objects. Remove
// historical grants only when no retained rollback target references them.

//go:embed public_configmaps.json
var grantFile []byte

var publicConfigMaps, grantError = decodeGrants(grantFile)

func decodeGrants(raw []byte) (map[string]string, error) {
	var grants []struct {
		Component string `json:"component"`
		Name      string `json:"name"`
	}
	if err := decodeStrict(bytes.NewReader(raw), &grants); err != nil {
		return nil, err
	}
	owners := make(map[string]string, len(grants))
	for _, g := range grants {
		if !componentIDPattern.MatchString(g.Name) || owners[g.Name] != "" || (g.Component != "observation-identity" && g.Component != "direct-observation") {
			return nil, fmt.Errorf("invalid or duplicate public ConfigMap grant %q", g.Name)
		}
		owners[g.Name] = g.Component
	}
	return owners, nil
}

func ConfigMapOwner(id ResourceIdentity) string {
	if id.APIVersion != "v1" || id.Kind != "ConfigMap" || id.Namespace != "fugue-system" {
		return ""
	}
	return publicConfigMaps[id.Name]
}

// OwnedResources validates the complete inventory before reading or writing
// individual objects, including predecessor manifests during rollback.
func (r PlanRelease) OwnedResources(manifest []byte) ([]ResourceIdentity, error) {
	ids, err := ResourceSetIdentities(manifest)
	if err != nil {
		return nil, err
	}
	if err := CheckConfigMapOwnership(r.ComponentID, ids); err != nil {
		return nil, err
	}
	return ids, nil
}

// Check the complete set before a mutation so a foreign binding cannot
// cause a partial apply or a partial rollback.
func CheckConfigMapOwnership(component string, ids []ResourceIdentity) error {
	if grantError != nil {
		return grantError
	}
	for _, id := range ids {
		if id.Kind == "ConfigMap" && (component == "" || ConfigMapOwner(id) != component) {
			return fmt.Errorf("ConfigMap %s/%s is outside %s release ownership", id.Namespace, id.Name, component)
		}
	}
	return nil
}
