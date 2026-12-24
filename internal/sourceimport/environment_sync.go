package sourceimport

import (
	"fmt"
	"maps"
	"regexp"
	"strings"
)

var manifestEnvKey = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// Existing deployments predate source tracking for individual keys. Key
// presence (including an explicitly blank value) therefore protects a setting.
func MergeManifestEnvironment(current, defaults map[string]string, force []string) (map[string]string, error) {
	allowed := make(map[string]bool, len(force))
	for _, key := range force {
		value, ok := defaults[key]
		if !ok || !manifestEnvKey.MatchString(key) || allowed[key] {
			return nil, fmt.Errorf("force_env must contain unique, declared environment keys")
		}
		if strings.TrimSpace(value) == "" || len(composeMissingRequiredEnvNames(value)) != 0 {
			return nil, fmt.Errorf("force_env requires a resolved non-empty value for %s", key)
		}
		allowed[key] = true
	}
	result := maps.Clone(current)
	if result == nil && len(defaults) > 0 {
		result = make(map[string]string, len(defaults))
	}
	for key, value := range defaults {
		if _, ok := current[key]; !ok || allowed[key] {
			result[key] = value
		}
	}
	return result, nil
}

// Keep arbitrary user input, including key names, out of shared operation logs.
func EnvironmentSummary(before, after map[string]string) string {
	added, changed, removed := 0, 0, 0
	for key, value := range after {
		if old, ok := before[key]; !ok {
			added++
		} else if old != value {
			changed++
		}
	}
	for key := range before {
		if _, ok := after[key]; !ok {
			removed++
		}
	}
	return fmt.Sprintf("environment: %d added, %d changed, %d removed, %d retained (values hidden)", added, changed, removed, len(before)-removed-changed)
}
