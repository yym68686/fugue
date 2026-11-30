package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path"
	"reflect"
	"strings"

	"fugue/internal/releaseguardian"
	"gopkg.in/yaml.v3"
)

const legacyRegistry = "ghcr.io"

// Render both files from the same inputs so the fallback switch is never
// prescribed for a node with another explicitly configured registry mirror.
func renderK3sRegistryMirror(args []string, out io.Writer) error {
	if len(args) < 3 || len(args) > 4 || (args[2] != "registries" && args[2] != "config") {
		return errors.New(usage)
	}
	host, caFile := args[0], args[1]
	if _, err := releaseguardian.NewIndependentRegistry(host, nil, nil); err != nil {
		return err
	}
	if !path.IsAbs(caFile) || path.Clean(caFile) != caFile || caFile == "/" || strings.ContainsAny(caFile, "\r\n\x00") {
		return errors.New("registry CA requires an absolute, normalized node file path")
	}

	var existing struct {
		Mirrors map[string]map[string]any `yaml:"mirrors,omitempty"`
		Configs map[string]map[string]any `yaml:"configs,omitempty"`
	}
	if len(args) == 4 {
		raw, err := readFile(args[3], 64<<10)
		if err != nil {
			return err
		}
		decoder := yaml.NewDecoder(bytes.NewReader(raw))
		decoder.KnownFields(true)
		if err := decoder.Decode(&existing); err != nil || decoder.Decode(new(yaml.Node)) != io.EOF {
			return errors.New("invalid existing K3s registry YAML")
		}
	}
	for registry := range existing.Mirrors {
		if registry != legacyRegistry {
			return fmt.Errorf("fallback policy also changes existing mirror %q", registry)
		}
	}
	for _, registry := range []string{legacyRegistry, "*"} {
		if _, exists := existing.Configs[registry]; exists {
			return fmt.Errorf("existing registry settings for %q require separate review", registry)
		}
	}

	mirror := map[string]any{
		"endpoint": []any{"https://" + host},
		"rewrite":  map[string]any{"^(.+)$": "runtime-recovery/$1"},
	}
	tls := map[string]any{
		"tls": map[string]any{"ca_file": caFile},
	}
	if err := putRegistrySetting(&existing.Mirrors, legacyRegistry, mirror); err != nil {
		return err
	}
	if err := putRegistrySetting(&existing.Configs, host, tls); err != nil {
		return err
	}
	encoder := yaml.NewEncoder(out)
	encoder.SetIndent(2)
	if args[2] == "config" {
		return encoder.Encode(map[string]bool{"disable-default-registry-endpoint": true})
	}
	return encoder.Encode(existing)
}

func putRegistrySetting(settings *map[string]map[string]any, registry string, desired map[string]any) error {
	if *settings == nil {
		*settings = make(map[string]map[string]any)
	}
	if value, exists := (*settings)[registry]; exists && !reflect.DeepEqual(value, desired) {
		return fmt.Errorf("existing registry settings differ for %q", registry)
	}
	(*settings)[registry] = desired
	return nil
}
