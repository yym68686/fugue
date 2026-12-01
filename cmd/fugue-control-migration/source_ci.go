package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

var sourceWorkflows = map[string]bool{
	".github/workflows/build-cli.yml":            true,
	".github/workflows/build-native-control.yml": true,
	".github/workflows/daily-audit.yml":          true,
	".github/workflows/release-cli.yml":          true,
}

// The retired tree keeps these CLI installers, build tools and local test
// fixtures under scripts. The prepush receipt producer and the Python
// verifier packaged by the legacy Guardian remain production inputs.
var retainedSourceScripts = map[string]bool{
	"scripts/install_fugue_cli.ps1":                true,
	"scripts/install_fugue_cli.sh":                 true,
	"scripts/package_fugue_cli.sh":                 true,
	"scripts/package_fugue_entry_failover.sh":      true,
	"scripts/package_fugue_static_edge_manager.sh": true,
	"scripts/package_static_edge_observability.sh": true,
	"scripts/prepare_static_caddy.py":              true,
	"scripts/test_package_fugue_cli_parallel.py":   true,
	"scripts/test_prepare_static_caddy.py":         true,
	"scripts/test_static_edge_isolation.sh":        true,
	"scripts/test_static_edge_observability.sh":    true,
	"scripts/test_static_generation_installer.py":  true,
	"scripts/tui-qa/README.md":                     true,
	"scripts/tui-qa/package-lock.json":             true,
	"scripts/tui-qa/package.json":                  true,
	"scripts/tui-qa/screens.cjs":                   true,
	"scripts/tui-qa/smoke.cjs":                     true,
}

var sourceStep = regexp.MustCompile(`^(actions/(checkout|setup-go|upload-artifact)|azure/setup-helm)@[a-f0-9]{40}$`)
var workflowExpression = regexp.MustCompile(`\$\{\{(?s:.*?)\}\}`)
var privateContext = regexp.MustCompile(`(?i)\b(secrets|vars)\b`)

// Staging checks the workflows that will survive cutover. Retirement also
// checks Git paths that can still carry the old deployment or planning inputs.
func checkSourceCI(root string, files []string, retired bool, out io.Writer) error {
	count := 0
	var findings []error
	for _, name := range files {
		if !sourceWorkflows[name] {
			if retired && retiredSourcePath(name) {
				findings = append(findings, fmt.Errorf("legacy source path still tracked: %s", name))
			}
			if retired && retainedSourceScripts[name] {
				info, err := os.Lstat(filepath.Join(root, name))
				if err != nil || !info.Mode().IsRegular() {
					findings = append(findings, fmt.Errorf("retained source tool must be a regular file: %s", name))
				}
			}
			continue
		}
		count++
		if err := checkWorkflowFile(filepath.Join(root, name)); err != nil {
			findings = append(findings, fmt.Errorf("%s: %w", name, err))
		}
	}
	if count == 0 && !retired {
		findings = append(findings, errors.New("no reviewed source workflows found"))
	}
	if err := errors.Join(findings...); err != nil {
		return err
	}
	_, err := fmt.Fprintf(out, "Checked %d source workflows. Provider permissions and live cutover require separate evidence.\n", count)
	return err
}

func retiredSourcePath(name string) bool {
	switch name {
	case "deploy/edge/topology.json",
		"internal/edgetopology/topology_legacy_production_test.go",
		"internal/livediagnostics/catalog_legacy_production_test.go",
		"internal/storageaudit/policy_legacy_production_test.go":
		return true
	}
	if name == "scripts" || strings.HasPrefix(name, "scripts/") {
		return !retainedSourceScripts[name]
	}
	for _, dir := range []string{".github/workflows", ".github/actions", "deploy/environments/production", "deploy/releases"} {
		if name == dir || strings.HasPrefix(name, dir+"/") {
			return true
		}
	}
	return false
}

func checkWorkflowFile(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("workflow must be a regular file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return validateSourceWorkflow(data)
}

func validateSourceWorkflow(data []byte) error {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc, extra yaml.Node
	if err := dec.Decode(&doc); err != nil {
		return err
	}
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("workflow must contain one YAML document")
	}
	if err := validateWorkflowYAML(&doc); err != nil {
		return err
	}
	if len(doc.Content) != 1 || !wfMapping(doc.Content[0]) {
		return errors.New("workflow requires a YAML mapping")
	}
	root := doc.Content[0]
	on, permissions, jobs := wfKey(root, "on"), wfKey(root, "permissions"), wfKey(root, "jobs")
	if permissions == nil || permissions.Kind != yaml.MappingNode || len(permissions.Content) != 2 ||
		!wfScalar(wfKey(permissions, "contents"), "read") {
		return errors.New("workflow requires explicit contents: read and no other GitHub permissions")
	}
	if !wfMapping(on) {
		return errors.New("workflow requires explicit allowed source triggers")
	}
	for i := 0; i < len(on.Content); i += 2 {
		switch on.Content[i].Value {
		case "push", "pull_request", "workflow_dispatch":
		default:
			return fmt.Errorf("unapproved workflow trigger %q", on.Content[i].Value)
		}
	}
	if !wfMapping(jobs) {
		return errors.New("workflow requires explicit hosted jobs")
	}
	for i := 0; i < len(jobs.Content); i += 2 {
		job := jobs.Content[i+1]
		if err := validateSourceJob(job); err != nil {
			return fmt.Errorf("job %s: %w", jobs.Content[i].Value, err)
		}
	}
	return nil
}

func validateSourceJob(job *yaml.Node) error {
	if !wfScalar(wfKey(job, "runs-on"), "ubuntu-latest") ||
		wfKey(job, "permissions") != nil || wfKey(job, "environment") != nil || wfKey(job, "uses") != nil ||
		wfKey(job, "secrets") != nil {
		return errors.New("job must use the hosted source runner and inherit the workflow permissions")
	}
	steps := wfKey(job, "steps")
	if steps == nil || steps.Kind != yaml.SequenceNode || len(steps.Content) == 0 {
		return errors.New("job requires source steps")
	}
	for _, step := range steps.Content {
		if !wfMapping(step) {
			return errors.New("invalid step")
		}
		action := wfKey(step, "uses")
		if action == nil {
			continue
		}
		if action.Kind != yaml.ScalarNode || !sourceStep.MatchString(action.Value) {
			return fmt.Errorf("unapproved or unpinned step action %q", action.Value)
		}
		if strings.HasPrefix(action.Value, "actions/checkout@") {
			inputs := wfKey(step, "with")
			if !wfScalar(wfKey(inputs, "persist-credentials"), "false") ||
				wfKey(inputs, "token") != nil || wfKey(inputs, "ssh-key") != nil {
				return errors.New("checkout must use the restricted default token without persisting it")
			}
		}
	}
	return nil
}

func validateWorkflowYAML(node *yaml.Node) error {
	switch node.Kind {
	case yaml.AliasNode:
		return fmt.Errorf("YAML alias at line %d", node.Line)
	case yaml.MappingNode:
		seen := make(map[string]bool, len(node.Content)/2)
		for i := 0; i < len(node.Content); i += 2 {
			key := node.Content[i]
			normalized := strings.ToLower(key.Value)
			if key.Kind != yaml.ScalarNode || key.Tag != "!!str" || seen[normalized] {
				return fmt.Errorf("invalid or duplicate YAML key at line %d", key.Line)
			}
			seen[normalized] = true
			if normalized == "credentials" {
				return fmt.Errorf("explicit container credentials at line %d", key.Line)
			}
			if normalized == "if" && privateContext.MatchString(node.Content[i+1].Value) {
				return fmt.Errorf("private workflow condition at line %d", key.Line)
			}
		}
	case yaml.ScalarNode:
		for _, expression := range workflowExpression.FindAllString(node.Value, -1) {
			if privateContext.MatchString(expression) {
				return fmt.Errorf("private workflow context at line %d", node.Line)
			}
		}
	}
	for _, child := range node.Content {
		if err := validateWorkflowYAML(child); err != nil {
			return err
		}
	}
	return nil
}

func wfKey(node *yaml.Node, key string) *yaml.Node {
	if node != nil && node.Kind == yaml.MappingNode {
		for i := 0; i < len(node.Content); i += 2 {
			if strings.EqualFold(node.Content[i].Value, key) {
				return node.Content[i+1]
			}
		}
	}
	return nil
}

func wfMapping(node *yaml.Node) bool {
	return node != nil && node.Kind == yaml.MappingNode && len(node.Content) > 0
}

func wfScalar(node *yaml.Node, value string) bool {
	return node != nil && node.Kind == yaml.ScalarNode && node.Value == value
}
