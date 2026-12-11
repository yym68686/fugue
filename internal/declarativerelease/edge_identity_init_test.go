package declarativerelease

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestEdgeIdentityInitReplacesReadOnlyFiles(t *testing.T) {
	raw, err := os.ReadFile("../../internal/edge/component/resources.inventory-producer.us.json")
	mustNoErr(t, err)
	var manifest struct {
		Items []struct {
			Metadata struct{ Name string }
			Spec     struct {
				Template struct {
					Spec struct {
						InitContainers []struct {
							Name          string
							Command, Args []string
						}
					}
				}
			}
		}
	}
	mustNoErr(t, json.Unmarshal(raw, &manifest))
	fields := strings.Fields("edge_group_id slot instance_uid release_epoch fault_domain_id edge_pool_id heartbeat_fenced")
	count := 0
	for _, item := range manifest.Items {
		for _, init := range item.Spec.Template.Spec.InitContainers {
			if init.Name != "edge-workload-identity" {
				continue
			}
			count++
			t.Run(item.Metadata.Name, func(t *testing.T) {
				dir := t.TempDir()
				source, target := filepath.Join(dir, "source"), filepath.Join(dir, "identity")
				mustNoErr(t, os.Mkdir(source, 0755))
				mustNoErr(t, os.Mkdir(target, 0755))
				for _, field := range fields {
					mustNoErr(t, os.WriteFile(filepath.Join(source, field), []byte(field+"\n"), 0644))
				}
				script := strings.NewReplacer(
					"/var/run/fugue/edge-identity-source", source,
					"/var/run/fugue/edge-identity", target,
				).Replace(init.Args[0])
				run := func(node string) {
					t.Helper()
					cmd := exec.Command(init.Command[0], append(init.Command[1:], script)...)
					cmd.Env = append(os.Environ(), "FUGUE_EDGE_IDENTITY_NODE_NAME="+node)
					if output, err := cmd.CombinedOutput(); err != nil {
						t.Fatalf("identity init: %v: %s", err, output)
					}
				}
				run("fixture-first")
				run("fixture-second")
				// Model a retry after only some replacements reached the volume.
				mustNoErr(t, os.Remove(filepath.Join(target, fields[0])))
				run("fixture-retry")
				for _, field := range append([]string{"edge_id"}, fields...) {
					file := filepath.Join(target, field)
					data, err := os.ReadFile(file)
					mustNoErr(t, err)
					info, err := os.Stat(file)
					mustNoErr(t, err)
					want := field
					if field == "edge_id" {
						want = "fixture-retry"
					}
					if string(data) != want+"\n" || info.Mode().Perm() != 0444 {
						t.Fatalf("%s: got %q at mode %o, want %q at 0444", field, data, info.Mode().Perm(), want+"\n")
					}
				}
			})
		}
	}
	if count != 2 {
		t.Fatalf("expected both Worker slots, found %d init containers", count)
	}
}
