package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

func TestRegistryMaintenanceDoesNotLinkControlPlane(t *testing.T) {
	deps, err := exec.Command("go", "list", "-deps", ".").CombinedOutput()
	testkit.NoErrf(t, err, "read build graph: %v\n%s", err, deps)
	for _, dependency := range strings.Fields(string(deps)) {
		switch dependency {
		case "fugue/internal/store", "fugue/internal/api", "fugue/internal/controller":
			t.Errorf("registry maintenance links %s", dependency)
		}
	}
}

func TestRegistryMaintenanceArtifactSourcesAreOwnedByController(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/releases/components.json")
	testkit.NoErr(t, err)
	var registry struct {
		Components []struct {
			ID          string
			SourceRoots []string
		}
	}
	testkit.NoErr(t, json.Unmarshal(raw, &registry))
	var roots []string
	for _, component := range registry.Components {
		if component.ID == "controller" {
			roots = component.SourceRoots
		}
	}
	testkit.Require(t, len(roots) != 0, "controller release lane has no source roots")
	for _, arch := range []string{"amd64", "arm64"} {
		t.Run(arch, func(t *testing.T) {
			const sources = `{{if .Module}}{{if .Module.Main}}{{$p := .ImportPath}}` +
				`{{range .GoFiles}}{{$p}}/{{.}}{{"\n"}}{{end}}` +
				`{{range .SFiles}}{{$p}}/{{.}}{{"\n"}}{{end}}` +
				`{{range .SysoFiles}}{{$p}}/{{.}}{{"\n"}}{{end}}` +
				`{{range .EmbedFiles}}{{$p}}/{{.}}{{"\n"}}{{end}}{{end}}{{end}}`
			cmd := exec.Command("go", "list", "-deps", "-f", sources, ".")
			cmd.Env = append(cmd.Environ(), "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0")
			out, err := cmd.CombinedOutput()
			testkit.NoErrf(t, err, "inspect Controller image's maintenance tool: %v\n%s", err, out)
			files := strings.Fields(string(out))
			testkit.Require(t, len(files) != 0, "no compiled registry maintenance source inputs")
			for _, name := range files {
				path := strings.TrimPrefix(name, "fugue/")
				owned := false
				for _, root := range roots {
					if path == root || strings.HasPrefix(path, root+"/") {
						owned = true
						break
					}
				}
				testkit.Checkf(t, owned, "compiled source %s will not select the Controller release lane", path)
			}
		})
	}
}

func TestActiveImportsRequiresAnExplicitConnection(t *testing.T) {
	var output bytes.Buffer
	err := writeActiveImports(context.Background(), " ", "count", &output)
	if err == nil || output.Len() != 0 {
		t.Fatalf("missing DB was reported as a successful count: %q, %v", output.String(), err)
	}
}

func TestActiveImportsPostgresReadOnlyProjection(t *testing.T) {
	dsn := testpostgres.Database(t, "")
	db, err := sql.Open("pgx", dsn)
	testkit.NoErr(t, err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	statements := []string{
		"CREATE SCHEMA registryscan",
		"CREATE TABLE registryscan.fixture (LIKE public.fugue_operations INCLUDING DEFAULTS)",
		`CREATE VIEW registryscan.fugue_operations AS SELECT * FROM registryscan.fixture
			WHERE current_setting('transaction_read_only') = 'on'`,
		`INSERT INTO registryscan.fixture (id,tenant_id,type,status,execution_mode,requested_by_type,requested_by_id,app_id,created_at,updated_at,desired_source_json)
		VALUES ('a','t','import','pending','controller','system','test','app',now(),now(),'{"desired_source":{"type":"docker_image","image_ref":"registry.example/demo:new"},"config_base_spec":{"image":"registry.example/demo:old"}}'),
		       ('b','t','import','running','controller','system','test','app',now(),now(),'{"type":"docker_image","image_ref":"registry.example/demo:legacy"}'),
		       ('c','t','import','waiting-agent','agent','system','test','app',now(),now(),NULL),
		       ('d','t','import','completed','controller','system','test','app',now(),now(),'[]'),
		       ('e','t','deploy','pending','controller','system','test','app',now(),now(),'[]')`,
	}
	for _, query := range statements {
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}

	scanDSN := dsn + "&search_path=registryscan"
	var output bytes.Buffer
	if err := writeActiveImports(ctx, scanDSN, "count", &output); err != nil || output.String() != "2\n" {
		t.Fatalf("read-only count = %q, %v; want 2", output.String(), err)
	}
	output.Reset()
	testkit.NoErr(t, writeActiveImports(ctx, scanDSN, "json", &output))
	var operations []model.Operation
	testkit.NoErr(t, json.NewDecoder(&output).Decode(&operations))
	testkit.Requiref(t, !(len(operations) != 2 || operations[0].ID != "a" || operations[1].ID != "b" ||
		operations[0].ConfigBaseSpec == nil || operations[0].ConfigBaseSpec.Image != "registry.example/demo:old" ||
		operations[1].DesiredSource == nil || operations[1].DesiredSource.ImageRef != "registry.example/demo:legacy"), "unexpected operation wire output: %+v", operations)

	if _, err := db.ExecContext(ctx, "UPDATE registryscan.fixture SET desired_source_json = '[]' WHERE id = 'a'"); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := writeActiveImports(ctx, scanDSN, "count", &output); err != nil || output.String() != "2\n" {
		t.Fatalf("count depended on a task's payload: %q, %v", output.String(), err)
	}
	output.Reset()
	if err := writeActiveImports(ctx, scanDSN, "json", &output); err == nil || output.Len() != 0 {
		t.Fatalf("bad operation payload was silently accepted: %q, %v", output.String(), err)
	}
	if err := writeActiveImports(ctx, dsn+"&search_path=no_such_schema", "count", &output); err == nil || output.Len() != 0 {
		t.Fatalf("missing operations relation was reported as a successful count: %q, %v", output.String(), err)
	}
}
