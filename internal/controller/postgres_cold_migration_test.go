package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"

	kubeexec "k8s.io/client-go/util/exec"
)

func TestColdSourceFencePendingRequiresProbeExitStatus(t *testing.T) {
	if coldSourceFencePending(errors.New("instance manager has not acknowledged fencing")) {
		t.Fatal("transport detail cannot establish an observation of pending fencing")
	}
	if coldSourceFencePending(kubeexec.CodeExitError{Code: 1, Err: errors.New("has not acknowledged fencing")}) {
		t.Fatal("a failed probe must stop the migration")
	}
	// Run the embedded probe with a local metrics stub. No PGDATA reads are
	// allowed before the instance manager acknowledges fencing.
	stub := "import io, urllib.request, os\nos.environ['PGDATA']='/fixture'\nurllib.request.urlopen=lambda *a,**kw:io.BytesIO(b'cnpg_collector_fencing_on 0\\n')\n"
	cmd := exec.CommandContext(t.Context(), "python3", "-B", "-c", stub+coldProbeProgram, "source")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("expected probe to stop before reading PGDATA, got %v %s", err, out)
	}
	wrapped := fmt.Errorf("exec: %w", kubeexec.CodeExitError{Code: exit.ExitCode(), Err: errors.New("等待隔离确认")})
	if !coldSourceFencePending(wrapped) {
		t.Fatalf("source probe exit %d was not recognized: %s", exit.ExitCode(), out)
	}
}

func TestColdSeedEvidenceReadsCompleteLargeReceipt(t *testing.T) {
	want := coldFileEvidence{SystemID: "123", FileDigest: strings.Repeat("a", 64)}
	for i := 0; i < 2000; i++ {
		want.MetadataEntries = append(want.MetadataEntries, coldMetadataEntry{Path: fmt.Sprintf("base/42/%d", i), Mode: 0600, UID: 26, GID: 26, Size: 8192})
	}
	body, err := json.Marshal(want)
	mustNoErr(t, err)
	testkit.Require(t, len(body) > 5*16384, "receipt must span more than five CRI records")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Checkf(t, !(r.URL.Path != "/api/v1/namespaces/ns/pods/seed-verify/log" || r.URL.Query().Get("container") != "verify"), "unexpected evidence request: %s", r.URL)
		testkit.Check(t, !r.URL.Query().Has("tailLines"), "structured receipt requested as truncated log tail")
		w.Write(body)
	}))
	defer server.Close()
	ev, err := readColdSeedEvidence(context.Background(), &kubeClient{baseURL: server.URL, client: server.Client()}, "ns", "seed-verify")
	testkit.Requiref(t, !(err != nil || ev.FileDigest != want.FileDigest || len(ev.MetadataEntries) != len(want.MetadataEntries) || ev.MetadataEntries[1999] != want.MetadataEntries[1999]), "incomplete evidence: entries=%d err=%v", len(ev.MetadataEntries), err)
}

func TestColdCutoverOnlyChangesStableServiceSelector(t *testing.T) {
	for _, cluster := range []string{"source", "target", "unrelated"} {
		t.Run(cluster, func(t *testing.T) {
			writes := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				testkit.Checkf(t, r.URL.Path == "/api/v1/namespaces/ns/services/stable", "cutover touched non-endpoint resource: %s", r.URL.Path)
				if r.Method == http.MethodGet {
					json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]string{"uid": "service-uid", "resourceVersion": "42"}, "spec": map[string]any{"selector": map[string]string{"cnpg.io/cluster": cluster, "cnpg.io/instanceRole": "primary"}}})
					return
				}
				writes++
				testkit.Require(t, !(r.Method != http.MethodPatch || r.Header.Get("Content-Type") != "application/json-patch+json"), "cutover must use compare-and-swap selector patch")
				var patch []map[string]any
				mustNoErr(t, json.NewDecoder(r.Body).Decode(&patch))
				testkit.Require(t, !(len(patch) != 4 || patch[0]["op"] != "test" || patch[0]["path"] != "/metadata/uid" || patch[0]["value"] != "service-uid" || patch[1]["op"] != "test" || patch[1]["path"] != "/metadata/resourceVersion" || patch[1]["value"] != "42" || patch[2]["op"] != "test" || patch[2]["path"] != "/spec/selector" || patch[3]["op"] != "replace" || patch[3]["path"] != "/spec/selector"), "cutover lost CAS or changed non-selector state", patch)
				testkit.Require(t, !(normalizeKubeMap(patch[2]["value"])["cnpg.io/cluster"] != "source" || normalizeKubeMap(patch[3]["value"])["cnpg.io/cluster"] != "target"), "wrong cluster identity", patch)
				w.Write([]byte(`{}`))
			}))
			defer server.Close()
			err := switchColdStableService(context.Background(), &kubeClient{baseURL: server.URL, client: server.Client()}, "ns", &coldPostgresState{SourceName: "source", TargetName: "target", Endpoint: "stable"})
			if cluster == "unrelated" {
				testkit.Require(t, !(err == nil || writes != 0), "unrelated endpoint mutated", err, writes)
				return
			}
			wantWrites := 0
			if cluster == "source" {
				wantWrites = 1
			}
			testkit.Require(t, !(err != nil || writes != wantWrites), "cutover not safely idempotent", err, writes)
		})
	}
}

func TestColdTargetBootstrapNeverTouchesSourceOrServingEndpoint(t *testing.T) {
	var writes []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			http.NotFound(w, r)
			return
		}
		testkit.Checkf(t, strings.HasSuffix(r.URL.Path, "/clusters/restored"), "unexpected mutation: %s %s", r.Method, r.URL.Path)
		var obj map[string]any
		mustNoErr(t, json.NewDecoder(r.Body).Decode(&obj))
		writes = append(writes, obj)
		json.NewEncoder(w).Encode(obj)
	}))
	defer server.Close()
	c := &kubeClient{baseURL: server.URL, client: server.Client()}
	pg := model.AppPostgresSpec{ServiceName: "restored", EndpointServiceName: "original", CredentialSecretName: "stable-secret", Database: "demo", User: "owner", Password: "fixture", Image: "registry.example/postgres:18.3@sha256:" + strings.Repeat("a", 64), StorageSize: "4Gi", StorageClassName: "cloneable", Instances: 1}
	app := model.App{Bindings: []model.ServiceBinding{{ServiceID: "service_test", AppID: "app_test", Alias: "postgres"}}, ID: "app_test", Name: "consumer", TenantID: "tenant_test", Spec: model.AppSpec{Image: "example.invalid/app:v1", Replicas: 0}, BackingServices: []model.BackingService{{ID: "service_test", Name: "database", Type: model.BackingServiceTypePostgres, Provisioner: model.BackingServiceProvisionerManaged, Spec: model.BackingServiceSpec{Postgres: &pg}}}}
	st := &coldPostgresState{ServiceID: "service_test", TargetName: "restored", SeedName: "seed", SeedUID: "seed-uid", TargetClass: "cloneable", TargetSize: "4Gi", FileDigest: strings.Repeat("a", 64), SystemID: "1234"}
	svc := &Service{}
	mustNoErr(t, svc.ensureColdTarget(context.Background(), c, "namespace", st, app, pg, runtimepkg.SchedulingConstraints{}))
	testkit.Requiref(t, len(writes) == 1, "writes=%d", len(writes))
	spec := normalizeKubeMap(writes[0]["spec"])
	recovery := normalizeKubeMap(normalizeKubeMap(spec["bootstrap"])["recovery"])
	testkit.Require(t, !(recovery["database"] != "demo" || recovery["owner"] != "owner" || normalizeKubeMap(recovery["secret"])["name"] != "stable-secret"), "recovery lost application ownership/credentials", recovery)
	seed := normalizeKubeMap(normalizeKubeMap(recovery["volumeSnapshots"])["storage"])
	testkit.Require(t, !(seed["kind"] != "PersistentVolumeClaim" || seed["name"] != "seed"), seed)
	if group, ok := seed["apiGroup"].(string); !ok || group != "" {
		t.Fatal("core PVC API group must survive CNPG defaulting as a string", seed)
	}
	testkit.Require(t, spec["imageName"] == pg.Image, "recovery changed PostgreSQL binary")
	pvc := coldSeedPVC("namespace", st)
	labels := normalizeKubeMap(normalizeKubeMap(pvc["metadata"])["labels"])
	testkit.Require(t, !(labels["cnpg.io/cluster"] != nil || labels["cnpg.io/nodeSerial"] != nil), "seed may be adopted by source cluster")
	writes = nil
	st.FileDigest = ""
	if err := svc.ensureColdTarget(context.Background(), c, "namespace", st, app, pg, runtimepkg.SchedulingConstraints{}); err == nil || len(writes) != 0 {
		t.Fatal("unverified seed bootstrapped")
	}
}

func TestColdSourceFenceSurvivesReconcileAndReplacement(t *testing.T) {
	mutations := 0
	live := map[string]any{"apiVersion": "postgresql.cnpg.io/v1", "kind": "Cluster", "metadata": map[string]any{"name": "original", "namespace": "ns", "annotations": map[string]string{coldMigrationAnnotation: "plan", "cnpg.io/fencedInstances": `["*"]`}}, "spec": map[string]any{"storage": map[string]any{"size": "2Gi"}}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			mutations++
		}
		json.NewEncoder(w).Encode(live)
	}))
	defer server.Close()
	c := &kubeClient{baseURL: server.URL, client: server.Client()}
	desired := cloneKubeMap(live)
	desired["spec"] = map[string]any{"storage": map[string]any{"size": "10Gi"}}
	mustNoErr(t, c.applyObject(context.Background(), desired, nil))
	mustNoErr(t, c.replaceObjectSpec(context.Background(), desired))
	testkit.Require(t, mutations == 0, "reconcile mutated retained source")
}

func TestColdTargetResumeRejectsReplacedCluster(t *testing.T) {
	writes := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writes++
		}
		json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"name": "restored", "uid": "foreign", "annotations": map[string]string{coldMigrationAnnotation: coldStateName("service_test")}}, "spec": map[string]any{"storage": map[string]any{"storageClass": "cloneable"}}})
	}))
	defer server.Close()
	c := &kubeClient{baseURL: server.URL, client: server.Client()}
	st := &coldPostgresState{ServiceID: "service_test", TargetName: "restored", TargetUID: "expected", TargetClass: "cloneable", SeedUID: "seed-uid", SystemID: "123", FileDigest: strings.Repeat("a", 64)}
	if err := (&Service{}).ensureColdTarget(context.Background(), c, "ns", st, model.App{}, model.AppPostgresSpec{}, runtimepkg.SchedulingConstraints{}); err == nil || writes != 0 {
		t.Fatal("replaced target accepted/mutated")
	}
}

func TestColdStateRetryKeepsUIDsAndUsesResourceVersion(t *testing.T) {
	var saved map[string]any
	writes := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			if saved == nil {
				http.NotFound(w, r)
				return
			}
			json.NewEncoder(w).Encode(saved)
			return
		}
		var obj map[string]any
		mustNoErr(t, json.NewDecoder(r.Body).Decode(&obj))
		m := normalizeKubeMap(obj["metadata"])
		if saved != nil && (r.Method != http.MethodPut || m["resourceVersion"] != normalizeKubeMap(saved["metadata"])["resourceVersion"]) {
			http.Error(w, "conflict", http.StatusConflict)
			return
		}
		writes++
		m["resourceVersion"] = strings.Repeat("1", writes)
		obj["metadata"] = m
		saved = obj
		json.NewEncoder(w).Encode(obj)
	}))
	defer server.Close()
	c := &kubeClient{baseURL: server.URL, client: server.Client()}
	st := &coldPostgresState{Version: 1, ServiceID: "service_fixture", SourceUID: "source-uid", SeedUID: "seed-uid", TargetUID: "target-uid", Phase: "restoring"}
	rv := ""
	mustNoErr(t, saveColdState(context.Background(), c, "ns", st, &rv))
	restored, readRV, err := loadColdState(context.Background(), c, "ns", st.ServiceID)
	testkit.Requiref(t, !(err != nil || readRV != rv || restored.Phase != "restoring" || restored.TargetUID != "target-uid" || restored.SeedUID != "seed-uid"), "lost durable state: %+v %v", restored, err)
	stale := rv
	st.Phase = "validated"
	mustNoErr(t, saveColdState(context.Background(), c, "ns", st, &rv))
	st.Phase = "copying"
	testkit.Require(t, saveColdState(context.Background(), c, "ns", st, &stale) != nil, "stale worker overwrote validated phase")
	testkit.Require(t, writes == 2, "stale state write accepted")
}

func TestColdTargetIdentitySurvivesOrdinaryReconcile(t *testing.T) {
	current := map[string]any{"metadata": map[string]any{"annotations": map[string]string{coldMigrationAnnotation: "persisted-plan"}}}
	desired := map[string]any{"metadata": map[string]any{"annotations": map[string]string{"cnpg.io/hibernation": "off"}}}
	preserveColdMigrationAnnotation(current, desired)
	a := normalizeKubeMap(normalizeKubeMap(desired["metadata"])["annotations"])
	testkit.Require(t, !(a[coldMigrationAnnotation] != "persisted-plan" || a["cnpg.io/hibernation"] != "off"), "normal apply would erase recovery identity", a)
}

func TestColdSourceFenceWaitsForPostmasterOnlyOnLiveSource(t *testing.T) {
	// Stop the stub at the first data read. Distinguish a clean stop from
	// a signal, an inaccessible data directory or a still-running writer.
	for _, tc := range []struct {
		mode       string
		code, want int
	}{
		{"source", 0, 75}, {"source", 3, 42}, {"source", 4, 1}, {"source", -9, 1},
		{"offline", 0, 1}, {"offline", 3, 42}, {"offline", 4, 1},
	} {
		t.Run(fmt.Sprintf("%s/%d", tc.mode, tc.code), func(t *testing.T) {
			stub := fmt.Sprintf(`import io,os,sys,subprocess,urllib.request,builtins
os.environ['PGDATA']='/fixture'
urllib.request.urlopen=lambda *a,**kw:io.BytesIO(b'cnpg_collector_fencing_on 1\n')
subprocess.run=lambda *a,**kw:subprocess.CompletedProcess(a,%d)
# Stop only the probe's first data read. Exception reporters may read
# other files while producing a traceback, even after a fatal status.
def open(path,*args,**kwargs):
 if path=='/fixture/PG_VERSION':sys.exit(42)
 return builtins.open(path,*args,**kwargs)
`, tc.code)
			out, err := exec.CommandContext(t.Context(), "python3", "-B", "-c", stub+coldProbeProgram, tc.mode, "/fixture").CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != tc.want {
				t.Fatalf("probe returned %v, want exit %d: %s", err, tc.want, out)
			}
		})
	}
}
