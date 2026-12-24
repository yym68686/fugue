package controller

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestComputeJobObservation(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	j := store.ComputeJobClaim{ComputeJob: store.ComputeJob{Timeout: 60, CreatedAt: now}, PodUID: "p"}
	pod := kubePod{}
	pod.Status.Phase = "Running"
	pod.Status.ContainerStatuses = []kubeContainerStatus{{Name: "task", State: kubeRuntimeState{Running: &kubeStateDetail{StartedAt: now.Format(time.RFC3339)}}}}
	if got := jobObservation(j, pod, now); got.Status != store.JobRunning || got.StartedAt == nil || got.FinishedAt != nil {
		t.Fatalf("started task: %+v", got)
	}
	if got := jobObservation(j, pod, now.Add(time.Minute)); got.Status != store.JobUnknown || got.FinishedAt != nil {
		t.Fatalf("deadline confused with termination: %+v", got)
	}
	pod.Status.Phase = "Failed"
	pod.Status.Reason = "DeadlineExceeded"
	pod.Status.ContainerStatuses = nil
	if got := jobObservation(j, pod, now); got.Status != store.JobTimedOut || got.FinishedAt == nil {
		t.Fatalf("lost timeout receipt: %+v", got)
	}
	pod.Status.Phase = "Unknown"
	pod.Status.Reason = "NodeLost"
	if got := jobObservation(j, pod, now); got.Status != store.JobUnknown || got.FinishedAt != nil {
		t.Fatalf("node uncertainty released resources: %+v", got)
	}
	pod.Status.Phase = "Failed"
	pod.Status.Reason = ""
	pod.Status.ContainerStatuses = []kubeContainerStatus{{Name: "task", State: kubeRuntimeState{Terminated: &kubeStateDetail{ExitCode: 3, StartedAt: now.Format(time.RFC3339), FinishedAt: now.Format(time.RFC3339)}}}}
	if got := jobObservation(j, pod, now); got.Status != store.JobFailed || got.ExitCode == nil || *got.ExitCode != 3 {
		t.Fatalf("lost exit code: %+v", got)
	}
}

func TestComputeJobPinnedSource(t *testing.T) {
	ref := "registry.example.org/project/tool:stable"
	ready := func(digest string) kubePod {
		var pod kubePod
		pod.Status.Phase = "Running"
		pod.Spec.Containers = []kubeContainerSpec{{Name: "app", Image: ref}}
		pod.Status.ContainerStatuses = []kubeContainerStatus{{Name: "app", Ready: true, ImageID: "registry.example.org/project/tool@sha256:" + digest, State: kubeRuntimeState{Running: &kubeStateDetail{}}}}
		return pod
	}
	a, b := ready(strings.Repeat("a", 64)), ready(strings.Repeat("b", 64))
	if _, err := activeJobImage(ref, []kubePod{a, b}); err == nil {
		t.Fatal("split source release accepted")
	}
	if _, err := activeJobImage("registry.example.org/other/tool:stable", []kubePod{a}); err == nil {
		t.Fatal("unrelated pull target accepted")
	}
	if _, err := activeJobImage(ref, []kubePod{ready("invalid")}); err == nil {
		t.Fatal("invalid source receipt accepted")
	}
	got, err := activeJobImage(ref, []kubePod{a, a})
	if want := "registry.example.org/project/tool@sha256:" + strings.Repeat("a", 64); err != nil || got != want {
		t.Fatalf("expected %s, got %s: %v", want, got, err)
	}
}

func TestComputeJobSinglePodPostgres(t *testing.T) {
	const fixture = "controlled-job"
	t.Setenv("FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY", "local-disposable-batch-key")
	ctx := t.Context()
	state := newStoreTestDatabase(t, fixture)
	db := openStoreTestSQL(t, fixture)
	tenant := mustCreateTenant(t, state, "Batch Test")
	project := mustCreateProject(t, state, tenant.ID, "tools", "")
	spec := model.AppSpec{Image: "registry.example.org/team/tool:stable", Replicas: 1, RuntimeID: "runtime_managed_shared", NetworkMode: model.AppNetworkModeBackground, Env: map[string]string{"NOT_FOR_JOB": "control-data"}}
	app := testkit.Must(state.CreateApp(tenant.ID, project.ID, "tools", "", spec))(t)
	testkit.NoErr(t, testkit.Err(state.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 1000, MemoryMebibytes: 2048})))
	testkit.NoErr(t, testkit.Err(state.SetTenantBillingBalance(tenant.ID, 1000, nil)))
	_, err := db.Exec(`UPDATE fugue_apps SET status_json=jsonb_build_object('phase','deployed','current_runtime_id','runtime_managed_shared','current_replicas',1) WHERE id=$1`, app.ID)
	testkit.NoErr(t, err)
	r := store.ComputeJobRequest{AppID: app.ID, Command: []string{"/bin/echo", "done"}, Resources: store.JobResources{CPU: 500, Memory: 512, Ephemeral: 2048}, SecretEnv: map[string]string{"PROOF": "brief-value"}, Timeout: 300}
	job := testkit.Must(state.CreateComputeJob(app, "actor", "first", r))(t)
	prefix := "/api/v1/namespaces/" + runtime.NamespaceForTenant(app.TenantID)
	name := computeJobName(job.ID)
	path := prefix + "/pods/" + name
	var mu sync.Mutex
	var events []string
	digest := strings.Repeat("a", 64)
	metadata := fmt.Sprintf(`"metadata":{"name":%q,"uid":"pid","labels":{%q:%q}}`, name, jobOwnerLabel, job.ID)
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		action := r.Method + " " + r.URL.Path
		events = append(events, action)
		w.Header().Set("Content-Type", "application/json")
		switch action {
		case "GET " + prefix + "/pods":
			if !strings.Contains(r.URL.Query().Get("labelSelector"), app.ID) {
				t.Error("unscoped source lookup")
			}
			fmt.Fprintf(w, `{"items":[{"spec":{"containers":[{"name":"main","image":%q}]},"status":{"phase":"Running","containerStatuses":[{"name":"main","imageID":"registry.example.org/team/tool@sha256:%s","ready":true,"state":{"running":{}}}]}}]}`, app.Spec.Image, digest)
		case "POST " + prefix + "/pods":
			var posted struct {
				Spec struct {
					Automount  *bool          `json:"automountServiceAccountToken"`
					Restart    string         `json:"restartPolicy"`
					Security   map[string]any `json:"securityContext"`
					Containers []struct {
						Image     string
						Command   []string
						Resources map[string]map[string]string
					}
				}
			}
			var raw json.RawMessage
			if json.NewDecoder(r.Body).Decode(&raw) != nil || json.Unmarshal(raw, &posted) != nil || len(posted.Spec.Containers) != 1 {
				t.Error("invalid job pod")
				w.WriteHeader(400)
				return
			}
			task := posted.Spec.Containers[0]
			if posted.Spec.Automount == nil || *posted.Spec.Automount || posted.Spec.Restart != "Never" || posted.Spec.Security["runAsNonRoot"] != true {
				t.Error("ambient privileges or retry enabled")
			}
			if !strings.HasSuffix(task.Image, "@sha256:"+digest) || task.Resources["limits"]["memory"] != "512Mi" || task.Resources["requests"]["cpu"] != "500m" || len(task.Command) != 2 {
				t.Error("image or resource mismatch")
			}
			for _, forbidden := range []string{"control-data", "brief-value", "hostPath", "privileged"} {
				if strings.Contains(string(raw), forbidden) {
					t.Error("pod contains disallowed material")
				}
			}
			w.WriteHeader(201)
			fmt.Fprintf(w, "{%s}", metadata)
		case "GET " + path:
			if len(events) < 5 {
				fmt.Fprintf(w, `{%s,"status":{"phase":"Pending"}}`, metadata)
			} else {
				fmt.Fprintf(w, `{%s,"status":{"phase":"Succeeded","containerStatuses":[{"name":"task","state":{"terminated":{"reason":"Completed","exitCode":0,"startedAt":"2026-01-01T00:01:00Z","finishedAt":"2026-01-01T00:01:01Z"}}}]}}`, metadata)
			}
		case "POST " + prefix + "/secrets":
			var payload struct {
				Metadata   struct{ OwnerReferences []kubePodOwnerReference }
				Immutable  bool
				StringData map[string]string
			}
			if json.NewDecoder(r.Body).Decode(&payload) != nil || len(payload.Metadata.OwnerReferences) != 1 || payload.Metadata.OwnerReferences[0].UID != "pid" || !payload.Immutable || payload.StringData["PROOF"] != "brief-value" {
				t.Error("secret missing a receipt binding")
			}
			fmt.Fprint(w, "{}")
		case "GET " + path + "/log":
			if r.URL.Query().Get("limitBytes") != "65537" {
				t.Error("unbounded log read")
			}
			fmt.Fprint(w, strings.Repeat("A", store.JobLogLimit)+"Z")
		case "DELETE " + path:
			var opts struct{ Preconditions struct{ UID string } }
			if json.NewDecoder(r.Body).Decode(&opts) != nil || opts.Preconditions.UID != "pid" {
				t.Error("unsafe pod cleanup")
			}
			fmt.Fprint(w, "{}")
		default:
			t.Errorf("unexpected kubernetes request %s", action)
			w.WriteHeader(404)
		}
	}))
	defer kube.Close()
	service := Service{Store: state, newKubeClient: func(string) (*kubeClient, error) { return &kubeClient{baseURL: kube.URL, client: kube.Client()}, nil }}
	for i := 0; i < 4; i++ {
		_, err = db.Exec(`UPDATE fugue_compute_jobs SET next_check=now() WHERE id=$1`, job.ID)
		testkit.NoErr(t, err)
		testkit.NoErr(t, service.reconcileComputeJobs(ctx))
	}
	observed := testkit.Must(state.GetComputeJob(ctx, job.ID))(t)
	if observed.Status != store.JobSucceeded || observed.ExitCode == nil || *observed.ExitCode != 0 {
		t.Fatalf("bad receipt: %+v", observed)
	}
	logs := testkit.Must(state.ComputeJobLogs(ctx, job))(t)
	if !logs.Available || !logs.Truncated || len(logs.Text) != store.JobLogLimit || !strings.HasSuffix(logs.Text, "Z") {
		t.Fatal("incorrect job log tail")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(events) != 7 || events[6] != "DELETE "+path {
		t.Fatalf("non-unique work: %v", events)
	}
}
