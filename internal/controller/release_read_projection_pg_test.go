package controller

import (
	"database/sql"
	"fugue/internal/controller/internal/edgeevidence"
	"fugue/internal/model"
	retirement "fugue/internal/releaseretirement/contract"
	"fugue/internal/routeproof"
	"fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/store/storetest"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
	"io"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type postgresResponseCounter struct {
	io.Writer
	bytes *atomic.Int64
}

func (w postgresResponseCounter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	w.bytes.Add(int64(n))
	return n, err
}

// Count bytes actually returned over the disposable PostgreSQL connection,
// independently of which store method or SQL projection the caller chooses.
func controllerProjectionPostgres(t *testing.T) (*store.Store, *sql.DB, *atomic.Int64) {
	t.Helper()
	address := testpostgres.Database(t, "")
	u, err := url.Parse(address)
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1" || !strings.Contains(u.Path, "fugue_test")), "requires a disposable loopback fugue_test database")
	db, err := sql.Open("pgx", address)
	mustNoErr(t, err)
	t.Cleanup(func() { _ = db.Close() })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	mustNoErr(t, err)
	var received atomic.Int64
	var connections sync.Map
	var workers sync.WaitGroup
	stopped, accepted := make(chan struct{}), make(chan struct{})
	target := u.Host
	go func() {
		defer close(accepted)
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			connections.Store(client, true)
			workers.Add(1)
			go func() {
				defer workers.Done()
				defer client.Close()
				defer connections.Delete(client)
				server, err := net.DialTimeout("tcp", target, 2*time.Second)
				if err != nil {
					return
				}
				defer server.Close()
				connections.Store(server, true)
				defer connections.Delete(server)
				select {
				case <-stopped:
					return
				default:
				}
				sent := make(chan struct{})
				go func() { _, _ = io.Copy(server, client); _ = server.Close(); close(sent) }()
				_, _ = io.Copy(postgresResponseCounter{Writer: client, bytes: &received}, server)
				_ = client.Close()
				<-sent
			}()
		}
	}()
	t.Cleanup(func() {
		close(stopped)
		_ = listener.Close()
		<-accepted
		connections.Range(func(key, _ any) bool { _ = key.(net.Conn).Close(); return true })
		workers.Wait()
	})
	u.Host = listener.Addr().String()
	state := store.New(u.String())
	t.Cleanup(func() { _ = state.Close() })
	mustNoErr(t, state.Init())
	return state, db, &received
}

func TestSafeRolloutRecoveryBoundsHistoryTransfer(t *testing.T) {
	state, db, received := controllerProjectionPostgres(t)
	tenant := mustCreateTenant(t, state, model.NewID("recovery"))
	t.Cleanup(func() {
		testkit.CheckNoErr(t, testkit.Err(db.Exec(`DELETE FROM fugue_tenants WHERE id=$1`, tenant.ID)))
	})
	project := mustCreateProject(t, state, tenant.ID, "recovery", "")
	app := testkit.Must(state.CreateApp(tenant.ID, project.ID, "service", "", model.AppSpec{Image: "registry.example/app:v1", RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1, Ports: []int{8080}}))(t)
	op := model.Operation{ID: model.NewID("op"), AppID: app.ID, TenantID: tenant.ID}
	s := &Service{Store: state}
	large := strings.Repeat("x", 16<<10)
	measure := func(count int) {
		t.Helper()
		before := received.Load()
		resumed, err := s.resumeSafeRollout(t.Context(), op, app, app)
		mustNoErr(t, err)
		if resumed != nil {
			t.Fatal("resumed unrelated history")
		}
		bytes := received.Load() - before
		t.Logf("retired=%d received=%d", count, bytes)
		if bytes >= 16<<10 {
			t.Fatalf("history read transferred %d bytes", bytes)
		}
	}
	measure(0)
	for i := 1; i <= 64; i++ {
		testkit.Must(state.CreateAppRelease(model.AppRelease{TenantID: tenant.ID, AppID: app.ID, Role: model.AppReleaseRoleRetired, Status: model.AppReleaseStatusRetired, RuntimeID: app.Spec.RuntimeID, ResolvedImageRef: app.Spec.Image, SpecSnapshot: &model.AppSpec{Image: app.Spec.Image, Env: map[string]string{"CONFIG": large}}}))(t)
		if i == 8 || i == 64 {
			measure(i)
		}
	}
	stable := testkit.Must(state.CreateAppRelease(model.AppRelease{TenantID: tenant.ID, AppID: app.ID, Role: model.AppReleaseRoleStable, Status: model.AppReleaseStatusServing, RuntimeID: app.Spec.RuntimeID, ResolvedImageRef: app.Spec.Image, UpstreamURL: "http://service.example.test", SpecSnapshot: &app.Spec}))(t)
	testkit.Must(storetest.SetTraffic(state, model.AppTrafficPolicy{TenantID: tenant.ID, AppID: app.ID, Mode: model.AppTrafficModeSingle, StableReleaseID: stable.ID, StableWeight: 100}))(t)
	candidate := testkit.Must(s.createSafeRolloutCandidate(op, app, stable))(t)
	before := received.Load()
	recovered := testkit.Must(s.resumeSafeRollout(t.Context(), op, app, app))(t)
	if recovered == nil || recovered.Candidate.ID != candidate.ID || recovered.StableRelease.ID != stable.ID {
		t.Fatal("candidate lost before receipt")
	}
	if n := received.Load() - before; n >= 32<<10 {
		t.Fatalf("recovery transferred unrelated history: %d", n)
	} else {
		t.Logf("retired=64 with candidate received=%d", n)
	}

	// Persisted receipt conflicts must be evaluated by the PostgreSQL recovery path,
	// including when several records point at the same operation.
	for i, candidateID := range []string{candidate.ID, candidate.ID, candidate.ID, candidate.ID, "z_conflicting_candidate"} {
		attempt := testkit.Must(state.CreateReleaseAttempt(model.ReleaseAttempt{
			ID: model.NewID("recovery_attempt"), TenantID: tenant.ID, ProjectID: project.ID, AppID: app.ID,
			TriggerType: model.ReleaseAttemptTriggerManualDeploy, SourceOperationID: op.ID,
		}))(t)
		_, err := state.RecordReleaseStep(model.ReleaseStep{
			TenantID: tenant.ID, ReleaseAttemptID: attempt.ID, OperationID: op.ID,
			Type: model.ReleaseStepTypeHealthCheck, Status: model.ReleaseStepStatusCompleted,
			Payload: map[string]any{"phase": "candidate_create", "candidate_release_id": candidateID, "stable_release_id": stable.ID, "ordinal": i},
		})
		mustNoErr(t, err)
		if candidateID == candidate.ID {
			matching := testkit.Must(s.resumeSafeRollout(t.Context(), op, app, app))(t)
			if matching == nil || matching.Candidate.ID != candidate.ID {
				t.Fatal("matching receipt did not recover the same candidate")
			}
		}
	}
	if _, err := s.resumeSafeRollout(t.Context(), op, app, app); err == nil {
		t.Fatal("recovery accepted multiple candidates when the conflicting identity followed several matching receipts")
	}
}

func TestControllerReleaseMetadataPathsBoundPostgresTransfer(t *testing.T) {
	state, db, received := controllerProjectionPostgres(t)
	tenant := mustCreateTenant(t, state, model.NewID("release_projection"))
	t.Cleanup(func() {
		testkit.CheckNoErr(t, testkit.Err(db.Exec(`DELETE FROM fugue_tenants WHERE id=$1`, tenant.ID)))
	})
	project := mustCreateProject(t, state, tenant.ID, "projection", "")
	app, err := state.CreateApp(tenant.ID, project.ID, "projection", "", model.AppSpec{Image: "registry.example/app:v1", RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1, Ports: []int{8080}})
	mustNoErr(t, err)
	app.Route = &model.AppRoute{Hostname: "projection.example.test", PathPrefix: "/", ServicePort: 8080}
	large := strings.Repeat("configuration", 100000)
	var releases []model.AppRelease
	for _, kind := range []struct{ role, status string }{
		{model.AppReleaseRoleStable, model.AppReleaseStatusServing},
		{model.AppReleaseRoleCandidate, model.AppReleaseStatusReady},
		{model.AppReleaseRolePrevious, model.AppReleaseStatusDraining},
		{model.AppReleaseRoleCandidate, model.AppReleaseStatusFailed},
		{model.AppReleaseRoleCandidate, model.AppReleaseStatusCreating},
		{model.AppReleaseRoleRetired, model.AppReleaseStatusRetired},
	} {
		release := testkit.Must(state.CreateAppRelease(model.AppRelease{TenantID: tenant.ID, AppID: app.ID, Role: kind.role, Status: kind.status, RuntimeID: app.Spec.RuntimeID, ResolvedImageRef: app.Spec.Image, DeploymentName: model.NewID("deployment"), ServiceName: model.NewID("service"), UpstreamURL: "http://revision.example.test:8080", SpecSnapshot: &model.AppSpec{Image: app.Spec.Image, Env: map[string]string{"LARGE_CONFIG": large}}}))(t)
		releases = append(releases, release)
	}
	stable, candidate := releases[0], releases[1]
	if _, err = storetest.SetTraffic(state, model.AppTrafficPolicy{TenantID: tenant.ID, AppID: app.ID, Mode: model.AppTrafficModeCanary, StableReleaseID: stable.ID, CandidateReleaseID: candidate.ID, StableWeight: 80, CandidateWeight: 20}); err != nil {
		t.Fatal(err)
	}
	measure := func(t *testing.T, run func()) {
		t.Helper()
		before := received.Load()
		run()
		bytes := received.Load() - before
		t.Logf("PostgreSQL response bytes: %d", bytes)
		testkit.Checkf(t, bytes <= 64<<10, "identity-only observation transferred executable snapshots: %d bytes", bytes)
	}
	t.Run("resource protection", func(t *testing.T) {
		measure(t, func() {
			protected := map[string]map[string]struct{}{}
			mustNoErr(t, (&Service{Store: state}).preserveActiveAppReleaseResources(app, protected))
			for _, release := range releases {
				options := runtime.RenderOptions{Revision: safeRolloutCandidateRevision(release.ID)}
				for kind, names := range map[string][]string{"Deployment": {release.DeploymentName, runtime.RuntimeAppResourceNameWithOptions(app, options)}, "Service": {release.ServiceName, runtime.RuntimeAppServiceNameWithOptions(app, options)}} {
					for _, name := range names {
						_, found := protected[kind][name]
						testkit.Requiref(t, found == (release.Status != model.AppReleaseStatusRetired), "resource protection changed for %s %s in %s", kind, name, release.Status)
					}
				}
			}
		})
	})
	t.Run("application traffic proof", func(t *testing.T) {
		measure(t, func() {
			observer := edgeevidence.Observer{Traffic: state}
			got, err := observer.ExpectedAppTrafficDigest(app, candidate, 20)
			mustNoErr(t, err)
			upstream := func(release model.AppRelease, weight int) model.EdgeRouteUpstream {
				return model.EdgeRouteUpstream{Role: release.Role, ReleaseID: release.ID, Weight: weight, UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService, UpstreamScope: model.EdgeRouteUpstreamScopeLocalService, UpstreamURL: release.UpstreamURL, ServicePort: 8080, RuntimeID: release.RuntimeID, DeploymentGeneration: release.ResolvedImageRef}
			}
			want, err := routeproof.AppTrafficDigest(model.EdgeRouteBinding{Hostname: app.Route.Hostname, PathPrefix: "/", AppID: app.ID, TenantID: app.TenantID, Upstreams: []model.EdgeRouteUpstream{upstream(stable, 80), upstream(candidate, 20)}})
			testkit.Require(t, !(err != nil || got != want), "metadata changed exact traffic proof", got, want, err)
		})
	})
	t.Run("retirement reads only drain configurations", func(t *testing.T) {
		before := received.Load()
		got, err := state.AppReleaseRetirement(tenant.ID, app.ID).List(t.Context())
		bytes := received.Load() - before
		testkit.Require(t, !(err != nil || len(got) != len(releases)), "incomplete retirement state", len(got), err)
		configs := 0
		for _, release := range got {
			if retirement.AwaitingDrain(release) {
				testkit.Require(t, !(release.SpecSnapshot == nil || release.SpecSnapshot.Env["LARGE_CONFIG"] != large), "lost executable drain configuration")
				configs++
			} else if release.SpecSnapshot != nil {
				t.Fatal("unneeded snapshot transferred")
			}
		}
		t.Logf("PostgreSQL response bytes for %d required snapshots: %d", configs, bytes)
		testkit.Require(t, !(configs != 2 || bytes < int64(2*len(large)) || bytes > int64(2*len(large)+(64<<10))), "unexpected retirement transfer", configs, bytes)
	})
	for _, release := range releases {
		stored, err := state.GetAppRelease(tenant.ID, false, release.ID)
		testkit.Require(t, !(err != nil || stored.SpecSnapshot == nil || stored.SpecSnapshot.Env["LARGE_CONFIG"] != large), "observation changed retained executable configuration", err)
	}
}
