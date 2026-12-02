package workerpg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/passiveasn/checkpoint"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/passiveasn/observation"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	"fugue/internal/qualityrollup/contract"
	"fugue/internal/schemamigrate"
	"fugue/internal/testpostgres"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestPostgresPassiveASNRestrictedWorkerHandoff(t *testing.T) {
	ctx := t.Context()
	dsn := testpostgres.Database(t, "")
	admin := testPool(t, dsn)
	defer admin.Close()
	exec := func(query string, params ...any) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, query, params...); err != nil {
			t.Fatal(err)
		}
	}
	if err := schemamigrate.MigratePassiveASNWorker(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	role := fmt.Sprintf("passive_asn_fixture_%d", os.Getpid())
	exec("CREATE ROLE " + role + " LOGIN PASSWORD 'disposable-passive-asn-fixture'")
	defer func() {
		if _, err := admin.Exec("DROP OWNED BY " + role + "; DROP ROLE " + role); err != nil {
			t.Error(err)
		}
	}()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(role, "disposable-passive-asn-fixture")
	pool := testPool(t, u.String())
	defer pool.Close()
	deny := func(query string) {
		t.Helper()
		_, err := pool.ExecContext(ctx, query)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			t.Fatalf("expected permission denied for %s, got %v", query, err)
		}
	}
	deny("SELECT fugue_passive_asn.owner_v1()")
	deny("SELECT * FROM fugue_passive_asn.progress_v1()")
	deny("SELECT * FROM fugue_passive_asn.route_inventory_v1()")
	deny("SELECT * FROM fugue_passive_asn.client_mapping_v1()")
	deny("SELECT * FROM fugue_passive_asn.dns_candidates_v1('dns-a')")
	exec("GRANT USAGE ON SCHEMA fugue_passive_asn TO " + role)
	exec("GRANT EXECUTE ON FUNCTION fugue_passive_asn.progress_v1() TO " + role)
	if _, err := New(pool).Progress(ctx); err != nil {
		t.Fatalf("progress-only role could not read progress: %v", err)
	}
	if err := New(pool).CheckCapabilities(ctx); err == nil {
		t.Fatal("progress-only role passed worker capability check")
	}
	exec(`GRANT EXECUTE ON FUNCTION fugue_passive_asn.owner_v1(),fugue_passive_asn.progress_v1(),fugue_passive_asn.claim_checkpoint_v1(),
fugue_passive_asn.save_checkpoint_v1(text),fugue_passive_asn.samples_v1(text[],timestamptz,timestamptz,integer),
fugue_passive_asn.record_samples_v1(jsonb),fugue_passive_asn.route_inventory_v1(),fugue_passive_asn.client_mapping_v1(),fugue_passive_asn.dns_candidates_v1(text) TO ` + role)
	if err := New(pool).CheckCapabilities(ctx); err != nil {
		t.Fatalf("restricted role capability check: %v", err)
	}
	exec("REVOKE EXECUTE ON FUNCTION fugue_passive_asn.save_checkpoint_v1(text) FROM " + role)
	if err := New(pool).CheckCapabilities(ctx); err == nil {
		t.Fatal("missing checkpoint writer grant passed readiness")
	}
	exec("GRANT EXECUTE ON FUNCTION fugue_passive_asn.save_checkpoint_v1(text) TO " + role)
	deny("SELECT fugue_passive_asn.admit_write_v1()")
	deny("SELECT * FROM public.fugue_meta")
	deny("SELECT * FROM public.fugue_edge_network_samples")
	deny("SELECT phase FROM public.fugue_edge_activation")
	deny("SELECT * FROM fugue_passive_asn.route_inventory")
	deny("DELETE FROM fugue_passive_asn.route_inventory")
	deny("SELECT * FROM public.fugue_platform_artifacts")
	deny("SELECT * FROM public.fugue_platform_consumer_instances")
	deny("SELECT * FROM public.fugue_platform_expected_consumer_sets")
	deny("SELECT * FROM fugue_passive_asn.client_mapping")
	deny("DELETE FROM fugue_passive_asn.client_mapping")
	if nodes, err := New(pool).ListNodes(ctx); err == nil || nodes != nil {
		t.Fatalf("missing inventory treated as current: nodes=%v err=%v", nodes, err)
	}
	const seed = `INSERT INTO public.fugue_meta(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`
	const ownerKey = "edge-passive-asn-writer/v1"
	const old = `{"mapping":"legacy","comparisons":{}}`
	const next = `{"mapping":"replacement","comparisons":{}}`
	key := contract.ObservationCheckpointKey(schedulerKey)
	exec(seed, key, old)

	tryLock := func(tx *sql.Tx) bool {
		t.Helper()
		var allowed bool
		if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`, ownerKey).Scan(&allowed); err != nil {
			t.Fatal(err)
		}
		return allowed
	}
	move := func(owner string) {
		t.Helper()
		tx, err := admin.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if !tryLock(tx) {
			t.Fatal("handoff lock unexpectedly busy")
		}
		if _, err := tx.ExecContext(ctx, seed, ownerKey, owner); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	worker := New(pool)
	if progress, err := worker.Progress(ctx); err != nil || progress.Owner != "api" || !progress.ObservedAt.IsZero() {
		t.Fatalf("standby durable progress: %+v %v", progress, err)
	}
	standby := func() {
		t.Helper()
		if ok, err := worker.WithPass(ctx, func(Ports) error {
			t.Fatal("inactive worker entered the pass")
			return nil
		}); err != nil || ok {
			t.Fatalf("expected standby: admitted=%t err=%v", ok, err)
		}
	}
	standby()
	move("observation-worker")
	if ok, err := worker.WithPass(ctx, func(p Ports) error {
		standby() // Another session must not overlap the current pass.
		assertClosedSamples(t, p)
		ok, err := p.UpdateCheckpoint(ctx, func(input []byte) ([]byte, error) {
			if string(input) != old {
				t.Fatalf("lost legacy checkpoint: %s", input)
			}
			tx, err := admin.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if tryLock(tx) {
				t.Fatal("handoff acquired ownership while checkpoint write was in progress")
			}
			return []byte(next), nil
		})
		if err != nil || !ok {
			t.Fatalf("checkpoint commit: admitted=%t err=%v", ok, err)
		}
		move("api")
		if ok, err := p.WriteSamples(ctx, nil); err != nil || ok {
			t.Fatalf("stale worker sample write: admitted=%t err=%v", ok, err)
		}
		if ok, err := p.UpdateCheckpoint(ctx, func([]byte) ([]byte, error) {
			t.Fatal("stale worker entered checkpoint transaction")
			return nil, nil
		}); err != nil || ok {
			t.Fatalf("stale worker checkpoint: admitted=%t err=%v", ok, err)
		}
		return nil
	}); err != nil || !ok {
		t.Fatalf("worker pass: admitted=%t err=%v", ok, err)
	}
	standby()
	move("observation-worker")
	replacement := testPool(t, u.String())
	defer replacement.Close()
	if ok, err := New(replacement).WithPass(ctx, func(p Ports) error {
		ok, err := p.UpdateCheckpoint(ctx, func(input []byte) ([]byte, error) {
			if string(input) != next {
				t.Fatalf("replacement did not resume: %s", input)
			}
			return nil, nil
		})
		if !ok {
			t.Fatalf("replacement checkpoint claim: %v", err)
		}
		return err
	}); err != nil || !ok {
		t.Fatalf("replacement pass: admitted=%t err=%v", ok, err)
	}
	at := time.Now().UTC().Truncate(time.Second)
	var collected int
	observe := New(replacement).Execute(observation.Pass{
		SignedMappings: func(context.Context) ([]platformconfig.DNSClientPolicy, error) {
			t.Fatal("mapping used the caller's storage")
			return nil, nil
		},
		Mapping: func() (func(netip.Prefix) uint32, time.Time) { return nil, time.Time{} },
		ListNodes: func(context.Context) ([]model.EdgeNode, error) {
			t.Fatal("inventory used the caller's storage")
			return nil, nil
		},
		ReadFronts: func(_ context.Context, nodes []model.EdgeNode) []observation.FrontRead {
			collected++
			if len(nodes) != 1 || nodes[0].ID != "edge-a" || nodes[0].RouteBundleVersion != "active" || nodes[0].TokenHash != "" {
				t.Fatalf("expected only the current projected edge: %+v", nodes)
			}
			return nil
		},
		ReadDNS: func(context.Context, string) (observation.DNSRead, error) {
			t.Fatal("DNS used the caller's proof")
			return observation.DNSRead{}, nil
		},
		// These callbacks must be replaced with the admitted session's ports.
		UpdateCheckpoint: func(context.Context, func([]byte) ([]byte, error)) (bool, error) {
			t.Fatal("checkpoint used the caller's storage")
			return false, nil
		},
	}, nil)
	readCheckpoint := func() []byte {
		t.Helper()
		var raw []byte
		if err := admin.QueryRowContext(ctx, `SELECT value FROM public.fugue_meta WHERE key=$1`, key).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	missing := func(reason string) {
		t.Helper()
		before := string(readCheckpoint())
		if window, ok, err := observe(ctx, at); err == nil || !strings.Contains(err.Error(), reason) || !ok || !window.ObservedAt.IsZero() {
			t.Fatalf("missing current input: window=%v admitted=%t err=%v", window.ObservedAt, ok, err)
		}
		if after := string(readCheckpoint()); before != after {
			t.Fatal("missing current input advanced the checkpoint")
		}
	}
	missing("client mappings unavailable")
	// The store's separate integration test exercises signature verification.
	// Here a privileged fixture represents its output behind the SQL boundary.
	exec(`INSERT INTO public.fugue_platform_artifacts
	(id,artifact_kind,scope_key,generation,status,content_hash,created_at,updated_at)
	VALUES ('fixture-gate',$1,$2,'gate-generation','validated','gate-digest',now(),now()),
	('fixture-source',$1,'global','source-generation','validated','source-digest',now(),now())`,
		model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope)
	exec(`INSERT INTO public.fugue_platform_artifact_releases
	(id,artifact_id,artifact_kind,scope_key,generation,release_channel,status,version,fencing_token,released_at,created_at,updated_at)
	VALUES ('fixture-release','fixture-gate',$1,$2,'gate-generation','shadow','active',1,2,now(),now(),now())`,
		model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope)
	exec(`INSERT INTO fugue_passive_asn.client_mapping
	(singleton,release_id,release_version,release_fence,gate_id,gate_digest,gate_provenance,
	 source_id,source_digest,source_provenance,observed_at,policies)
	VALUES (true,'fixture-release',1,2,'fixture-gate','gate-digest','{}','fixture-source','source-digest','{}',now(),
	'[ {"node_id":"dns-a","rules":[{"cidr":"198.51.100.0/24","asn":"64496"}]} ]')`)
	if policies, err := New(replacement).SignedMappings(ctx); err != nil || len(policies) != 1 || policies[0].NodeID != "dns-a" {
		t.Fatalf("restricted mapping read: policies=%+v err=%v", policies, err)
	}
	const dnsID = "dns-server:dns-a"
	exec(`INSERT INTO public.fugue_platform_expected_consumer_sets
	(id,artifact_kind,scope_key,expected_generation,topology_revision,revision,heartbeat_deadline,convergence_deadline,consumers_json,created_at,updated_at)
	VALUES ('fixture-dns-expectation','dns_answer_bundle','global','g','r',1,now(),now(),
	jsonb_build_array(jsonb_build_object('consumer_id',$1::text,'component','dns-server','node_id','dns-a','heartbeat_freshness_seconds',30)),now(),now())`, dnsID)
	exec(`INSERT INTO public.fugue_platform_consumer_instances
	(id,consumer_id,credential_id,component,node_id,artifact_kind,scope_key,expected_consumer_set_id,supported_kinds_json,identity_verified,token_id,nonce,last_heartbeat_at,updated_at)
	VALUES ('dns-fixture',$1,'kubernetes:system:dns:pod-a','dns-server','dns-a','dns_answer_bundle','global','fixture-dns-expectation','["dns_answer_bundle"]',true,'private-fixture-token','private-fixture-nonce',now(),now())`, dnsID)
	if ok, err := New(replacement).WithPass(ctx, func(p Ports) error {
		var raw []byte
		if err := p.conn.QueryRowContext(ctx, `SELECT candidates FROM fugue_passive_asn.dns_candidates_v1('dns-a')`).Scan(&raw); err != nil {
			return err
		}
		if strings.Contains(string(raw), "private-fixture") {
			t.Fatal("DNS observation leaked unrelated consumer fields")
		}
		inspect := func(_ context.Context, claims platformcontrol.PlatformComponentIdentityClaims) int {
			if claims.CredentialID != "kubernetes:system:dns:pod-a" || claims.NodeID != "dns-a" {
				t.Fatalf("wrong DNS identity: %+v", claims)
			}
			return http.StatusOK
		}
		if c, err := p.SelectDNSBackend(ctx, "dns-a", inspect); err != nil || c.NodeID != "dns-a" {
			t.Fatalf("current DNS candidate: %v, %v", c.NodeID, err)
		}
		if _, err := p.SelectDNSBackend(ctx, "dns-b", func(context.Context, platformcontrol.PlatformComponentIdentityClaims) int {
			t.Fatal("unmapped node reached live inspector")
			return 0
		}); err == nil {
			t.Fatal("unmapped node was admitted")
		}
		exec(`UPDATE public.fugue_platform_consumer_instances SET last_heartbeat_at=now()-interval '1 minute' WHERE id='dns-fixture'`)
		if _, err := p.SelectDNSBackend(ctx, "dns-a", func(context.Context, platformcontrol.PlatformComponentIdentityClaims) int {
			t.Fatal("stale receipt reached live inspector")
			return 0
		}); err == nil {
			t.Fatal("stale DNS candidate admitted")
		}
		return nil
	}); err != nil || !ok {
		t.Fatalf("DNS discovery pass: admitted=%t err=%v", ok, err)
	}
	missing("edge inventory unavailable")
	exec(`INSERT INTO public.fugue_edge_activation (singleton, phase, generation, state_json, created_at, updated_at)
	VALUES (true,$1,2,jsonb_build_object('route_authority',$2::text),now(),now())
	ON CONFLICT (singleton) DO UPDATE SET phase=EXCLUDED.phase,generation=EXCLUDED.generation,state_json=EXCLUDED.state_json`, model.EdgeActivationPhaseActive, model.EdgeRouteAuthorityActiveEpoch)
	replaceInventory := func(generation int, observedAt time.Time, nodes []evidence.RouteNode) {
		t.Helper()
		raw, err := json.Marshal(nodes)
		if err != nil {
			t.Fatal(err)
		}
		exec(`INSERT INTO fugue_passive_asn.route_inventory(singleton,activation_generation,observed_at,nodes)
		VALUES (true,$1,$2,$3::jsonb) ON CONFLICT (singleton) DO UPDATE SET
		activation_generation=EXCLUDED.activation_generation,observed_at=EXCLUDED.observed_at,nodes=EXCLUDED.nodes`, generation, observedAt, string(raw))
	}
	projected := []evidence.RouteNode{{ID: "edge-a", GroupID: "group-a", IPv4: "192.0.2.1", Healthy: true, RouteBundleVersion: "active", LastHeartbeatAt: &at}}
	replaceInventory(1, at, projected)
	missing("edge inventory unavailable")
	replaceInventory(2, at.Add(-time.Minute), projected)
	missing("edge inventory unavailable")
	if collected != 0 {
		t.Fatalf("Front reads happened without a current inventory: %d", collected)
	}
	replaceInventory(2, at, []evidence.RouteNode{})
	if nodes, err := New(replacement).ListNodes(ctx); err != nil || nodes == nil || len(nodes) != 0 {
		t.Fatalf("verified empty inventory: nodes=%v err=%v", nodes, err)
	}
	replaceInventory(2, at, projected)
	exec(`UPDATE public.fugue_platform_artifact_releases SET version=2 WHERE id='fixture-release'`)
	missing("client mappings unavailable")
	exec(`UPDATE fugue_passive_asn.client_mapping SET release_version=2`)
	// Reads for the pass cannot require a second connection from the pool.
	replacement.SetMaxOpenConns(1)
	passCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if window, ok, err := observe(passCtx, at); err != nil || !ok || !window.ObservedAt.Equal(at) || collected != 1 {
		t.Fatalf("replacement execute: window=%v admitted=%t err=%v", window.ObservedAt, ok, err)
	}
	var durable checkpoint.State
	if err := json.Unmarshal(readCheckpoint(), &durable); err != nil || !durable.ObservedAt.Equal(at) || len(durable.ExplorationHolds) != 1 {
		t.Fatalf("replacement checkpoint was not persisted: time=%v holds=%d err=%v", durable.ObservedAt, len(durable.ExplorationHolds), err)
	}
	if progress, err := New(replacement).Progress(ctx); err != nil || progress.Owner != "observation-worker" || !progress.ObservedAt.Equal(at) {
		t.Fatalf("worker durable progress: %+v %v", progress, err)
	}
	// Schema replay must never reset the writer, checkpoint or explicit role grants.
	if err := schemamigrate.MigratePassiveASNWorker(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	if progress, err := New(replacement).Progress(ctx); err != nil || progress.Owner != "observation-worker" || !progress.ObservedAt.Equal(at) {
		t.Fatalf("schema replay changed durable progress: %+v %v", progress, err)
	}
	tx, err := pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT fugue_passive_asn.owner_v1()"); err != nil {
		t.Fatal(err)
	}
	move("api")
	if progress, err := New(replacement).Progress(ctx); err != nil || progress.Owner != "api" || !progress.ObservedAt.Equal(at) {
		t.Fatalf("rollback durable progress: %+v %v", progress, err)
	}
	if window, ok, err := observe(ctx, at.Add(time.Minute)); err != nil || ok || !window.ObservedAt.IsZero() || collected != 1 {
		t.Fatalf("worker ran after rollback: collections=%d window=%v admitted=%t err=%v", collected, window.ObservedAt, ok, err)
	}
	if _, err := tx.ExecContext(ctx, "SELECT fugue_passive_asn.save_checkpoint_v1('{}')"); err == nil {
		t.Fatal("stale repeatable-read snapshot bypassed handoff")
	}
}

func assertClosedSamples(t *testing.T, p Ports) {
	t.Helper()
	ctx := t.Context()
	end := time.Now().UTC().Truncate(5 * time.Minute)
	at := end.Add(-time.Minute)
	sample := model.EdgeNetworkSample{
		ID: "front_passive_" + strings.Repeat("a", 64), EdgeID: "edge-a", EdgeGroupID: "group-a",
		ObservedAt: at, Source: model.EdgeNetworkPassiveFrontSource,
		ClientNetwork: &model.EdgeClientNetworkSample{
			ConnectionID: "connection-a", Slot: "a", Scope: "tcp_peer:198.51.100.0/24",
			StartedAt: at, ObservedAt: at,
			Backend: &model.EdgeClientNetworkBackend{
				Namespace: "front", PodName: "pod-a", PodUID: "pod-uid", PodVersion: "1",
				ServiceName: "service-a", ServiceUID: "service-uid", ServiceVersion: "1",
				EndpointsDigest: "sha256:" + strings.Repeat("a", 64),
			},
		},
	}
	if ok, err := p.WriteSamples(ctx, []model.EdgeNetworkSample{sample}); err != nil || !ok {
		t.Fatalf("closed sample write: admitted=%t err=%v", ok, err)
	}
	replayed := sample
	replayed.EdgeGroupID = "not-the-first-witness"
	if ok, err := p.WriteSamples(ctx, []model.EdgeNetworkSample{replayed}); err != nil || !ok {
		t.Fatalf("sample replay: admitted=%t err=%v", ok, err)
	}
	current, second := sample, sample
	current.ID, current.ObservedAt = "front_passive_"+strings.Repeat("b", 64), end.Add(5*time.Minute)
	client := *sample.ClientNetwork
	client.ObservedAt = current.ObservedAt
	current.ClientNetwork = &client
	second.ID = "front_passive_" + strings.Repeat("c", 64)
	if ok, err := p.WriteSamples(ctx, []model.EdgeNetworkSample{second, current}); err == nil || ok {
		t.Fatalf("open-window batch: admitted=%t err=%v", ok, err)
	}
	batch, err := p.ReadSamples(ctx, []string{sample.EdgeID}, end.Add(-30*time.Minute), end, 1024)
	if err != nil || len(batch) != 1 || batch[0].ID != sample.ID || batch[0].EdgeGroupID != sample.EdgeGroupID {
		t.Fatalf("bounded first-write evidence: %+v err=%v", batch, err)
	}
	if _, err := p.ReadSamples(ctx, []string{sample.EdgeID}, end.Add(-31*time.Minute), end, 1024); err == nil {
		t.Fatal("overwide sample query permitted")
	}
}

func testPool(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	return db
}
