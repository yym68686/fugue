package workerpg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/passiveasn/checkpoint"
	"fugue/internal/passiveasn/observation"
	"fugue/internal/platformconfig"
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
	exec(schemamigrate.PassiveASNWorkerSQL)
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
	deny("SELECT * FROM fugue_passive_asn.route_inventory_v1()")
	exec("GRANT USAGE ON SCHEMA fugue_passive_asn TO " + role)
	exec(`GRANT EXECUTE ON FUNCTION fugue_passive_asn.owner_v1(),fugue_passive_asn.claim_checkpoint_v1(),
fugue_passive_asn.save_checkpoint_v1(text),fugue_passive_asn.samples_v1(text[],timestamptz,timestamptz,integer),
fugue_passive_asn.record_samples_v1(jsonb),fugue_passive_asn.route_inventory_v1() TO ` + role)
	deny("SELECT fugue_passive_asn.admit_write_v1()")
	deny("SELECT * FROM public.fugue_meta")
	deny("SELECT * FROM public.fugue_edge_network_samples")
	deny("SELECT phase FROM public.fugue_edge_activation")
	deny("SELECT * FROM fugue_passive_asn.route_inventory")
	deny("DELETE FROM fugue_passive_asn.route_inventory")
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
	var attempted int
	observe := New(replacement).Execute(observation.Pass{
		SignedMappings: func(context.Context) ([]platformconfig.DNSClientPolicy, error) {
			attempted++
			return []platformconfig.DNSClientPolicy{{NodeID: "dns-a", Rules: []platformconfig.DNSClientRule{{CIDR: "198.51.100.0/24", ASN: "64496"}}}}, nil
		},
		Mapping: func() (func(netip.Prefix) uint32, time.Time) { return nil, time.Time{} },
		ListNodes: func(context.Context) ([]model.EdgeNode, error) {
			return []model.EdgeNode{{ID: "edge-a", EdgeGroupID: "group-a", PublicIPv4: "192.0.2.1", Healthy: true, RouteBundleVersion: "active"}}, nil
		},
		HeartbeatFresh: func(model.EdgeNode, time.Time) bool { return true },
		ReadFronts:     func(context.Context, []model.EdgeNode) []observation.FrontRead { return nil },
		ReadDNS: func(context.Context, string) (observation.DNSRead, error) {
			return observation.DNSRead{}, errors.New("no DNS fixture")
		},
		// These callbacks must be replaced with the admitted session's ports.
		UpdateCheckpoint: func(context.Context, func([]byte) ([]byte, error)) (bool, error) {
			t.Fatal("checkpoint used the caller's storage")
			return false, nil
		},
	})
	if window, ok, err := observe(ctx, at); err != nil || !ok || !window.ObservedAt.Equal(at) {
		t.Fatalf("replacement execute: window=%v admitted=%t err=%v", window.ObservedAt, ok, err)
	}
	var raw []byte
	var durable checkpoint.State
	if err := admin.QueryRowContext(ctx, `SELECT value FROM public.fugue_meta WHERE key=$1`, key).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &durable); err != nil || !durable.ObservedAt.Equal(at) || len(durable.ExplorationHolds) != 1 {
		t.Fatalf("replacement checkpoint was not persisted: time=%v holds=%d err=%v", durable.ObservedAt, len(durable.ExplorationHolds), err)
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
	if window, ok, err := observe(ctx, at.Add(time.Minute)); err != nil || ok || !window.ObservedAt.IsZero() || attempted != 1 {
		t.Fatalf("worker ran after rollback: attempts=%d window=%v admitted=%t err=%v", attempted, window.ObservedAt, ok, err)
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
