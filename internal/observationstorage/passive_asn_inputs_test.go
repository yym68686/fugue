package observationstorage

import (
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"fugue/internal/passiveasn/evidence"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

func TestPassiveASNProjectionDistinguishesReadyEmptyAndStale(t *testing.T) {
	got, ready, err := decodePassiveASNInputs(PassiveASNAPIWriter, []byte("[]"), []byte("[]"))
	testkit.Requiref(t, !(err != nil || !ready || got.Owner != PassiveASNAPIWriter || got.Nodes == nil || got.Mappings == nil), "a signed empty input was not distinguished from unavailable: ready=%v err=%v", ready, err)
	for _, absent := range []struct{ nodes, policies []byte }{
		{nil, []byte("[]")}, {[]byte("[{}]"), nil},
	} {
		got, ready, err := decodePassiveASNInputs(PassiveASNObservationWriter, absent.nodes, absent.policies)
		testkit.Requiref(t, !(err != nil || ready || got.Owner != PassiveASNObservationWriter || got.Nodes != nil || got.Mappings != nil), "an incomplete projection leaked partial inputs: ready=%v err=%v", ready, err)
	}
}

func TestPassiveASNProjectionFailsClosed(t *testing.T) {
	cases := []struct{ name, owner, nodes, policies string }{
		{"unknown owner", "worker", "[]", "[]"},
		{"absent JSON data", "api", "null", "[]"},
		{"duplicate edge", "api", `[{"id":"edge-a"},{"id":"edge-a"}]`, "[]"},
		{"empty edge id", "api", "[{}]", "[]"},
		{"undeclared wire field", "api", `[{"id":"edge-a","unexpected":true}]`, "[]"},
		{"trailing JSON", "api", "[] []", "[]"},
		{"duplicate mapping owner", "api", "[]", `[{"node_id":"dns-a","rules":[]},{"node_id":"dns-a","rules":[]}]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ready, err := decodePassiveASNInputs(tc.owner, []byte(tc.nodes), []byte(tc.policies))
			testkit.Requiref(t, !(err == nil || ready || got.Owner != ""), "invalid projection did not fail closed: ready=%v err=%v", ready, err)
		})
	}
}

func TestPassiveASNInputsPostgresReadScopeAndFreshness(t *testing.T) {
	ctx := t.Context()
	dsn := testpostgres.Database(t, "")
	admin, err := sql.Open("pgx", dsn)
	testkit.NoErr(t, err)
	defer admin.Close()
	exec := func(query string) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	role := fmt.Sprintf("fugue_passive_input_fixture_%d", os.Getpid())
	exec("CREATE ROLE " + role + " NOLOGIN")
	defer func() {
		if _, err := admin.ExecContext(ctx, "DROP OWNED BY "+role+"; DROP ROLE "+role); err != nil {
			t.Error(err)
		}
	}()
	exec(`GRANT USAGE ON SCHEMA fugue_passive_asn TO ` + role + `;
		GRANT EXECUTE ON FUNCTION fugue_passive_asn.owner_v1(),
			fugue_passive_asn.route_inventory_v1(), fugue_passive_asn.client_mapping_v1(),
			fugue_passive_asn.dns_candidates_v1(text), fugue_passive_asn.classification_samples_v1(text[],text,timestamptz),
			fugue_passive_asn.classification_witness_v1() TO ` + role)
	exec(`
		INSERT INTO public.fugue_meta(key,value) VALUES('edge-passive-asn-writer/v1','api')
			ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value;
		INSERT INTO public.fugue_edge_activation(singleton,phase,generation,state_json,created_at,updated_at)
			VALUES(true,'stable',3,'{"route_authority":"legacy"}',now(),now())
			ON CONFLICT(singleton) DO UPDATE SET phase=EXCLUDED.phase,generation=3,state_json=EXCLUDED.state_json;
		INSERT INTO fugue_passive_asn.legacy_route_inventory VALUES(true,3,now(),'[{"id":"edge-fixture","edge_group_id":"group-a"}]');
		INSERT INTO public.fugue_platform_artifacts
			(id,artifact_kind,scope_key,generation,status,content_hash,provenance_json,created_at,updated_at)
			VALUES('gate-fixture','policy_snapshot','platform-config-producer','fixture','validated','digest','{}',now(),now());
		INSERT INTO public.fugue_platform_artifact_releases
			(id,artifact_id,artifact_kind,scope_key,generation,release_channel,status,version,fencing_token,released_at,created_at,updated_at)
			VALUES('release-fixture','gate-fixture','policy_snapshot','platform-config-producer','fixture','shadow','active',1,2,now(),now(),now());
		INSERT INTO fugue_passive_asn.client_mapping
			(singleton,release_id,release_version,release_fence,gate_id,gate_digest,gate_provenance,observed_at,policies)
			VALUES(true,'release-fixture',1,2,'gate-fixture','digest','{}',now(),'[]');
	`)
	db, err := sql.Open("pgx", dsn+"&role="+role)
	testkit.NoErr(t, err)
	defer db.Close()
	worker := &Worker{db: db}
	got, ready, err := worker.ReadPassiveASNInputs(ctx)
	testkit.Requiref(t, !(err != nil || !ready || got.Owner != PassiveASNAPIWriter || len(got.Nodes) != 1 ||
		got.Nodes[0].ID != "edge-fixture" || got.Mappings == nil || len(got.Mappings) != 0), "read-only standby could not read the bounded projections: ready=%v err=%v", ready, err)
	for _, denied := range []string{
		`SELECT * FROM public.fugue_meta`,
		`SELECT * FROM fugue_passive_asn.client_mapping`,
		`SELECT * FROM public.fugue_platform_consumer_instances`,
		`SELECT * FROM public.fugue_platform_expected_consumer_sets`,
		`SELECT * FROM public.fugue_edge_network_samples`,
		`SELECT * FROM fugue_passive_asn.samples_v1('{}',now()-interval '30 minutes',now(),1)`,
		`SELECT fugue_passive_asn.save_checkpoint_v1('{}')`,
	} {
		if _, err := db.ExecContext(ctx, denied); err == nil {
			t.Fatalf("read-only role was granted an unexpected capability: %s", denied)
		}
	}
	exec(`
		INSERT INTO public.fugue_platform_artifacts
			(id,artifact_kind,scope_key,generation,status,content_hash,provenance_json,created_at,updated_at)
			VALUES('source-fixture','policy_snapshot','platform-config-producer','source','validated','source-digest','{}',now(),now());
		UPDATE fugue_passive_asn.client_mapping
			SET source_id='source-fixture',source_digest='source-digest',source_provenance='{}',
				policies='[{"node_id":"dns-fixture","rules":[]}]' WHERE singleton;
		INSERT INTO public.fugue_platform_expected_consumer_sets
			(id,artifact_kind,scope_key,expected_generation,topology_revision,revision,heartbeat_deadline,
			 convergence_deadline,consumers_json,created_at,updated_at)
			VALUES('expected-fixture','dns_answer_bundle','global','1','1',1,now(),now(),
				'[{"consumer_id":"dns-admitted","component":"dns-server","node_id":"dns-fixture","heartbeat_freshness_seconds":60,"unexpected":"must-not-leak"},
				  {"consumer_id":"other-member","component":"dns-server","node_id":"private-member"}]',now(),now());
		INSERT INTO public.fugue_platform_consumer_instances
			(id,consumer_id,credential_id,token_id,component,node_id,artifact_kind,scope_key,expected_consumer_set_id,
			 supported_kinds_json,identity_verified,last_error,last_heartbeat_at,updated_at)
			VALUES
				('good','dns-admitted','kubernetes:fugue-system:dns:fixture-uid','private-token','dns-server','dns-fixture',
				 'dns_answer_bundle','global','expected-fixture','["dns_answer_bundle"]',true,'private-error',now(),now()),
				('unverified','dns-unverified','kubernetes:fugue-system:dns:private-uid','private-token','dns-server','dns-fixture',
				 'dns_answer_bundle','global','','["dns_answer_bundle"]',false,'private-error',now(),now()),
				('unmapped','dns-unmapped','kubernetes:fugue-system:dns:private-uid','private-token','dns-server','dns-other',
				 'dns_answer_bundle','global','','["dns_answer_bundle"]',true,'private-error',now(),now());
	`)
	candidates, err := worker.ReadPassiveASNDNSCandidates(ctx, "dns-fixture")
	testkit.Requiref(t, !(err != nil || len(candidates) != 2 || candidates[0].Consumer.CredentialID != "kubernetes:fugue-system:dns:fixture-uid" ||
		candidates[0].Expected == nil || len(candidates[0].Expected.Consumers) != 1 ||
		candidates[0].Expected.Consumers[0].HeartbeatFreshnessSeconds != 60 || candidates[1].Consumer.CredentialID != ""), "scoped DNS candidates not projected: count=%d err=%v", len(candidates), err)
	var raw string
	if err := db.QueryRowContext(ctx, `SELECT candidates::text FROM fugue_passive_asn.dns_candidates_v1('dns-fixture')`).Scan(&raw); err != nil ||
		strings.Contains(raw, "private-") || strings.Contains(raw, "must-not-leak") {
		t.Fatal("DNS candidate SQL view disclosed a field outside the projection")
	}
	if got, err := worker.ReadPassiveASNDNSCandidates(ctx, "dns-other"); err != nil || len(got) != 0 {
		t.Fatalf("an out-of-scope node returned candidates: count=%d err=%v", len(got), err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	// PostgreSQL would round an ordinary timestamptz cast into the next
	// five-minute bucket; the public observation's cutoff must stay exact.
	observed := now.Truncate(5 * time.Minute).Add(-time.Nanosecond)
	witnessCutoff := observed.Truncate(5 * time.Minute)
	if _, err := admin.ExecContext(ctx, `
		UPDATE fugue_passive_asn.legacy_route_inventory
		SET nodes=jsonb_build_array(jsonb_build_object('id','edge-fixture','edge_group_id','group-a','public_ipv4','192.0.2.1',
			'healthy',true,'draining',false,'route_bundle_version','fixture','last_heartbeat_at',$1::timestamptz)) WHERE singleton
	`, now); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.ExecContext(ctx, `
		INSERT INTO public.fugue_edge_network_samples(edge_id,id,hostname,observed_at,sample_json)
		SELECT edge,id,'',at,jsonb_build_object('edge_id',edge,'id',id,'observed_at',at,'source',source)
		FROM (VALUES
			('edge-fixture','current',$1::timestamptz-interval '1 second','public_front_tcp_info_v1'),
			('edge-fixture','prior',$1::timestamptz-interval '30 minutes 1 second','public_front_passive_tcp_info_v1'),
			('edge-fixture','open',$1::timestamptz,'public_front_tcp_info_v1'),
			('edge-fixture','other-source',$1::timestamptz-interval '1 second','active_probe'),
			('edge-other','outside',$1::timestamptz-interval '1 second','public_front_tcp_info_v1')
		) AS t(edge,id,at,source)
	`, witnessCutoff); err != nil {
		t.Fatal(err)
	}
	snapshot, windows, ready, err := worker.ReadPassiveASNComparisonInputs(ctx, now)
	testkit.Require(t, !(err != nil || !ready || snapshot.Witness != nil || len(windows.Current)+len(windows.Prior) != 0), "an old checkpoint without a witness must allow only transport checks", ready, err)
	digest := "sha256:" + strings.Repeat("a", 64)
	if _, err := admin.ExecContext(ctx, `INSERT INTO public.fugue_meta(key,value) VALUES(fugue_passive_asn.checkpoint_key_v1(),
		jsonb_build_object('observed_at',$1::text,'private_checkpoint_field','must-not-leak',
			'classification_witness',jsonb_build_object('version',1,'observed_at',$1::text,'mapping',$3::text,'policy',$2::text,
			'ris_digest',$2::text,'input',$2::text,'output',$2::text,'meaningful',true,'hidden','must-not-leak'))::text)
		ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`, observed.Format(time.RFC3339Nano), digest, evidence.RISMapping); err != nil {
		t.Fatal(err)
	}
	var witnessJSON string
	if err := db.QueryRowContext(ctx, `SELECT fugue_passive_asn.classification_witness_v1()::text`).Scan(&witnessJSON); err != nil ||
		strings.Contains(witnessJSON, "must-not-leak") {
		t.Fatal("the SQL witness projection exposed hidden fields or failed to read", err)
	}
	for _, tc := range []struct {
		name      string
		readOnly  bool
		ids       []string
		reference string
		cutoff    time.Time
	}{
		{"read-write", false, []string{"edge-fixture"}, observed.Format(time.RFC3339Nano), witnessCutoff},
		{"unprojected edge", true, []string{"edge-other"}, observed.Format(time.RFC3339Nano), witnessCutoff},
		{"forged reference", true, []string{"edge-fixture"}, observed.Add(-time.Nanosecond).Format(time.RFC3339Nano), witnessCutoff},
		{"arbitrary older window", true, []string{"edge-fixture"}, observed.Format(time.RFC3339Nano), witnessCutoff.Add(-35 * time.Minute)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: tc.readOnly})
			testkit.NoErr(t, err)
			defer tx.Rollback()
			if _, err := tx.ExecContext(ctx, "SELECT sample FROM fugue_passive_asn.classification_samples_v1($1,$2,$3)", tc.ids, tc.reference, tc.cutoff); err == nil {
				t.Fatal("shadow sample access escaped the approved snapshot")
			}
		})
	}
	// Compare the incumbent's declared cutoff even if the worker's clock is
	// already in the following closed window.
	snapshot, windows, ready, err = worker.ReadPassiveASNComparisonInputs(ctx, observed.Add(5*time.Minute+time.Second))
	testkit.Requiref(t, !(err != nil || !ready || snapshot.Owner != PassiveASNAPIWriter || snapshot.Witness == nil || !snapshot.Witness.ObservedAt.Equal(observed) ||
		len(windows.Current) != 1 || len(windows.Prior) != 1 ||
		windows.Current[0].ID != "current" || windows.Prior[0].ID != "prior"), "comparison received unexpected samples: ready=%v current=%d prior=%d err=%v", ready, len(windows.Current), len(windows.Prior), err)
	snapshot, windows, ready, err = worker.ReadPassiveASNComparisonInputs(ctx, observed.Add(7*time.Minute))
	testkit.Require(t, !(err != nil || !ready || snapshot.Witness != nil || len(windows.Current)+len(windows.Prior) != 0), "an expired witness was used for comparison", ready, err)
	exec(`UPDATE public.fugue_meta SET value='observation-worker' WHERE key='edge-passive-asn-writer/v1'`)
	snapshot, windows, ready, err = worker.ReadPassiveASNComparisonInputs(ctx, now)
	testkit.Requiref(t, !(err != nil || ready || snapshot.Owner != PassiveASNObservationWriter || len(windows.Current) != 0 || len(windows.Prior) != 0), "shadow kept reading outside API custody: owner=%q ready=%v err=%v", snapshot.Owner, ready, err)
	exec(`UPDATE public.fugue_meta SET value='api' WHERE key='edge-passive-asn-writer/v1'`)
	if _, err := admin.ExecContext(ctx, `
		UPDATE public.fugue_edge_network_samples SET sample_json=sample_json || jsonb_build_object('oversized',repeat('x',65536))
		WHERE edge_id='edge-fixture' AND id='current'
	`); err != nil {
		t.Fatal(err)
	}
	_, windows, ready, err = worker.ReadPassiveASNComparisonInputs(ctx, now)
	testkit.Require(t, !(err == nil || ready || len(windows.Current) != 0 || len(windows.Prior) != 0), "oversized sample must fail the comparison without returning partial evidence")
	exec(`UPDATE public.fugue_edge_activation SET generation=4 WHERE singleton`)
	got, ready, err = worker.ReadPassiveASNInputs(ctx)
	testkit.Requiref(t, !(err != nil || ready || got.Owner != PassiveASNAPIWriter || got.Nodes != nil || got.Mappings != nil), "a stale route generation became an empty or partial result: ready=%v err=%v", ready, err)
	exec(`
		UPDATE fugue_passive_asn.legacy_route_inventory SET activation_generation=4, observed_at=now() WHERE singleton;
		UPDATE public.fugue_platform_artifact_releases SET version=2 WHERE id='release-fixture';
	`)
	got, ready, err = worker.ReadPassiveASNInputs(ctx)
	testkit.Requiref(t, !(err != nil || ready || got.Owner != PassiveASNAPIWriter || got.Nodes != nil || got.Mappings != nil), "an unbound mapping became an empty or partial result: ready=%v err=%v", ready, err)
	if got, err := worker.ReadPassiveASNDNSCandidates(ctx, "dns-fixture"); err != nil || len(got) != 0 {
		t.Fatalf("a lost mapping still admitted DNS candidates: count=%d err=%v", len(got), err)
	}
}
