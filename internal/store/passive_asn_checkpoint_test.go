package store

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestGenericObservationWriterCannotModifyPassiveASN(t *testing.T) {
	for _, key := range []string{passiveASNCheckpointKey, passiveASNWriterKey} {
		ok, err := (&Store{}).UpdateObservationCheckpoint(t.Context(), key, func([]byte) ([]byte, error) {
			t.Fatal("generic writer entered the passive ASN namespace")
			return nil, nil
		})
		if ok || !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("checkpoint %s: accepted=%t err=%v", key, ok, err)
		}
	}
}

func TestPostgresPassiveASNCheckpointFencesDelayedAPIWriter(t *testing.T) {
	fixture := filepath.Join(t.TempDir(), "passive-asn")
	api, transfer := newStoreTestDatabase(t, fixture), newStoreTestDatabase(t, fixture)
	ctx := t.Context()
	legacy := []byte(`{"mapping":"legacy","comparisons":{}}`)
	const write = `INSERT INTO fugue_meta(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`
	if _, err := api.db.ExecContext(ctx, write, observationCheckpointKey(passiveASNCheckpointKey), string(legacy)); err != nil {
		t.Fatal(err)
	}
	unexpected := func([]byte) ([]byte, error) {
		t.Fatal("inactive writer entered the checkpoint callback")
		return nil, nil
	}
	const ownerLock = `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`
	var admitted bool
	started, err := api.WithAPIPassiveASNObservation(ctx, func() error {
		committed, err := api.UpdateAPIPassiveASNCheckpoint(ctx, func(raw []byte) ([]byte, error) {
			if string(raw) != string(legacy) {
				t.Fatalf("compatibility writer did not inherit prior checkpoint: %q", raw)
			}
			var couldTransfer bool
			if err := transfer.db.QueryRowContext(ctx, ownerLock, passiveASNWriterKey).Scan(&couldTransfer); err != nil || couldTransfer {
				t.Fatalf("transfer lock inside active checkpoint transaction: acquired=%t err=%v", couldTransfer, err)
			}
			return []byte(`{"mapping":"next","comparisons":{}}`), nil
		})
		if err != nil || !committed {
			t.Fatalf("compatible API write: committed=%t err=%v", committed, err)
		}

		// The running pass has collected evidence, but has not committed its
		// next write. Change the writer under the exclusive transaction lock.
		tx, err := transfer.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := tx.QueryRowContext(ctx, ownerLock, passiveASNWriterKey).Scan(&admitted); err != nil || !admitted {
			t.Fatalf("transfer lock after checkpoint commit: acquired=%t err=%v", admitted, err)
		}
		if _, err := tx.ExecContext(ctx, write, passiveASNWriterKey, "observation-worker"); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		if ok, err := api.UpdateAPIPassiveASNCheckpoint(ctx, unexpected); err != nil || ok {
			t.Fatalf("old in-flight API write: accepted=%t err=%v", ok, err)
		}
		return nil
	})
	if !started || !admitted || err != nil {
		t.Fatalf("compatible API pass: scheduled=%t transfer=%t err=%v", started, admitted, err)
	}
	if ok, err := api.WithAPIPassiveASNObservation(ctx, func() error {
		t.Fatal("former owner started another pass")
		return nil
	}); err != nil || ok {
		t.Fatalf("former owner schedule: accepted=%t err=%v", ok, err)
	}
	raw, err := api.ReadPassiveASNCheckpoint(ctx)
	if err != nil || string(raw) != `{"mapping":"next","comparisons":{}}` {
		t.Fatalf("reader lost compatible checkpoint after transfer: %q err=%v", raw, err)
	}
	if _, err := transfer.db.ExecContext(ctx, write, passiveASNWriterKey, "invalid"); err != nil {
		t.Fatal(err)
	}
	if ok, err := api.UpdateAPIPassiveASNCheckpoint(ctx, unexpected); err == nil || ok {
		t.Fatalf("invalid owner did not fail closed: accepted=%t err=%v", ok, err)
	}
}

func TestPostgresPassiveFrontSamplesUseTheSameWriterFence(t *testing.T) {
	fixture := filepath.Join(t.TempDir(), "passive-front")
	api, transfer := newStoreTestDatabase(t, fixture), newStoreTestDatabase(t, fixture)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Microsecond)
	sample := model.EdgeNetworkSample{
		ID: "first", EdgeID: "edge-a", EdgeGroupID: "group-a",
		ObservedAt: now, Source: model.EdgeNetworkPassiveFrontSource,
		ClientNetwork: &model.EdgeClientNetworkSample{
			ConnectionID: "connection-a", Slot: "a", Scope: "tcp_peer:198.51.100.0/24",
			StartedAt: now, ObservedAt: now,
			Backend: &model.EdgeClientNetworkBackend{
				Namespace: "front", PodName: "pod-a", PodUID: "pod-uid", PodVersion: "1",
				ServiceName: "service-a", ServiceUID: "service-uid", ServiceVersion: "1",
				EndpointsDigest: "sha256:" + strings.Repeat("a", 64),
			},
		},
	}
	batch := []model.EdgeNetworkSample{sample}
	if err := api.RecordEdgeNetworkSamples(ctx, batch, time.Time{}); err == nil {
		t.Fatal("heartbeat collection bypassed the Passive ASN fence")
	}
	for range 2 {
		if written, err := api.RecordEdgeAPIPassiveFrontSamples(ctx, batch); err != nil || !written {
			t.Fatalf("compatibility write: committed=%t err=%v", written, err)
		}
	}
	batch[0].ID = "stale-api"
	tx, err := transfer.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	const exclusive = `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`
	if _, err := tx.ExecContext(ctx, exclusive, passiveASNWriterKey); err != nil {
		t.Fatal(err)
	}
	if written, err := api.RecordEdgeAPIPassiveFrontSamples(ctx, batch); err != nil || written {
		t.Fatalf("raw write raced the transfer: committed=%t err=%v", written, err)
	}
	const writeOwner = `INSERT INTO fugue_meta(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`
	if _, err := tx.ExecContext(ctx, writeOwner, passiveASNWriterKey, "observation-worker"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if written, err := api.RecordEdgeAPIPassiveFrontSamples(ctx, batch); err != nil || written {
		t.Fatalf("old collector wrote after handoff: committed=%t err=%v", written, err)
	}
	heartbeat := model.EdgeNetworkSample{
		ID: "heartbeat", EdgeID: "edge-a", EdgeGroupID: "group-a", Hostname: "app.example.test",
		PathPrefix: "/", TrafficClass: "streaming", RouteDigest: "sha256:" + strings.Repeat("a", 64),
		BundleVersion: "bundle-a", ObservedAt: now, Source: "service_endpoint_tcp_info_v1",
		ServiceTarget: "app.tenant.svc.cluster.local:3000",
	}
	if written, err := api.RecordEdgeAPIPassiveFrontSamples(ctx, []model.EdgeNetworkSample{heartbeat}); err == nil || written {
		t.Fatal("Passive ASN collection accepted heartbeat evidence")
	}
	if err := api.RecordEdgeNetworkSamples(ctx, []model.EdgeNetworkSample{heartbeat}, time.Time{}); err != nil {
		t.Fatalf("handoff changed authenticated heartbeat ingestion: %v", err)
	}
	if _, err := transfer.db.ExecContext(ctx, writeOwner, passiveASNWriterKey, "invalid"); err != nil {
		t.Fatal(err)
	}
	if written, err := api.RecordEdgeAPIPassiveFrontSamples(ctx, batch); err == nil || written {
		t.Fatalf("invalid owner did not fail closed: committed=%t err=%v", written, err)
	}
	got, err := api.ListPassiveEdgeNetworkSamples(ctx, []string{sample.EdgeID}, now.Add(-time.Minute), now.Add(time.Minute), 5)
	if err != nil || len(got) != 1 || got[0].ID != sample.ID {
		t.Fatalf("retry or rejected writer changed durable evidence: samples=%v err=%v", got, err)
	}
}
