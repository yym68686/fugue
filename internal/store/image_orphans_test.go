package store

import (
	"context"
	"database/sql"
	"errors"
	"fugue/internal/imagecachepolicy"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"os"
	"strings"
	"testing"
	"time"
)

func TestOrphanPolicyAndArtifactDurability(t *testing.T) {
	for _, backend := range []string{"json", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			s := newStoreTestDatabase(t, "")
			if backend == "postgres" {
				dsn := os.Getenv("FUGUE_TEST_DATABASE_URL")
				if dsn == "" {
					t.Skip("isolated PostgreSQL required")
				}
				testkit.Require(t, strings.Contains(dsn, "fugue_test"), "test database required")
				db, err := sql.Open("pgx", dsn)
				mustNoErr(t, err)
				defer db.Close()
				s = &Store{db: db, databaseURL: dsn}
				tx, err := db.BeginTx(context.Background(), nil)
				mustNoErr(t, err)
				if _, err = s.applyPostgresSchemaTx(context.Background(), tx); err != nil {
					tx.Rollback()
					t.Fatal(err)
				}
				testkit.NoErr(t, tx.Commit())
				if _, err = db.Exec(`TRUNCATE fugue_image_orphan_policies,fugue_image_orphan_decisions,fugue_image_orphan_events,fugue_build_artifacts`); err != nil {
					t.Fatal(err)
				}
			} else if err := s.Init(); err != nil {
				t.Fatal(err)
			}
			p := imagecachepolicy.DefaultOrphanPolicy()
			p.Mode = "retire"
			p.RepositoryPrefixes = []string{"apps"}
			p.QuarantineSeconds = 600
			saved, err := s.UpdateImageOrphanPolicy(p, 0, "admin")
			mustNoErr(t, err)
			if _, err = s.UpdateImageOrphanPolicy(p, 0, "other"); !errors.Is(err, ErrConflict) {
				t.Fatal("policy compare-and-swap missing", err)
			}
			loaded, err := s.GetImageOrphanPolicy()
			testkit.Require(t, !(err != nil || loaded.Generation != 1 || loaded.UpdatedBy != "admin"), loaded, err)
			now := time.Now().UTC()
			a := model.BuildArtifact{AppID: "sample", TenantID: "tenant", OperationID: "op", JobName: "job", ImageRef: "registry.example/apps/sample:unique"}
			a, err = s.SaveBuildArtifact(a)
			mustNoErr(t, err)
			a.Digest = "sha256:" + strings.Repeat("a", 64)
			a.CacheEndpoint = "http://worker:5000"
			a.ClusterNodeName = "worker"
			a.VerifiedAt = &now
			a, err = s.SaveBuildArtifact(a)
			mustNoErr(t, err)
			reg := a
			reg.Digest = ""
			reg.VerifiedAt = nil
			reg, err = s.SaveBuildArtifact(reg)
			testkit.Require(t, !(err != nil || reg.Digest != a.Digest), "registration erased receipt", reg, err)
			a.Digest = "sha256:" + strings.Repeat("b", 64)
			if _, err = s.SaveBuildArtifact(a); !errors.Is(err, ErrConflict) {
				t.Fatal("receipt rebound", err)
			}
			copyIntent := a
			copyIntent.JobName = "image-copy"
			copyIntent.VerifiedAt = nil
			copyIntent = testkit.Must(s.SaveBuildArtifact(copyIntent))(t)
			for _, field := range []string{"digest", "endpoint", "node"} {
				other := copyIntent
				other.VerifiedAt = &now
				switch field {
				case "digest":
					other.Digest = "sha256:" + strings.Repeat("c", 64)
				case "endpoint":
					other.CacheEndpoint = "http://other:5000"
				case "node":
					other.ClusterNodeName = "other"
				}
				if _, err := s.SaveBuildArtifact(other); !errors.Is(err, ErrConflict) {
					t.Fatalf("interrupted copy changed %s: %v", field, err)
				}
			}
			copyIntent.VerifiedAt = &now
			receipt := testkit.Must(s.SaveBuildArtifact(copyIntent))(t)
			testkit.Require(t, receipt.VerifiedAt != nil && receipt.Digest == copyIntent.Digest, "matching copy verification was not saved")
			node := model.ImageCacheNodeInventory{NodeID: model.NewID("node"), ClusterNodeName: model.NewID("worker"), ObservedAt: now, SnapshotComplete: true, ManifestCount: 2}
			m := model.ImageCacheManifest{Repo: "apps/sample", Target: "one", Digest: "sha256:" + strings.Repeat("c", 64), Present: true, LastSeenAt: now}
			partial, err := s.UpsertImageCacheInventory(node, []model.ImageCacheManifest{m})
			testkit.Require(t, !(err != nil || partial.SnapshotComplete), "missing chunk accepted", partial, err)
			m.Target = "two"
			full, err := s.UpsertImageCacheInventory(node, []model.ImageCacheManifest{m})
			testkit.Require(t, !(err != nil || !full.SnapshotComplete), "complete chunk set rejected", full, err)
			inventories, err := s.ListImageCacheNodeInventories(model.ImageCacheNodeInventoryFilter{NodeID: node.NodeID})
			testkit.Require(t, !(err != nil || len(inventories) != 1 || !inventories[0].SnapshotComplete), "completeness not persisted", inventories, err)
			d := model.ImageOrphanDecision{ID: "decision", Ownership: "unknown", State: "retirement_authorized", PolicyGeneration: saved.Generation}
			testkit.NoErr(t, s.SaveImageOrphanDecisions([]model.ImageOrphanDecision{d}))
			d.State = "protected"
			testkit.NoErr(t, s.SaveImageOrphanDecisions([]model.ImageOrphanDecision{d}))
			decisions, err := s.ListImageOrphanDecisions()
			testkit.Require(t, !(err != nil || len(decisions) != 1 || decisions[0].State != "protected"), decisions, err)
			if backend == "postgres" {
				var count int
				if err = s.db.QueryRow(`SELECT count(*) FROM fugue_image_orphan_events WHERE decision_id='decision'`).Scan(&count); err != nil || count != 2 {
					t.Fatal("audit transitions missing", count, err)
				}
			}
		})
	}
}
