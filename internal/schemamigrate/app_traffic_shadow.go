package schemamigrate

import (
	"context"
	"fmt"
)

// The trigger also covers old Controllers, manual policy changes, stable sync,
// and rollback. The queue is a coalesced projection of committed intent.
const appTrafficShadowSQL = `
CREATE SEQUENCE IF NOT EXISTS fugue_app_traffic_shadow_revision;
CREATE TABLE IF NOT EXISTS fugue_app_traffic_shadow (
 app_id text PRIMARY KEY REFERENCES fugue_app_traffic_policies(app_id) ON DELETE CASCADE,
 tenant_id text NOT NULL,
 revision bigint NOT NULL CHECK (revision > 0),
 enqueued_at timestamptz NOT NULL,
 next_attempt_at timestamptz NOT NULL,
 attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
 outcome text NOT NULL DEFAULT 'pending' CHECK (outcome IN (
  'pending','computed','superseded','ineligible','expired',
  'invalid','baseline_changed','equivalent','different','already_published'
 )),
 proposal jsonb CHECK (jsonb_typeof(proposal) = 'object')
);
CREATE INDEX IF NOT EXISTS fugue_app_traffic_shadow_due
 ON fugue_app_traffic_shadow (next_attempt_at, revision) WHERE outcome IN ('pending','computed');
CREATE OR REPLACE FUNCTION fugue_enqueue_app_traffic_shadow() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
 IF TG_OP = 'UPDATE' AND ROW(OLD.tenant_id, OLD.mode, OLD.stable_release_id, OLD.candidate_release_id,
  OLD.stable_weight, OLD.candidate_weight, OLD.sticky_header, OLD.sticky_cookie)
  IS NOT DISTINCT FROM ROW(NEW.tenant_id, NEW.mode, NEW.stable_release_id, NEW.candidate_release_id,
  NEW.stable_weight, NEW.candidate_weight, NEW.sticky_header, NEW.sticky_cookie) THEN
  RETURN NEW;
 END IF;
 INSERT INTO fugue_app_traffic_shadow(app_id,tenant_id,revision,enqueued_at,next_attempt_at)
 VALUES(NEW.app_id,NEW.tenant_id,nextval('fugue_app_traffic_shadow_revision'),clock_timestamp(),clock_timestamp())
 ON CONFLICT(app_id) DO UPDATE SET tenant_id=EXCLUDED.tenant_id,revision=EXCLUDED.revision,
  enqueued_at=EXCLUDED.enqueued_at,next_attempt_at=EXCLUDED.next_attempt_at,attempts=0,outcome='pending',proposal=NULL;
 PERFORM pg_notify('fugue_app_traffic_shadow','');
 RETURN NEW;
END
$$;
CREATE OR REPLACE TRIGGER fugue_app_traffic_shadow_enqueue
 AFTER INSERT OR UPDATE ON fugue_app_traffic_policies
 FOR EACH ROW EXECUTE FUNCTION fugue_enqueue_app_traffic_shadow();`

func MigrateAppTrafficShadow(ctx context.Context, databaseURL string) error {
	databaseURL, err := normalizeDatabaseURL(databaseURL)
	if err != nil {
		return err
	}
	ctx, cancel := boundedContext(ctx)
	defer cancel()
	db, err := openDatabase(databaseURL)
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SET LOCAL lock_timeout='2s'`); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(315609238744336)`); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, appTrafficShadowSQL); err != nil {
		return fmt.Errorf("apply app traffic shadow schema: %w", err)
	}
	return tx.Commit()
}
