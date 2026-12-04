-- Standby installation: this creates no owner rows and grants no access.
-- The release transaction must independently verify deployment and rollback
-- compatibility before assigning roles or moving a lane.
BEGIN;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '250ms';

CREATE SCHEMA fugue_platform_ownership;
REVOKE ALL ON SCHEMA fugue_platform_ownership FROM PUBLIC;

CREATE TABLE fugue_platform_ownership.writer (
    lane text PRIMARY KEY CHECK (lane IN ('publication', 'offline-recovery')),
    owner text NOT NULL CHECK (owner IN ('api', 'guardian')),
    epoch bigint NOT NULL CHECK (epoch > 0),
    api_login name NOT NULL,
    guardian_login name NOT NULL,
    CHECK (api_login <> guardian_login)
);

CREATE TABLE fugue_platform_ownership.writer_history (
    lane text NOT NULL REFERENCES fugue_platform_ownership.writer(lane),
    epoch bigint NOT NULL CHECK (epoch > 1),
    previous_owner text NOT NULL CHECK (previous_owner IN ('api', 'guardian')),
    owner text NOT NULL CHECK (owner IN ('api', 'guardian') AND owner <> previous_owner),
    receipt text NOT NULL CHECK (receipt ~ '^sha256:[a-f0-9]{64}$'),
    transferred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (lane, epoch),
    UNIQUE (lane, receipt)
);
REVOKE ALL ON ALL TABLES IN SCHEMA fugue_platform_ownership FROM PUBLIC;

-- Check the real login, not application_name, a caller-selected owner label,
-- SET ROLE, or a process flag. Keep the shared lock until the caller commits
-- its mutation. All parties must obtain this lock before a lane mutation.
CREATE FUNCTION fugue_platform_ownership.admit_v1(requested_lane text, expected_epoch bigint)
RETURNS bigint LANGUAGE plpgsql VOLATILE PARALLEL UNSAFE SECURITY DEFINER
SET search_path = pg_catalog
AS $admission$
DECLARE current_writer fugue_platform_ownership.writer%ROWTYPE;
BEGIN
    IF requested_lane IS NULL OR requested_lane NOT IN ('publication', 'offline-recovery') THEN
        RAISE EXCEPTION 'invalid platform writer lane' USING ERRCODE = '22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'platform writer admission requires a current transaction snapshot' USING ERRCODE = '55000';
    END IF;
    IF NOT pg_try_advisory_xact_lock_shared(hashtextextended('fugue:platform-writer/v1:' || requested_lane, 0)) THEN
        RETURN NULL;
    END IF;
    SELECT * INTO current_writer FROM fugue_platform_ownership.writer WHERE lane = requested_lane;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'platform writer lane has not been enrolled' USING ERRCODE = '55000';
    END IF;
    IF SESSION_USER <> (CASE current_writer.owner WHEN 'api' THEN current_writer.api_login
                              ELSE current_writer.guardian_login END)
       OR (expected_epoch IS NOT NULL AND current_writer.epoch <> expected_epoch) THEN
        RETURN NULL;
    END IF;
    RETURN current_writer.epoch;
END
$admission$;

-- A rollback is another forward epoch, not a restoration of a credential
-- from a stale process. A successful receipt can never be reused to move a
-- lane again. Only the bound release action should receive this capability.
CREATE FUNCTION fugue_platform_ownership.transfer_v1(requested_lane text, expected_epoch bigint,
    expected_owner text, next_owner text, release_receipt text)
RETURNS bigint LANGUAGE plpgsql VOLATILE PARALLEL UNSAFE SECURITY DEFINER
SET search_path = pg_catalog
AS $transfer$
DECLARE current_writer fugue_platform_ownership.writer%ROWTYPE;
BEGIN
    IF requested_lane IS NULL OR requested_lane NOT IN ('publication', 'offline-recovery') OR
       expected_epoch IS NULL OR expected_epoch < 1 OR expected_owner IS NULL OR next_owner IS NULL OR
       expected_owner NOT IN ('api', 'guardian') OR next_owner NOT IN ('api', 'guardian') OR
       expected_owner = next_owner OR release_receipt IS NULL OR release_receipt !~ '^sha256:[a-f0-9]{64}$' THEN
        RAISE EXCEPTION 'invalid platform writer transfer' USING ERRCODE = '22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'platform writer transfer requires a current transaction snapshot' USING ERRCODE = '55000';
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtextextended('fugue:platform-writer/v1:' || requested_lane, 0)) THEN
        RETURN NULL;
    END IF;
    SELECT * INTO current_writer FROM fugue_platform_ownership.writer WHERE lane = requested_lane FOR UPDATE;
    IF NOT FOUND OR current_writer.owner <> expected_owner OR current_writer.epoch <> expected_epoch THEN
        RETURN NULL;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = current_writer.api_login AND rolcanlogin AND NOT rolsuper AND NOT rolcreaterole AND NOT rolreplication AND NOT rolbypassrls)
       OR NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = current_writer.guardian_login AND rolcanlogin AND NOT rolsuper AND NOT rolcreaterole AND NOT rolreplication AND NOT rolbypassrls) THEN
        RAISE EXCEPTION 'platform writer login disappeared or gained privileges' USING ERRCODE = '55000';
    END IF;
    UPDATE fugue_platform_ownership.writer SET owner = next_owner, epoch = expected_epoch + 1 WHERE lane = requested_lane;
    INSERT INTO fugue_platform_ownership.writer_history(lane, epoch, previous_owner, owner, receipt)
        VALUES (requested_lane, expected_epoch + 1, expected_owner, next_owner, release_receipt);
    RETURN expected_epoch + 1;
END
$transfer$;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA fugue_platform_ownership FROM PUBLIC;
COMMIT;
