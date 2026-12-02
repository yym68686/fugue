-- Install after cursor.sql and app_observation.sql in the same transaction
-- with the same owner.
CREATE OR REPLACE FUNCTION fugue_automation_shadow.append_intent_v1(candidate jsonb)
RETURNS TABLE (intent jsonb, created boolean)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $body$
DECLARE
    previous public.fugue_automation_action_intents%ROWTYPE;
    rule jsonb := candidate->'rule_snapshot';
    evidence jsonb := candidate->'evidence';
    decision jsonb := candidate->'decision';
    scope jsonb := candidate->'scope';
    policy_id_in text := candidate->>'policy_id';
    generation_in bigint := (candidate->>'policy_generation')::bigint;
    rule_id_in text := candidate->>'rule_id';
    key_in text := candidate->>'idempotency_key';
    evidence_hash_in text := candidate->>'evidence_hash';
    expires_at_in timestamptz := (candidate->>'expires_at')::timestamptz;
    recorded_at timestamptz := clock_timestamp();
    stored jsonb;
BEGIN
    IF NOT fugue_automation_shadow.worker_write_allowed_v1() THEN
        RAISE EXCEPTION 'automation shadow worker does not own the write' USING ERRCODE = '55000';
    END IF;
    IF jsonb_typeof(candidate) IS DISTINCT FROM 'object' OR octet_length(candidate::text) > 262144
       OR candidate->>'mode' IS DISTINCT FROM 'shadow'
       OR candidate->>'source' IS DISTINCT FROM 'control_loop'
       OR candidate->>'status' IS DISTINCT FROM 'observed'
       OR candidate->'production_mutation_allowed' IS DISTINCT FROM 'false'::jsonb
       OR evidence->>'collected_by' IS DISTINCT FROM 'control_loop'
       OR evidence->'trusted' IS DISTINCT FROM 'true'::jsonb
       OR decision->'production_mutation_allowed' IS DISTINCT FROM 'false'::jsonb
       OR decision->'matched' IS DISTINCT FROM 'true'::jsonb
       OR decision->'would_action' IS DISTINCT FROM 'true'::jsonb
       OR decision->>'mode' IS DISTINCT FROM 'shadow'
       OR decision->>'policy_id' IS DISTINCT FROM policy_id_in
       OR decision->'policy_generation' IS DISTINCT FROM candidate->'policy_generation'
       OR decision->>'rule_id' IS DISTINCT FROM rule_id_in
       OR rule->>'id' IS DISTINCT FROM rule_id_in
       OR decision->'scope' IS DISTINCT FROM scope
       OR scope->>'type' IS DISTINCT FROM 'app'
       OR evidence_hash_in IS NULL OR evidence_hash_in !~ '^sha256:[0-9a-f]{64}$'
       OR decision->>'evidence_hash' IS DISTINCT FROM evidence_hash_in
       OR candidate->>'rollback_target' IS DISTINCT FROM ('app-spec:' || (evidence->>'app_revision'))
       OR key_in IS NULL OR key_in IS DISTINCT FROM ('sha256:' || encode(sha256(convert_to(
           policy_id_in || E'\n' || generation_in::text || E'\n' || rule_id_in || E'\n' ||
           (scope->>'type') || E'\n' || (scope->>'id') || E'\n' || evidence_hash_in, 'UTF8')), 'hex')) THEN
        RAISE EXCEPTION 'invalid observe-only automation intent' USING ERRCODE = '22023';
    END IF;

    SELECT i.* INTO previous FROM public.fugue_automation_action_intents AS i
        WHERE i.idempotency_key = key_in FOR SHARE;
    created := NOT FOUND;
    IF NOT created THEN
        IF previous.tenant_id IS DISTINCT FROM candidate->>'tenant_id'
           OR previous.project_id IS DISTINCT FROM candidate->>'project_id'
           OR previous.policy_id IS DISTINCT FROM policy_id_in OR previous.policy_generation IS DISTINCT FROM generation_in
           OR previous.rule_id IS DISTINCT FROM rule_id_in OR previous.scope_type IS DISTINCT FROM scope->>'type'
           OR previous.scope_id IS DISTINCT FROM scope->>'id' OR previous.source IS DISTINCT FROM 'control_loop'
           OR previous.rule_snapshot_json IS DISTINCT FROM rule OR previous.evidence_json IS DISTINCT FROM evidence
           OR (previous.decision_json - 'evaluated_at') IS DISTINCT FROM (decision - 'evaluated_at')
           OR previous.evidence_hash IS DISTINCT FROM evidence_hash_in
           OR previous.rollback_target IS DISTINCT FROM candidate->>'rollback_target' THEN
            RAISE EXCEPTION 'automation intent idempotency mismatch' USING ERRCODE = '23505';
        END IF;
    ELSE
        -- Lock the app first, as policy edits do. The next statement reads
        -- the projection after any preceding app update and invalidation.
        PERFORM FROM public.fugue_apps AS a
            WHERE a.id = scope->>'id' AND a.tenant_id = candidate->>'tenant_id'
              AND a.project_id = candidate->>'project_id'
            FOR SHARE;
        IF NOT FOUND OR NOT EXISTS (
            SELECT FROM fugue_automation_shadow.app_observations_v1 AS o
            WHERE o.app_id = scope->>'id' AND o.tenant_id = candidate->>'tenant_id'
              AND o.project_id = candidate->>'project_id' AND o.eligible
              AND o.revision = evidence->>'app_revision'
              AND o.readiness = evidence->>'app_readiness'
              AND o.observed_at = (evidence->>'app_readiness_observed_at')::timestamptz
        ) THEN
            RAISE EXCEPTION 'automation shadow app evidence changed' USING ERRCODE = '40001';
        END IF;
        -- SHARE conflicts with policy edits as well as deletes until we commit.
        PERFORM FROM public.fugue_automation_policies AS p
            WHERE p.id = policy_id_in AND p.generation = generation_in AND p.mode = 'shadow'
              AND p.owner_type = 'user' AND NOT p.managed
              AND p.tenant_id = candidate->>'tenant_id' AND p.project_id = candidate->>'project_id'
              AND p.scope_type = 'app' AND p.scope_id = scope->>'id'
              AND EXISTS (SELECT FROM jsonb_array_elements(p.rules_json) AS r(value) WHERE r.value = rule)
            FOR SHARE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'automation shadow policy changed' USING ERRCODE = '40001';
        END IF;
        IF expires_at_in IS NULL OR expires_at_in > recorded_at + interval '24 hours' THEN
            RAISE EXCEPTION 'automation shadow intent expiry is out of bounds' USING ERRCODE = '22023';
        END IF;
        IF expires_at_in <= recorded_at THEN
            RAISE EXCEPTION 'automation observation expired before its first commit' USING ERRCODE = 'FG001';
        END IF;
        INSERT INTO public.fugue_automation_action_intents (
            id, tenant_id, project_id, policy_id, policy_generation, rule_id, scope_type, scope_id,
            mode, source, status, rule_snapshot_json, evidence_json, decision_json, evidence_hash,
            idempotency_key, rollback_target, production_mutation_allowed, expires_at, created_at, updated_at
        ) VALUES (
            candidate->>'id', candidate->>'tenant_id', candidate->>'project_id', policy_id_in, generation_in,
            rule_id_in, 'app', scope->>'id', 'shadow', 'control_loop', 'observed', rule, evidence, decision,
            evidence_hash_in, key_in, candidate->>'rollback_target', false, expires_at_in, recorded_at, recorded_at
        ) RETURNING * INTO previous;
    END IF;

    stored := to_jsonb(previous) - ARRAY['scope_type', 'scope_id', 'rule_snapshot_json', 'evidence_json', 'decision_json'];
    intent := stored || jsonb_build_object('scope', jsonb_build_object('type', previous.scope_type, 'id', previous.scope_id),
        'rule_snapshot', previous.rule_snapshot_json, 'evidence', previous.evidence_json, 'decision', previous.decision_json);
    RETURN NEXT;
END
$body$;
REVOKE ALL ON FUNCTION fugue_automation_shadow.append_intent_v1(jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_automation_shadow.append_audited_intent_v1(candidate jsonb, observation_layer text)
RETURNS TABLE (intent jsonb, created boolean)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $body$
BEGIN
    IF observation_layer IS NULL OR observation_layer NOT IN ('app', 'edge', 'none') THEN
        RAISE EXCEPTION 'invalid automation observation layer' USING ERRCODE = '22023';
    END IF;
    SELECT r.intent, r.created INTO STRICT intent, created
    FROM fugue_automation_shadow.append_intent_v1(candidate) AS r;
    IF created THEN
        INSERT INTO public.fugue_audit_events (
            id, tenant_id, actor_type, actor_id, action, target_type, target_id, metadata_json, created_at
        ) VALUES (
            'audit_shadow_intent_' || (intent->>'id'), intent->>'tenant_id', 'system',
            'automation-shadow-control-loop', 'automation.policy.evaluate_control_loop', 'automation_policy',
            intent->>'policy_id', jsonb_build_object(
                'app_id', intent->'scope'->>'id', 'project_id', intent->>'project_id',
                'policy_generation', intent->>'policy_generation', 'rule_id', intent->>'rule_id',
                'mode', intent->>'mode', 'matched', 'true', 'would_action', 'true',
                'production_mutation_allowed', 'false',
                'matching_samples', intent->'decision'->>'matching_samples',
                'failure_domains', jsonb_array_length(COALESCE(intent->'decision'->'failure_domains', '[]'::jsonb))::text,
                'evidence_hash', intent->>'evidence_hash', 'source', intent->>'source',
                'observation_layer', observation_layer,
                'window_started_at', intent->'evidence'->>'window_started_at',
                'window_ended_at', intent->'evidence'->>'window_ended_at',
                'intent_id', intent->>'id', 'idempotency_key', intent->>'idempotency_key', 'intent_created', 'true'
            ), (intent->>'created_at')::timestamptz
        );
    END IF;
    RETURN NEXT;
END
$body$;
REVOKE ALL ON FUNCTION fugue_automation_shadow.append_audited_intent_v1(jsonb, text) FROM PUBLIC;
