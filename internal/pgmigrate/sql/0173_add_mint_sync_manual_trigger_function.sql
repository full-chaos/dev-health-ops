-- Revision 0173 (down_revision 0172), written by hand. CHAOS-10161.
-- mint_sync_manual_trigger becomes the one write path of sync_manual_triggers: synchandoff.Mint calls it for every
-- sync and backfill trigger, and a later revision of the role grants takes the direct INSERT away from the api and
-- coordinator roles. It runs with its owner's privileges and re-reads what it checks by id and organization, never
-- trusting the caller: the configuration and its sync job must belong to p_org_id (else DHS03), the trigger must name
-- a caller (else DHS02), and the source list must name no enabled source of the integration the configuration does
-- not select (else DHS01, DETAIL = the refused source ids, sorted, ", "-joined). The scope rule is
-- synchandoff.checkSelectedSources: a NULL list, a configuration pinned to one source, one that is not planner-managed,
-- one with no integration and pagerduty are not checked; ids are read as Go's uuid.Parse reads them (36 hex-and-hyphen
-- octets; 38 octets whose first is ASCII, the 36 after it, any last; 45 with a case-blind urn:uuid: prefix; 32 hex)
-- and an id Go would refuse is skipped. The occurrence is written once per occurrence_id (the primary key, the arbiter
-- Mint always used); a replay writes neither row and returns false. Neither table has row level security.
-- go-river-migrate grants EXECUTE to the api and coordinator roles (their postures' RequiredFunctions).
-- refuse_sync_manual_trigger only raises the refusal; nothing but the owner may execute it.

CREATE FUNCTION public.mint_sync_manual_trigger(
    p_org_id text,
    p_sync_config_id uuid,
    p_scheduled_job_id uuid,
    p_occurrence_id text,
    p_identity_version text,
    p_scheduled_for timestamp with time zone,
    p_mode text,
    p_since timestamp with time zone,
    p_before timestamp with time zone,
    p_source_ids text[],
    p_dataset_keys text[],
    p_triggered_by text,
    p_caller text
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    v_unselected pg_catalog.text;
BEGIN
    IF COALESCE(p_caller, '') OPERATOR(pg_catalog.=) '' THEN
        PERFORM public.refuse_sync_manual_trigger('DHS02', 'the trigger names no caller', '');
    END IF;
    IF NOT EXISTS (
        SELECT 1
        FROM public.sync_configurations AS config
        WHERE config.id OPERATOR(pg_catalog.=) p_sync_config_id
            AND config.org_id OPERATOR(pg_catalog.=) p_org_id
    ) OR NOT EXISTS (
        SELECT 1
        FROM public.scheduled_jobs AS job
        WHERE job.id OPERATOR(pg_catalog.=) p_scheduled_job_id
            AND job.org_id OPERATOR(pg_catalog.=) p_org_id
            AND job.sync_config_id OPERATOR(pg_catalog.=) p_sync_config_id
            AND job.job_type OPERATOR(pg_catalog.=) 'sync'
    ) THEN
        PERFORM public.refuse_sync_manual_trigger(
            'DHS03', 'the sync configuration or its sync job is not in the organization', '');
    END IF;
    SELECT pg_catalog.string_agg(
            source.id::pg_catalog.text, ', ' ORDER BY source.id::pg_catalog.text COLLATE pg_catalog."C")
    INTO v_unselected
    FROM public.sync_configurations AS config
    JOIN public.integration_sources AS source
        ON source.org_id OPERATOR(pg_catalog.=) config.org_id
        AND source.integration_id OPERATOR(pg_catalog.=) config.integration_id
    WHERE config.id OPERATOR(pg_catalog.=) p_sync_config_id
        AND config.org_id OPERATOR(pg_catalog.=) p_org_id
        AND p_source_ids IS NOT NULL
        AND config.source_id IS NULL
        AND config.planner_managed
        AND pg_catalog.lower(config.provider) OPERATOR(pg_catalog.<>) 'pagerduty'
        AND source.is_enabled
        AND COALESCE(source.metadata OPERATOR(pg_catalog.->>) 'planner_managed_sync_config_id', '')
            OPERATOR(pg_catalog.<>) config.id::pg_catalog.text
        AND source.id::pg_catalog.text OPERATOR(pg_catalog.=) ANY (
            SELECT candidate.core::pg_catalog.uuid::pg_catalog.text
            FROM (
                SELECT CASE
                    WHEN pg_catalog.octet_length(raw) OPERATOR(pg_catalog.=) 32 THEN raw
                    WHEN pg_catalog.octet_length(raw) OPERATOR(pg_catalog.=) 36 THEN raw
                    WHEN pg_catalog.octet_length(raw) OPERATOR(pg_catalog.=) 38
                        AND pg_catalog.octet_length(pg_catalog.substr(raw, 1, 1)) OPERATOR(pg_catalog.=) 1
                        THEN pg_catalog.substr(raw, 2, 36)
                    WHEN pg_catalog.octet_length(raw) OPERATOR(pg_catalog.=) 45
                        AND pg_catalog.lower(pg_catalog.substr(raw, 1, 9)) OPERATOR(pg_catalog.=) 'urn:uuid:'
                        THEN pg_catalog.substr(raw, 10)
                END AS core
                FROM pg_catalog.unnest(p_source_ids) AS raw
            ) AS candidate
            WHERE candidate.core OPERATOR(pg_catalog.~)
                '^([0-9A-Fa-f]{32}|[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12})$'
        );
    IF v_unselected IS NOT NULL THEN
        PERFORM public.refuse_sync_manual_trigger(
            'DHS01', 'the trigger names a source the sync configuration does not select', v_unselected);
    END IF;
    INSERT INTO public.scheduled_sync_occurrences
        (occurrence_id, identity_version, org_id, sync_config_id, scheduled_job_id, scheduled_for)
    VALUES (p_occurrence_id, p_identity_version, p_org_id, p_sync_config_id, p_scheduled_job_id, p_scheduled_for)
    ON CONFLICT ON CONSTRAINT pk_scheduled_sync_occurrences DO NOTHING;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    INSERT INTO public.sync_manual_triggers
        (occurrence_id, mode, since, before, source_ids, dataset_keys, triggered_by)
    VALUES (p_occurrence_id, p_mode, p_since, p_before, p_source_ids, p_dataset_keys, p_triggered_by);
    RETURN true;
END
$$;

REVOKE ALL ON FUNCTION public.mint_sync_manual_trigger(
    text, uuid, uuid, text, text, timestamp with time zone, text, timestamp with time zone, timestamp with time zone,
    text[], text[], text, text
) FROM PUBLIC;

CREATE FUNCTION public.refuse_sync_manual_trigger(p_code text, p_message text, p_detail text)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    RAISE EXCEPTION USING ERRCODE = p_code, MESSAGE = p_message, DETAIL = p_detail;
END
$$;

REVOKE ALL ON FUNCTION public.refuse_sync_manual_trigger(text, text, text) FROM PUBLIC;
