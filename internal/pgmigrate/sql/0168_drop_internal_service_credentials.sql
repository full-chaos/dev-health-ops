-- Revision 0168 (down_revision 0167), written by hand.
-- Drops public.internal_service_credentials, the retired service credential table. No binary reads or writes it since the
-- verbs and store readers were retired, and the retired-name census (internal/cigates/retiredservicecred) keeps every
-- reference out of the tree. The audit tables internal_service_credential_audits and worker_operator_audits are kept,
-- with their credential_id values: only their foreign keys to the dropped table go.
--
-- The walk refuses on unexpected STRUCTURE only: an inbound foreign key from any table but the two audit tables, or
-- another object that depends on the table (a view, a rule, a function body). It never refuses on data: the count of rows
-- with revoked_at IS NULL is a NOTICE, so a restore to a point before the retirement does not block the release.
-- The foreign keys are found by lookup, never by name. The DROP has no CASCADE, so anything the checks missed also
-- refuses. The walk is one transaction: a refusal changes nothing.

DO $$
DECLARE
    target oid := to_regclass('public.internal_service_credentials')::oid;
    audit_tables oid[] := array_remove(ARRAY[
        to_regclass('public.internal_service_credential_audits')::oid,
        to_regclass('public.worker_operator_audits')::oid], NULL);
    extra_keys text;
    dependents text;
    unrevoked bigint;
    fk record;
BEGIN
    IF target IS NULL THEN
        RAISE NOTICE 'public.internal_service_credentials is already absent: nothing to drop';
        RETURN;
    END IF;

    LOCK TABLE public.internal_service_credentials IN ACCESS EXCLUSIVE MODE;

    SELECT string_agg(format('%I on %s', c.conname, c.conrelid::regclass), ', ' ORDER BY c.conrelid::regclass::text, c.conname)
        INTO extra_keys
        FROM pg_catalog.pg_constraint AS c
        WHERE c.contype = 'f' AND c.confrelid = target AND c.conrelid <> ALL (audit_tables);
    IF extra_keys IS NOT NULL THEN
        RAISE EXCEPTION 'cannot drop public.internal_service_credentials: foreign key(s) from a table other than the two audit tables: %', extra_keys
            USING ERRCODE = 'dependent_objects_still_exist';
    END IF;

    SELECT string_agg(DISTINCT pg_catalog.pg_describe_object(d.classid, d.objid, d.objsubid), '; ')
        INTO dependents
        FROM pg_catalog.pg_depend AS d
        WHERE d.refclassid = 'pg_catalog.pg_class'::regclass AND d.refobjid = target
          AND d.deptype = 'n' AND d.classid <> 'pg_catalog.pg_constraint'::regclass;
    IF dependents IS NOT NULL THEN
        RAISE EXCEPTION 'cannot drop public.internal_service_credentials: other object(s) depend on it: %', dependents
            USING ERRCODE = 'dependent_objects_still_exist';
    END IF;

    SELECT count(*) INTO unrevoked FROM public.internal_service_credentials WHERE revoked_at IS NULL;
    RAISE NOTICE 'dropping public.internal_service_credentials with % row(s) where revoked_at IS NULL', unrevoked;

    FOR fk IN
        SELECT c.conrelid::regclass AS owner_table, c.conname
        FROM pg_catalog.pg_constraint AS c
        WHERE c.contype = 'f' AND c.confrelid = target
        ORDER BY c.conrelid::regclass::text, c.conname
    LOOP
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I', fk.owner_table, fk.conname);
    END LOOP;

END
$$;

DROP TABLE IF EXISTS public.internal_service_credentials;
