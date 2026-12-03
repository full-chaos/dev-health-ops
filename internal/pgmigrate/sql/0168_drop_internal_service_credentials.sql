-- Revision 0168 (down_revision 0167), written by hand.
-- Drops public.internal_service_credentials, the retired service credential table. No binary reads or writes it since the
-- verbs and store readers were retired, and the retired-name census (internal/cigates/retiredservicecred) keeps every
-- reference out of the tree. The audit tables internal_service_credential_audits and worker_operator_audits are kept,
-- with their credential_id values: only their foreign keys to the dropped table go.
--
-- The walk refuses on unexpected STRUCTURE only. Each audit table must hold exactly one foreign key to the table,
-- (credential_id) -> (id), found by its columns, never by its name; any other inbound foreign key refuses. Every object
-- that depends on the table, directly or through an object the table owns, must be one the table's own DDL made (its
-- row type, TOAST table, constraints and indexes) or one of those two keys, whatever the dependency type: anything else
-- (a view, a rule, a trigger, an owned sequence) refuses. It never refuses on data: the count of rows with revoked_at IS
-- NULL is a NOTICE, so a restore to a point before the retirement does not block the release. The three tables are
-- locked by name before any of them is resolved, so a rename that waited ahead of the lock cannot redirect the checks.
-- Only the two matched keys are dropped, and the DROP has no CASCADE. The walk is one transaction: a refusal changes
-- nothing.

DO $$
DECLARE
    target oid;
    credential_audits oid;
    operator_audits oid;
    audit_keys oid[];
    found_keys text;
    other_keys text;
    dependents text;
    unrevoked bigint;
    fk record;
BEGIN
    IF to_regclass('public.internal_service_credentials') IS NULL THEN
        RAISE NOTICE 'public.internal_service_credentials is already absent: nothing to drop';
        RETURN;
    END IF;

    LOCK TABLE public.internal_service_credentials, public.internal_service_credential_audits, public.worker_operator_audits
        IN ACCESS EXCLUSIVE MODE;
    target := to_regclass('public.internal_service_credentials')::oid;
    credential_audits := to_regclass('public.internal_service_credential_audits')::oid;
    operator_audits := to_regclass('public.worker_operator_audits')::oid;

    SELECT array_agg(c.oid ORDER BY c.oid)
        INTO audit_keys
        FROM pg_catalog.pg_constraint AS c
        WHERE c.contype = 'f' AND c.confrelid = target AND c.conrelid IN (credential_audits, operator_audits)
          AND c.conkey = ARRAY[(SELECT a.attnum FROM pg_catalog.pg_attribute AS a
                                WHERE a.attrelid = c.conrelid AND a.attname = 'credential_id' AND NOT a.attisdropped)]
          AND c.confkey = ARRAY[(SELECT a.attnum FROM pg_catalog.pg_attribute AS a
                                 WHERE a.attrelid = target AND a.attname = 'id' AND NOT a.attisdropped)];

    SELECT string_agg(format('%I on %s', c.conname, c.conrelid::regclass), ', ' ORDER BY c.conrelid::regclass::text, c.conname)
        INTO other_keys
        FROM pg_catalog.pg_constraint AS c
        WHERE c.contype = 'f' AND c.confrelid = target AND c.oid <> ALL (coalesce(audit_keys, '{}'));
    IF other_keys IS NOT NULL THEN
        RAISE EXCEPTION 'cannot drop public.internal_service_credentials: foreign key(s) other than the (credential_id) -> (id) key of each audit table: %', other_keys
            USING ERRCODE = 'dependent_objects_still_exist';
    END IF;

    IF (SELECT count(*) FROM pg_catalog.pg_constraint AS c WHERE c.oid = ANY (coalesce(audit_keys, '{}')) AND c.conrelid = credential_audits) <> 1
       OR (SELECT count(*) FROM pg_catalog.pg_constraint AS c WHERE c.oid = ANY (coalesce(audit_keys, '{}')) AND c.conrelid = operator_audits) <> 1 THEN
        SELECT string_agg(format('%I on %s', c.conname, c.conrelid::regclass), ', ' ORDER BY c.conrelid::regclass::text, c.conname)
            INTO found_keys
            FROM pg_catalog.pg_constraint AS c
            WHERE c.oid = ANY (coalesce(audit_keys, '{}'));
        RAISE EXCEPTION 'cannot drop public.internal_service_credentials: want exactly one (credential_id) -> (id) foreign key from each audit table, found: %', coalesce(found_keys, 'none')
            USING ERRCODE = 'dependent_objects_still_exist';
    END IF;

    WITH RECURSIVE
        rel AS (
            SELECT c.reltype, c.reltoastrelid, t.typarray
            FROM pg_catalog.pg_class AS c JOIN pg_catalog.pg_type AS t ON t.oid = c.reltype
            WHERE c.oid = target
        ),
        own_indexes AS (
            SELECT i.indexrelid, regexp_replace(pg_catalog.pg_get_indexdef(i.indexrelid), ' INDEX [^ ]+ ON ', ' INDEX ON ') AS def
            FROM pg_catalog.pg_index AS i
            WHERE i.indrelid = target
        ),
        expected_indexes (def, n) AS (
            VALUES ('CREATE UNIQUE INDEX ON public.internal_service_credentials USING btree (id)', 1),
                   ('CREATE UNIQUE INDEX ON public.internal_service_credentials USING btree (token_hash)', 2),
                   ('CREATE INDEX ON public.internal_service_credentials USING btree (service_name, revoked_at)', 1)
        ),
        accepted_indexes AS (
            SELECT o.indexrelid
            FROM (SELECT own_indexes.*, row_number() OVER (PARTITION BY def ORDER BY indexrelid) AS k FROM own_indexes) AS o
            JOIN expected_indexes AS e ON e.def = o.def AND o.k <= e.n
        ),
        own_constraints AS (
            SELECT c.oid,
                   c.contype::text || ':' || (SELECT string_agg(a.attname, ',' ORDER BY k.n)
                                        FROM unnest(c.conkey) WITH ORDINALITY AS k (attnum, n)
                                        JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.conrelid AND a.attnum = k.attnum)
                   || CASE WHEN c.contype = 'f' THEN
                          (SELECT format('->%I.%I(', n.nspname, r.relname)
                           FROM pg_catalog.pg_class AS r JOIN pg_catalog.pg_namespace AS n ON n.oid = r.relnamespace
                           WHERE r.oid = c.confrelid)
                          || (SELECT string_agg(a.attname, ',' ORDER BY k.n)
                              FROM unnest(c.confkey) WITH ORDINALITY AS k (attnum, n)
                              JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.confrelid AND a.attnum = k.attnum)
                          || ')'
                      ELSE '' END AS signature
            FROM pg_catalog.pg_constraint AS c
            WHERE c.conrelid = target
        ),
        accepted_constraints AS (
            SELECT o.oid
            FROM (SELECT own_constraints.*, row_number() OVER (PARTITION BY signature ORDER BY oid) AS k FROM own_constraints) AS o
            WHERE o.k = 1 AND o.signature IN (
                'p:id', 'u:token_hash', 'f:created_by_user_id->public.users(id)',
                'n:id', 'n:service_name', 'n:token_hash', 'n:token_prefix', 'n:scopes', 'n:created_at')
            UNION ALL
            SELECT unnest(audit_keys)
        ),
        walk (classid, objid, objsubid) AS (
            SELECT d.classid, d.objid, d.objsubid
            FROM pg_catalog.pg_depend AS d
            WHERE d.refclassid = 'pg_catalog.pg_class'::regclass AND d.refobjid = target
          UNION
            SELECT d.classid, d.objid, d.objsubid
            FROM pg_catalog.pg_depend AS d JOIN walk AS w ON d.refclassid = w.classid AND d.refobjid = w.objid
            WHERE NOT (w.classid = 'pg_catalog.pg_constraint'::regclass AND w.objid = ANY (audit_keys))
        )
    SELECT string_agg(DISTINCT pg_catalog.pg_describe_object(w.classid, w.objid, w.objsubid), '; ')
        INTO dependents
        FROM walk AS w, rel
        WHERE NOT (
            (w.classid = 'pg_catalog.pg_type'::regclass
                AND (w.objid IN (rel.reltype, rel.typarray)
                     OR w.objid IN (SELECT t.oid FROM pg_catalog.pg_type AS t WHERE t.typrelid = rel.reltoastrelid AND rel.reltoastrelid <> 0)))
            OR (w.classid = 'pg_catalog.pg_class'::regclass
                AND ((w.objid = rel.reltoastrelid AND rel.reltoastrelid <> 0)
                     OR w.objid IN (SELECT i.indexrelid FROM pg_catalog.pg_index AS i WHERE i.indrelid = rel.reltoastrelid AND rel.reltoastrelid <> 0)
                     OR w.objid IN (SELECT indexrelid FROM accepted_indexes)))
            OR (w.classid = 'pg_catalog.pg_constraint'::regclass AND w.objid IN (SELECT oid FROM accepted_constraints))
            OR (w.classid = 'pg_catalog.pg_trigger'::regclass
                AND w.objid IN (SELECT tg.oid FROM pg_catalog.pg_trigger AS tg
                                WHERE tg.tgisinternal AND tg.tgconstraint IN (SELECT oid FROM accepted_constraints)))
        );
    IF dependents IS NOT NULL THEN
        RAISE EXCEPTION 'cannot drop public.internal_service_credentials: other object(s) depend on it: %', dependents
            USING ERRCODE = 'dependent_objects_still_exist';
    END IF;

    SELECT count(*) INTO unrevoked FROM public.internal_service_credentials WHERE revoked_at IS NULL;
    RAISE NOTICE 'dropping public.internal_service_credentials with % row(s) where revoked_at IS NULL', unrevoked;

    FOR fk IN
        SELECT c.conrelid::regclass AS owner_table, c.conname
        FROM pg_catalog.pg_constraint AS c
        WHERE c.oid = ANY (audit_keys)
        ORDER BY c.conrelid::regclass::text, c.conname
    LOOP
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I', fk.owner_table, fk.conname);
    END LOOP;

END
$$;

DROP TABLE IF EXISTS public.internal_service_credentials;
