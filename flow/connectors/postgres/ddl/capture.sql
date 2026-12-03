-- PeerDB DDL capture, installed on a Postgres source when a mirror sets replicate_ddl.
--
-- Event triggers on ddl_command_end and sql_drop emit one transactional logical message
-- (prefix 'peerdb_ddl') per firing. The payload carries what was collected for the command
-- (pg_event_trigger_ddl_commands / pg_event_trigger_dropped_objects) together with the catalog
-- state of every affected table and type, read after the command ran. PeerDB keeps each
-- object's previous state on the destination and reconciles the destination against the new
-- one, so it never parses or replays SQL text; current_query() is sent only as a hint.
--
-- Messages are not authenticated: the source is trusted, and any role that calls
-- pg_logical_emit_message with the prefix 'peerdb_ddl' can inject DDL into the destination.
--
-- Nothing here is ordinary table data: the tables are UNLOGGED, so no publication (not even FOR
-- ALL TABLES) carries them, and they never reach standbys, WAL archives or backups. Postgres
-- empties them after a crash, and mirrors register again on their next pull.
--
-- One installation is shared by every mirror on the database. The whole script runs in one
-- transaction, under an advisory lock, and is idempotent. The installer substitutes
-- {{VERSION}}, {{MANAGED_BY}} and {{ROLES}}.

SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtext('_peerdb_ddl_install'));

CREATE SCHEMA IF NOT EXISTS _peerdb_ddl;
REVOKE ALL ON SCHEMA _peerdb_ddl FROM PUBLIC;

-- Mirrors using this installation; the last one to unregister removes it. After a crash it is
-- empty until mirrors register again, and an empty registry never removes anything.
CREATE UNLOGGED TABLE IF NOT EXISTS _peerdb_ddl.mirrors (
  flow_job_name text PRIMARY KEY,
  registered_at timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON TABLE _peerdb_ddl.mirrors FROM PUBLIC;

-- The last transaction that captured DDL on each object. Writing a row here is what makes a
-- REPEATABLE READ or SERIALIZABLE transaction fail with a serialization error, rather than
-- describe the object from a stale snapshot, when DDL on it committed after its snapshot.
CREATE UNLOGGED TABLE IF NOT EXISTS _peerdb_ddl.last_ddl (
  classid oid NOT NULL,
  objid oid NOT NULL,
  xid xid8 NOT NULL,
  PRIMARY KEY (classid, objid)
);
REVOKE ALL ON TABLE _peerdb_ddl.last_ddl FROM PUBLIC;

CREATE OR REPLACE FUNCTION _peerdb_ddl.capture_version() RETURNS int
LANGUAGE sql IMMUTABLE AS $$ SELECT {{VERSION}} $$;

-- 'peerdb' when PeerDB installed capture (it upgrades and removes it), 'user' when a superuser
-- ran the script for a PeerDB user that is not one (PeerDB then never changes or removes it)
CREATE OR REPLACE FUNCTION _peerdb_ddl.managed_by() RETURNS text
LANGUAGE sql IMMUTABLE AS $$ SELECT '{{MANAGED_BY}}'::text $$;

-- PeerDB's roles: only their sessions may set peerdb.skip_ddl_capture
CREATE OR REPLACE FUNCTION _peerdb_ddl.peerdb_roles() RETURNS text[]
LANGUAGE sql IMMUTABLE AS $$ SELECT {{ROLES}}::text[] $$;

CREATE OR REPLACE FUNCTION _peerdb_ddl.is_user_schema(nsp text) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
  SELECT nsp IS NOT NULL AND nsp NOT IN ('pg_catalog', 'information_schema', 'pg_toast', '_peerdb_ddl')
     AND nsp NOT LIKE 'pg\_temp%' AND nsp NOT LIKE 'pg\_toast\_temp%'
$$;

-- Message content is the payload's JSON text. A payload over 32 MB (a statement touching very many objects, say) is replaced by a capture
-- error: PeerDB stops applying DDL for the mirror and pages, and the tables need a resync.
CREATE OR REPLACE FUNCTION _peerdb_ddl.emit(payload jsonb) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  p text := payload::text;
BEGIN
  IF octet_length(p) > 32 * 1024 * 1024 THEN
    p := jsonb_build_object('v', payload->'v', 'event', payload->'event', 'tag', payload->'tag',
      'error', format('the captured DDL message is %s bytes, over the 32 MB limit', octet_length(p)),
      'sqlstate', '54000', 'query', left(payload->>'query', 16384))::text;
  END IF;
  PERFORM pg_logical_emit_message(true, 'peerdb_ddl', p);
  -- A message's LSN is where its record ends, which is where the next record starts. When the
  -- DDL ran in a subtransaction (a SAVEPOINT, an EXCEPTION block), the next change of another
  -- subtransaction could tie with it, and decoding may return that change first. This record
  -- takes the tie instead.
  PERFORM pg_logical_emit_message(true, 'peerdb_ddl_pad', '');
END;
$$;
REVOKE ALL ON FUNCTION _peerdb_ddl.emit(jsonb) FROM PUBLIC;

-- Table rewrites are recorded for the statement's ddl_command_end: rows a rewrite recomputes
-- (volatile defaults, USING expressions, new identity columns) are not decoded, so the
-- destination cannot always reproduce them.
CREATE OR REPLACE FUNCTION _peerdb_ddl.note_rewrite() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  PERFORM set_config('peerdb.ddl_rewrites',
    (COALESCE(NULLIF(current_setting('peerdb.ddl_rewrites', true), ''), '{}')::jsonb
      || jsonb_build_object(pg_event_trigger_table_rewrite_oid()::text, pg_event_trigger_table_rewrite_reason())
    )::text, true);
EXCEPTION WHEN OTHERS THEN
  NULL; -- the table is still described by ddl_command_end, only without the rewrite flag
END;
$$;

-- Name of an object as written in SQL, schema-qualified.
CREATE OR REPLACE FUNCTION _peerdb_ddl.qname(nsp oid, name name) RETURNS text
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT quote_ident(n.nspname) || '.' || quote_ident(name) FROM pg_namespace n WHERE n.oid = nsp
$$;

-- State of a user-defined type: enum, composite, domain, range. NULL for built-ins and arrays
-- of built-ins; for arrays the element type is described.
CREATE OR REPLACE FUNCTION _peerdb_ddl.type_state(type_oid oid) RETURNS jsonb
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT jsonb_build_object(
    'oid', t.oid,
    'schema', n.nspname,
    'name', t.typname,
    'qname', _peerdb_ddl.qname(t.typnamespace, t.typname),
    'typtype', t.typtype,
    -- a label keeps its oid when renamed, so renames and additions can be told apart
    'enum_labels', CASE WHEN t.typtype = 'e' THEN (
      SELECT jsonb_agg(jsonb_build_object('oid', e.oid, 'label', e.enumlabel) ORDER BY e.enumsortorder)
      FROM pg_enum e WHERE e.enumtypid = t.oid) END,
    'attributes', CASE WHEN t.typtype = 'c' THEN (
      SELECT jsonb_agg(jsonb_build_object(
        'attnum', a.attnum, 'name', a.attname, 'type', format_type(a.atttypid, a.atttypmod),
        'type_oid', a.atttypid) ORDER BY a.attnum)
      FROM pg_attribute a WHERE a.attrelid = t.typrelid AND a.attnum > 0 AND NOT a.attisdropped) END,
    'base_type', CASE WHEN t.typtype = 'd' THEN format_type(t.typbasetype, t.typtypmod) END,
    'base_type_oid', CASE WHEN t.typtype = 'd' THEN t.typbasetype END,
    'not_null', t.typnotnull,
    'default', t.typdefault,
    'constraints', CASE WHEN t.typtype = 'd' THEN (
      SELECT jsonb_agg(jsonb_build_object(
        'name', c.conname, 'def', pg_get_constraintdef(c.oid), 'validated', c.convalidated)
        ORDER BY c.conname)
      FROM pg_constraint c WHERE c.contypid = t.oid AND c.contype = 'c') END,
    'range_subtype', CASE WHEN t.typtype = 'r' THEN (
      SELECT format_type(r.rngsubtype, NULL) FROM pg_range r WHERE r.rngtypid = t.oid) END,
    'comment', obj_description(t.oid, 'pg_type'),
    'owner', pg_get_userbyid(t.typowner)
  )
  FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
  WHERE t.oid = (SELECT CASE WHEN et.typelem <> 0 AND et.typlen = -1 AND et.typcategory = 'A'
                             THEN et.typelem ELSE et.oid END
                 FROM pg_type et WHERE et.oid = type_oid)
    AND n.nspname NOT IN ('pg_catalog', 'information_schema')
    AND t.typtype IN ('e', 'c', 'd', 'r')
    AND (t.typtype <> 'c' OR (SELECT relkind FROM pg_class WHERE oid = t.typrelid) = 'c')
$$;

CREATE OR REPLACE FUNCTION _peerdb_ddl.function_state(func_oid oid) RETURNS jsonb
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT jsonb_build_object(
    'oid', p.oid,
    'schema', n.nspname,
    'name', p.proname,
    'identity', p.oid::regprocedure::text,
    'kind', p.prokind,
    'def', CASE WHEN p.prokind IN ('f', 'p') THEN pg_get_functiondef(p.oid) END,
    'comment', obj_description(p.oid, 'pg_proc'),
    'owner', pg_get_userbyid(p.proowner)
  )
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
  WHERE p.oid = func_oid AND n.nspname NOT IN ('pg_catalog', 'information_schema')
$$;

CREATE OR REPLACE FUNCTION _peerdb_ddl.sequence_state(seq_oid oid) RETURNS jsonb
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT jsonb_build_object(
    'oid', c.oid,
    'schema', n.nspname,
    'name', c.relname,
    'qname', _peerdb_ddl.qname(c.relnamespace, c.relname),
    'type', format_type(s.seqtypid, NULL),
    'start', s.seqstart, 'increment', s.seqincrement, 'min', s.seqmin, 'max', s.seqmax,
    'cache', s.seqcache, 'cycle', s.seqcycle,
    'owned_by', (SELECT jsonb_build_object('table_oid', d.refobjid, 'attnum', d.refobjsubid)
                 FROM pg_depend d
                 WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid
                   AND d.refclassid = 'pg_class'::regclass AND d.deptype IN ('a', 'i') LIMIT 1),
    'identity', EXISTS (SELECT 1 FROM pg_depend d
                        WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'i')
  )
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_sequence s ON s.seqrelid = c.oid
  WHERE c.oid = seq_oid
$$;

-- Everything a destination needs to reproduce a table, view or materialized view, read from the
-- catalog as it is now. Column identity is attnum, which survives renames; table identity is the
-- oid, which survives renames and SET SCHEMA.
CREATE OR REPLACE FUNCTION _peerdb_ddl.table_state(rel_oid oid) RETURNS jsonb
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT jsonb_build_object(
    'oid', c.oid,
    'schema', n.nspname,
    'name', c.relname,
    'qname', _peerdb_ddl.qname(c.relnamespace, c.relname),
    'relkind', c.relkind,
    'persistence', c.relpersistence,
    'replica_identity', c.relreplident,
    'rls', c.relrowsecurity,
    'rls_forced', c.relforcerowsecurity,
    'reloptions', to_jsonb(c.reloptions),
    'partition_key', CASE WHEN c.relkind = 'p' THEN pg_get_partkeydef(c.oid) END,
    'partition_bound', CASE WHEN c.relispartition THEN pg_get_expr(c.relpartbound, c.oid) END,
    'parents', (SELECT jsonb_agg(jsonb_build_object('oid', i.inhparent,
                  'qname', (SELECT _peerdb_ddl.qname(pc.relnamespace, pc.relname) FROM pg_class pc WHERE pc.oid = i.inhparent))
                  ORDER BY i.inhseqno)
                FROM pg_inherits i WHERE i.inhrelid = c.oid),
    'view_def', CASE WHEN c.relkind IN ('v', 'm') THEN pg_get_viewdef(c.oid) END,
    'comment', obj_description(c.oid, 'pg_class'),
    'owner', pg_get_userbyid(c.relowner),
    'acl', to_jsonb(c.relacl::text[]),
    'columns', COALESCE((SELECT jsonb_agg(jsonb_build_object(
        'attnum', a.attnum,
        'name', a.attname,
        'type', format_type(a.atttypid, a.atttypmod),
        'type_oid', a.atttypid,
        'not_null', a.attnotnull,
        'default', CASE WHEN a.attgenerated = '' THEN pg_get_expr(ad.adbin, ad.adrelid) END,
        -- whether the default calls only immutable functions, so the destination computes the
        -- same values for rows that existed before the column did
        'default_immutable', NOT EXISTS (SELECT 1 FROM pg_depend d JOIN pg_proc p ON p.oid = d.refobjid
                               WHERE d.classid = 'pg_attrdef'::regclass AND d.objid = ad.oid
                                 AND d.refclassid = 'pg_proc'::regclass AND p.provolatile <> 'i'),
        -- the value rows from before ADD COLUMN read (a fast default), as text
        'missing_value', CASE WHEN a.atthasmissing THEN to_json(a.attmissingval)->>0 END,
        'generated', CASE WHEN a.attgenerated <> '' THEN pg_get_expr(ad.adbin, ad.adrelid) END,
        'generated_kind', NULLIF(a.attgenerated, ''),
        'identity', NULLIF(a.attidentity, ''),
        'collation', CASE WHEN a.attcollation <> 0 AND a.attcollation <> t.typcollation
                          THEN (SELECT _peerdb_ddl.qname(co.collnamespace, co.collname)
                                FROM pg_collation co WHERE co.oid = a.attcollation) END,
        'storage', CASE WHEN a.attstorage <> t.typstorage THEN a.attstorage END,
        'compression', NULLIF(a.attcompression, ''),
        'statistics', CASE WHEN a.attstattarget >= 0 THEN a.attstattarget END,
        'is_local', a.attislocal,
        'comment', col_description(c.oid, a.attnum)
      ) ORDER BY a.attnum)
      FROM pg_attribute a
      JOIN pg_type t ON t.oid = a.atttypid
      LEFT JOIN pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
      WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped), '[]'::jsonb),
    'constraints', COALESCE((SELECT jsonb_agg(jsonb_build_object(
        'oid', co.oid,
        'name', co.conname,
        'type', co.contype,
        'def', pg_get_constraintdef(co.oid),
        'validated', co.convalidated,
        'deferrable', co.condeferrable,
        'deferred', co.condeferred,
        'index_oid', NULLIF(co.conindid, 0),
        'is_local', co.conislocal,
        'inherited_from', NULLIF(co.conparentid, 0),
        'comment', obj_description(co.oid, 'pg_constraint')
      ) ORDER BY co.conname)
      FROM pg_constraint co WHERE co.conrelid = c.oid AND co.contype <> 'n'), '[]'::jsonb),
    'indexes', COALESCE((SELECT jsonb_agg(jsonb_build_object(
        'oid', ic.oid,
        'name', ic.relname,
        'def', pg_get_indexdef(ic.oid),
        -- the part of the definition after "ON <table> USING ", so the consumer can rebuild the
        -- statement for a differently named destination table without parsing
        'using', (SELECT CASE WHEN starts_with(d.def, d.prefix) THEN substr(d.def, length(d.prefix) + 1) END
                  FROM (SELECT pg_get_indexdef(ic.oid) AS def,
                               'CREATE ' || CASE WHEN x.indisunique THEN 'UNIQUE ' ELSE '' END || 'INDEX '
                               || quote_ident(ic.relname) || ' ON '
                               || CASE WHEN c.relkind = 'p' THEN 'ONLY ' ELSE '' END
                               || _peerdb_ddl.qname(c.relnamespace, c.relname) || ' USING ' AS prefix) d),
        'unique', x.indisunique,
        'primary', x.indisprimary,
        -- key columns that are plain columns, in key order (expressions are left out)
        'key_columns', (SELECT jsonb_agg(a.attname ORDER BY k.ord)
                        FROM unnest(x.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
                        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
                        WHERE k.ord <= x.indnkeyatts),
        'valid', x.indisvalid,
        'replica_identity', x.indisreplident,
        'constraint_oid', (SELECT co.oid FROM pg_constraint co WHERE co.conindid = ic.oid AND co.conrelid = c.oid
                             AND co.contype IN ('p', 'u', 'x') LIMIT 1),
        'parent_index_oid', (SELECT i.inhparent FROM pg_inherits i WHERE i.inhrelid = ic.oid),
        'comment', obj_description(ic.oid, 'pg_class')
      ) ORDER BY ic.relname)
      FROM pg_index x JOIN pg_class ic ON ic.oid = x.indexrelid WHERE x.indrelid = c.oid), '[]'::jsonb),
    'triggers', COALESCE((SELECT jsonb_agg(jsonb_build_object(
        'oid', tg.oid,
        'name', tg.tgname,
        'def', pg_get_triggerdef(tg.oid),
        'enabled', tg.tgenabled,
        'function_oid', tg.tgfoid,
        'inherited_from', NULLIF(tg.tgparentid, 0)
      ) ORDER BY tg.tgname)
      FROM pg_trigger tg WHERE tg.tgrelid = c.oid AND NOT tg.tgisinternal), '[]'::jsonb),
    'policies', COALESCE((SELECT jsonb_agg(jsonb_build_object(
        'oid', p.oid,
        'name', p.polname,
        'cmd', p.polcmd,
        'permissive', p.polpermissive,
        'roles', (SELECT jsonb_agg(CASE WHEN r = 0 THEN 'public' ELSE pg_get_userbyid(r)::text END) FROM unnest(p.polroles) r),
        'using', pg_get_expr(p.polqual, p.polrelid),
        'with_check', pg_get_expr(p.polwithcheck, p.polrelid)
      ) ORDER BY p.polname)
      FROM pg_policy p WHERE p.polrelid = c.oid), '[]'::jsonb),
    -- user-defined objects this relation depends on, so the destination can create them first
    'depends_on', jsonb_build_object(
      'types', COALESCE((SELECT jsonb_agg(DISTINCT ts) FROM (
          SELECT _peerdb_ddl.type_state(a.atttypid) AS ts FROM pg_attribute a
          WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped) s WHERE ts IS NOT NULL), '[]'::jsonb),
      'functions', COALESCE((SELECT jsonb_agg(DISTINCT fs) FROM (
          SELECT _peerdb_ddl.function_state(d.refobjid) AS fs
          FROM pg_depend d
          WHERE d.refclassid = 'pg_proc'::regclass AND (
            (d.classid = 'pg_attrdef'::regclass AND d.objid IN (SELECT oid FROM pg_attrdef WHERE adrelid = c.oid)) OR
            (d.classid = 'pg_constraint'::regclass AND d.objid IN (SELECT oid FROM pg_constraint WHERE conrelid = c.oid)) OR
            (d.classid = 'pg_class'::regclass AND d.objid IN (SELECT indexrelid FROM pg_index WHERE indrelid = c.oid)) OR
            (d.classid = 'pg_trigger'::regclass AND d.objid IN (SELECT oid FROM pg_trigger WHERE tgrelid = c.oid AND NOT tgisinternal)) OR
            (d.classid = 'pg_policy'::regclass AND d.objid IN (SELECT oid FROM pg_policy WHERE polrelid = c.oid)) OR
            (d.classid = 'pg_rewrite'::regclass AND d.objid IN (SELECT oid FROM pg_rewrite WHERE ev_class = c.oid))
          )) s WHERE fs IS NOT NULL), '[]'::jsonb),
      'sequences', COALESCE((SELECT jsonb_agg(DISTINCT ss) FROM (
          SELECT _peerdb_ddl.sequence_state(d.refobjid) AS ss
          FROM pg_depend d
          WHERE d.classid = 'pg_attrdef'::regclass AND d.refclassid = 'pg_class'::regclass
            AND d.objid IN (SELECT oid FROM pg_attrdef WHERE adrelid = c.oid)
            AND (SELECT relkind FROM pg_class WHERE oid = d.refobjid) = 'S'
          UNION
          SELECT _peerdb_ddl.sequence_state(d.objid)
          FROM pg_depend d
          WHERE d.classid = 'pg_class'::regclass AND d.refclassid = 'pg_class'::regclass AND d.refobjid = c.oid
            AND d.deptype IN ('a', 'i') AND (SELECT relkind FROM pg_class WHERE oid = d.objid) = 'S'
          ) s WHERE ss IS NOT NULL), '[]'::jsonb),
      'relations', COALESCE((SELECT jsonb_agg(DISTINCT jsonb_build_object('oid', rc.oid,
            'qname', _peerdb_ddl.qname(rc.relnamespace, rc.relname)))
          FROM pg_depend d JOIN pg_rewrite rw ON d.classid = 'pg_rewrite'::regclass AND d.objid = rw.oid
          JOIN pg_class rc ON rc.oid = d.refobjid AND d.refclassid = 'pg_class'::regclass
          WHERE rw.ev_class = c.oid AND rc.oid <> c.oid), '[]'::jsonb),
      -- extensions owning a type, operator class or function the table's columns, indexes,
      -- constraints, defaults or triggers use (e.g. btree_gist for an exclusion constraint)
      'extensions', COALESCE((SELECT jsonb_agg(DISTINCT x.extname)
          FROM pg_depend d
          JOIN pg_depend de ON de.classid = d.refclassid AND de.objid = d.refobjid
                           AND de.deptype = 'e' AND de.refclassid = 'pg_extension'::regclass
          JOIN pg_extension x ON x.oid = de.refobjid
          WHERE (d.classid = 'pg_class'::regclass AND d.objid = c.oid)
             OR (d.classid = 'pg_class'::regclass AND d.objid IN (SELECT indexrelid FROM pg_index WHERE indrelid = c.oid))
             OR (d.classid = 'pg_constraint'::regclass AND d.objid IN (SELECT oid FROM pg_constraint WHERE conrelid = c.oid))
             OR (d.classid = 'pg_attrdef'::regclass AND d.objid IN (SELECT oid FROM pg_attrdef WHERE adrelid = c.oid))
             OR (d.classid = 'pg_trigger'::regclass AND d.objid IN (SELECT oid FROM pg_trigger WHERE tgrelid = c.oid))), '[]'::jsonb)
    )
  )
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE c.oid = rel_oid AND c.relkind IN ('r', 'p', 'f', 'v', 'm') AND c.relpersistence <> 't'
$$;

-- The relation, if any, that a collected or dropped object belongs to.
CREATE OR REPLACE FUNCTION _peerdb_ddl.owning_relation(cls oid, obj oid) RETURNS oid
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT CASE cls
    WHEN 'pg_class'::regclass THEN (
      SELECT CASE WHEN c.relkind IN ('i', 'I') THEN (SELECT indrelid FROM pg_index WHERE indexrelid = c.oid)
                  WHEN c.relkind IN ('r', 'p', 'f', 'v', 'm') THEN c.oid END
      FROM pg_class c WHERE c.oid = obj)
    WHEN 'pg_constraint'::regclass THEN (SELECT NULLIF(conrelid, 0) FROM pg_constraint WHERE oid = obj)
    WHEN 'pg_trigger'::regclass THEN (SELECT tgrelid FROM pg_trigger WHERE oid = obj)
    WHEN 'pg_policy'::regclass THEN (SELECT polrelid FROM pg_policy WHERE oid = obj)
    WHEN 'pg_rewrite'::regclass THEN (SELECT ev_class FROM pg_rewrite WHERE oid = obj)
    WHEN 'pg_attrdef'::regclass THEN (SELECT adrelid FROM pg_attrdef WHERE oid = obj)
    WHEN 'pg_type'::regclass THEN (
      SELECT c.oid FROM pg_type t JOIN pg_class c ON c.oid = t.typrelid AND c.relkind <> 'c' WHERE t.oid = obj)
  END
$$;

-- Serializes DDL on one object in commit order, and fails a REPEATABLE READ or SERIALIZABLE
-- transaction that would describe the object from a snapshot taken before DDL on it committed.
-- The caller then reads the object's state in a later statement, after the lock is granted.
-- Whether a table state lists a column, index, constraint, trigger or policy twice. In
-- REPEATABLE READ or SERIALIZABLE, a catalog row that this transaction changed after another
-- transaction changed it (committed after the snapshot) is seen in both versions.
CREATE OR REPLACE FUNCTION _peerdb_ddl.has_duplicates(state jsonb) RETURNS boolean
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT EXISTS (SELECT FROM jsonb_array_elements(state->'columns') x GROUP BY x->'attnum' HAVING count(*) > 1)
      OR EXISTS (SELECT FROM jsonb_array_elements(state->'indexes') x GROUP BY x->'oid' HAVING count(*) > 1)
      OR EXISTS (SELECT FROM jsonb_array_elements(state->'constraints') x GROUP BY x->'oid' HAVING count(*) > 1)
      OR EXISTS (SELECT FROM jsonb_array_elements(state->'triggers') x GROUP BY x->'name' HAVING count(*) > 1)
      OR EXISTS (SELECT FROM jsonb_array_elements(state->'policies') x GROUP BY x->'name' HAVING count(*) > 1)
$$;

CREATE OR REPLACE FUNCTION _peerdb_ddl.lock_object(cls regclass, obj oid) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended('peerdb_ddl:' || cls::oid || ':' || obj, 0));
  INSERT INTO _peerdb_ddl.last_ddl (classid, objid, xid) VALUES (cls, obj, pg_current_xact_id())
  ON CONFLICT (classid, objid) DO UPDATE SET xid = EXCLUDED.xid;
END;
$$;
REVOKE ALL ON FUNCTION _peerdb_ddl.lock_object(regclass, oid) FROM PUBLIC;

-- The state PeerDB starts from for a mirror: its tables and every user-defined type (so a
-- type no mirrored table uses yet is known when one starts to). Called right after the
-- replication slot is created, and when tables are added to the mirror.
CREATE OR REPLACE FUNCTION _peerdb_ddl.baseline(rels oid[]) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  PERFORM _peerdb_ddl.emit(jsonb_build_object(
    'v', _peerdb_ddl.capture_version(),
    'event', 'baseline',
    'tag', 'BASELINE',
    'commands', '[]'::jsonb,
    'dropped', '[]'::jsonb,
    'tables', COALESCE((SELECT jsonb_agg(jsonb_build_object('oid', r, 'post', _peerdb_ddl.table_state(r)) ORDER BY r)
                        FROM unnest(rels) r WHERE _peerdb_ddl.table_state(r) IS NOT NULL), '[]'::jsonb),
    'types', COALESCE((SELECT jsonb_agg(jsonb_build_object('oid', t.oid, 'post', _peerdb_ddl.type_state(t.oid)) ORDER BY t.oid)
                       FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
                       WHERE _peerdb_ddl.is_user_schema(n.nspname) AND t.typtype IN ('e', 'c', 'd', 'r')
                         AND _peerdb_ddl.type_state(t.oid) IS NOT NULL), '[]'::jsonb),
    'functions', '[]'::jsonb,
    'sequences', '[]'::jsonb,
    'search_path', '',
    'query', ''
  ));
END;
$$;

CREATE OR REPLACE FUNCTION _peerdb_ddl.capture() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  commands jsonb;
  dropped jsonb;
  rels oid[];
  typs oid[];
  dropped_objs jsonb;
  tables jsonb := '[]';
  types jsonb := '[]';
  obj oid;
  post jsonb;
  msg jsonb;
  rewrites jsonb;
  -- plain CREATE INDEX takes a lock that does not conflict with itself; it is not serialized,
  -- and PeerDB applies only the index it reports
  index_only boolean := TG_TAG = 'CREATE INDEX';
  -- GRANT and REVOKE do not say which objects they changed; PeerDB re-reads its tables' ACLs
  acl_refresh boolean := TG_EVENT = 'ddl_command_end' AND TG_TAG IN ('GRANT', 'REVOKE', 'DROP OWNED');
  -- In REPEATABLE READ and SERIALIZABLE the catalog is read from the transaction's snapshot.
  -- lock_object fails the statement when serialized DDL on the object committed after it, but
  -- CREATE INDEX, DROP INDEX and GRANT/REVOKE are not serialized: such a message may miss their
  -- changes, and PeerDB takes only the message's own index changes from it.
  snapshot boolean := current_setting('transaction_isolation') <> 'read committed';
BEGIN
  -- PeerDB sets this while it applies replicated DDL, so a database that is both a destination
  -- and a source does not capture the same change again. Only PeerDB's roles may use it.
  IF current_setting('peerdb.skip_ddl_capture', true) = 'on' AND session_user::text = ANY (_peerdb_ddl.peerdb_roles()) THEN
    RETURN;
  END IF;

  -- Nothing outside this block may raise, or the user's DDL would fail.
  BEGIN
    rewrites := COALESCE(NULLIF(current_setting('peerdb.ddl_rewrites', true), ''), '{}')::jsonb;
    IF TG_EVENT = 'ddl_command_end' THEN
      SELECT jsonb_agg(jsonb_build_object(
               'classid', cmd.classid::regclass::text,
               'objid', cmd.objid,
               'objsubid', cmd.objsubid,
               'command_tag', cmd.command_tag,
               'object_type', cmd.object_type,
               'schema', cmd.schema_name,
               'identity', cmd.object_identity,
               'owning_relation', _peerdb_ddl.owning_relation(cmd.classid, cmd.objid)
             ) ORDER BY cmd.ord),
             array_agg(_peerdb_ddl.owning_relation(cmd.classid, cmd.objid)),
             array_agg(CASE WHEN cmd.classid = 'pg_type'::regclass THEN cmd.objid
                            WHEN cmd.classid = 'pg_constraint'::regclass
                              THEN (SELECT NULLIF(contypid, 0) FROM pg_constraint WHERE oid = cmd.objid)
                            -- ALTER TYPE on a composite type reports the type's pg_class row
                            WHEN cmd.classid = 'pg_class'::regclass
                              THEN (SELECT reltype FROM pg_class WHERE oid = cmd.objid AND relkind = 'c') END)
        INTO commands, rels, typs
      FROM pg_event_trigger_ddl_commands() WITH ORDINALITY AS cmd(classid, objid, objsubid, command_tag,
             object_type, schema_name, object_identity, in_extension, command, ord)
      WHERE NOT cmd.in_extension
        AND (cmd.schema_name IS NULL OR _peerdb_ddl.is_user_schema(cmd.schema_name));
      IF commands IS NULL THEN
        RETURN;
      END IF;
      IF acl_refresh THEN
        rels := '{}';
      END IF;
    ELSIF TG_EVENT = 'sql_drop' THEN
      SELECT jsonb_agg(jsonb_build_object(
               'classid', d.classid::regclass::text,
               'objid', d.objid,
               'objsubid', d.objsubid,
               'original', d.original,
               'normal', d.normal,
               'object_type', d.object_type,
               'schema', d.schema_name,
               'name', d.object_name,
               'identity', d.object_identity,
               'address_names', to_jsonb(d.address_names),
               'address_args', to_jsonb(d.address_args)
             ) ORDER BY d.ord),
             -- A dropped column, column default, constraint, trigger, policy or rule leaves its
             -- table behind, which must then be described as it is now. Their catalog rows are
             -- gone, but address_names still names the table. (A dropped index is found by
             -- PeerDB in the table state it keeps.)
             array_agg(CASE
                 WHEN d.classid = 'pg_class'::regclass AND d.objsubid > 0 THEN d.objid
                 WHEN d.object_type IN ('table constraint', 'trigger', 'policy', 'rule', 'default value')
                      AND cardinality(d.address_names) = 3
                   THEN to_regclass(quote_ident(d.address_names[1]) || '.' || quote_ident(d.address_names[2]))::oid
               END),
             -- relations and types that are gone
             jsonb_agg(jsonb_build_object('classid', d.classid::regclass::text, 'oid', d.objid))
               FILTER (WHERE d.objsubid = 0 AND (d.classid = 'pg_type'::regclass
                       OR (d.classid = 'pg_class'::regclass
                           AND d.object_type IN ('table', 'view', 'materialized view', 'foreign table'))))
        INTO dropped, rels, dropped_objs
      FROM pg_event_trigger_dropped_objects() WITH ORDINALITY AS d(classid, objid, objsubid, original, normal,
             is_temporary, object_type, schema_name, object_name, object_identity, address_names, address_args, ord)
      WHERE NOT d.is_temporary
        AND (d.schema_name IS NULL OR _peerdb_ddl.is_user_schema(d.schema_name))
        AND d.object_type NOT IN ('toast table', 'toast table column');
      IF dropped IS NULL THEN
        RETURN;
      END IF;
    ELSE
      RETURN;
    END IF;

    -- Describe each affected relation and type as it is now, after locking it (in oid order,
    -- so DDL on several objects cannot deadlock on these locks), in a statement that starts
    -- after the lock is granted and so sees everything committed before.
    FOR obj IN SELECT DISTINCT o FROM unnest(rels) o WHERE o IS NOT NULL ORDER BY 1 LOOP
      IF NOT index_only THEN
        PERFORM _peerdb_ddl.lock_object('pg_class', obj);
      END IF;
      post := _peerdb_ddl.table_state(obj);
      CONTINUE WHEN post IS NULL;
      IF snapshot AND _peerdb_ddl.has_duplicates(post) THEN
        RAISE EXCEPTION USING ERRCODE = 'serialization_failure',
          MESSAGE = 'DDL capture: the catalog changed after this transaction''s snapshot; retry the transaction';
      END IF;
      tables := tables || jsonb_build_array(jsonb_build_object('oid', obj, 'post', post,
        'rewritten', (rewrites->>(obj::text))::int));
    END LOOP;
    FOR obj IN SELECT DISTINCT o FROM unnest(typs) o WHERE o IS NOT NULL ORDER BY 1 LOOP
      PERFORM _peerdb_ddl.lock_object('pg_type', obj);
      post := _peerdb_ddl.type_state(obj);
      CONTINUE WHEN post IS NULL;
      types := types || jsonb_build_array(jsonb_build_object('oid', obj, 'post', post));
    END LOOP;
    -- dropped relations and types: PeerDB knows their last state, and last_ddl forgets them (a
    -- transaction that describes one later would fail on the object's absence anyway)
    DELETE FROM _peerdb_ddl.last_ddl l USING jsonb_array_elements(COALESCE(dropped_objs, '[]')) x
      WHERE l.classid = (x->>'classid')::regclass AND l.objid = (x->>'oid')::oid;
    tables := tables || COALESCE((SELECT jsonb_agg(jsonb_build_object('oid', (x->>'oid')::oid, 'post', NULL))
                                  FROM jsonb_array_elements(dropped_objs) x WHERE x->>'classid' = 'pg_class'), '[]');
    types := types || COALESCE((SELECT jsonb_agg(jsonb_build_object('oid', (x->>'oid')::oid, 'post', NULL))
                                FROM jsonb_array_elements(dropped_objs) x WHERE x->>'classid' = 'pg_type'), '[]');

    msg := jsonb_build_object(
      'v', _peerdb_ddl.capture_version(),
      'event', TG_EVENT,
      'tag', TG_TAG,
      'scope', CASE WHEN index_only THEN 'index' WHEN acl_refresh THEN 'acl' END,
      'snapshot', snapshot,
      'commands', COALESCE(commands, '[]'::jsonb),
      'dropped', COALESCE(dropped, '[]'::jsonb),
      'tables', tables,
      'types', types,
      'functions', COALESCE((SELECT jsonb_agg(_peerdb_ddl.function_state((c->>'objid')::oid))
                  FROM jsonb_array_elements(commands) c
                  WHERE c->>'classid' = 'pg_proc' AND _peerdb_ddl.function_state((c->>'objid')::oid) IS NOT NULL), '[]'::jsonb),
      'sequences', COALESCE((SELECT jsonb_agg(_peerdb_ddl.sequence_state((c->>'objid')::oid))
                  FROM jsonb_array_elements(commands) c
                  WHERE c->>'object_type' = 'sequence' AND _peerdb_ddl.sequence_state((c->>'objid')::oid) IS NOT NULL), '[]'::jsonb),
      'search_path', current_setting('search_path'),
      'query', left(current_query(), 16384)
    );
  EXCEPTION
    -- the user's statement would have to be retried anyway: let it fail rather than lose the DDL
    WHEN serialization_failure OR deadlock_detected OR lock_not_available OR query_canceled THEN
      RAISE;
    -- In REPEATABLE READ or SERIALIZABLE, a catalog row changed by DDL that committed after the
    -- snapshot can be seen twice. The description would be stale: fail like a serialization
    -- failure, so the transaction is retried.
    WHEN cardinality_violation THEN
      IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION USING ERRCODE = 'serialization_failure',
          MESSAGE = 'DDL capture: the catalog changed after this transaction''s snapshot; retry the transaction';
      END IF;
      msg := jsonb_build_object('v', _peerdb_ddl.capture_version(), 'event', TG_EVENT, 'tag', TG_TAG,
        'error', SQLERRM, 'sqlstate', SQLSTATE, 'query', left(current_query(), 16384));
    WHEN internal_error THEN
      IF current_setting('transaction_isolation') <> 'read committed' AND SQLERRM LIKE 'cache lookup failed%' THEN
        RAISE EXCEPTION USING ERRCODE = 'serialization_failure',
          MESSAGE = 'DDL capture: the catalog changed after this transaction''s snapshot; retry the transaction';
      END IF;
      msg := jsonb_build_object('v', _peerdb_ddl.capture_version(), 'event', TG_EVENT, 'tag', TG_TAG,
        'error', SQLERRM, 'sqlstate', SQLSTATE, 'query', left(current_query(), 16384));
    WHEN OTHERS THEN
      -- Never fail the user's DDL because capture failed. Tell PeerDB instead, which stops
      -- applying DDL for the mirror and pages an operator.
      msg := jsonb_build_object('v', _peerdb_ddl.capture_version(), 'event', TG_EVENT, 'tag', TG_TAG,
        'error', SQLERRM, 'sqlstate', SQLSTATE, 'query', left(current_query(), 16384));
  END;
  IF TG_EVENT = 'ddl_command_end' THEN
    PERFORM set_config('peerdb.ddl_rewrites', '', true);
  END IF;
  -- Emit outside the exception block: a message logged inside its subtransaction can be
  -- decoded after the parent transaction's next change, breaking the order with the DML.
  PERFORM _peerdb_ddl.emit(msg);
END;
$$;

DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_command_end;
DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_sql_drop;
DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_table_rewrite;
CREATE EVENT TRIGGER _peerdb_ddl_command_end ON ddl_command_end EXECUTE FUNCTION _peerdb_ddl.capture();
CREATE EVENT TRIGGER _peerdb_ddl_sql_drop ON sql_drop EXECUTE FUNCTION _peerdb_ddl.capture();
CREATE EVENT TRIGGER _peerdb_ddl_table_rewrite ON table_rewrite EXECUTE FUNCTION _peerdb_ddl.note_rewrite();
-- fire even under session_replication_role = replica (pg_restore, other replication tools)
ALTER EVENT TRIGGER _peerdb_ddl_command_end ENABLE ALWAYS;
ALTER EVENT TRIGGER _peerdb_ddl_sql_drop ENABLE ALWAYS;
ALTER EVENT TRIGGER _peerdb_ddl_table_rewrite ENABLE ALWAYS;
