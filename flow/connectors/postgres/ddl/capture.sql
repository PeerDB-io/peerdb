-- PeerDB DDL capture, installed on a Postgres source when a mirror sets replicate_ddl.
--
-- Event triggers on ddl_command_end and sql_drop emit one transactional logical message
-- (prefix 'peerdb_ddl') per firing. The payload carries what was collected for the command
-- (pg_event_trigger_ddl_commands / pg_event_trigger_dropped_objects) together with the catalog
-- state of every affected table and of the user-defined objects that table depends on, read
-- after the command ran. The consumer reconciles the destination against that state, so it
-- never needs to parse or replay SQL text; current_query() is sent only as a diagnostic hint.
--
-- One installation is shared by every mirror on the database. Mirrors register themselves in
-- _peerdb_ddl.mirrors, and the last mirror to unregister removes everything.
--
-- The whole script runs in one transaction, under an advisory lock, and is idempotent.
-- {{VERSION}} is substituted by the installer.

SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtext('_peerdb_ddl_install'));

CREATE SCHEMA IF NOT EXISTS _peerdb_ddl;
REVOKE ALL ON SCHEMA _peerdb_ddl FROM PUBLIC;

-- managed_by: 'peerdb' when PeerDB installed capture (it upgrades and removes it), 'user' when
-- a superuser ran the script for a PeerDB user that is not one (PeerDB only registers mirrors)
CREATE TABLE IF NOT EXISTS _peerdb_ddl.settings (
  key text PRIMARY KEY,
  value text NOT NULL
);
INSERT INTO _peerdb_ddl.settings VALUES ('managed_by', 'peerdb') ON CONFLICT (key) DO NOTHING;

CREATE TABLE IF NOT EXISTS _peerdb_ddl.mirrors (
  flow_job_name text PRIMARY KEY,
  publication_name text NOT NULL,
  registered_at timestamptz NOT NULL DEFAULT now()
);

CREATE OR REPLACE FUNCTION _peerdb_ddl.is_user_schema(nsp text) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
  SELECT nsp IS NOT NULL AND nsp NOT IN ('pg_catalog', 'information_schema', 'pg_toast', '_peerdb_ddl')
     AND nsp NOT LIKE 'pg\_temp\_%' AND nsp NOT LIKE 'pg\_toast\_temp\_%'
$$;

-- Last captured state of each relation and type, keyed like pg_depend. Only the event trigger
-- (and _peerdb_ddl.track) writes it.
CREATE TABLE IF NOT EXISTS _peerdb_ddl.object_state (
  classid regclass NOT NULL,
  objid oid NOT NULL,
  state jsonb NOT NULL,
  PRIMARY KEY (classid, objid)
);

-- Relations published to some registered mirror: used where Postgres does not tell us which
-- objects a command touched (GRANT/REVOKE).
CREATE OR REPLACE FUNCTION _peerdb_ddl.mirrored_relations() RETURNS SETOF oid
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RETURN QUERY
    SELECT pr.prrelid FROM pg_publication_rel pr JOIN pg_publication p ON p.oid = pr.prpubid
    WHERE p.pubname IN (SELECT publication_name FROM _peerdb_ddl.mirrors)
    UNION
    SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind IN ('r', 'p') AND _peerdb_ddl.is_user_schema(n.nspname) AND EXISTS (
      SELECT 1 FROM pg_publication p WHERE p.puballtables AND p.pubname IN (SELECT publication_name FROM _peerdb_ddl.mirrors));
  -- FOR TABLES IN SCHEMA publications exist since Postgres 15
  IF to_regclass('pg_catalog.pg_publication_namespace') IS NOT NULL THEN
    RETURN QUERY EXECUTE $q$
      SELECT c.oid FROM pg_class c
      JOIN pg_publication_namespace pn ON pn.pnnspid = c.relnamespace
      JOIN pg_publication p ON p.oid = pn.pnpubid
      WHERE c.relkind IN ('r', 'p') AND p.pubname IN (SELECT publication_name FROM _peerdb_ddl.mirrors)
    $q$;
  END IF;
END
$$;

CREATE OR REPLACE FUNCTION _peerdb_ddl.version() RETURNS int
LANGUAGE sql IMMUTABLE AS $$ SELECT {{VERSION}} $$;

-- Anyone can call pg_logical_emit_message, so messages are authenticated with a key only the
-- owner of this schema (and superusers) can read. The consumer reads the key over its own
-- connection to the source.
CREATE TABLE IF NOT EXISTS _peerdb_ddl.secret (k text NOT NULL);
REVOKE ALL ON TABLE _peerdb_ddl.secret FROM PUBLIC;
INSERT INTO _peerdb_ddl.secret (k)
SELECT encode(sha256(textsend(gen_random_uuid()::text || gen_random_uuid()::text || clock_timestamp()::text)), 'hex')
WHERE NOT EXISTS (SELECT 1 FROM _peerdb_ddl.secret);

-- Message content is "<mac>:<payload>", mac = hex(sha256(k || hex(sha256(k || payload)))),
-- computed over the payload bytes as sent.
CREATE OR REPLACE FUNCTION _peerdb_ddl.emit(payload jsonb) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  k text := (SELECT s.k FROM _peerdb_ddl.secret s LIMIT 1);
  p text := payload::text;
BEGIN
  PERFORM pg_logical_emit_message(true, 'peerdb_ddl',
    encode(sha256(textsend(k || encode(sha256(textsend(k || p)), 'hex'))), 'hex') || ':' || p);
END;
$$;
REVOKE ALL ON FUNCTION _peerdb_ddl.emit(jsonb) FROM PUBLIC;

-- Table rewrites are recorded for the statement's ddl_command_end: rows a rewrite recomputes
-- (volatile defaults, USING expressions, new stored generated columns) are not decoded, so the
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
        'constraint_oid', (SELECT co.oid FROM pg_constraint co WHERE co.conindid = ic.oid AND co.conrelid = c.oid LIMIT 1),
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
  WHERE c.oid = rel_oid AND c.relkind IN ('r', 'p', 'f', 'v', 'm')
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

-- Records the current state of relations (and the user-defined types they use) that are not
-- tracked yet, so the first DDL on them can report what they looked like before it. Called when a
-- mirror registers and when tables are added to it. Existing rows are kept: they are what the
-- last captured DDL saw, which is what the next message must report as its "pre" state.
CREATE OR REPLACE FUNCTION _peerdb_ddl.track(rels oid[]) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  INSERT INTO _peerdb_ddl.object_state (classid, objid, state)
  SELECT 'pg_class'::regclass, r, _peerdb_ddl.table_state(r)
  FROM unnest(rels) r WHERE _peerdb_ddl.table_state(r) IS NOT NULL
  ON CONFLICT DO NOTHING;
  INSERT INTO _peerdb_ddl.object_state (classid, objid, state)
  SELECT DISTINCT ON ((t->>'oid')::oid) 'pg_type'::regclass, (t->>'oid')::oid, t
  FROM unnest(rels) r, jsonb_array_elements(_peerdb_ddl.table_state(r)->'depends_on'->'types') t
  ON CONFLICT DO NOTHING;
$$;

CREATE OR REPLACE FUNCTION _peerdb_ddl.capture() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  commands jsonb;
  dropped jsonb;
  rels oid[];
  typs oid[];
  dropped_rels oid[];
  dropped_typs oid[];
  tables jsonb := '[]';
  types jsonb := '[]';
  obj oid;
  pre jsonb;
  post jsonb;
  msg jsonb;
  rewrites jsonb;
BEGIN
  -- PeerDB sets this while it applies replicated DDL, so a database that is both a destination
  -- and a source does not capture the same change again.
  IF current_setting('peerdb.skip_ddl_capture', true) = 'on' THEN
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
      -- GRANT/REVOKE do not report their objects: describe all mirrored relations
      IF TG_TAG IN ('GRANT', 'REVOKE') THEN
        rels := ARRAY(SELECT _peerdb_ddl.mirrored_relations());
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
             -- A dropped column, constraint, trigger, policy, rule or index can leave its table
             -- behind, which must then be described as it is now. The catalog rows of dropped
             -- objects are gone, so find the table from address_names or from its tracked state.
             array_agg(CASE
                 WHEN d.classid = 'pg_class'::regclass AND d.objsubid > 0 THEN d.objid
                 WHEN d.object_type IN ('table constraint', 'trigger', 'policy', 'rule')
                      AND cardinality(d.address_names) = 3
                   THEN to_regclass(quote_ident(d.address_names[1]) || '.' || quote_ident(d.address_names[2]))::oid
                 -- by oid, or by name: some commands give indexes new oids without a drop event
                 -- (REINDEX CONCURRENTLY before Postgres 17), so the tracked oid can be stale
                 WHEN d.object_type = 'index'
                   THEN (SELECT s.objid FROM _peerdb_ddl.object_state s
                         WHERE s.classid = 'pg_class'::regclass
                           AND (s.state->'indexes' @> jsonb_build_array(jsonb_build_object('oid', d.objid))
                                OR (s.state->>'schema' = d.schema_name
                                    AND s.state->'indexes' @> jsonb_build_array(jsonb_build_object('name', d.object_name))))
                         ORDER BY s.state->'indexes' @> jsonb_build_array(jsonb_build_object('oid', d.objid)) DESC
                         LIMIT 1)
               END),
             array_agg(d.objid) FILTER (WHERE d.classid = 'pg_class'::regclass AND d.objsubid = 0),
             array_agg(d.objid) FILTER (WHERE d.classid = 'pg_type'::regclass)
        INTO dropped, rels, dropped_rels, dropped_typs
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

    -- For each affected relation and type, report the state the previous captured DDL left
    -- (pre) and the state now (post). Locking the tracked row first serializes DDL on the same
    -- object in commit order even when the DDL's own lock does not conflict with itself (e.g.
    -- two CREATE INDEX on one table), and the post state is read by a later statement, after the
    -- lock is granted, so it includes everything committed before. Lock in oid order to avoid
    -- deadlocks between DDL on several objects.
    FOR obj IN SELECT DISTINCT o FROM unnest(rels) o
               WHERE o IS NOT NULL AND o <> ALL (COALESCE(dropped_rels, '{}')) ORDER BY 1 LOOP
      SELECT s.state INTO pre FROM _peerdb_ddl.object_state s
      WHERE s.classid = 'pg_class'::regclass AND s.objid = obj FOR UPDATE;
      post := _peerdb_ddl.table_state(obj);
      CONTINUE WHEN post IS NULL;
      INSERT INTO _peerdb_ddl.object_state (classid, objid, state) VALUES ('pg_class'::regclass, obj, post)
      ON CONFLICT (classid, objid) DO UPDATE SET state = EXCLUDED.state;
      tables := tables || jsonb_build_array(jsonb_build_object('oid', obj, 'pre', pre, 'post', post,
        'rewritten', (rewrites->>(obj::text))::int));
    END LOOP;
    FOR obj IN SELECT DISTINCT o FROM unnest(typs) o
               WHERE o IS NOT NULL AND o <> ALL (COALESCE(dropped_typs, '{}')) ORDER BY 1 LOOP
      SELECT s.state INTO pre FROM _peerdb_ddl.object_state s
      WHERE s.classid = 'pg_type'::regclass AND s.objid = obj FOR UPDATE;
      post := _peerdb_ddl.type_state(obj);
      CONTINUE WHEN post IS NULL;
      INSERT INTO _peerdb_ddl.object_state (classid, objid, state) VALUES ('pg_type'::regclass, obj, post)
      ON CONFLICT (classid, objid) DO UPDATE SET state = EXCLUDED.state;
      types := types || jsonb_build_array(jsonb_build_object('oid', obj, 'pre', pre, 'post', post));
    END LOOP;
    -- dropped relations and types: report their last state, and stop tracking them
    WITH x AS (DELETE FROM _peerdb_ddl.object_state s
               WHERE s.classid = 'pg_class'::regclass AND s.objid = ANY (dropped_rels) RETURNING s.objid, s.state)
    SELECT tables || COALESCE(jsonb_agg(jsonb_build_object('oid', x.objid, 'pre', x.state, 'post', NULL) ORDER BY x.objid), '[]')
      INTO tables FROM x;
    WITH x AS (DELETE FROM _peerdb_ddl.object_state s
               WHERE s.classid = 'pg_type'::regclass AND s.objid = ANY (dropped_typs) RETURNING s.objid, s.state)
    SELECT types || COALESCE(jsonb_agg(jsonb_build_object('oid', x.objid, 'pre', x.state, 'post', NULL) ORDER BY x.objid), '[]')
      INTO types FROM x;

    msg := jsonb_build_object(
      'v', _peerdb_ddl.version(),
      'event', TG_EVENT,
      'tag', TG_TAG,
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
    WHEN OTHERS THEN
      -- Never fail the user's DDL because capture failed. Tell the consumer instead, which stops
      -- applying DDL for the mirror and pages an operator.
      msg := jsonb_build_object(
        'v', _peerdb_ddl.version(),
        'event', TG_EVENT,
        'tag', TG_TAG,
        'error', SQLERRM,
        'sqlstate', SQLSTATE,
        'query', left(current_query(), 16384)
      );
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
