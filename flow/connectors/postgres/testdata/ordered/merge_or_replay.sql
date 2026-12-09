DO $_peerdb_apply$#variable_conflict use_column
BEGIN
EXECUTE 'WITH src_rank AS (
		SELECT r.*,_peerdb_record_type,_peerdb_unchanged_toast_columns, _peerdb_timestamp,
		RANK() OVER (PARTITION BY "id" ORDER BY _peerdb_timestamp DESC) AS _peerdb_rank
		FROM _peerdb_internal._peerdb_raw_mirror, jsonb_to_record(_peerdb_data) AS r("id" int4,"code" text)
		WHERE _peerdb_batch_id = $1 AND _peerdb_destination_table_name = $2
	)
	MERGE INTO "public"."t" dst
	USING (SELECT "id","code",_peerdb_record_type,_peerdb_unchanged_toast_columns
		FROM src_rank WHERE _peerdb_rank=1 ORDER BY _peerdb_timestamp) src
	ON src."id"=dst."id"
	WHEN NOT MATCHED AND src._peerdb_record_type!=2 THEN
	INSERT ("id","code") VALUES (src."id",src."code") 
	WHEN MATCHED AND src._peerdb_record_type=2 THEN DELETE' USING current_setting('peerdb.normalize_batch_id')::bigint, 'public.t'::text;
EXCEPTION WHEN unique_violation OR exclusion_violation THEN
<<_peerdb_apply>> DECLARE r record; batch_id bigint := current_setting('peerdb.normalize_batch_id')::bigint; BEGIN
FOR r IN SELECT x._peerdb_record_type AS t,n."id" AS n0,o."id" AS o0,n."code" AS n1 FROM _peerdb_internal._peerdb_raw_mirror x, jsonb_to_record(x._peerdb_data) n("id" int4,"code" text),
jsonb_to_record(x._peerdb_data || coalesce(x._peerdb_match_data, '{}')) o("id" int4)
WHERE x._peerdb_batch_id = _peerdb_apply.batch_id AND x._peerdb_destination_table_name = 'public.t' ORDER BY x._peerdb_timestamp
LOOP IF r.t = 2 THEN IF _peerdb_apply.r.o0 IS NULL THEN DELETE FROM "public"."t" dst WHERE (dst.tableoid, dst.ctid) = (SELECT x.tableoid, x.ctid FROM "public"."t" x WHERE (_peerdb_apply.r.n0 IS NULL OR x."id"::text = _peerdb_apply.r.n0::text) AND (_peerdb_apply.r.n1 IS NULL OR x."code"::text = _peerdb_apply.r.n1::text) LIMIT 1); ELSE DELETE FROM "public"."t" dst WHERE dst."id" = _peerdb_apply.r.o0; END IF; ELSE IF r.t = 1 THEN UPDATE "public"."t" dst SET "id" = _peerdb_apply.r.n0,"code" = _peerdb_apply.r.n1 WHERE dst."id" = _peerdb_apply.r.o0; END IF; IF r.t = 0 OR NOT FOUND THEN INSERT INTO "public"."t" ("id","code") OVERRIDING SYSTEM VALUE SELECT _peerdb_apply.r.n0,_peerdb_apply.r.n1 WHERE NOT EXISTS (SELECT FROM "public"."t" x WHERE x."id" = _peerdb_apply.r.n0); IF NOT FOUND THEN UPDATE "public"."t" dst SET "id" = _peerdb_apply.r.n0,"code" = _peerdb_apply.r.n1 WHERE dst."id" = _peerdb_apply.r.n0; END IF; END IF; END IF; END LOOP; END;
END$_peerdb_apply$
