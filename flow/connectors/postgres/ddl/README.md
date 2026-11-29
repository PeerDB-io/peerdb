# Postgres DDL Replication

Postgres → Postgres mirrors with `postgres_cdc_config.replicate_ddl = true` replicate DDL. The
source captures each DDL statement with event triggers. Each statement becomes a transactional
logical message in the WAL, and normalize applies it on the destination between the rows
before and after it.

Requirements:
- `PEERDB_PG_DDL_REPLICATION` enabled (it is off by default);
- a Postgres 14+ source, because pgoutput only sends logical messages from 14 on;
- the permissions listed under [Required permissions](#required-permissions), or a superuser who
  runs the [install script](#installing-capture-without-a-superuser-peerdb-user) once;
- a Postgres destination;
- the PG type system;
- `PEERDB_PG_AUTOMATED_SCHEMA_DUMP`, so the destination starts as a copy of the source schema.

This package holds the whole implementation, which registers itself with
`flow/connectors/postgres/ddlhooks`. The Postgres source code reaches it only through that
interface. The Postgres destination calls `Applier` from `normalize_ddl.go` and
`postgres_destination.go`.

## Required permissions

### Source (the source peer's user)

- **Everything an ordinary Postgres CDC mirror needs:** the `REPLICATION` attribute (or
  `rds_replication` and the like), and the right to create the publication unless you supply one.
- **The right to create event triggers.** In Postgres 14 through 19 only superusers can run
  `CREATE EVENT TRIGGER`, and an event trigger's owner must stay a superuser.

  On managed services this is the provider's administrator role. Amazon RDS and Aurora document
  that `rds_superuser` can create event triggers. Other providers differ, so check your provider's
  documentation.
- **The right to create a schema in the source database.** Installation creates `_peerdb_ddl`,
  with tables, `SECURITY DEFINER` functions and the event triggers. A superuser has this right.
- **The same user for every mirror on the database.** The `_peerdb_ddl` schema is shared by all
  mirrors on the database and owned by the user that installed it.
  - Later mirrors upgrade and register in it.
  - Dropping the last mirror removes it.

  All of these need the owner or a superuser.

Mirror validation checks all of this. It runs the real installation, registration and baseline
in a transaction that it rolls back. A missing privilege fails validation with an
explanation, and the check leaves nothing behind.

### Installing capture without a superuser PeerDB user

A superuser can install capture once per source database, so that the source peer's user needs no
superuser.
1. Get the script, rendered for the peer's user:
   - in the UI, under Replicate DDL when creating the mirror; or
   - from `GET /v1/peers/postgres/ddl_capture_script?peer_name=<peer>`, or `?role=<role>` for a
     role with no peer yet. The response also reports the installed version.
2. Run it as a superuser (or the provider's administrator role), connected to the source database,
   in one transaction: `psql -1 -v ON_ERROR_STOP=1 -f ddl_capture.sql`.

The script installs everything above, marks the installation as managed by you, and grants the
peer's user only what PeerDB needs:
- `USAGE` on `_peerdb_ddl`;
- `SELECT`, `INSERT`, `UPDATE`, `DELETE` on its mirror registry;
- `EXECUTE` on `capture_version()`, `managed_by()` and `baseline()`.

The event trigger functions are `SECURITY DEFINER`, so they run as the superuser who installed
them, whoever runs the DDL.

PeerDB detects the installation and never changes or removes it:
- **Creating mirrors.** Setup only registers mirrors and records their tables.
- **Dropping mirrors.** Dropping the last mirror leaves the installation in place.
- **Upgrades.** When a newer PeerDB installs a newer capture version, existing mirrors keep
  replicating, because PeerDB reads payloads from `MinVersion` on. The operator is asked once to
  rerun the new script. New mirrors fail validation until it is run.
- **Removal**, as a superuser, after its mirrors are dropped:

  ```sql
  DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_command_end;
  DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_sql_drop;
  DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_table_rewrite;
  DROP SCHEMA IF EXISTS _peerdb_ddl CASCADE;
  ```

### Trusting the source

Captured DDL messages are not authenticated. By default, any role that can log in to the source
can call `pg_logical_emit_message`. A message with the prefix `peerdb_ddl` is applied to the
destination as the destination peer's user, and it can carry function bodies and defaults. Mirror
DDL only from sources whose users you trust.

To stop other roles from emitting logical messages, a superuser can run this on the source
database:

```sql
REVOKE EXECUTE ON FUNCTION pg_logical_emit_message(boolean, text, text),
  pg_logical_emit_message(boolean, text, bytea) FROM PUBLIC;
```

On Postgres 17 and later, the functions take a fourth `boolean` argument. Capture's functions
are `SECURITY DEFINER`, so they keep working.

### Destination (the destination peer's user)

Normalize applies replicated DDL as the destination peer's user, under
`session_replication_role = replica`.
- **`session_replication_role = replica`.** Setting it needs a superuser, or `GRANT SET ON
  PARAMETER session_replication_role` on Postgres 15+. Postgres → Postgres mirrors on the PG type
  system already need this.
- **`ALTER` on mirrored tables.** That needs ownership of them. With
  `PEERDB_PG_AUTOMATED_SCHEMA_DUMP`, PeerDB creates them, so it owns them.
- **Creating new objects.** The user must be able to create the schemas, types, functions,
  sequences and extensions the source creates.

A superuser is the simplest choice. Two consequences of a non-superuser destination user:
- A replicated `ALTER TABLE ... OWNER TO` hands the table to another role, and later DDL on it then
  fails and pages.
- Owner, grant and policy statements for roles that don't exist on the destination are skipped
  with a notice.

## Capture (`capture.sql`, `source.go`)

`SetupReplication` installs a `_peerdb_ddl` schema before it creates the replication slot. The
schema holds three event triggers (`ddl_command_end`, `sql_drop` and `table_rewrite`, all
`ENABLE ALWAYS`) and their functions.
- **Nothing on the source is replicated.** The schema's tables (`mirrors`, `last_ddl`) are
  `UNLOGGED`. No publication, standby or WAL archive carries them, not even a `FOR ALL TABLES`
  publication. After a crash or failover they come back empty, and each mirror registers again
  when its next pull starts.
- **Shared installation.** Mirrors on the same database share one installation. Each registers in
  `_peerdb_ddl.mirrors`. `PullFlowCleanup` unregisters the mirror and removes everything with the
  last one. An installation that is managed by a user, or that has registrations PeerDB doesn't
  know, is left alone.
- **One message per statement.** For every DDL statement (including statements in functions, DO
  blocks and multi-statement strings), the trigger emits one message with prefix `peerdb_ddl`.
  A `peerdb_ddl_pad` message follows it, so a later change in the same transaction never shares
  its LSN, even inside a user's savepoint.
- **Message contents.** Each message lists the collected commands and dropped objects. It also
  holds the state after the statement (`post`) of every affected relation and user type:
  - columns, keyed by attnum, with whether the default is immutable and the stored missing value;
  - constraints (with deferrability), indexes, triggers and policies;
  - RLS, reloptions, ACL and comments;
  - the types, functions, sequences and extensions the table depends on.

  Objects are identified by OID, so renames are diffs and not drops and creates. A dropped object
  has a `null` post.
- **The before state lives on the destination.** Each new message is diffed against the state
  stored in `peerdb_ddl_object_state` (see [Sync and normalize](#sync-and-normalize-applygo-called-from-flowconnectorspostgresnormalize_ddlgo)).
  The source starts it with a `baseline` message, emitted right after the slot is created and when
  tables are added. The baseline describes the mirrored tables and all user types.
- **Scoped messages.** Two kinds of statement send less than full state:
  - `CREATE INDEX` takes no lock that orders it against other DDL on the table. Its message has
    `scope: index`, and only the indexes it created are applied.
  - `GRANT`, `REVOKE` and `DROP OWNED` have `scope: acl`. The puller reads the owner and ACL of
    the mirrored relations when it decodes them.
- **Ordering.** Before it reads the catalog, the trigger takes a transaction advisory lock per
  object and records its transaction in `_peerdb_ddl.last_ddl`. DDL on one object is then
  ordered by commit order. Under `REPEATABLE READ` or `SERIALIZABLE`, DDL on an object that
  another transaction changed after the snapshot fails with a retryable serialization error
  (`40001`), because its catalog snapshot would be stale. The same error is raised when the
  snapshot visibly lags: duplicate catalog rows, or a "cache lookup failed" error.
- **What isn't ordered.** `CREATE INDEX`, `DROP INDEX` and `GRANT`/`REVOKE` don't take these
  locks; ordering them would bring back deadlocks between transactions that create indexes on
  several tables. The destination makes up for it:
  - ACLs come only from `scope: acl` messages, unless the owner changed.
  - Messages from `REPEATABLE READ` or `SERIALIZABLE` transactions carry `snapshot: true`. From
    those, the destination takes only the index changes their own statement made.
  - A `CREATE INDEX` message replaces the stored copy of the index it created. A message that
    commits while `CREATE INDEX CONCURRENTLY` finishes can describe that index as not yet valid.
- **Emit outside the exception block.** The message is emitted after the trigger's exception
  block. A message logged inside its subtransaction can be decoded after the parent transaction's
  next change.
- **Failures don't break the user's DDL.** Errors inside the block become an `{"error": ...}`
  message instead of failing the user's statement. Serialization failures, deadlocks, lock
  timeouts and cancels are re-raised.
- **Size limit.** A message over 32 MB, from a statement that touches very many objects, is sent
  as an error message instead. Normalize stops and pages, and the affected tables need a resync.
- **No authentication.** Messages are plain JSON. See
  [Trusting the source](#trusting-the-source).
- **Skipping capture.** `SET peerdb.skip_ddl_capture = on` skips capture only for the roles
  PeerDB itself uses. For any other role, the setting is ignored.

## Pull (`hooks.go`, called from `flow/connectors/postgres/cdc_ddl.go`)

Messages become `DDLRecord`s at their WAL position:
- they count like rows, so the slot is never acknowledged past an unsaved DDL;
- they carry the mirrored relids they describe.

RelationMessages no longer produce schema deltas. A `peerdb_ddl` message that can't be read
(not capture's JSON, or a payload version this PeerDB doesn't know) stops the pull with a blocking
`DDLReplicationError`, since skipping it could lose DDL.

## Sync and normalize (`apply.go`, called from `flow/connectors/postgres/normalize_ddl.go`)

- **Sync.** Sync writes DDLRecords to `peerdb_ddl_log` in the raw-rows transaction. It stamps
  each raw row with the number of DDL statements before it in the batch (`_peerdb_ddl_seq`).
- **Normalize.** Normalize merges a batch segment by segment. Between segments it applies the
  statements `ddl.PlanMessage` derives from the stored state and the message's `post`, all in the
  batch's transaction, under `session_replication_role = replica` with capture switched off.
- **Object state.** The new state is written to `peerdb_ddl_object_state` in the same
  transaction, so a retried batch diffs against the same before state.
- **Dependencies come from the stored state.** The source reads the types a relation depends on
  without locking them. A statement can therefore read a type before a concurrent `ALTER TYPE`
  and commit after it. Normalize plans dependencies from the stored state, which already includes
  every change that streamed earlier.
- **Idempotent statements.** Every planned statement is guarded: `IF [NOT] EXISTS` where Postgres
  has it, otherwise a catalog check before it runs. A statement whose effect is already present is
  skipped.
- **Propagation is left to the destination.** A change whose OID stays the same, such as a type
  or function body that a table depends on, isn't reapplied to each dependent object. The
  destination propagates it the same way the source did.
- **Segment schemas.** The schema each segment is merged with comes from the captured state. It is
  kept in `peerdb_ddl_table_schemas` in the same transaction and copied to the catalog after
  commit.
- **Commit points.** `ALTER TYPE ... ADD VALUE` is hoisted into a commit point, because the value
  cannot be used in the transaction that added it. `peerdb_ddl_progress` lets a retry resume there.
- **Drift check.** Before DDL on a table is applied, normalize checks that the destination has the
  columns the source had before it.

## Paging

`DDLReplicationError` is classified `NOTIFY_DDL_REPLICATION`.
- **Blocking: normalize stops, and every retry pages.** This covers capture errors, planning or
  statement failures, and destination drift.
- **Non-blocking: logged once, and replication continues.** This covers table rewrites that
  recomputed values the destination cannot reproduce (a volatile default, a custom `USING`), a
  dropped mirrored table (the destination table is kept), and owner/grant/policy statements for
  roles the destination lacks.

## What it cannot see

- **DDL that fires no event trigger.** This includes single-user mode, `event_triggers = off`
  (17+), disabled triggers, direct catalog edits, shared objects (roles, databases, tablespaces),
  and REINDEX before 17. The next captured DDL on the object diffs against the stored state, so a
  missed change is folded into it.
- **Renamed enum labels inside arrays and domains.** A row written with an enum label by a
  transaction that commits after `ALTER TYPE ... RENAME VALUE` is decoded with the old label.
  Normalize keeps each label's former names, keyed by its OID, and rewrites them in raw rows of
  plain enum columns before merging (`enum_labels.go`). Arrays of the enum and domains over it are
  not rewritten. Such a row fails to merge, and normalize pages.
- **Values recomputed by a table rewrite**, and sequence values. These are never decoded.
- **Rows inserted by `CREATE TABLE AS`.** They are decoded before the DDL message. New tables
  aren't added to the mirror automatically.
- **Renaming or moving a mirrored table.** It is not applied, because table mappings are by name.

The research behind this design (pgstream and PeerDB coverage, Postgres source citations, probes
on 14–19) lives outside the repo; the summary is in the PR description.
