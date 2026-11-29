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
  - Later mirrors upgrade and register in it, and read its authentication key, which only the
    owner (and superusers) can read.
  - Dropping the last mirror removes it.

  All of these need the owner or a superuser.

Mirror validation checks all of this. It runs the real installation, registration and table
tracking in a transaction that it rolls back, then reads the key. A missing privilege fails
validation with an explanation, and the check leaves nothing behind.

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
- `SELECT` on its settings and key;
- `SELECT`, `INSERT`, `UPDATE`, `DELETE` on its mirror registry;
- `EXECUTE` on `version()` and `track()`.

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
- **Shared installation.** Mirrors on the same database share one installation. Each registers in
  `_peerdb_ddl.mirrors`. `PullFlowCleanup` unregisters the mirror and removes everything with the
  last one.
- **One message per statement.** For every DDL statement (including statements in functions, DO
  blocks and multi-statement strings), the trigger emits one message with prefix `peerdb_ddl`.
- **Message contents.** Each message lists the collected commands and dropped objects. It also
  holds the catalog state of every affected relation and user type, both before (`pre`) and
  after (`post`) the statement:
  - columns, keyed by attnum;
  - constraints, indexes, triggers and policies;
  - RLS, reloptions, ACL and comments;
  - the types, functions, sequences and extensions the table depends on.
- **The text is diagnostic only.** The query text is included for diagnostics, but is never
  replayed.
- **`pre` and the chain.** `pre` is the tracked state in `_peerdb_ddl.object_state`. The trigger
  locks that row before it reads the catalog, so DDL on one object is ordered by commit order even
  when the DDL's own lock does not conflict with itself, such as two `CREATE INDEX` on one table.
  Each message's `pre` therefore equals the previous message's `post`.
- **Emit outside the exception block.** The message is emitted after the trigger's exception
  block. A message logged inside its subtransaction can be decoded after the parent transaction's
  next change.
- **Failures don't break the user's DDL.** Errors inside the block become an `{"error": ...}`
  message instead of failing the user's statement. Serialization failures, deadlocks, lock
  timeouts and cancels are re-raised.
- **Authentication.** Messages are `<mac>:<payload>`, keyed by `_peerdb_ddl.secret`, which only
  the schema owner can read. Any role can call `pg_logical_emit_message`, so unauthenticated
  messages are ignored and reported.

## Pull (`hooks.go`, called from `flow/connectors/postgres/cdc_ddl.go`)

Authenticated messages become `DDLRecord`s at their WAL position:
- they count like rows, so the slot is never acknowledged past an unsaved DDL;
- they carry the mirrored relids they describe.

RelationMessages no longer produce schema deltas.

## Sync and normalize (`apply.go`, called from `flow/connectors/postgres/normalize_ddl.go`)

- **Sync.** Sync writes DDLRecords to `peerdb_ddl_log` in the raw-rows transaction. It stamps
  each raw row with the number of DDL statements before it in the batch (`_peerdb_ddl_seq`).
- **Normalize.** Normalize merges a batch segment by segment. Between segments it applies the
  statements `ddl.PlanMessage` derives from `pre` and `post`, all in the batch's transaction, under
  `session_replication_role = replica` with capture switched off.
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
  and REINDEX before 17. The next captured DDL on the object diffs against the tracked state, so a
  missed change is folded into it.
- **Values recomputed by a table rewrite**, and sequence values. These are never decoded.
- **Rows inserted by `CREATE TABLE AS`.** They are decoded before the DDL message. New tables
  aren't added to the mirror automatically.
- **Renaming or moving a mirrored table.** It is not applied, because table mappings are by name.

The research behind this design (pgstream and PeerDB coverage, Postgres source citations, probes
on 14–19) lives outside the repo; the summary is in the PR description.
