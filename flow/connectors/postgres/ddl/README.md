# Postgres DDL Replication

This is the design of DDL replication for Postgres → Postgres mirrors, for the people who work on
it. Mirrors with `postgres_cdc_config.replicate_ddl = true` replicate DDL. The source captures each
DDL statement with event triggers. Each statement becomes a transactional logical message in the
WAL, and normalize applies it on the destination between the rows before and after it.

This file describes the whole feature, including the parts later files implement: pull, normalize
and paging.

## Constraints

- **Postgres → Postgres, PG type system, schema dump.** Replicated DDL recreates source types,
  indexes, constraints and the like, so the destination must start as a copy of the source schema
  (`PEERDB_PG_AUTOMATED_SCHEMA_DUMP`). Mirror validation enforces this.
- **Postgres 14+ sources**, because pgoutput sends logical messages only from 14 on.
- **Off by default**, behind `PEERDB_PG_DDL_REPLICATION`.
- **Capture is installed by an operator, never by PeerDB.** Event triggers need a role that can
  create them (a superuser, or the provider's administrator role such as `rds_superuser`), which
  the source peer's user usually is not.

## Where the code is

This package holds the whole implementation and imports nothing from the Postgres connector, which
calls it directly: the source from `cdc_ddl.go` and `postgres_source.go`, the destination from
`normalize_ddl.go` and `postgres_destination.go`.

| File | What |
|---|---|
| `capture.sql` | The event triggers and their functions, installed on the source |
| `capture.go` | `Script` (capture.sql, embedded), `Version`, `InstallCommand` |
| `payload.go` | The message format |
| `source.go` | Checking the installation, the baseline, decoding at pull time and the partition routing it changes |
| `plan*.go` | Turning a message into destination statements |
| `object_state.go` | The stored before state, and completing messages from it |
| `apply.go` | Running the plans in normalize |

## Installation

An operator installs capture once per source database, before the first mirror that replicates
DDL from it, by running the script with the command below.
- **One static script.** `capture.sql` is the same for every source. The role PeerDB connects as is
  a psql variable, which psql quotes into the two `GRANT`s; nothing else in the file is filled in,
  so no name can end a comment or a dollar quote. The operator runs
  `psql -X -1 -v ON_ERROR_STOP=1 -v role=<peer user> -f peerdb_ddl_capture.sql`
  (`InstallCommand`). Without `role`, the `GRANT`s fail and the whole transaction rolls back.
- **Where operators get it.** `GET /v1/peers/postgres/ddl_capture_script`
  (`flow/cmd/ddl_capture_script.go`) returns the script and its version and, for a saved peer, the
  command quoted for a shell with the peer's user, and the version installed there now.
  `POST /v1/peers/postgres/ddl_capture_check` runs the check mirror setup makes, for a peer that
  need not be saved, so callers that create the peer with the mirror can check first. The
  Replicate DDL switch in the mirror form shows the command, the script to copy or download, and
  what is installed.
- **What it creates.** The `_peerdb_ddl` schema, with one `UNLOGGED` table, `SECURITY DEFINER`
  functions and the event triggers. The peer's user gets only `USAGE` on the schema and `EXECUTE`
  on `capture_version()` and `baseline()`. The trigger functions run as the role that installed
  them, whoever runs the DDL.
- **One installation per database**, shared by every mirror on it. Running the script again
  upgrades or repairs it.
- **Exact version.** The script returns its version from a literal (psql does not interpolate
  inside function bodies), which a unit test keeps equal to `Version`. Mirror validation and
  `SetupReplication` fail with a precondition error, before the replication slot exists, unless
  capture is installed at exactly this PeerDB's version and the peer's user can describe the
  mirror's tables with it. Validation describes them in a transaction that it rolls back.
- **Upgrades.** When a PeerDB upgrade changes `Version`, mirrors that replicate DDL from the
  database keep replicating rows. The first DDL message of the other version stops the pull with a
  blocking `DDLReplicationError` (see Pull). The message stays in the slot, so each retried pull
  stops on it again: an operator runs the new script, then resyncs the mirror. Until the script
  runs, validation and `SetupReplication` reject new mirrors.
- **Removal**, by an operator, after the mirrors that replicate DDL are dropped. Dropping mirrors
  leaves capture in place.

  ```sql
  DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_command_start;
  DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_command_end;
  DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_sql_drop;
  DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_table_rewrite;
  DROP SCHEMA IF EXISTS _peerdb_ddl CASCADE;
  ```

## Trusting the source

Captured DDL messages are not authenticated. By default, any role that can log in to the source
can call `pg_logical_emit_message`. A message with the prefix `peerdb_ddl` is applied to the
destination as the destination peer's user, and it can carry function bodies and defaults. Mirror
DDL only from sources whose users you trust. To stop other roles from emitting logical messages:

```sql
REVOKE EXECUTE ON FUNCTION pg_logical_emit_message(boolean, text, text),
  pg_logical_emit_message(boolean, text, bytea) FROM PUBLIC;
```

On Postgres 17 and later, the functions take a fourth `boolean` argument. Capture's functions
are `SECURITY DEFINER`, so they keep working.

## Destination requirements

Normalize applies replicated DDL as the destination peer's user, under
`session_replication_role = replica`, which needs a superuser or, on Postgres 15+,
`GRANT SET ON PARAMETER session_replication_role` (Postgres → Postgres mirrors on the PG type
system already need it). The user must own the mirrored tables, which it does when PeerDB created
them with the schema dump, and be able to create the schemas, types, functions, sequences and
extensions the source creates. With a user that is not a superuser:
- a replicated `ALTER TABLE ... OWNER TO` hands the table to another role, and later DDL on it then
  fails and pages;
- owner, grant and policy statements for roles that don't exist on the destination are skipped
  with a notice. A changed restrictive policy whose replacement is skipped keeps its old
  definition, rather than being dropped.

## Capture (`capture.sql`)

The script installs four event triggers, all `ENABLE ALWAYS` so they fire under
`session_replication_role = replica` too: `ddl_command_end` and `sql_drop` (`capture()`),
`table_rewrite` (`note_rewrite()`) and `ddl_command_start` on extension commands
(`note_extension()`).
- **Nothing on the source is replicated.** The schema's table (`last_ddl`) is `UNLOGGED`. No
  publication, standby or WAL archive carries it, not even a `FOR ALL TABLES` publication.
- **One message per statement.** For every DDL statement (including statements in functions, DO
  blocks and multi-statement strings), the trigger emits one message with prefix `peerdb_ddl`.
  A `peerdb_ddl_pad` message follows it, so a later change in the same transaction never shares
  its LSN, even inside a user's savepoint.
- **State, not text.** Each message lists the collected commands and dropped objects, and the state
  after the statement (`post`) of every affected relation and user type:
  - columns, keyed by attnum, with whether the default is immutable and the stored missing value;
  - constraints (with deferrability), indexes, triggers and policies;
  - RLS, reloptions, ACL and comments;
  - parents and children (partitions and inheritance), and the type of a typed table;
  - the types, functions, sequences and extensions the table depends on.

  Objects are identified by OID, so renames are diffs and not drops and creates. A dropped object
  has a `null` post. The query text is sent only as a diagnostic.
- **Stable text.** `capture()` and `baseline()` pin `DateStyle`, `IntervalStyle`, `TimeZone`,
  `bytea_output` and `extra_float_digits`, so defaults, missing values and partition bounds read
  back as the same values on the destination, whatever the session that ran the DDL had set.
- **The before state lives on the destination.** Each new message is diffed against the state
  stored in `peerdb_ddl_object_state`. The source starts it with a `baseline` message, emitted
  right after the slot is created and when tables are added. The baseline describes the mirrored
  tables, their partitions and inheritance children, and all user types.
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
  snapshot visibly lags: duplicate catalog rows, or a "cache lookup failed" error. `READ
  UNCOMMITTED` runs as `READ COMMITTED`, so it is not a snapshot.
- **What isn't ordered.** `CREATE INDEX`, `DROP INDEX` and `GRANT`/`REVOKE` don't take these
  locks; ordering them would bring back deadlocks between transactions that create indexes on
  several tables. The destination makes up for it:
  - ACLs come only from `scope: acl` messages, unless the owner changed.
  - Messages from `REPEATABLE READ` or `SERIALIZABLE` transactions carry `snapshot: true`. From
    those, the destination takes only the index changes their own statement made.
  - A `CREATE INDEX` message replaces the stored copy of the index it created. A message that
    commits while `CREATE INDEX CONCURRENTLY` finishes can describe that index as not yet valid.
- **Extensions.** An extension's script and the members `DROP EXTENSION` drops are not user DDL,
  but `sql_drop` cannot tell them apart: their `pg_depend` rows are gone by then.
  `note_extension()` runs before the command. For `CREATE`/`ALTER EXTENSION` it sets a flag that
  makes `sql_drop` skip until `ddl_command_end` clears it. For `DROP EXTENSION` it records every
  extension member, with its internal and auto dependents, which `sql_drop` leaves out. User
  objects that the cascade drops (a column of the extension's type, a function that takes it) are
  still captured.
- **Cascades.** A composite type that loses an attribute, or a domain that loses a constraint, to a
  cascade is described again. `ALTER TYPE ... CASCADE` describes the typed tables of the type.
- **Emit outside the exception block.** The message is emitted after the trigger's exception
  block. A message logged inside its subtransaction can be decoded after the parent transaction's
  next change.
- **Failures don't break the user's DDL.** Errors inside the block become an `{"error": ...}`
  message instead of failing the user's statement. Serialization failures, deadlocks, lock
  timeouts and cancels are re-raised.
- **Size limit.** A message over 32 MB, from a statement that touches very many objects, is sent
  as an error message instead. Normalize stops and pages, and the affected tables need a resync.
- **Linear cost.** States are accumulated in `jsonb[]` and each dependency's state is computed
  once, so the cost of a message grows linearly with the objects it describes.

## Partitions and inheritance

Only roots are mirrored: mirror validation rejects a partition or an inheritance child as a source
table when `replicate_ddl` is on. The descendants of a mirrored table replicate with it, under
their source schema and name, as the schema dump created them.
- **DDL on a parent describes the parent only.** Postgres recurses into the children without
  reporting them, and the destination's own recursion reproduces the change. The parent's state
  lists its children (`oid`, `schema`, `name`, partition bound), and carries the rewrite reasons
  of the children the statement rewrote.
- **Membership is a diff of that list.** `ATTACH`, `DETACH` (including `CONCURRENTLY`),
  `CREATE ... PARTITION OF`, `INHERIT`, `NO INHERIT` and dropping a child change the list. A child
  that left is named by the stored list, so nothing has to name it on the source. Statements that
  report only the child (`CREATE ... PARTITION OF`, `[NO] INHERIT`, `DROP TABLE`) have the stored
  parent state updated from the child's parents before planning.
- **DDL local to a descendant** (an index, constraint, setting or comment on one partition)
  replicates: descendants of a mirrored table are planned like mirrored tables, without the column
  changes they inherit (a column is inherited when `attinhcount > 0`, which includes the columns of
  a table attached as a partition).
- **Typed tables** (`CREATE TABLE ... OF type`) take their columns from the type. `ALTER TYPE ...
  CASCADE` describes them, and the destination's own `ALTER TYPE ... CASCADE` changes their columns.
- **Routing.** The puller keeps its child-to-parent relid map in step with the hierarchy the
  messages describe, so a detached child's rows stop being routed to the parent.

## Pull (`source.go`, called from `flow/connectors/postgres/cdc_ddl.go`)

Messages become `DDLRecord`s at their WAL position:
- they count like rows, so the slot is never acknowledged past an unsaved DDL;
- they carry the mirrored relids they describe.

With replicate_ddl, RelationMessages produce no schema deltas: captured DDL drives schema
changes. A `peerdb_ddl` message that can't be read (not capture's JSON, or a payload version this
PeerDB doesn't know) stops the pull with a blocking `DDLReplicationError`, since skipping it could
lose DDL.

## Sync and normalize (`apply.go`, called from `flow/connectors/postgres/normalize_ddl.go`)

- **Sync.** Sync writes DDLRecords to `peerdb_ddl_log` in the raw-rows transaction. It stamps
  each raw row with the number of DDL statements before it in the batch (`_peerdb_ddl_seq`).
- **Normalize.** Normalize merges a batch segment by segment. Between segments it applies the
  statements `ddl.PlanMessage` derives from the stored state and the message's `post`, all in the
  batch's transaction, under `session_replication_role = replica`.
- **No concurrent tables.** `PEERDB_POSTGRES_NORMALIZE_PARALLELISM` doesn't apply to a mirror
  with replicate_ddl: each batch is merged in that one transaction, with no worker connections.
  A table merged on a connection of its own could not see the batch's uncommitted DDL, so its rows
  would not apply in order with it. Mirrors without replicate_ddl normalize as that setting says.
- **Object state.** The new state is written to `peerdb_ddl_object_state` in the same
  transaction, so a retried batch diffs against the same before state.
- **Managed functions and sequences.** Normalize also stores the state of every function and
  sequence a replicated relation depends on, which it ensured on the destination. Only those are
  changed and dropped there: the destination can have an unrelated object of the same name. One
  stays managed until it is dropped, and its stored name is where a rename starts from.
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
  commit. Its key columns are the ones the source's WAL identifies rows by, picked as at mirror
  setup: the replica identity index's under `REPLICA IDENTITY USING INDEX`, else the primary key's,
  else every column under `REPLICA IDENTITY FULL`. Without a replica identity (`NOTHING`, or its
  index or the primary key dropped), the source refuses updates and deletes, so the key only
  matches inserts: the primary key if there is one, else the previous key.
- **Commit points.** `ALTER TYPE ... ADD VALUE` is hoisted into a commit point, because the value
  cannot be used in the transaction that added it. `peerdb_ddl_progress` lets a retry resume there.
- **Trigger modes.** Under `session_replication_role = replica`, `ENABLE REPLICA` and
  `ENABLE ALWAYS` triggers fire, and the stream already has what the source's trigger did, so
  firing it again would do it twice. Replicated DDL gives an `ENABLE ALWAYS` trigger `ENABLE` on
  the destination, which still fires for the destination's own writes as on the source, and an
  `ENABLE REPLICA` trigger `DISABLE`, as the source does not fire it for its own writes either.
  Each such statement logs a notice. Triggers the schema dump created keep the source's mode: an
  operator sets them the same way before the mirror starts.
- **Drift check.** Before DDL on a table is applied, normalize checks that the destination has the
  columns the source had before it.

## Paging

`DDLReplicationError` is classified `NOTIFY_DDL_REPLICATION`.
- **Blocking: normalize stops, and every retry pages.** This covers capture errors, planning or
  statement failures, and destination drift.
- **Non-blocking: logged once, and replication continues.** This covers table rewrites that
  recomputed values the destination cannot reproduce (a volatile default, a custom `USING`), a
  dropped mirrored table (the destination table is kept), a table attached as a partition with
  rows of its own, a renamed enum label's former name used again, and owner/grant/policy
  statements for roles the destination lacks.

## Topologies

- **Chains carry DDL through.** DDL that PeerDB applies to a database that is itself a captured
  source fires its triggers like any other DDL, so A → X → B replicates A's DDL to B. On X, the
  triggers also capture PeerDB's own setup DDL; it describes no mirrored table and is ignored
  downstream.
- **Bidirectional DDL replication is not supported.** With A → B and B → A both replicating DDL,
  each applied statement is captured again and sent back. Mirror validation rejects a mirror that
  replicates DDL when one already replicates DDL between the same two peers in the other direction.
  It compares peers, not databases: two peers for the same database are not detected.

## What it cannot see

- **DDL that fires no event trigger.** This includes single-user mode, `event_triggers = off`
  (17+), disabled triggers, direct catalog edits, shared objects (roles, databases, tablespaces),
  and REINDEX before 17. The next captured DDL on the object diffs against the stored state, so a
  missed change is folded into it.
- **Column privileges.** `GRANT` and `REVOKE` on columns (`pg_attribute.attacl`) aren't
  replicated. Capture and the ACL refresh read only table privileges (`relacl`).
- **Renamed enum labels inside composite and range values.** A row written with an enum label by
  a transaction that commits after `ALTER TYPE ... RENAME VALUE` is decoded with the old label.
  Normalize keeps each label's former names, keyed by its OID, and rewrites them in raw rows before
  merging (`enum_labels.go`): in columns of the enum, of domains over it, and of arrays of either,
  element by element. A label inside a composite or range value, or inside an array of a domain
  over an array, is not rewritten. Such a row fails to merge, and normalize pages.
- **A renamed enum label's former name used again.** Once `ADD VALUE` or another rename makes a
  former name a label of the type again, a row with that name may hold either label, and the text
  cannot tell them apart. Normalize stops rewriting the name, merges such rows as written, and pages
  (non-blocking): a row of a transaction that began before the first rename and commits after this
  statement differs from the source, and the tables with columns of the type need a resync.
- **Values recomputed by a table rewrite**, and sequence values. These are never decoded.
- **Rows a table had before it was attached as a partition.** They were never decoded.
- **Rows inserted by `CREATE TABLE AS`.** They are decoded before the DDL message. New tables
  aren't added to the mirror automatically.
- **Renaming or moving a mirrored table.** It is not applied, because table mappings are by name.
  The mapping keeps the table's former name, so normalize finds a stored table's mapping by the
  source OID its destination table's schema records (`TableSchema.table_oid`), never by the stored
  name, and later DDL and enum label rewrites still reach the table.
