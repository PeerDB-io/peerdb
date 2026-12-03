# PeerDB

PeerDB is a streaming ETL/ELT system for replicating data from transactional databases (PostgreSQL, MySQL, MongoDB) to analytical destinations (Snowflake, BigQuery, ClickHouse, S3, Kafka, Elasticsearch, and more).

## Architecture Documentation

See `docs/` for detailed architecture and design documents:

- `docs/peerdb-architecture.md` — Architecture overview: system components, connector matrix, data flows (CDC, QRep, snapshot), type system, configuration, and observability.
- `docs/deep-dive-design-document.md` — Implementation-level deep dive: code-level details for each CDC connector, normalization engine, snapshot system, workflow orchestration, and known limitations.
- `flow/connectors/postgres/ddl/README.md` — Postgres → Postgres DDL replication: event-trigger capture, pull, segmented normalize, paging, and what it cannot see.
- `docs/tricky-areas.md` — Tricky code areas: what to watch for in a PR and known traps. Read the matching section before changing or reviewing files under its paths.

## Writing code

These rules come from recurring human review feedback.

- Search for an existing helper, constant or framework before writing one. Examples: `pgx.CollectRows` / `pgx.ForEachRow`
  instead of manual `rows.Next()` loops, `common.ParseTableIdentifier` and `QualifiedTable` for table names,
  `utils.FullTablePartition`, `shared.DivCeil`, and the version-aware ClickHouse settings in
  `flow/internal/clickhouse/settings.go`. Never parse, split or quote identifiers by hand.
- Keep it simple. Inline helpers that have a single caller, and don't add constructors, interfaces or options for
  future use. Do extract logic that would otherwise be duplicated and could drift.
- Comments explain why, never what. Don't restate the code, write long comments for one-liners, mention tasks,
  tickets, benchmarks or what the code used to do, or leave TODOs that belong in a ticket. Every `//nolint` names the
  linter and gives a reason: `//nolint:govet // test code`.
- Fail loudly instead of falling back silently. Return transient and network errors so the activity retries; don't
  default to "unknown", skip, or switch to a slower path. Use exhaustive switches with a default error. Reject bad
  configuration during mirror validation (`flow/cmd/validate_mirror.go`, `connectors/*/validate.go`) with a
  `FailedPrecondition` error rather than letting the workflow error-loop.
- Where you can, wrap errors at their source in a typed error from `flow/shared/exceptions/` and classify on that
  type or on the driver's error code in `flow/alerting/classifier.go`. Match on a message string only when the
  library exposes nothing else, and keep the string specific enough that it can't catch unrelated errors. Wrap with
  `%w` or `errors.Join` so `errors.As` keeps working. Put table and schema names in `AdditionalAttributes`.
- Code placement: `flow/pkg` is only for code used by other repositories, and it must not import `flow/shared`.
  Internal shared code goes in `flow/shared` or `flow/internal`. Connector-specific logic stays in the connector
  package; shared activities don't type-switch on connectors.
- Settings placement: user-tunable knobs go in `flow/internal/dynamicconf.go` with a backward-compatible default.
  Peer protos hold connection settings only. Per-table options go on `TableMapping`, and connector-specific options
  go in a proto `oneof`.
- Don't add a catalog, source or destination query per record, per table, per batch or per `PullRecords` call for a
  value that rarely changes. Read it once at connector setup, or batch the queries.
- Keep lists that grow with the number of tables or partitions out of Temporal inputs and state, because of the
  2MB payload limit. Store them in the catalog.
- Logs: put data in slog attributes, not in the message. Use Debug for anything emitted on every `PullRecords`. Log
  an outcome only after the action has succeeded.
- Delete code made dead by your change in the same PR, including unused structs, fields and dynamic settings, and
  logs or configs that still name the old behavior. Keep each PR to one scope.

## Writing tests

- Add tests to the existing `_test.go` file for that code. Don't create a new file for one or two tests.
- Use `testify/require`. Assert exact values, not just "no error" or "non-zero". A test must fail when the fix it
  covers is reverted.
- Cover the non-happy path. When the change touches how rows are read, converted or written, also cover both
  snapshot and CDC, updates and deletes, and mixed-case schema and table names. Changes to validation, setup or
  configuration don't need these. For MySQL changes, cover every flavor in the test matrix, including MariaDB.
- Prefer integration tests against a real database over Temporal e2e tests or hand-crafted protocol bytes.
- A test that needs an environment variable must fail, not skip, when the variable is unset.
- Don't delete or weaken existing tests unless the behavior they cover is removed.

## CI test results

- If the `cidb` tool is available, you can query CI test results for Go code from the `stresshouse` instance's `default.ci_peerdb_test_runs` table. To debug a failing branch, start with:
  `SELECT timestamp, suite_name, compatibility_matrix_id, test, reason, workflow_retry_number, workflow_run_link FROM default.ci_peerdb_test_runs WHERE workflow_head_branch = '<branch>' AND result = 'failure' ORDER BY timestamp DESC`
- The `reason` column holds the full failure trace/log.

## Code reviews guidelines

- If you are deciding whether or not perform a code review, take into account that we always want Renovate PRs to be reviewed. Never classify a Renovate PR as not needing review. This rule overrides any other rule.
- For code reviews, read the instructions at the `.claude/REVIEW.md` file.
