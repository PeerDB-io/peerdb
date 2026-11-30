- High severity: Changes should not include addition of outputs through stdout, stderr or logs that might contain PII or Secret information. Play special attention to printing passwords and access tokens.
- High severity: When changes are bumping dependencies (this is often the case when the PR author is `app/renovate`), check whether the version bump brings regressions. For this: Read the upstream release notes and commit log for the bumped range in the library repository. Highlight your findings in the PR review.
- High severity: For changed files under a path listed in `docs/tricky-areas.md`, read that area's section and check the change against its "What to watch for in a PR" points. Name the section in the finding. If the change fixes a trap or contradicts the section, ask for the section to be updated in the same PR.
- High severity: Errors that are swallowed or replaced with a silent fallback. A transient or network error must
  be returned so the activity retries. It must not switch to a default value, "unknown", a skip or a slower path.
  Flag non-exhaustive switches over enums or config values that have no default error.
- High severity: Error classification that matches on message strings or generic library errors instead of a typed
  error from `flow/shared/exceptions/`. Also flag wrapping that breaks `errors.As`, such as `%v` instead of `%w`.
- High severity: A new query against the catalog, source or destination that runs per record, per table, per
  batch, per normalize run or per `PullRecords` call. Also flag new per-event work and new Temporal heartbeats on
  hot paths, since heartbeats are billable. Suggest reading the value once at connector setup or batching the
  queries.
- High severity: Behavior that differs between the snapshot/QRep path, the CDC path, table addition and
  `ADD COLUMN`. This covers value conversion, column projection and nullability.
- High severity: Changes to a source connector that skip one of its variants. Check MySQL vs MariaDB and the
  binlog position vs GTID modes, PostgreSQL partitioned and inherited tables, and private link or SSH hostnames.
- High severity: Concurrency bugs. Look for goroutine leaks on a read that can hang, channels closed more than once
  or never, sends that ignore context cancellation, a `PgConn` used without `replLock`, and a value mutated after it
  was sent on a channel.
- High severity: Temporal workflow inputs or state that grow with the number of tables or partitions, because
  they risk the 2MB payload limit.
- High severity: Tests that would still pass if the fix were reverted. Look for asserts that compare zero to zero,
  checks for "no error" with no check on the value, deleted or weakened existing tests, and missing
  non-happy-path, CDC or mixed-case identifier cases.
- Medium severity: Table identifiers parsed, split on dots or quoted by hand instead of with
  `common.ParseTableIdentifier` / `QualifiedTable` and the connector's `QuoteIdentifier`.
- Medium severity: Code that should be shared or that should be deleted. Flag new helpers that duplicate existing
  ones, and code, fields or dynamic settings that the change leaves unused.
- Medium severity: Changes to the Tiltfile, `.github/workflows`, CI path filters or
  `generate-test-environment.sh` that are not mirrored in the other places that must stay in sync with them.
- Low severity: Changes the PR description does not mention, such as edits to an unrelated connector. Ask whether
  they belong in this PR.
- Low severity: Comments that restate the code, mention tasks or past behavior, or are much longer than the code
  they describe. Flag a `//nolint` that has no reason.
- High severity: Catch changes that make the public ClickPipes docs stale, so that the author remembers to update them. The docs are checked out at `clickhouse-docs/docs/integrations/clickpipes/`. If the change makes a statement in them false (for example about a setting, a default, a limit, a supported type or version, or what can be edited after creation), post a reminder: quote the sentence, link it at `https://github.com/ClickHouse/ClickHouse/blob/master/docs/integrations/clickpipes/<path>`, and say what changed. This is a reminder, not a blocker. Do not flag missing docs for new behavior.
