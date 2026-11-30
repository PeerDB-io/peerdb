## Security and external impact

- High: Changes should not include addition of outputs through stdout, stderr or logs that might contain PII or Secret information. Play special attention to printing passwords and access tokens.
- High: When changes are bumping dependencies (this is often the case when the PR author is `app/renovate`), check whether the version bump brings regressions. For this: Read the upstream release notes and commit log for the bumped range in the library repository. Highlight your findings in the PR review.
- High: Catch changes that make the public ClickPipes docs stale, so that the author remembers to update them. The docs are checked out at `clickhouse-docs/docs/integrations/clickpipes/`. If the change makes a statement in them false (for example about a setting, a default, a limit, a supported type or version, or what can be edited after creation), post a reminder: quote the sentence, link it at `https://github.com/ClickHouse/ClickHouse/blob/master/docs/integrations/clickpipes/<path>`, and say what changed. This is a reminder, not a blocker. Do not flag missing docs for new behavior.

## Known tricky areas

- High: For changed files under a path listed in `docs/tricky-areas.md`, read that area's section and check the change against its "What to watch for in a PR" points. Name the section in the finding. If the change fixes a trap or contradicts the section, ask for the section to be updated in the same PR.

## Rules in CLAUDE.md

Flag violations of the "Writing code" and "Writing tests" rules in `.claude/CLAUDE.md`. They are Medium unless listed
here:

- High: fail loudly, typed errors, no per-record or per-batch queries, the Temporal 2MB payload limit, tests that
  must fail when the fix is reverted, and not deleting or weakening existing tests.
- Low: comments and `//nolint` reasons.

## Correctness across paths and variants

- High: Behavior that differs between the snapshot/QRep path, the CDC path, table addition and `ADD COLUMN`. This
  covers value conversion, column projection and nullability.
- High: Changes to a source connector that skip one of its variants. Check MySQL vs MariaDB and the binlog
  position vs GTID modes, PostgreSQL partitioned and inherited tables, and private link or SSH hostnames.

## Concurrency

- High: Goroutine leaks on a read that can hang, channels closed more than once or never, sends that ignore context
  cancellation, a `PgConn` used without `replLock`, and a value mutated after it was sent on a channel.

## Performance

- High: New Temporal heartbeats on hot paths, since heartbeats are billable.

## CI and PR scope

- Medium: Changes to the Tiltfile, `.github/workflows`, CI path filters or `generate-test-environment.sh` that are
  not mirrored in the other places that must stay in sync with them.
- Low: Changes the PR description does not mention, such as edits to an unrelated connector. Ask whether they
  belong in this PR.
