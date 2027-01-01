# River Coding Guidelines

## Language Guides

- **Go**: before writing, changing, or reviewing Go code, tests, or module files (`go.mod`, `go.sum`, `go.work`) anywhere in this repo, read [`docs/agents/go.md`](docs/agents/go.md) in full. Skip it when you only read Go for reference, such as to check a port's behavior against it.

## Running Tests and Lint

Run these from the repository root. `make test` and `make lint` cover the Go modules, not the ports.

| Language | Tests | Lint | Setup and details |
| --- | --- | --- | --- |
| Go | `make test` | `make lint` | `docs/development.md` |
| Java | `make test/java` | `make lint/java` | `java/docs/development.md` |
| JavaScript | `make test/js` | `make lint/js` | `js/docs/development.md` |
| Ruby | `make test/ruby` | `make lint/ruby typecheck/ruby` | `ruby/docs/development.md` |
| Rust | `make test/rust` | `make lint/rust` | `rust/docs/development.md` |

- Always run the test and lint commands for every language you changed before considering a task complete, unless told otherwise.
- The ports' default test commands don't always cover both databases, and can skip Postgres tests when no database is configured. When a change affects database behavior, follow the port's development doc to test it on both Postgres and SQLite.
- Only run database tests against a disposable database. Some suites, such as `make test/js/integration`, truncate River's tables.
- If your execution environment has a sandbox/permission model, run these commands unsandboxed (full permissions) so results match local dev and CI.

## Generated Files

Run `make generate` after changing a sqlc query or a database migration. It regenerates the Go sqlc code, the cross-language conformance fixtures, and each port's copy of the migrations.

A new migration also has to be registered by hand in the Rust crate: update `MIGRATION_VERSION_LATEST` and the Postgres and SQLite migration lists in `rust/riverqueue-migrate/src/`.

## Code Style

These apply in every language:

- Prefer context-rich errors.
- Review a lint rule before disabling it.
- Document exported or public types, functions, and methods.
- Don't reorganize existing code unless asked.
- Keep developer comments out of the SQL that's sent to the database. Use code comments for SQL in code, and notes above the query in `.sql` files.

## Cross-Language Parity

This repo holds the Go reference implementation and its ports (`java/`, `js/`, `ruby/`, `rust/`). The ports aim for full compatibility with Go and with each other.

- **One PR for all languages**: when adding a feature or fixing a bug in shared behavior, change Go and every affected port in the same PR. Splitting the work by language makes it hard to verify that the implementations still agree.
- **Check every port, even when the report names one**: a bug found in one port often exists in the others, and in the Go reference. Confirm which implementations are affected before scoping the fix.
- **Same tests everywhere**: give each affected implementation an equivalent test for the behavior, on every database it supports.
- **Same queries everywhere**: a given operation should run essentially the same SQL in every port. Go's `riverdriver/*/internal/dbsqlc/*.sql` files are the reference for each database: the Postgres drivers in Java, JavaScript, Ruby, and Rust should run the same statements as Go's `riverpgxv5`, and the SQLite drivers the same as `riversqlite`. Differ only where it's essential: to work with a language's driver (such as placeholders or how arrays are passed), or because a database engine has different types, features, or ways to make a query fast. Personal style and convenience aren't reasons.
- **Change queries together**: when you add or change a query, or how it's called (batch size, looping, transactions, or whose clock it uses), make the same change in every affected port in the same PR, for each database it applies to.
- **Fix query differences instead of documenting them**: if a port's query differs from Go's in a way that matters to the behavior you're changing, align it. Valid reasons to keep a difference are rare. When there is one, explain it in a code comment right where the query lives, not in a differences doc. Matching results aren't enough, because different queries can have different plans, locks, and failure modes.
- **Report unrelated problems instead of fixing them**: a PR fixes only the behavior it's about, in every affected language. If you notice another bug, or another difference from Go, even in a query you're changing, leave it out of the PR and don't add it to a differences doc. Tell the person you're working for where it is and what it affects, and let them decide whether it gets a fix of its own.
- **Document only differences that have to stay**: an API should be idiomatic for its language, but observable behavior should match Go. The port's differences doc (for example `java/DIFFERENCES.md`) is for the few differences that can't or shouldn't be fixed, not for ones that haven't been fixed yet.

## Commit and PR Titles

- When a change affects only a subset of the languages, prefix the PR title and commit subjects with the affected languages in lowercase brackets: `[java]`, `[go]`, or `[go, ruby]`.
- Use `go`, `java`, `js`, `ruby`, and `rust` as the language names. List multiple languages alphabetically, separated by a comma and a space.
- Avoid repeating the language names in the rest of the title when the prefix already makes the scope clear. For example, use `[java] Enforce warning-free builds` instead of `[java] Enforce warning-free Java builds`.
- Omit the prefix for changes that affect all languages or are independent of any particular language, such as repository-wide contributor guidance.

## Terminology

- Prefer "Postgres" over "PostgreSQL".
