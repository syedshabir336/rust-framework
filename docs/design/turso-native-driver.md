# Native Turso driver

This document tracks the design and acceptance criteria for a first-class Turso
backend. Turso must be implemented through `libsql`; it must not be represented
as a SQLite alias or routed through `rusqlite`.

## Connection configuration

- Add a dedicated `database-turso` feature to the database crate and propagate
  it through the core and public facade feature graphs.
- Add a typed Turso connection option/configuration type where appropriate.
- Recognize the `libsql://` URL scheme (and document any supported local
  `file:` mode separately).
- Support remote authentication tokens without logging or exposing secrets.
- Reject unsupported host overrides and incompatible read/write endpoint
  combinations explicitly.

## Driver implementation

- Add a Turso-specific connection and row adapter backed by `libsql`.
- Add Turso variants to the internal driver options, connection, and row enums.
- Implement connect, ping/health, close, transaction state, and initialization
  SQL behavior.
- Implement parameter conversion for every framework `Value` variant. Reject
  unsupported values with a clear error rather than silently stringifying them.
- Implement row metadata and typed decoding, including nulls, integers, reals,
  text, and blobs, with documented behavior for dates, decimals, JSON, UUIDs,
  and vectors.
- Implement query-all, query-one, execute, returning, result-set, column-name,
  and stream/cursor behavior. If libsql cannot support a framework operation,
  return a deliberate capability error and document it.
- Map libsql errors into the framework's error kinds, including constraint,
  busy/locked, and lost-connection cases.
- Ensure transaction commit/rollback and connection-pool lifecycle semantics
  match the existing driver contract.

## SQL compatibility

- Review schema grammar and migration SQL for SQLite/Turso compatibility.
- Verify generated placeholders and binding behavior against libsql.
- Do not claim full SQLite dialect compatibility without tests covering the
  relevant schema and query-builder operations.

## Acceptance checklist

- [ ] Feature compiles independently with default features disabled.
- [ ] Existing MySQL, PostgreSQL, and SQLite feature combinations still compile.
- [ ] Local libsql database integration tests pass.
- [ ] Remote Turso integration tests pass when credentials are supplied.
- [ ] Authentication token redaction is covered by tests.
- [ ] CRUD, binding types, null handling, returning, transactions, and migrations
      have integration coverage.
- [ ] Pool acquisition, timeout, close, and reconnect behavior are tested.
- [ ] Public configuration and usage examples are documented.
- [ ] App dependency enables `database-turso` only after the framework driver
      passes the above checks.

This is a design/acceptance document, not an implementation claim. The feature
must remain unavailable until the driver and tests are complete.


## Repository integration map

The current driver abstraction is centralized in these files. Keep each change
behind the new feature so existing feature combinations remain unaffected.

| Area | Integration point |
| --- | --- |
| Core public configuration | `crates/core/src/config/database.rs`: `Source`, typed options, and feature-gated exports |
| Driver selection and URL parsing | `crates/database/src/db/driver/options.rs`: `DriverOptions::detect_driver`, `resolve`, `driver`, `same_backend`, `login`, and endpoint diagnostics |
| Connection and row dispatch | `crates/database/src/db/driver/mod.rs`: `DriverConn`, `DriverRow`, and every dispatch method |
| Backend implementation | New `crates/database/src/db/driver/turso.rs` |
| Database crate features/dependencies | `crates/database/Cargo.toml` |
| Core feature propagation | `crates/core/Cargo.toml` |
| Public feature propagation | Root `Cargo.toml`, plus any intermediate crate manifests that expose database drivers |
| Public exports and docs | Existing database config re-exports and database guide |

## Implementation sequence

1. **Confirm the libsql API and MSRV/features.** Select a pinned compatible
   `libsql` release and verify the async builder, remote URL/token handling,
   local database mode, transaction API, row metadata, and value types before
   designing adapters around them.
2. **Land configuration and parsing.** Add the feature-gated Turso options and
   `Source` variant, URL parsing, secret-safe Debug output, and parser tests.
   At this stage, do not expose the feature as usable until the driver exists.
3. **Land the connection/row adapter.** Implement the full internal dispatch
   contract and exhaustive parameter/row conversions, with explicit errors
   for unsupported types or operations.
4. **Propagate the feature.** Wire `database-turso` through each crate that
   exposes database driver features, then compile the minimal and combined
   feature matrices.
5. **Prove behavior.** Add local integration tests first, then opt-in remote
   tests using environment-provided credentials. Exercise CRUD, transactions,
   migrations, streaming, timeouts, and secret redaction.
6. **Enable it in the application.** Only after the framework feature passes
   the checks above should the app dependency enable `database-turso`.

## Important contract questions to settle before implementation

- Does the selected libsql version support all required async operations
  without introducing a blocking runtime boundary?
- Can remote and local connections share one pool abstraction, or do they
  require distinct connection builders?
- Which framework values have a lossless libsql representation, and which
  need a documented encoding or a deliberate unsupported-type error?
- Does the libsql transaction API expose enough state to implement the
  framework's `transaction_active` contract?
- Can query streams safely own their row/connection lifetimes under the
  framework's existing cursor API?


## Verified libsql API notes (0.10.0)

The current docs.rs release is `libsql 0.10.0`. Its documented API provides
`Builder::new_remote(url, auth_token).build().await` for remote HTTP databases,
and `Builder::new_local(path).build().await` for local databases. A database
then creates a connection with `connect()`. The dependency should use
`default-features = false` and explicitly select the required `remote` and/or
`core` capabilities; do not enable embedded-replica/sync features unless the
framework intentionally supports those modes.

The public connection API documents:

- `execute(sql, params)` returning the changed-row count;
- `query(sql, params)` returning `Rows`, with asynchronous `next()`;
- `execute_batch` and `execute_transactional_batch`;
- `transaction()` / `transaction_with_behavior()`;
- `is_autocommit()`, `changes()`, and `total_changes()`.

The row API exposes `column_count`, `column_name`, `column_type`, and
`get_value`. The owned libsql value enum is deliberately small:
`Null`, `Integer(i64)`, `Real(f64)`, `Text(String)`, and
`Blob(Vec<u8>)`. Framework-specific values such as decimals, UUIDs, JSON,
dates, timestamps, unsigned integers, and vectors therefore need explicit,
documented SQLite-compatible encodings and round-trip tests; they must not be
silently coerced.

These API notes do not establish that every framework operation is already
supported. In particular, verify statement/row ownership and `Send`
requirements against the framework's boxed cursor stream before implementing
the stream adapter.


## Additional dispatch and dialect integration points

The driver enum is declared in `crates/database/src/db.rs`, not in the
driver adapter module. Adding a distinct `Driver::Turso` also requires updating
its display name and every exhaustive match that selects SQL dialect behavior.
Turso is SQLite-compatible at the SQL level but is a distinct transport and
runtime backend; keep the driver identity distinct while documenting the
specific SQL grammar it supports.

The `DriverConn` and `DriverRow` enums live in
`crates/database/src/db/driver/mod.rs`. Every method on `DriverConn` is an
exhaustive dispatch point. The implementation must audit the full enum and
all methods rather than adding only the connect/query path. The database
manager in `crates/database/src/db.rs` resolves the selected driver when
registering connections, so `DriverOptions::detect_driver` must identify
Turso even when the feature is disabled only if the intended behavior is to
report a clear disabled-driver error; it must never silently select SQLite.

The framework's SQL dialect decisions are keyed by `Driver`. Before claiming
Turso compatibility, audit at least schema grammar, generated placeholders,
insert-returning behavior, conflict clauses, JSON/vector expressions,
migration introspection, and schema dumps. Reuse SQLite SQL only for
statements proven compatible with Turso/libSQL, not merely because both use
SQLite file formats.

## First vertical slice and stop conditions

The first code PR should be deliberately narrow but compile-complete:

1. Add `database-turso` as an opt-in feature, a secret-redacting typed
   `TursoOptions`, and `Source::Turso`.
2. Parse `libsql://` with an explicit authentication-token source; never
   accept a token in a diagnostic string or expose it through `Debug`.
3. Add `Driver::Turso` and resolve remote options, while rejecting host
   overrides, read/write endpoint overrides, and password-provider usage
   until those semantics are implemented.
4. Add a minimal native `libsql` connection adapter and tests for connect,
   ping, simple execute/query, and token redaction before adding it to the
   public facade feature graph.

Do not merge a public feature that stops at configuration parsing. If the
initial adapter cannot implement the existing connection contract, keep the
feature private/experimental and return explicit unsupported-operation errors
rather than silently emulating another backend.
