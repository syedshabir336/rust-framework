# Native Turso driver

This document tracks the design and acceptance criteria for a first-class Turso
backend. The current implementation speaks the libSQL Hrana 3 HTTP protocol
directly for remote databases; it is a distinct transport and connection type,
not a SQLite alias and never routes through `rusqlite`. The current scope is
remote Turso only; local `file:` databases and embedded replicas are not
implemented.

## Connection configuration

- Add a dedicated `database-turso` feature to the database crate and propagate
  it through the core and public facade feature graphs.
- Add a typed Turso connection option/configuration type where appropriate.
- Recognize `libsql://` through typed options; local `file:` mode is
  explicitly unsupported in this remote-only implementation.
- Support remote authentication tokens without logging or exposing secrets.
- Reject unsupported host overrides and incompatible read/write endpoint
  combinations explicitly.

## Driver implementation

- Add a Turso-specific connection and row adapter backed by the Hrana 3 HTTP
  protocol for remote libSQL servers.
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
- [x] Authentication token redaction is covered by tests.
- [ ] CRUD, binding types, null handling, returning, transactions, and migrations
      have integration coverage.
- [ ] Pool acquisition, timeout, close, and reconnect behavior are tested.
- [x] Public configuration and usage examples are documented.
- [ ] App dependency enables `database-turso` only after the framework driver
      passes the above checks.

This is a design/acceptance document, not an implementation claim. The feature
is opt-in, but it is not production-ready until the remaining compile, protocol,
and integration acceptance checks are complete.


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

1. **Confirm the remote protocol contract.** The implementation currently
   targets Hrana 3 JSON over HTTP. Verify endpoint routing, baton rotation,
   statement/batch semantics, cursor streaming, and value encoding against the
   protocol specification. Local database mode remains out of scope.
2. **Land configuration and parsing.** Add the feature-gated Turso options and
   `Source` variant, URL parsing, secret-safe Debug output, and parser tests.
   At this stage, do not expose the feature as usable until the driver exists.
3. **Land the connection/row adapter.** Implement the full internal dispatch
   contract and exhaustive parameter/row conversions, with explicit errors
   for unsupported types or operations. The current adapter uses Reqwest and
   the Hrana JSON protocol rather than the `libsql` Rust crate.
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


## Verified transport contract

The current implementation does not depend on the `libsql` Rust crate. It
implements Hrana 3 JSON over HTTP with Reqwest and Tokio, so the relevant
compatibility contract is the wire protocol: pipeline responses and baton
rotation, sticky `base_url` routing, statement and batch result structures,
cursor NDJSON framing, and SQLite value encoding. The authoritative protocol
reference is the libSQL project's
[Hrana 3 specification](https://github.com/tursodatabase/libsql/blob/main/docs/HRANA_3_SPEC.md).

The adapter currently covers remote URL/token authentication, statement
execution, conditional multi-step batches, cursor streaming, row decoding,
transactions, and pool health/discard behavior. This does not establish
production readiness: transport-level integration tests, live remote tests,
and the full framework acceptance matrix are still required.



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
