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
