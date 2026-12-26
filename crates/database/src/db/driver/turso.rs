//! Remote Turso/libSQL connection bootstrap.
//!
//! This module owns the remote database handle for as long as its physical connection is alive.
//! The shared driver dispatch owns this adapter for the lifetime of a pooled connection.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::config::database::TursoOptions;
use crate::db::Value;

use super::error::DatabaseError;
use super::turso_hrana::HranaClient;
use futures_util::stream::BoxStream;
use futures_util::StreamExt as _;

/// A remote libSQL database and one connection backed by its HTTP client.
pub(crate) struct TursoConn {
    // Keep the database (and its HTTP client) alive for the connection's lifetime.
    _database: libsql::Database,
    connection: libsql::Connection,
    transaction: Option<libsql::Transaction>,
    // First-party Hrana session; the libSQL adapter remains temporarily for row decoding
    // while the transport migration is completed.
    hrana: HranaClient,
    broken: Arc<AtomicBool>,
}

impl TursoConn {
    /// Build the remote client and establish its first logical connection within the pool deadline.
    pub(crate) async fn connect(
        options: &TursoOptions,
        deadline: tokio::time::Instant,
    ) -> Result<Self, DatabaseError> {
        let token = options.auth_token.clone();
        let hrana = HranaClient::new(&options.url, token.clone())?;
        let build = libsql::Builder::new_remote(options.url.clone(), token.clone()).build();
        let database = tokio::time::timeout_at(deadline, build)
            .await
            .map_err(|_| DatabaseError::PoolTimedOut)?
            .map_err(|error| {
                DatabaseError::Protocol(format!(
                    "Turso connection failed: {}",
                    error.to_string().replace(&token, "[redacted]")
                ))
            })?;
        let connection = database.connect().map_err(|error| {
            DatabaseError::Protocol(format!(
                "Turso connection initialization failed: {}",
                error.to_string().replace(&token, "[redacted]")
            ))
        })?;

        Ok(Self {
            _database: database,
            connection,
            transaction: None,
            hrana,
            broken: Arc::new(AtomicBool::new(false)),
        })
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.broken.load(Ordering::Acquire)
    }

    fn error_mapper(&self) -> impl Fn(libsql::Error) -> DatabaseError + 'static {
        let broken = Arc::clone(&self.broken);
        move |error| map_error_with_state(error, &broken)
    }

    /// Check that the remote endpoint can execute a trivial read.
    pub(crate) async fn ping(&mut self) -> Result<(), DatabaseError> {
        let stmt = super::turso_hrana::statement("SELECT 1", &[], 6, true)?;
        self.hrana.pipeline(vec![serde_json::json!({
            "type": "execute",
            "stmt": stmt,
        })]).await?;
        Ok(())
    }

    /// Start a libSQL transaction. The caller owns the returned transaction and must
    /// commit or roll it back before issuing further operations on this adapter connection.
    pub(crate) async fn begin_transaction(&mut self) -> Result<(), DatabaseError> {
        let map_error = self.error_mapper();
        if self.transaction.is_some() {
            return Err(DatabaseError::Protocol("Turso transaction is already active".into()));
        }
        self.transaction = Some(self.connection.transaction().await.map_err(|error| map_error(error))?);
        Ok(())
    }

    pub(crate) async fn commit_transaction(&mut self) -> Result<(), DatabaseError> {
        let map_error = self.error_mapper();
        let transaction = self.transaction.take().ok_or_else(|| DatabaseError::Protocol("no active Turso transaction".into()))?;
        transaction.commit().await.map_err(|error| map_error(error))
    }

    pub(crate) async fn rollback_transaction(&mut self) -> Result<(), DatabaseError> {
        let map_error = self.error_mapper();
        let transaction = self.transaction.take().ok_or_else(|| DatabaseError::Protocol("no active Turso transaction".into()))?;
        transaction.rollback().await.map_err(|error| map_error(error))
    }

    /// Whether the underlying connection is currently in autocommit mode.
    pub(crate) fn is_autocommit(&self) -> bool {
        self.transaction.is_none()
    }

    /// Number of rows changed by the most recent statement on this connection.
    pub(crate) fn changes(&self) -> u64 {
        self.connection.changes()
    }

    /// Last inserted row identifier reported by libSQL.
    pub(crate) fn last_insert_rowid(&self) -> i64 {
        self.connection.last_insert_rowid()
    }

    /// Execute a statement without bound parameters.
    pub(crate) async fn execute_simple(
        &mut self,
        sql: &str,
    ) -> Result<super::DriverResult, DatabaseError> {
        let map_error = self.error_mapper();
        let rows_affected = if let Some(transaction) = &self.transaction {
            transaction.execute(sql, ()).await.map_err(|error| map_error(error))?
        } else {
            self.connection.execute(sql, ()).await.map_err(|error| map_error(error))?
        };
        Ok(super::DriverResult {
            rows_affected,
            last_insert_id: Some(super::LastInsertId::Signed(self.last_insert_rowid())),
        })
    }

    /// Execute a parameterized statement.
    pub(crate) async fn execute(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<super::DriverResult, DatabaseError> {
        let map_error = self.error_mapper();
        let encoded = encode_params(params, time_precision)?;
        let rows_affected = if let Some(transaction) = &self.transaction {
            transaction.execute(sql, encoded).await.map_err(|error| map_error(error))?
        } else {
            self.connection.execute(sql, encoded).await.map_err(|error| map_error(error))?
        };
        Ok(super::DriverResult {
            rows_affected,
            last_insert_id: Some(super::LastInsertId::Signed(self.last_insert_rowid())),
        })
    }

    /// Fetch all rows from a parameterized query.
    pub(crate) async fn query_all(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<Vec<libsql::Row>, DatabaseError> {
        let map_error = self.error_mapper();
        let encoded = encode_params(params, time_precision)?;
        let mut rows = if let Some(transaction) = &self.transaction {
            transaction.query(sql, encoded).await.map_err(|error| map_error(error))?
        } else {
            self.connection.query(sql, encoded).await.map_err(|error| map_error(error))?
        };
        let mut result = Vec::new();
        while let Some(row) = rows.next().await.map_err(|error| map_error(error))? {
            result.push(row);
        }
        Ok(result)
    }

    /// Fetch the first row from a parameterized query, if one exists.
    pub(crate) async fn query_one(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<Option<libsql::Row>, DatabaseError> {
        let map_error = self.error_mapper();
        let encoded = encode_params(params, time_precision)?;
        let mut rows = if let Some(transaction) = &self.transaction {
            transaction.query(sql, encoded).await.map_err(|error| map_error(error))?
        } else {
            self.connection.query(sql, encoded).await.map_err(|error| map_error(error))?
        };
        rows.next().await.map_err(|error| map_error(error))
    }

    /// Execute a parameterized Hrana batch and preserve each step's rows and metadata.
    pub(crate) async fn query_batch(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<Vec<(Vec<super::turso_row::TursoRow>, super::DriverResult)>, DatabaseError> {
        let statements = super::turso_hrana::split_statements(sql);
        if statements.is_empty() {
            return Ok(Vec::new());
        }

        // The framework batch API accepts one flat positional parameter slice. Distribute
        // it across SQL statements by each statement's placeholder count, preserving order.
        let mut offset = 0;
        let mut statement_params = Vec::with_capacity(statements.len());
        for statement in &statements {
            let count = super::turso_hrana::positional_parameter_count(statement);
            let end = offset.checked_add(count)
                .ok_or_else(|| DatabaseError::Encode("too many Turso query parameters".into()))?;
            if end > params.len() {
                return Err(DatabaseError::Encode(
                    "not enough positional parameters for Turso batch".into(),
                ));
            }
            statement_params.push((*statement, &params[offset..end]));
            offset = end;
        }
        if offset != params.len() {
            return Err(DatabaseError::Encode(
                "too many positional parameters for Turso batch".into(),
            ));
        }

        let batch = super::turso_hrana::batch(&statement_params, time_precision, true)?;
        let responses = self.hrana.pipeline(vec![serde_json::json!({
            "type": "batch",
            "batch": batch,
        })]).await?;
        let result = responses.first()
            .and_then(|response| response.get("result"))
            .ok_or_else(|| DatabaseError::Protocol("Turso batch response omitted its result".into()))?;
        let step_results = result.get("step_results").and_then(serde_json::Value::as_array)
            .ok_or_else(|| DatabaseError::Protocol("Turso batch response omitted step results".into()))?;
        let step_errors = result.get("step_errors").and_then(serde_json::Value::as_array);

        let mut output = Vec::with_capacity(step_results.len());
        for (index, step) in step_results.iter().enumerate() {
            if let Some(error) = step_errors.and_then(|errors| errors.get(index))
                .filter(|error| !error.is_null())
            {
                let message = error.get("message").and_then(serde_json::Value::as_str)
                    .unwrap_or("Turso batch statement failed");
                return Err(DatabaseError::Protocol(message.to_owned()));
            }
            if step.is_null() {
                output.push((Vec::new(), super::DriverResult::default()));
                continue;
            }
            let columns = step.get("cols").and_then(serde_json::Value::as_array)
                .ok_or_else(|| DatabaseError::Protocol("Turso batch step omitted columns".into()))?
                .iter()
                .map(|column| column.get("name").and_then(serde_json::Value::as_str).unwrap_or("").to_owned())
                .collect::<Vec<_>>();
            let rows = step.get("rows").and_then(serde_json::Value::as_array)
                .ok_or_else(|| DatabaseError::Protocol("Turso batch step omitted rows".into()))?
                .iter()
                .map(|row| {
                    let values = row.as_array()
                        .ok_or_else(|| DatabaseError::Protocol("invalid Turso batch row".into()))?;
                    super::turso_row::TursoRow::from_hrana(&columns, values)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let rows_affected = step.get("affected_row_count")
                .and_then(serde_json::Value::as_u64).unwrap_or(0);
            let last_insert_id = step.get("last_insert_rowid")
                .and_then(serde_json::Value::as_str)
                .and_then(|value| value.parse::<i64>().ok())
                .map(super::LastInsertId::Signed);
            output.push((rows, super::DriverResult { rows_affected, last_insert_id }));
        }
        Ok(output)
    }

    /// Stream rows from Hrana's HTTP cursor endpoint without buffering the result set.
    pub(crate) async fn query_stream(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<BoxStream<'static, Result<super::turso_row::TursoRow, DatabaseError>>, DatabaseError> {
        let stmt = super::turso_hrana::statement(sql, params, time_precision, true)?;
        let batch = serde_json::json!({
            "steps": [{ "stmt": stmt }]
        });
        let mut entries = self.hrana.cursor(batch).await?;
        let stream = async_stream::try_stream! {
            let mut columns: Vec<String> = Vec::new();
            while let Some(entry) = entries.next().await {
                let entry = entry?;
                match entry.get("type").and_then(serde_json::Value::as_str) {
                    Some("step_begin") => {
                        let cols = entry.get("cols").and_then(serde_json::Value::as_array)
                            .ok_or_else(|| DatabaseError::Protocol("Turso cursor omitted column metadata".into()))?;
                        columns = cols.iter().map(|column| {
                            column.get("name").and_then(serde_json::Value::as_str).unwrap_or("").to_owned()
                        }).collect();
                    }
                    Some("row") => {
                        let values = entry.get("row").and_then(serde_json::Value::as_array)
                            .ok_or_else(|| DatabaseError::Protocol("Turso cursor returned an invalid row".into()))?;
                        yield super::turso_row::TursoRow::from_hrana(&columns, values)?;
                    }
                    Some("step_error") | Some("error") => {
                        let message = entry.get("error").and_then(|error| error.get("message"))
                            .and_then(serde_json::Value::as_str).unwrap_or("Turso query failed");
                        Err(DatabaseError::Protocol(message.to_owned()))?;
                    }
                    Some("step_end") => {},
                    _ => Err(DatabaseError::Protocol("unknown Turso cursor entry".into()))?,
                }
            }
        };
        Ok(Box::pin(stream))
    }

    /// Read result metadata without requiring the query to return a row.
    pub(crate) async fn column_names(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<Vec<String>, DatabaseError> {
        let map_error = self.error_mapper();
        let encoded = encode_params(params, time_precision)?;
        let rows = if let Some(transaction) = &self.transaction {
            transaction.query(sql, encoded).await.map_err(|error| map_error(error))?
        } else {
            self.connection.query(sql, encoded).await.map_err(|error| map_error(error))?
        };
        Ok((0..rows.column_count())
            .map(|index| rows.column_name(index).unwrap_or("").to_owned())
            .collect())
    }

    /// Access the underlying libSQL connection for adapter operations.
    pub(crate) const fn connection(&self) -> &libsql::Connection {
        &self.connection
    }
}

fn map_error_with_state(error: libsql::Error, broken: &AtomicBool) -> DatabaseError {
    let mapped = map_error(error);
    if mapped.is_lost_connection() {
        broken.store(true, Ordering::Release);
    }
    mapped
}

fn map_error(error: libsql::Error) -> DatabaseError {
    // libSQL reports SQLite engine failures with the extended SQLite result code.
    // Preserve that code and normalize constraint/busy/locked errors just like the
    // local SQLite adapter, so callers can use the same error predicates for Turso.
    if let libsql::Error::SqliteFailure(code, message) = error {
        let kind = super::error::classify_sqlite(code);
        return DatabaseError::Database(super::ServerError {
            message,
            code: Some(code.to_string()),
            mysql_errno: None,
            constraint: None,
            routine: None,
            kind,
        });
    }

    // Keep provider details private: transport errors can contain request metadata or
    // credentials. Classify known session failures so the pool will discard this lease.
    let message = error.to_string().to_ascii_lowercase();
    let lost_connection = [
        "connection reset",
        "connection aborted",
        "broken pipe",
        "unexpected eof",
        "not connected",
        "stream expired",
        "invalid baton",
        "transaction lost",
        "transaction has been lost",
        "connection closed",
        "failed to connect",
        "connectionfailed",
        "connection failed",
        "http2 stream",
        "hyper::error",
    ]
    .iter()
    .any(|needle| message.contains(needle));

    if lost_connection {
        DatabaseError::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "Turso remote session was lost",
        ))
    } else {
        DatabaseError::Protocol("Turso request failed".into())
    }
}


/// Encode framework values using libSQL's SQLite-compatible wire types.
///
/// Temporal values intentionally use the same canonical text representation as the SQLite
/// adapter. libSQL has no native decimal, JSON, UUID, ULID, or vector parameter types, so
/// scalar structured values are represented as text; vectors remain unsupported.
pub(crate) fn encode_params(
    params: &[Value<'static>],
    time_precision: u8,
) -> Result<Vec<libsql::Value>, DatabaseError> {
    let mut out = Vec::with_capacity(params.len());
    for value in params {
        if value.is_null() {
            out.push(libsql::Value::Null);
            continue;
        }

        let param = match value {
            Value::Boolean(Some(value)) => libsql::Value::Integer(i64::from(*value)),
            Value::SmallInteger(Some(value)) => libsql::Value::Integer(i64::from(*value)),
            Value::Integer(Some(value)) => libsql::Value::Integer(i64::from(*value)),
            Value::BigInteger(Some(value)) => libsql::Value::Integer(*value),
            Value::UnsignedInteger(Some(value)) => {
                let signed = i64::try_from(*value)
                    .map_err(|_| DatabaseError::Encode(format!("unsigned integer {value} exceeds i64::MAX")))?;
                libsql::Value::Integer(signed)
            }
            Value::Real(Some(value)) => libsql::Value::Real(f64::from(*value)),
            Value::Double(Some(value)) => libsql::Value::Real(*value),
            Value::Text(Some(value)) => libsql::Value::Text(value.clone().into_owned()),
            Value::Binary(Some(value)) => libsql::Value::Blob(value.clone().into_owned()),
            Value::Date(Some(value)) => {
                libsql::Value::Text(crate::db::temporal::sqlite::date(*value))
            }
            Value::Time(Some(value)) => libsql::Value::Text(
                crate::db::temporal::sqlite::time(*value, time_precision),
            ),
            Value::DateTime(Some(value)) => libsql::Value::Text(
                crate::db::temporal::sqlite::datetime(*value, time_precision),
            ),
            Value::Timestamp(Some(value)) => libsql::Value::Text(
                crate::db::temporal::sqlite::timestamp(*value, time_precision),
            ),
            Value::Decimal(Some(value)) => libsql::Value::Text(value.to_string()),
            Value::Json(Some(value)) => {
                let payload = value
                    .0
                    .as_ref()
                    .map_err(|error| DatabaseError::Encode(error.to_string()))?;
                libsql::Value::Text(payload.to_json_string())
            }
            Value::Uuid(Some(value)) => libsql::Value::Text(value.to_string()),
            Value::Ulid(Some(value)) => libsql::Value::Text(value.to_string()),
            Value::Vector(Some(_)) => {
                return Err(DatabaseError::Encode("Turso doesn't support vector bindings".into()));
            }
            _ => unreachable!("null values handled above"),
        };
        out.push(param);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lost_remote_sessions_mark_the_physical_connection_broken() {
        let broken = AtomicBool::new(false);
        let error = map_error_with_state(
            libsql::Error::ConnectionFailed("connection reset".into()),
            &broken,
        );
        assert!(error.is_lost_connection());
        assert!(broken.load(Ordering::Acquire));
    }

    #[test]
    fn classifies_lost_remote_sessions_for_pool_invalidation() {
        let error = map_error(libsql::Error::ConnectionFailed("connection reset".into()));
        assert!(error.is_lost_connection());

        let error = map_error(libsql::Error::SqliteFailure(1, "constraint failed".into()));
        assert!(!error.is_lost_connection());
    }

    #[test]
    fn maps_sqlite_constraint_and_lock_errors_to_shared_server_kinds() {
        let unique = map_error(libsql::Error::SqliteFailure(2067, "unique constraint".into()));
        assert!(unique.is_unique_violation());
        assert_eq!(unique.as_server_error().and_then(|error| error.code.as_deref()), Some("2067"));

        let foreign_key = map_error(libsql::Error::SqliteFailure(787, "foreign key constraint".into()));
        assert!(foreign_key.is_foreign_key_violation());

        let busy = map_error(libsql::Error::SqliteFailure(5, "database is busy".into()));
        assert_eq!(busy.as_server_error().map(|error| error.kind), Some(super::super::error::ErrorKind::Busy));
    }

    #[test]
    fn encodes_null_and_scalar_values() {
        let values = [
            Value::Boolean(None),
            Value::BigInteger(Some(42)),
            Value::Text(Some("hello".into())),
            Value::Binary(Some(vec![1_u8, 2, 3].into())),
        ];
        let encoded = encode_params(&values, 6).unwrap();

        assert!(matches!(encoded[0], libsql::Value::Null));
        assert!(matches!(encoded[1], libsql::Value::Integer(42)));
        assert!(matches!(&encoded[2], libsql::Value::Text(value) if value == "hello"));
        assert!(matches!(&encoded[3], libsql::Value::Blob(value) if value == &[1, 2, 3]));
    }

    #[test]
    fn rejects_unsigned_values_outside_sqlite_integer_range() {
        let error = encode_params(&[Value::UnsignedInteger(Some(u64::MAX))], 6).unwrap_err();
        assert!(matches!(error, DatabaseError::Encode(_)));
    }

    #[test]
    fn rejects_vector_bindings() {
        let error = encode_params(&[Value::Vector(Some(vec![0.1_f32, 0.2].into()))], 6).unwrap_err();
        assert!(matches!(error, DatabaseError::Encode(_)));
    }
}
