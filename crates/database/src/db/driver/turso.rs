//! Remote Turso/libSQL connection bootstrap.
//!
//! This module owns the remote database handle for as long as its physical connection is alive.
//! The shared driver dispatch owns this adapter for the lifetime of a pooled connection.

use crate::config::database::TursoOptions;
use crate::db::Value;

use super::error::DatabaseError;
use futures_util::stream::BoxStream;

/// A remote libSQL database and one connection backed by its HTTP client.
pub(crate) struct TursoConn {
    // Keep the database (and its HTTP client) alive for the connection's lifetime.
    _database: libsql::Database,
    connection: libsql::Connection,
    transaction: Option<libsql::Transaction>,
}

impl TursoConn {
    /// Build the remote client and establish its first logical connection within the pool deadline.
    pub(crate) async fn connect(
        options: &TursoOptions,
        deadline: tokio::time::Instant,
    ) -> Result<Self, DatabaseError> {
        let token = options.auth_token.clone();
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
        })
    }

    /// Check that the remote endpoint can execute a trivial read.
    pub(crate) async fn ping(&mut self) -> Result<(), DatabaseError> {
        let mut rows = if let Some(transaction) = &self.transaction {
            transaction.query("SELECT 1", ()).await.map_err(map_error)?
        } else {
            self.connection.query("SELECT 1", ()).await.map_err(map_error)?
        };
        rows.next().await.map_err(map_error)?;
        Ok(())
    }

    /// Start a libSQL transaction. The caller owns the returned transaction and must
    /// commit or roll it back before issuing further operations on this adapter connection.
    pub(crate) async fn begin_transaction(&mut self) -> Result<(), DatabaseError> {
        if self.transaction.is_some() {
            return Err(DatabaseError::Protocol("Turso transaction is already active".into()));
        }
        self.transaction = Some(self.connection.transaction().await.map_err(map_error)?);
        Ok(())
    }

    pub(crate) async fn commit_transaction(&mut self) -> Result<(), DatabaseError> {
        let transaction = self.transaction.take().ok_or_else(|| DatabaseError::Protocol("no active Turso transaction".into()))?;
        transaction.commit().await.map_err(map_error)
    }

    pub(crate) async fn rollback_transaction(&mut self) -> Result<(), DatabaseError> {
        let transaction = self.transaction.take().ok_or_else(|| DatabaseError::Protocol("no active Turso transaction".into()))?;
        transaction.rollback().await.map_err(map_error)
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
        let rows_affected = if let Some(transaction) = &self.transaction {
            transaction.execute(sql, ()).await.map_err(map_error)?
        } else {
            self.connection.execute(sql, ()).await.map_err(map_error)?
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
        let encoded = encode_params(params, time_precision)?;
        let rows_affected = if let Some(transaction) = &self.transaction {
            transaction.execute(sql, encoded).await.map_err(map_error)?
        } else {
            self.connection.execute(sql, encoded).await.map_err(map_error)?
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
        let encoded = encode_params(params, time_precision)?;
        let mut rows = if let Some(transaction) = &self.transaction {
            transaction.query(sql, encoded).await.map_err(map_error)?
        } else {
            self.connection.query(sql, encoded).await.map_err(map_error)?
        };
        let mut result = Vec::new();
        while let Some(row) = rows.next().await.map_err(map_error)? {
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
        let encoded = encode_params(params, time_precision)?;
        let mut rows = if let Some(transaction) = &self.transaction {
            transaction.query(sql, encoded).await.map_err(map_error)?
        } else {
            self.connection.query(sql, encoded).await.map_err(map_error)?
        };
        rows.next().await.map_err(map_error)
    }

    /// Fetch statement result sets using libSQL's remote batch protocol.
    /// The batch API intentionally has no parameter binding; callers with parameters
    /// receive an explicit error rather than silently executing only the first statement.
    pub(crate) async fn query_batch(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<Vec<Vec<libsql::Row>>, DatabaseError> {
        if !params.is_empty() {
            return Err(DatabaseError::Encode(
                "Turso multi-statement batches do not support bound parameters; split the statements and bind each separately".into(),
            ));
        }
        let mut batch = if let Some(transaction) = &self.transaction {
            transaction.execute_batch(sql).await.map_err(map_error)?
        } else {
            self.connection.execute_batch(sql).await.map_err(map_error)?
        };
        let mut sets = Vec::new();
        while let Some(statement_rows) = batch.next_stmt_row() {
            let Some(mut rows) = statement_rows else {
                // A conditional batch statement may be skipped; continue to later statements.
                continue;
            };
            let mut result = Vec::new();
            while let Some(row) = rows.next().await.map_err(map_error)? {
                result.push(row);
            }
            sets.push(result);
        }
        let _ = time_precision;
        Ok(sets)
    }

    /// Open a true remote row stream. Rows are fetched as the consumer advances.
    pub(crate) async fn query_stream(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<BoxStream<'static, Result<libsql::Row, DatabaseError>>, DatabaseError> {
        let encoded = encode_params(params, time_precision)?;
        let rows = if let Some(transaction) = &self.transaction {
            transaction.query_stream(sql, encoded).await.map_err(map_error)?
        } else {
            self.connection.query_stream(sql, encoded).await.map_err(map_error)?
        };
        let stream = futures_util::stream::try_unfold(rows, |mut rows| async move {
            match rows.next().await.map_err(map_error)? {
                Some(row) => Ok(Some((row, rows))),
                None => Ok(None),
            }
        });
        Ok(Box::pin(stream))
    }

    /// Read result metadata without requiring the query to return a row.
    pub(crate) async fn column_names(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<Vec<String>, DatabaseError> {
        let encoded = encode_params(params, time_precision)?;
        let rows = if let Some(transaction) = &self.transaction {
            transaction.query(sql, encoded).await.map_err(map_error)?
        } else {
            self.connection.query(sql, encoded).await.map_err(map_error)?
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

fn map_error(error: libsql::Error) -> DatabaseError {
    // Keep provider details private: error text may contain request metadata or credentials.
    // Classify known transport/session failures so the pool will not recycle this lease.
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
        "request timed out",
        "timed out",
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
    fn classifies_lost_remote_sessions_for_pool_invalidation() {
        let error = map_error(libsql::Error::ConnectionFailed("connection reset".into()));
        assert!(error.is_lost_connection());

        let error = map_error(libsql::Error::SqliteFailure(1, "constraint failed".into()));
        assert!(!error.is_lost_connection());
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
