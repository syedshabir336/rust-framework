//! Remote Turso/libSQL connection bootstrap.
//!
//! This module owns the remote database handle for as long as its physical connection is alive.
//! It is intentionally not exposed through `DriverConn` until the remaining row/parameter and
//! transaction semantics have been implemented.

use crate::config::database::TursoOptions;

use super::error::DatabaseError;

/// A remote libSQL database and one connection backed by its HTTP client.
pub(crate) struct TursoConn {
    // Keep the database (and its HTTP client) alive for the connection's lifetime.
    _database: libsql::Database,
    connection: libsql::Connection,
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
        })
    }

    /// Check that the remote endpoint can execute a trivial read.
    pub(crate) async fn ping(&self) -> Result<(), DatabaseError> {
        let mut rows = self
            .connection
            .query("SELECT 1", ())
            .await
            .map_err(map_error)?;
        rows.next().await.map_err(map_error)?;
        Ok(())
    }

    /// Access the underlying libSQL connection for adapter operations.
    pub(crate) const fn connection(&self) -> &libsql::Connection {
        &self.connection
    }
}

fn map_error(_error: libsql::Error) -> DatabaseError {
    // libSQL errors can include request metadata. Do not surface raw transport errors because
    // they may contain the bearer token; initialization errors above are explicitly redacted.
    DatabaseError::Protocol("Turso request failed".into())
}
