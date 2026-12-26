//! First-party remote Turso driver built directly on the Hrana HTTP protocol.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures_util::stream::BoxStream;
use futures_util::StreamExt as _;
use serde_json::{Value as JsonValue, json};

use crate::config::database::TursoOptions;
use crate::db::Value;

use super::error::DatabaseError;
use super::turso_hrana::{HranaClient, statement};
use super::turso_row::TursoRow;

/// One logical Turso stream. Hrana's baton keeps statements and transactions on
/// the same server-side SQLite connection across HTTP requests.
pub(crate) struct TursoConn {
    hrana: HranaClient,
    broken: Arc<AtomicBool>,
    in_transaction: bool,
    changes: u64,
}

/// Discards a physical connection if a streaming cursor isn't fully consumed.
struct CursorLease {
    broken: Arc<AtomicBool>,
    complete: bool,
}

impl Drop for CursorLease {
    fn drop(&mut self) {
        // Hrana has no cursor-cancel request. If the consumer abandons the
        // response, don't reuse a session whose server-side cursor may still be active.
        if !self.complete {
            self.broken.store(true, Ordering::Release);
        }
    }
}

impl TursoConn {
    /// Initialize the first-party HTTP transport and verify credentials within the pool deadline.
    pub(crate) async fn connect(
        options: &TursoOptions,
        deadline: tokio::time::Instant,
    ) -> Result<Self, DatabaseError> {
        let mut connection = Self {
            hrana: HranaClient::new(&options.url, options.auth_token.clone())?,
            broken: Arc::new(AtomicBool::new(false)),
            in_transaction: false,
            changes: 0,
        };
        tokio::time::timeout_at(deadline, connection.ping())
            .await
            .map_err(|_| DatabaseError::PoolTimedOut)??;
        Ok(connection)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.broken.load(Ordering::Acquire)
    }

    fn mark_transport_failure<T>(
        &self,
        result: Result<T, DatabaseError>,
    ) -> Result<T, DatabaseError> {
        if let Err(error) = &result {
            if error.is_lost_connection() || matches!(error, DatabaseError::Protocol(_)) {
                // A malformed Hrana response leaves the baton/session state uncertain.
                self.broken.store(true, Ordering::Release);
            }
        }
        result
    }

    async fn pipeline(&mut self, requests: Vec<JsonValue>) -> Result<Vec<JsonValue>, DatabaseError> {
        let result = self.hrana.pipeline(requests).await;
        self.mark_transport_failure(result)
    }

    async fn cursor(
        &mut self,
        batch: JsonValue,
    ) -> Result<BoxStream<'static, Result<JsonValue, DatabaseError>>, DatabaseError> {
        let result = self.hrana.cursor(batch).await;
        self.mark_transport_failure(result)
    }

    async fn execute_statement(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
        want_rows: bool,
    ) -> Result<JsonValue, DatabaseError> {
        let stmt = statement(sql, params, time_precision, want_rows)?;
        let responses = self.pipeline(vec![json!({
            "type": "execute",
            "stmt": stmt,
        })]).await;
        let responses = self.mark_transport_failure(responses)?;
        match responses.first().and_then(|response| response.get("result")).cloned() {
            Some(result) => Ok(result),
            None => self.mark_transport_failure(Err(DatabaseError::Protocol(
                "Turso execute response omitted its result".into(),
            ))),
        }
    }

    fn decode_rows(result: &JsonValue) -> Result<Vec<TursoRow>, DatabaseError> {
        let columns = result.get("cols").and_then(JsonValue::as_array)
            .ok_or_else(|| DatabaseError::Protocol("Turso result omitted column metadata".into()))?
            .iter()
            .map(|column| column.get("name").and_then(JsonValue::as_str).unwrap_or("").to_owned())
            .collect::<Vec<_>>();
        result.get("rows").and_then(JsonValue::as_array)
            .ok_or_else(|| DatabaseError::Protocol("Turso result omitted rows".into()))?
            .iter()
            .map(|row| {
                let values = row.as_array()
                    .ok_or_else(|| DatabaseError::Protocol("invalid row in Turso result".into()))?;
                TursoRow::from_hrana(&columns, values)
            })
            .collect()
    }

    fn result_metadata(result: &JsonValue) -> Result<super::DriverResult, DatabaseError> {
        let rows_affected = result.get("affected_row_count")
            .and_then(JsonValue::as_u64)
            .ok_or_else(|| DatabaseError::Protocol("Turso result omitted affected-row metadata".into()))?;
        let last_insert_id = match result.get("last_insert_rowid") {
            Some(JsonValue::Null) => None,
            Some(JsonValue::String(value)) => Some(super::LastInsertId::Signed(
                value.parse::<i64>()
                    .map_err(|_| DatabaseError::Protocol("Turso returned an invalid last-insert rowid".into()))?,
            )),
            _ => return Err(DatabaseError::Protocol("Turso result omitted last-insert metadata".into())),
        };
        Ok(super::DriverResult { rows_affected, last_insert_id })
    }

    fn save_metadata(&mut self, result: &JsonValue) -> Result<super::DriverResult, DatabaseError> {
        let metadata = self.mark_transport_failure(Self::result_metadata(result))?;
        self.changes = metadata.rows_affected;
        Ok(metadata)
    }

    /// Check that the remote endpoint can execute a trivial read.
    pub(crate) async fn ping(&mut self) -> Result<(), DatabaseError> {
        self.execute_statement("SELECT 1", &[], 6, false).await?;
        Ok(())
    }

    /// Start a transaction on the Hrana stream. All later requests use the same baton.
    pub(crate) async fn begin_transaction(&mut self) -> Result<(), DatabaseError> {
        if self.in_transaction {
            return Err(DatabaseError::Protocol("Turso transaction is already active".into()));
        }
        self.execute_statement("BEGIN", &[], 6, false).await?;
        self.in_transaction = true;
        Ok(())
    }

    pub(crate) async fn commit_transaction(&mut self) -> Result<(), DatabaseError> {
        if !self.in_transaction {
            return Err(DatabaseError::Protocol("no active Turso transaction".into()));
        }
        self.execute_statement("COMMIT", &[], 6, false).await?;
        self.in_transaction = false;
        Ok(())
    }

    pub(crate) async fn rollback_transaction(&mut self) -> Result<(), DatabaseError> {
        if !self.in_transaction {
            return Err(DatabaseError::Protocol("no active Turso transaction".into()));
        }
        self.execute_statement("ROLLBACK", &[], 6, false).await?;
        self.in_transaction = false;
        Ok(())
    }

    pub(crate) async fn is_autocommit(&mut self) -> Result<bool, DatabaseError> {
        let responses = self.pipeline(vec![json!({ "type": "get_autocommit" })]).await;
        let responses = self.mark_transport_failure(responses)?;
        let response = responses.first()
            .filter(|response| response.get("type").and_then(JsonValue::as_str) == Some("get_autocommit"))
            .ok_or_else(|| DatabaseError::Protocol("Turso autocommit response was missing or invalid".into()));
        let response = self.mark_transport_failure(response)?;
        let is_autocommit = response.get("is_autocommit").and_then(JsonValue::as_bool)
            .ok_or_else(|| DatabaseError::Protocol("Turso autocommit response omitted its state".into()));
        let is_autocommit = self.mark_transport_failure(is_autocommit)?;
        self.in_transaction = !is_autocommit;
        Ok(is_autocommit)
    }

    pub(crate) fn changes(&self) -> u64 {
        self.changes
    }

    pub(crate) async fn close(mut self) {
        // An abandoned cursor or invalid baton cannot be safely closed with another
        // request on this HTTP stream. Let the server's idle timeout reclaim it.
        if !self.is_closed() {
            let _ = self.hrana.pipeline(vec![json!({ "type": "close" })]).await;
        }
    }

    pub(crate) async fn execute_simple(
        &mut self,
        sql: &str,
    ) -> Result<super::DriverResult, DatabaseError> {
        let mut metadata = super::DriverResult::default();
        for statement in super::turso_hrana::split_statements(sql) {
            let result = self.execute_statement(statement, &[], 6, false).await?;
            metadata = self.save_metadata(&result)?;
        }
        Ok(metadata)
    }

    pub(crate) async fn execute(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<super::DriverResult, DatabaseError> {
        let result = self.execute_statement(sql, params, time_precision, false).await?;
        self.save_metadata(&result)
    }

    pub(crate) async fn query_all(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<Vec<TursoRow>, DatabaseError> {
        let result = self.execute_statement(sql, params, time_precision, true).await?;
        self.save_metadata(&result)?;
        self.mark_transport_failure(Self::decode_rows(&result))
    }

    pub(crate) async fn query_one(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<Option<TursoRow>, DatabaseError> {
        Ok(self.query_all(sql, params, time_precision).await?.into_iter().next())
    }

    /// Execute each statement as an independent Hrana batch step with its own arguments.
    pub(crate) async fn query_batch(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<Vec<(Vec<TursoRow>, super::DriverResult)>, DatabaseError> {
        let statements = super::turso_hrana::split_statements(sql);
        if statements.is_empty() {
            return Ok(Vec::new());
        }

        // The framework batch API accepts a flat positional parameter slice. Distribute it
        // across statements in order using SQLite's positional placeholder counts.
        let mut offset = 0_usize;
        let mut statement_params = Vec::with_capacity(statements.len());
        for statement in &statements {
            let count = super::turso_hrana::positional_parameter_count(statement);
            let end = offset.checked_add(count)
                .ok_or_else(|| DatabaseError::Encode("too many Turso query parameters".into()))?;
            if end > params.len() {
                return Err(DatabaseError::Encode("not enough positional parameters for Turso batch".into()));
            }
            statement_params.push((*statement, &params[offset..end]));
            offset = end;
        }
        if offset != params.len() {
            return Err(DatabaseError::Encode("too many positional parameters for Turso batch".into()));
        }

        let batch = super::turso_hrana::batch(&statement_params, time_precision, true)?;
        let responses = self.pipeline(vec![json!({ "type": "batch", "batch": batch })]).await;
        let responses = self.mark_transport_failure(responses)?;
        let result = responses.first().and_then(|response| response.get("result"))
            .ok_or_else(|| DatabaseError::Protocol("Turso batch response omitted its result".into()));
        let result = self.mark_transport_failure(result)?;
        let step_results = result.get("step_results").and_then(JsonValue::as_array)
            .ok_or_else(|| DatabaseError::Protocol("Turso batch response omitted step results".into()));
        let step_results = self.mark_transport_failure(step_results)?;
        let step_errors = result.get("step_errors").and_then(JsonValue::as_array)
            .ok_or_else(|| DatabaseError::Protocol("Turso batch response omitted step errors".into()));
        let step_errors = self.mark_transport_failure(step_errors)?;
        if step_results.len() != statements.len() || step_errors.len() != statements.len() {
            return self.mark_transport_failure(Err(DatabaseError::Protocol(
                "Turso batch response contained an unexpected number of steps".into(),
            )));
        }

        let mut output = Vec::with_capacity(step_results.len());
        for (index, step) in step_results.iter().enumerate() {
            if let Some(error) = step_errors.get(index).filter(|error| !error.is_null()) {
                let message = error.get("message").and_then(JsonValue::as_str)
                    .unwrap_or("Turso batch statement failed").to_owned();
                let code = error.get("code").and_then(JsonValue::as_str).map(str::to_owned);
                return Err(super::turso_hrana::map_statement_error(message, code));
            }
            if step.is_null() {
                return self.mark_transport_failure(Err(DatabaseError::Protocol(
                    "Turso batch unexpectedly skipped a statement".into(),
                )));
            }
            let rows = self.mark_transport_failure(Self::decode_rows(step))?;
            let metadata = self.save_metadata(step)?;
            output.push((rows, metadata));
        }
        Ok(output)
    }

    /// Stream rows from Hrana's cursor endpoint; the HTTP response is consumed incrementally.
    pub(crate) async fn query_stream<'a>(
        &'a mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<BoxStream<'a, Result<TursoRow, DatabaseError>>, DatabaseError> {
        let stmt = statement(sql, params, time_precision, true)?;
        let batch = json!({ "steps": [{ "stmt": stmt }] });
        let cursor = self.cursor(batch).await;
        let mut entries = self.mark_transport_failure(cursor)?;
        // Create the guard before constructing the lazy stream. It must also run
        // when the caller drops the stream without polling it even once.
        let lease = CursorLease { broken: Arc::clone(&self.broken), complete: false };
        // Keep the physical connection exclusively borrowed until the cursor has been
        // fully drained. Hrana HTTP requires requests on one baton to be serialized.
        let connection_borrow = &self.in_transaction;
        let stream = async_stream::try_stream! {
            let mut lease = lease;
            let mut columns: Vec<String> = Vec::new();
            let mut statement_error = None;
            let mut step_started = false;
            let mut step_finished = false;
            while let Some(entry) = entries.next().await {
                let entry = entry?;
                match entry.get("type").and_then(JsonValue::as_str) {
                    Some("step_begin") => {
                        if step_started || step_finished || statement_error.is_some()
                            || entry.get("step").and_then(JsonValue::as_u64) != Some(0)
                        {
                            Err(DatabaseError::Protocol("Turso cursor returned an invalid step-begin entry".into()))?;
                        }
                        let cols = entry.get("cols").and_then(JsonValue::as_array)
                            .ok_or_else(|| DatabaseError::Protocol("Turso cursor omitted column metadata".into()))?;
                        columns = cols.iter().map(|column| {
                            column.get("name").and_then(JsonValue::as_str).unwrap_or("").to_owned()
                        }).collect();
                        step_started = true;
                    }
                    Some("row") => {
                        if !step_started || step_finished || statement_error.is_some() {
                            Err(DatabaseError::Protocol("Turso cursor returned a row outside an active step".into()))?;
                        }
                        let values = entry.get("row").and_then(JsonValue::as_array)
                            .ok_or_else(|| DatabaseError::Protocol("Turso cursor returned an invalid row".into()))?;
                        yield TursoRow::from_hrana(&columns, values)?;
                    }
                    Some("step_error") => {
                        if step_finished || statement_error.is_some()
                            || entry.get("step").and_then(JsonValue::as_u64) != Some(0)
                        {
                            Err(DatabaseError::Protocol("Turso cursor returned an invalid step-error entry".into()))?;
                        }
                        let error = entry.get("error").cloned().unwrap_or(JsonValue::Null);
                        let message = error.get("message").and_then(JsonValue::as_str)
                            .unwrap_or("Turso query failed").to_owned();
                        let code = error.get("code").and_then(JsonValue::as_str).map(str::to_owned);
                        statement_error = Some(super::turso_hrana::map_statement_error(message, code));
                    }
                    Some("error") => {
                        if statement_error.is_some() {
                            Err(DatabaseError::Protocol("Turso cursor returned multiple terminal errors".into()))?;
                        }
                        let error = entry.get("error").cloned().unwrap_or(JsonValue::Null);
                        let message = error.get("message").and_then(JsonValue::as_str)
                            .unwrap_or("Turso batch failed").to_owned();
                        let code = error.get("code").and_then(JsonValue::as_str).map(str::to_owned);
                        statement_error = Some(super::turso_hrana::map_statement_error(message, code));
                    }
                    Some("step_end") => {
                        if !step_started || step_finished || statement_error.is_some() {
                            Err(DatabaseError::Protocol("Turso cursor returned an invalid step-end entry".into()))?;
                        }
                        step_finished = true;
                    }
                    _ => Err(DatabaseError::Protocol("unknown Turso cursor entry".into()))?,
                }
            }
            if !step_finished && statement_error.is_none() {
                Err(DatabaseError::Protocol("Turso cursor ended before its step completed".into()))?;
            }
            lease.complete = true;
            if let Some(error) = statement_error {
                Err(error)?;
            }
            // This reference intentionally lives for the stream's lifetime and prevents
            // another request from borrowing this connection while the cursor is active.
            let _ = connection_borrow;
        };
        Ok(Box::pin(stream))
    }

    pub(crate) async fn column_names(
        &mut self,
        sql: &str,
        _params: &[Value<'static>],
        _time_precision: u8,
    ) -> Result<Vec<String>, DatabaseError> {
        // Hrana's describe request parses the statement without executing it, so
        // asking for metadata cannot accidentally run an INSERT or other side effect.
        let responses = self.pipeline(vec![json!({ "type": "describe", "sql": sql })]).await;
        let responses = self.mark_transport_failure(responses)?;
        let result = responses.first()
            .and_then(|response| response.get("result"))
            .ok_or_else(|| DatabaseError::Protocol("Turso describe response omitted its result".into()));
        let result = self.mark_transport_failure(result)?;
        let columns = result.get("cols").and_then(JsonValue::as_array)
            .ok_or_else(|| DatabaseError::Protocol("Turso describe result omitted column metadata".into()))?
            .iter().map(|column| {
                column.get("name").and_then(JsonValue::as_str).unwrap_or("").to_owned()
            }).collect();
        self.mark_transport_failure(Ok(columns))
    }
}

#[cfg(test)]
mod tests {
    use super::TursoConn;
    use crate::db::driver::LastInsertId;
    use serde_json::json;

    #[test]
    fn decodes_required_hrana_result_metadata() {
        let result = json!({
            "affected_row_count": 3,
            "last_insert_rowid": "42",
        });
        let metadata = TursoConn::result_metadata(&result).unwrap();
        assert_eq!(metadata.rows_affected, 3);
        assert_eq!(metadata.last_insert_id, Some(LastInsertId::Signed(42)));
    }

    #[test]
    fn rejects_incomplete_or_invalid_hrana_result_metadata() {
        assert!(TursoConn::result_metadata(&json!({ "last_insert_rowid": null })).is_err());
        assert!(TursoConn::result_metadata(&json!({
            "affected_row_count": 1,
            "last_insert_rowid": "not-an-integer",
        })).is_err());
    }

    #[test]
    fn dropping_an_unfinished_cursor_lease_discards_its_connection() {
        let broken = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        drop(super::CursorLease { broken: std::sync::Arc::clone(&broken), complete: false });
        assert!(broken.load(std::sync::atomic::Ordering::Acquire));
    }

    #[test]
    fn a_fully_consumed_cursor_lease_keeps_its_connection_healthy() {
        let broken = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        drop(super::CursorLease { broken: std::sync::Arc::clone(&broken), complete: true });
        assert!(!broken.load(std::sync::atomic::Ordering::Acquire));
    }
}
