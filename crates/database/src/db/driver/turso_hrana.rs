//! First-party Hrana HTTP protocol encoding for remote Turso databases.
//!
//! This module deliberately owns the wire representation instead of depending on
//! libSQL's client implementation. The protocol is documented in Hrana 3.

use base64::Engine as _;
use serde_json::{Value as JsonValue, json};
use futures_util::StreamExt as _;

use crate::db::Value;
use super::error::DatabaseError;

/// Convert a Turso/libSQL URL into an HTTPS Hrana endpoint.
pub(crate) fn endpoint(database_url: &str, path: &str) -> Result<url::Url, DatabaseError> {
    let normalized = if let Some(rest) = database_url.strip_prefix("libsql://") {
        format!("https://{rest}")
    } else if let Some(rest) = database_url.strip_prefix("http://") {
        format!("http://{rest}")
    } else if let Some(rest) = database_url.strip_prefix("https://") {
        format!("https://{rest}")
    } else {
        return Err(DatabaseError::Encode(
            "Turso URL must use libsql://, https://, or http://".into(),
        ));
    };

    let mut url = url::Url::parse(&normalized)
        .map_err(|_| DatabaseError::Encode("invalid Turso database URL".into()))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(DatabaseError::Encode(
            "credentials must be supplied using the Turso auth token, not embedded in the URL".into(),
        ));
    }
    if url.scheme() == "http" {
        let host = url.host_str().unwrap_or_default();
        let local = host == "localhost" || host == "127.0.0.1" || host == "::1" || host == "[::1]";
        if !local {
            return Err(DatabaseError::Encode(
                "Turso authentication tokens require HTTPS; plain HTTP is only allowed for localhost".into(),
            ));
        }
    }
    let prefix = url.path().trim_end_matches('/').to_owned();
    url.set_path(&format!("{prefix}/v3/{path}"));
    url.set_query(None);
    url.set_fragment(None);
    Ok(url)
}

/// Resolve a server-provided sticky-routing URL without allowing credentials or
/// bearer-token downgrade to an insecure remote HTTP endpoint.
fn routed_endpoint(base_url: &str, path: &str) -> Result<url::Url, DatabaseError> {
    let base = url::Url::parse(base_url)
        .map_err(|_| DatabaseError::Protocol("Turso returned an invalid stream URL".into()))?;
    if !base.username().is_empty() || base.password().is_some() {
        return Err(DatabaseError::Protocol("Turso returned a stream URL containing credentials".into()));
    }
    if base.scheme() != "https" {
        let host = base.host_str().unwrap_or_default();
        let local = base.scheme() == "http"
            && (host == "localhost" || host == "127.0.0.1" || host == "::1" || host == "[::1]");
        if !local {
            return Err(DatabaseError::Protocol("Turso returned an insecure stream URL".into()));
        }
    }
    base.join(&format!("v3/{path}"))
        .map_err(|_| DatabaseError::Protocol("Turso returned an invalid stream URL".into()))
}

/// Stateful HTTP client for one Hrana stream. The baton is advanced after every request.
pub(crate) struct HranaClient {
    http: reqwest::Client,
    url: url::Url,
    token: String,
    baton: Option<String>,
}

impl HranaClient {
    pub(crate) fn new(database_url: &str, token: impl Into<String>) -> Result<Self, DatabaseError> {
        let url = endpoint(database_url, "pipeline")?;
        let http = reqwest::Client::builder()
            .pool_idle_timeout(std::time::Duration::from_secs(90))
            .tcp_keepalive(std::time::Duration::from_secs(30))
            .build()
            .map_err(|_| DatabaseError::Protocol("could not initialize Turso HTTP transport".into()))?;
        Ok(Self { http, url, token: token.into(), baton: None })
    }

    /// Execute ordered requests on the current logical database stream.
    pub(crate) async fn pipeline(
        &mut self,
        requests: Vec<JsonValue>,
    ) -> Result<Vec<JsonValue>, DatabaseError> {
        let request_count = requests.len();
        let expects_close = requests.iter().any(|request| {
            request.get("type").and_then(JsonValue::as_str) == Some("close")
        });
        let response = self.http
            .post(self.url.clone())
            .bearer_auth(&self.token)
            .json(&json!({ "baton": self.baton.clone(), "requests": requests }))
            .send()
            .await
            .map_err(|error| transport_error(error.is_timeout(), error.is_connect()))?;

        if !response.status().is_success() {
            self.baton = None;
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(protocol_response_error(status.as_u16(), &body));
        }

        let body: JsonValue = response.json().await
            .map_err(|_| DatabaseError::Protocol("invalid response from Turso".into()))?;
        self.baton = body.get("baton").and_then(JsonValue::as_str).map(str::to_owned);
        if self.baton.is_none() && !expects_close {
            return Err(DatabaseError::Protocol("Turso unexpectedly closed the Hrana stream".into()));
        }
        if let Some(base_url) = body.get("base_url").and_then(JsonValue::as_str) {
            self.url = routed_endpoint(base_url, "pipeline")?;
        }

        let results = body.get("results").and_then(JsonValue::as_array)
            .ok_or_else(|| DatabaseError::Protocol("Turso response omitted pipeline results".into()))?;
        if results.len() != request_count {
            return Err(DatabaseError::Protocol("Turso pipeline response count did not match its requests".into()));
        }
        results.iter().map(|result| {
            match result.get("type").and_then(JsonValue::as_str) {
                Some("error") => {
                    let error = result.get("error").cloned().unwrap_or(JsonValue::Null);
                    let message = error.get("message").and_then(JsonValue::as_str)
                        .unwrap_or("Turso statement failed").to_owned();
                    let code = error.get("code").and_then(JsonValue::as_str).map(str::to_owned);
                    Err(map_statement_error(message, code))
                }
                Some("ok") => result.get("response").cloned()
                    .ok_or_else(|| DatabaseError::Protocol("Turso pipeline result omitted its response".into())),
                _ => Err(DatabaseError::Protocol("Turso pipeline returned an unknown result type".into())),
            }
        }).collect()
    }

    /// Execute a Hrana cursor and expose each newline-delimited entry as it arrives.
    pub(crate) async fn cursor(
        &mut self,
        batch: JsonValue,
    ) -> Result<futures_util::stream::BoxStream<'static, Result<JsonValue, DatabaseError>>, DatabaseError> {
        let mut cursor_url = self.url.clone();
        let cursor_path = cursor_url.path().replace("/pipeline", "/cursor");
        cursor_url.set_path(&cursor_path);
        let response = self.http
            .post(cursor_url)
            .bearer_auth(&self.token)
            .json(&json!({ "baton": self.baton.clone(), "batch": batch }))
            .send()
            .await
            .map_err(|error| transport_error(error.is_timeout(), error.is_connect()))?;

        if !response.status().is_success() {
            self.baton = None;
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(protocol_response_error(status.as_u16(), &body));
        }

        let mut bytes = response.bytes_stream();
        let mut buffer = Vec::new();
        let header = loop {
            if let Some(index) = buffer.iter().position(|byte| *byte == b'\n') {
                let line = buffer.drain(..=index).collect::<Vec<_>>();
                break line;
            }
            let Some(chunk) = bytes.next().await else {
                return Err(DatabaseError::Protocol("Turso cursor response omitted its header".into()));
            };
            let chunk = chunk.map_err(|_| DatabaseError::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset, "Turso cursor stream was interrupted",
            )))?;
            buffer.extend_from_slice(&chunk);
        };
        let header: JsonValue = serde_json::from_slice(&header)
            .map_err(|_| DatabaseError::Protocol("invalid Turso cursor header".into()))?;
        self.baton = header.get("baton").and_then(JsonValue::as_str).map(str::to_owned);
        if self.baton.is_none() {
            return Err(DatabaseError::Protocol("Turso cursor response omitted its stream baton".into()));
        }
        if let Some(base_url) = header.get("base_url").and_then(JsonValue::as_str) {
            self.url = routed_endpoint(base_url, "pipeline")?;
        }

        let stream = async_stream::try_stream! {
            loop {
                if let Some(index) = buffer.iter().position(|byte| *byte == b'\n') {
                    let line = buffer.drain(..=index).collect::<Vec<_>>();
                    if line.iter().any(|byte| !byte.is_ascii_whitespace()) {
                        let entry = serde_json::from_slice::<JsonValue>(&line)
                            .map_err(|_| DatabaseError::Protocol("invalid Turso cursor entry".into()))?;
                        yield entry;
                    }
                    continue;
                }
                match bytes.next().await {
                    Some(Ok(chunk)) => buffer.extend_from_slice(&chunk),
                    Some(Err(_)) => Err(DatabaseError::Io(std::io::Error::new(
                        std::io::ErrorKind::ConnectionReset, "Turso cursor stream was interrupted",
                    )))?,
                    None => {
                        if buffer.iter().any(|byte| !byte.is_ascii_whitespace()) {
                            let entry = serde_json::from_slice::<JsonValue>(&buffer)
                                .map_err(|_| DatabaseError::Protocol("invalid final Turso cursor entry".into()))?;
                            yield entry;
                        }
                        break;
                    }
                }
            }
        };
        Ok(Box::pin(stream))
    }
}

pub(super) fn map_statement_error(message: String, code: Option<String>) -> DatabaseError {
    let kind = code.as_deref().map(|code| {
        code.parse::<i32>()
            .map(super::error::classify_sqlite)
            .unwrap_or_else(|_| match code {
                "SQLITE_CONSTRAINT_UNIQUE" | "SQLITE_CONSTRAINT_PRIMARYKEY" => super::error::ErrorKind::UniqueViolation,
                "SQLITE_CONSTRAINT_FOREIGNKEY" => super::error::ErrorKind::ForeignKeyViolation,
                "SQLITE_CONSTRAINT_CHECK" => super::error::ErrorKind::CheckViolation,
                "SQLITE_CONSTRAINT_NOTNULL" => super::error::ErrorKind::NotNullViolation,
                code if code.starts_with("SQLITE_BUSY") => super::error::ErrorKind::Busy,
                code if code.starts_with("SQLITE_LOCKED") => super::error::ErrorKind::Locked,
                _ => super::error::ErrorKind::Other,
            })
    }).unwrap_or(super::error::ErrorKind::Other);
    DatabaseError::Database(super::error::ServerError {
        message,
        code,
        mysql_errno: None,
        constraint: None,
        routine: None,
        kind,
    })
}

fn transport_error(timeout: bool, _connect: bool) -> DatabaseError {
    if timeout {
        // The server may have committed a write, and the next baton is unknown. Discard
        // this session, but never replay the operation automatically.
        DatabaseError::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset, "Turso request timed out; session discarded",
        ))
    } else {
        DatabaseError::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset, "Turso HTTP transport failed",
        ))
    }
}

fn protocol_response_error(status: u16, body: &str) -> DatabaseError {
    let message = serde_json::from_str::<JsonValue>(body).ok()
        .and_then(|value| value.get("message").and_then(JsonValue::as_str).map(str::to_owned))
        .unwrap_or_else(|| format!("Turso returned HTTP {status}"));
    // Hrana specifies that an HTTP-level failure invalidates the stream baton.
    // Represent it as a broken session so the pool discards this physical lease.
    DatabaseError::Io(std::io::Error::new(std::io::ErrorKind::ConnectionAborted, message))
}

/// Encode a framework value using Hrana's lossless JSON value representation.
pub(crate) fn encode_value(
    value: &Value<'static>,
    time_precision: u8,
) -> Result<JsonValue, DatabaseError> {
    if value.is_null() {
        return Ok(json!({ "type": "null" }));
    }

    let encoded = match value {
        Value::Boolean(Some(value)) => json!({ "type": "integer", "value": if *value { "1" } else { "0" } }),
        Value::SmallInteger(Some(value)) => json!({ "type": "integer", "value": value.to_string() }),
        Value::Integer(Some(value)) => json!({ "type": "integer", "value": value.to_string() }),
        Value::BigInteger(Some(value)) => json!({ "type": "integer", "value": value.to_string() }),
        Value::UnsignedInteger(Some(value)) => {
            let value = i64::try_from(*value).map_err(|_| {
                DatabaseError::Encode(format!("unsigned integer {value} exceeds i64::MAX"))
            })?;
            json!({ "type": "integer", "value": value.to_string() })
        }
        Value::Real(Some(value)) => json!({ "type": "float", "value": f64::from(*value) }),
        Value::Double(Some(value)) => json!({ "type": "float", "value": value }),
        Value::Text(Some(value)) => json!({ "type": "text", "value": value }),
        Value::Binary(Some(value)) => json!({
            "type": "blob",
            "base64": base64::engine::general_purpose::STANDARD.encode(value.as_ref())
        }),
        Value::Date(Some(value)) => json!({ "type": "text", "value": crate::db::temporal::sqlite::date(*value) }),
        Value::Time(Some(value)) => json!({ "type": "text", "value": crate::db::temporal::sqlite::time(*value, time_precision) }),
        Value::DateTime(Some(value)) => json!({ "type": "text", "value": crate::db::temporal::sqlite::datetime(*value, time_precision) }),
        Value::Timestamp(Some(value)) => json!({ "type": "text", "value": crate::db::temporal::sqlite::timestamp(*value, time_precision) }),
        Value::Decimal(Some(value)) => json!({ "type": "text", "value": value.to_string() }),
        Value::Json(Some(value)) => {
            let payload = value.0.as_ref().map_err(|error| DatabaseError::Encode(error.to_string()))?;
            json!({ "type": "text", "value": payload.to_json_string() })
        }
        Value::Uuid(Some(value)) => json!({ "type": "text", "value": value.to_string() }),
        Value::Ulid(Some(value)) => json!({ "type": "text", "value": value.to_string() }),
        Value::Vector(Some(_)) => return Err(DatabaseError::Encode(
            "Turso doesn't support vector bindings".into(),
        )),
        _ => return Err(DatabaseError::Encode("unsupported Turso parameter value".into())),
    };
    Ok(encoded)
}

/// Construct an Hrana statement with positional parameters.
pub(crate) fn statement(
    sql: &str,
    params: &[Value<'static>],
    time_precision: u8,
    want_rows: bool,
) -> Result<JsonValue, DatabaseError> {
    let args = params
        .iter()
        .map(|value| encode_value(value, time_precision))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(json!({
        "sql": sql,
        "args": args,
        "want_rows": want_rows,
    }))
}

/// Split SQL at statement boundaries, preserving SQLite quoting, comments, and trigger bodies.
pub(crate) fn split_statements(sql: &str) -> Vec<&str> {
    #[derive(Clone, Copy, PartialEq)]
    enum State { Normal, Single, Double, Backtick, Bracket, LineComment, BlockComment }
    let b = sql.as_bytes();
    let (mut state, mut start, mut i) = (State::Normal, 0, 0);
    let mut out = Vec::new();
    let (mut words, mut trigger, mut body, mut ended, mut cases) = (Vec::<String>::new(), false, false, false, 0usize);

    while i < b.len() {
        let c = b[i];
        let n = b.get(i + 1).copied();
        match state {
            State::Normal => match (c, n) {
                (b'\'', _) => state = State::Single,
                (b'"', _) => state = State::Double,
                (0x60, _) => state = State::Backtick,
                (b'[', _) => state = State::Bracket,
                (b'-', Some(b'-')) => { state = State::LineComment; i += 1; }
                (b'/', Some(b'*')) => { state = State::BlockComment; i += 1; }
                (b';', _) if body => {},
                (b';', _) => {
                    let part = if trigger && ended { sql[start..=i].trim() } else { sql[start..i].trim() };
                    if !part.is_empty() { out.push(part); }
                    start = i + 1;
                    words.clear(); trigger = false; body = false; ended = false; cases = 0;
                }
                _ if c.is_ascii_alphabetic() || c == b'_' => {
                    let mut e = i + 1;
                    while e < b.len() && (b[e].is_ascii_alphanumeric() || b[e] == b'_') { e += 1; }
                    let token = sql[i..e].to_ascii_uppercase();
                    if !trigger && !body {
                        words.push(token.clone());
                        if words.len() == 2 && words[0] == "CREATE" && words[1] == "TRIGGER" {
                            trigger = true;
                        } else if words.len() == 3 && words[0] == "CREATE"
                            && (words[1] == "TEMP" || words[1] == "TEMPORARY") && words[2] == "TRIGGER" {
                            trigger = true;
                        } else if words.len() >= 3 && !(words[0] == "CREATE"
                            && (words[1] == "TEMP" || words[1] == "TEMPORARY") && words[2] == "TRIGGER") {
                            words.clear();
                        }
                    } else if trigger {
                        if !body && token == "BEGIN" {
                            body = true;
                        } else if body && token == "CASE" {
                            cases += 1;
                        } else if body && token == "END" {
                            if cases > 0 { cases -= 1; } else { body = false; ended = true; }
                        }
                    }
                    i = e - 1;
                }
                _ => {},
            },
            State::Single if c == b'\'' => { if n == Some(b'\'') { i += 1; } else { state = State::Normal; } }
            State::Double if c == b'"' => { if n == Some(b'"') { i += 1; } else { state = State::Normal; } }
            State::Backtick if c == 0x60 => { if n == Some(0x60) { i += 1; } else { state = State::Normal; } }
            State::Bracket if c == b']' => state = State::Normal,
            State::LineComment if c == b'\n' => state = State::Normal,
            State::BlockComment if c == b'*' && n == Some(b'/') => { state = State::Normal; i += 1; }
            _ => {},
        }
        i += 1;
    }
    let tail = sql[start..].trim();
    if !tail.is_empty() { out.push(tail); }
    out
}

/// Count positional placeholders, ignoring quoted text and SQL comments.
pub(crate) fn positional_parameter_count(sql: &str) -> usize {
    use std::collections::HashSet;

    let bytes = sql.as_bytes();
    let mut state = 0_u8; // normal, single, double, backtick, bracket, line comment, block comment
    let mut next_index = 0_usize;
    let mut named = HashSet::new();
    let mut i = 0;
    while i < bytes.len() {
        let current = bytes[i];
        let next = bytes.get(i + 1).copied();
        match state {
            0 => match (current, next) {
                (b'\'', _) => state = 1,
                (b'"', _) => state = 2,
                (b'`', _) => state = 3,
                (b'[', _) => state = 4,
                (b'-', Some(b'-')) => { state = 5; i += 1; }
                (b'/', Some(b'*')) => { state = 6; i += 1; }
                (b'?', _) => {
                    let mut end = i + 1;
                    while end < bytes.len() && bytes[end].is_ascii_digit() { end += 1; }
                    if end > i + 1 {
                        if let Ok(index) = sql[i + 1..end].parse::<usize>() {
                            next_index = next_index.max(index);
                        }
                        i = end - 1;
                    } else {
                        next_index += 1;
                    }
                }
                (b':' | b'@' | b'$', Some(first)) if first.is_ascii_alphanumeric() || first == b'_' => {
                    let mut end = i + 2;
                    while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
                        end += 1;
                    }
                    if named.insert(&sql[i..end]) {
                        next_index += 1;
                    }
                    i = end - 1;
                }
                _ => {}
            },
            1 if current == b'\'' => { if next == Some(b'\'') { i += 1; } else { state = 0; } }
            2 if current == b'"' => { if next == Some(b'"') { i += 1; } else { state = 0; } }
            3 if current == b'`' => { if next == Some(b'`') { i += 1; } else { state = 0; } }
            4 if current == b']' => state = 0,
            5 if current == b'\n' => state = 0,
            6 if current == b'*' && next == Some(b'/') => { state = 0; i += 1; }
            _ => {}
        }
        i += 1;
    }
    next_index
}

/// Construct a sequential Hrana batch. Each statement keeps its own positional arguments.
pub(crate) fn batch(
    statements: &[(&str, &[Value<'static>])],
    time_precision: u8,
    want_rows: bool,
) -> Result<JsonValue, DatabaseError> {
    let steps = statements
        .iter()
        .enumerate()
        .map(|(index, (sql, params))| {
            let mut step = json!({
                "stmt": statement(sql, params, time_precision, want_rows)?,
            });
            // SQLite's execute_batch stops at the first failing statement. Hrana
            // steps are unconditional by default, so explicitly chain each step
            // to the success of its predecessor.
            if index > 0 {
                step["condition"] = json!({ "type": "ok", "step": index - 1 });
            }
            Ok(step)
        })
        .collect::<Result<Vec<_>, DatabaseError>>()?;
    Ok(json!({ "steps": steps }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_sql_without_breaking_quoted_semicolons_or_comments() {
        let statements = split_statements(
            "INSERT INTO t VALUES ('a;b'); -- ignored;\nUPDATE t SET v = ?; /* ; */ SELECT \";\""
        );
        assert_eq!(statements.len(), 3);
        assert_eq!(positional_parameter_count(statements[1]), 1);
        assert_eq!(positional_parameter_count(statements[2]), 0);
        assert_eq!(positional_parameter_count("SELECT ?2, ?"), 3);
        assert_eq!(positional_parameter_count("SELECT :id, :id, @name, $value"), 3);
    }

    #[test]
    fn keeps_sqlite_trigger_body_as_one_statement() {
        let sql = "CREATE TRIGGER audit_update AFTER UPDATE ON users BEGIN INSERT INTO audit VALUES (old.id); UPDATE counters SET n = n + 1; END;";
        let statements = split_statements(sql);
        assert_eq!(statements, vec![sql]);
    }

    #[test]
    fn splits_trigger_from_following_statements() {
        let sql = "CREATE TRIGGER audit AFTER UPDATE ON users BEGIN INSERT INTO audit VALUES (old.id); UPDATE counters SET n = n + 1; END; SELECT 1;";
        let statements = split_statements(sql);
        assert_eq!(statements, vec![
            "CREATE TRIGGER audit AFTER UPDATE ON users BEGIN INSERT INTO audit VALUES (old.id); UPDATE counters SET n = n + 1; END;",
            "SELECT 1",
        ]);
    }

    #[test]
    fn recognizes_temporary_triggers_with_comments_and_case_expressions() {
        let sql = "/* header */ CREATE TEMPORARY TRIGGER IF NOT EXISTS audit AFTER INSERT ON users BEGIN UPDATE audit SET label = CASE WHEN new.id > 0 THEN 'END;' ELSE 'other' END; INSERT INTO log VALUES ('x;y'); END; SELECT 2;";
        let statements = split_statements(sql);
        assert_eq!(statements.len(), 2);
        assert!(statements[0].contains("INSERT INTO log VALUES ('x;y');"));
        assert!(statements[0].ends_with("END;"));
        assert_eq!(statements[1], "SELECT 2");
    }

    #[test]
    fn does_not_treat_trigger_like_text_as_a_trigger() {
        let sql = "SELECT 'CREATE TRIGGER x BEGIN; END;'; SELECT 2;";
        assert_eq!(split_statements(sql), vec![
            "SELECT 'CREATE TRIGGER x BEGIN; END;'", "SELECT 2"
        ]);
    }

    #[test]
    fn maps_numeric_sqlite_errors_to_framework_error_kinds() {
        let error = map_statement_error("unique constraint".into(), Some("2067".into()));
        assert!(error.is_unique_violation());
        let error = map_statement_error("foreign key constraint".into(), Some("787".into()));
        assert!(error.is_foreign_key_violation());
        let error = map_statement_error("unique constraint".into(), Some("SQLITE_CONSTRAINT_UNIQUE".into()));
        assert!(error.is_unique_violation());
        let error = map_statement_error("database is busy".into(), Some("SQLITE_BUSY_SNAPSHOT".into()));
        assert!(error.as_server_error().is_some_and(|server| server.kind == super::super::error::ErrorKind::Busy));
        let error = map_statement_error("database is locked".into(), Some("SQLITE_LOCKED_SHAREDCACHE".into()));
        assert!(error.as_server_error().is_some_and(|server| server.kind == super::super::error::ErrorKind::Locked));
    }

    #[test]
    fn maps_libsql_url_to_hrana_https_endpoint() {
        let url = endpoint("libsql://demo.turso.io", "pipeline").unwrap();
        assert_eq!(url.as_str(), "https://demo.turso.io/v3/pipeline");
    }

    #[test]
    fn rejects_unsafe_server_routing_urls() {
        assert!(routed_endpoint("http://attacker.example", "pipeline").is_err());
        assert!(routed_endpoint("https://user:pass@example.com", "pipeline").is_err());
        assert!(routed_endpoint("https://region.turso.io/", "pipeline").is_ok());
        assert!(routed_endpoint("http://localhost:8080/", "pipeline").is_ok());
    }

    #[test]
    fn rejects_plain_http_for_remote_turso_hosts() {
        assert!(endpoint("http://db.example.com", "pipeline").is_err());
        assert!(endpoint("http://localhost:8080", "pipeline").is_ok());
    }

    #[test]
    fn encodes_integer_and_blob_without_precision_loss() {
        let integer = encode_value(&Value::BigInteger(Some(i64::MAX)), 6).unwrap();
        assert_eq!(integer["value"], i64::MAX.to_string());
        let blob = encode_value(&Value::Binary(Some(vec![0, 1, 255].into())), 6).unwrap();
        assert_eq!(blob["base64"], "AAH/");
    }

    #[test]
    fn keeps_parameters_attached_to_each_batch_step() {
        let values = [Value::BigInteger(Some(7))];
        let single = batch(&[("INSERT INTO t VALUES (?)", &values)], 6, false).unwrap();
        assert_eq!(single["steps"][0]["stmt"]["args"][0]["value"], "7");
        let chained = batch(
            &[
                ("INSERT INTO t VALUES (?)", &values),
                ("SELECT ?", &values),
                ("DELETE FROM t", &[]),
            ],
            6,
            true,
        ).unwrap();
        assert!(chained["steps"][0].get("condition").is_none());
        assert_eq!(chained["steps"][1]["condition"], json!({ "type": "ok", "step": 0 }));
        assert_eq!(chained["steps"][2]["condition"], json!({ "type": "ok", "step": 1 }));
    }

    #[derive(Clone, Default)]
    struct MockHranaState {
        requests: std::sync::Arc<std::sync::Mutex<Vec<JsonValue>>>,
    }

    async fn mock_pipeline(
        axum::extract::State(state): axum::extract::State<MockHranaState>,
        headers: axum::http::HeaderMap,
        axum::Json(request): axum::Json<JsonValue>,
    ) -> axum::Json<JsonValue> {
        assert_eq!(
            headers.get(axum::http::header::AUTHORIZATION).and_then(|value| value.to_str().ok()),
            Some("Bearer mock-token"),
        );
        state.requests.lock().unwrap().push(request.clone());
        let request_type = request["requests"][0]["type"].as_str().unwrap_or("");
        let closing = request_type == "close";
        let baton = if closing {
            JsonValue::Null
        } else if request["baton"].is_null() {
            json!("b1")
        } else {
            json!("b3")
        };
        let response = match request_type {
            "close" => json!({ "type": "close" }),
            "get_autocommit" => json!({ "type": "get_autocommit", "is_autocommit": true }),
            _ => json!({
                "type": "execute",
                "result": {
                    "cols": [],
                    "rows": [],
                    "affected_row_count": 0,
                    "last_insert_rowid": null,
                },
            }),
        };
        axum::Json(json!({
            "baton": baton,
            "base_url": null,
            "results": [{ "type": "ok", "response": response }],
        }))
    }

    async fn mock_cursor(
        axum::extract::State(state): axum::extract::State<MockHranaState>,
        headers: axum::http::HeaderMap,
        axum::Json(request): axum::Json<JsonValue>,
    ) -> axum::response::Response {
        assert_eq!(
            headers.get(axum::http::header::AUTHORIZATION).and_then(|value| value.to_str().ok()),
            Some("Bearer mock-token"),
        );
        state.requests.lock().unwrap().push(request);
        let body = concat!(
            r#"{"baton":"b2","base_url":null}"#, "\n",
            r#"{"type":"step_begin","step":0,"cols":[{"name":"value","decltype":null}]}"#, "\n",
            r#"{"type":"row","row":[{"type":"integer","value":"1"}]}"#, "\n",
            r#"{"type":"step_end","affected_row_count":0,"last_insert_rowid":null}"#, "\n",
        );
        axum::response::Response::builder()
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(body))
            .unwrap()
    }

    #[tokio::test]
    async fn pipeline_and_cursor_rotate_the_hrana_baton() {
        use futures_util::StreamExt as _;

        let state = MockHranaState::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = axum::Router::new()
            .route("/v3/pipeline", axum::routing::post(mock_pipeline))
            .route("/v3/cursor", axum::routing::post(mock_cursor))
            .with_state(state.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let mut client = HranaClient::new(&format!("http://{address}"), "mock-token").unwrap();
        let executed = client.pipeline(vec![json!({
            "type": "execute",
            "stmt": { "sql": "SELECT 1" },
        })]).await.unwrap();
        assert_eq!(executed[0]["type"], "execute");

        let mut cursor = client.cursor(json!({
            "steps": [{ "stmt": { "sql": "SELECT 1" } }],
        })).await.unwrap();
        let mut entries = Vec::new();
        while let Some(entry) = cursor.next().await {
            entries.push(entry.unwrap());
        }
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[1]["row"][0]["value"], "1");

        let autocommit = client.pipeline(vec![json!({ "type": "get_autocommit" })]).await.unwrap();
        assert_eq!(autocommit[0]["is_autocommit"], true);

        let closed = client.pipeline(vec![json!({ "type": "close" })]).await.unwrap();
        assert_eq!(closed[0]["type"], "close");

        let requests = state.requests.lock().unwrap();
        assert!(requests[0]["baton"].is_null());
        assert_eq!(requests[1]["baton"], "b1");
        assert_eq!(requests[2]["baton"], "b2");
        assert_eq!(requests[3]["baton"], "b3");
        server.abort();
    }

}
