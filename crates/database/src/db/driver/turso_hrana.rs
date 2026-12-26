//! First-party Hrana HTTP protocol encoding for remote Turso databases.
//!
//! This module deliberately owns the wire representation instead of depending on
//! libSQL's client implementation. The protocol is documented in Hrana 3.

use base64::Engine as _;
use serde_json::{Value as JsonValue, json};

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
    let prefix = url.path().trim_end_matches('/');
    url.set_path(&format!("{prefix}/v3/{path}"));
    url.set_query(None);
    url.set_fragment(None);
    Ok(url)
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

/// Construct a sequential Hrana batch. Each statement keeps its own positional arguments.
pub(crate) fn batch(
    statements: &[(&str, &[Value<'static>])],
    time_precision: u8,
    want_rows: bool,
) -> Result<JsonValue, DatabaseError> {
    let steps = statements
        .iter()
        .map(|(sql, params)| {
            Ok(json!({
                "stmt": statement(sql, params, time_precision, want_rows)?,
            }))
        })
        .collect::<Result<Vec<_>, DatabaseError>>()?;
    Ok(json!({ "steps": steps }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_libsql_url_to_hrana_https_endpoint() {
        let url = endpoint("libsql://demo.turso.io", "pipeline").unwrap();
        assert_eq!(url.as_str(), "https://demo.turso.io/v3/pipeline");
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
        let batch = batch(&[("INSERT INTO t VALUES (?)", &values)], 6, false).unwrap();
        assert_eq!(batch["steps"][0]["stmt"]["args"][0]["value"], "7");
    }
}
