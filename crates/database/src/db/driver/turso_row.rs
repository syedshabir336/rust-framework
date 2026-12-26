//! Row decoding for values returned by the remote libSQL/Turso driver.

use std::fmt;

use crate::db::driver::error::DatabaseError;
use crate::db::row::RawColumn;
use crate::numeric::Decimal;
use jiff::{Timestamp, civil::{Date, DateTime, Time}};
use uuid::Uuid;

/// An owned libSQL row. Values are copied out so rows remain usable after the cursor advances.
pub(crate) struct TursoRow {
    columns: Vec<String>,
    values: Vec<libsql::Value>,
}

impl fmt::Debug for TursoRow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TursoRow").field("columns", &self.columns).finish_non_exhaustive()
    }
}

impl TryFrom<libsql::Row> for TursoRow {
    type Error = DatabaseError;

    fn try_from(row: libsql::Row) -> Result<Self, Self::Error> {
        let count = usize::try_from(row.column_count())
            .map_err(|_| DatabaseError::Protocol("invalid Turso column count".into()))?;
        let mut columns = Vec::with_capacity(count);
        let mut values = Vec::with_capacity(count);
        for index in 0..count {
            columns.push(row.column_name(index as i32).unwrap_or("").to_owned());
            values.push(row.get_value(index as i32).map_err(|_| {
                DatabaseError::Protocol("failed to read Turso row value".into())
            })?);
        }
        Ok(Self { columns, values })
    }
}

impl TursoRow {
    /// Build an owned row from a Hrana cursor row entry and its preceding column metadata.
    pub(crate) fn from_hrana(
        columns: &[String],
        values: &[serde_json::Value],
    ) -> Result<Self, DatabaseError> {
        use base64::Engine as _;
        if columns.len() != values.len() {
            return Err(DatabaseError::Protocol("Turso cursor row width did not match its columns".into()));
        }
        let values = values.iter().map(|value| {
            let kind = value.get("type").and_then(serde_json::Value::as_str)
                .ok_or_else(|| DatabaseError::Protocol("Turso cursor value omitted its type".into()))?;
            match kind {
                "null" => Ok(libsql::Value::Null),
                "integer" => {
                    let value = value.get("value").and_then(serde_json::Value::as_str)
                        .ok_or_else(|| DatabaseError::Protocol("invalid Turso integer value".into()))?;
                    let value = value.parse::<i64>()
                        .map_err(|_| DatabaseError::Protocol("Turso integer was out of range".into()))?;
                    Ok(libsql::Value::Integer(value))
                }
                "float" => {
                    let value = value.get("value").and_then(serde_json::Value::as_f64)
                        .ok_or_else(|| DatabaseError::Protocol("invalid Turso float value".into()))?;
                    Ok(libsql::Value::Real(value))
                }
                "text" => {
                    let value = value.get("value").and_then(serde_json::Value::as_str)
                        .ok_or_else(|| DatabaseError::Protocol("invalid Turso text value".into()))?;
                    Ok(libsql::Value::Text(value.to_owned()))
                }
                "blob" => {
                    let value = value.get("base64").and_then(serde_json::Value::as_str)
                        .ok_or_else(|| DatabaseError::Protocol("invalid Turso blob value".into()))?;
                    let bytes = base64::engine::general_purpose::STANDARD.decode(value)
                        .map_err(|_| DatabaseError::Protocol("invalid base64 blob from Turso".into()))?;
                    Ok(libsql::Value::Blob(bytes))
                }
                _ => Err(DatabaseError::Protocol("unknown Turso value type".into())),
            }
        }).collect::<Result<Vec<_>, DatabaseError>>()?;
        Ok(Self { columns: columns.to_vec(), values })
    }
}

impl TursoRow {
    pub(crate) fn len(&self) -> usize { self.values.len() }

    pub(crate) fn column_names(&self) -> Vec<&str> {
        self.columns.iter().map(String::as_str).collect()
    }

    pub(crate) fn column_index(&self, name: &str) -> Result<usize, DatabaseError> {
        self.columns.iter().position(|column| column == name)
            .ok_or_else(|| DatabaseError::ColumnNotFound(name.to_owned()))
    }

    pub(crate) fn check_position(&self, index: usize) -> Result<usize, DatabaseError> {
        if index < self.values.len() { Ok(index) }
        else { Err(DatabaseError::ColumnNotFound(index.to_string())) }
    }

    pub(crate) fn is_null(&self, index: usize) -> Result<bool, DatabaseError> {
        self.values.get(index).map(|value| matches!(value, libsql::Value::Null))
            .ok_or_else(|| DatabaseError::ColumnNotFound(index.to_string()))
    }

    fn value_ref(&self, index: usize) -> crate::Result<&libsql::Value> {
        let value = self.values.get(index)
            .ok_or_else(|| DatabaseError::ColumnNotFound(index.to_string()))?;
        if matches!(value, libsql::Value::Null) {
            return Err(crate::error::fail("unexpected null value"));
        }
        Ok(value)
    }

    pub(crate) fn raw_column(&self, index: usize) -> crate::Result<RawColumn<'_>> {
        match self.value_ref(index)? {
            libsql::Value::Text(text) => Ok(RawColumn { type_name: "text", bytes: text.as_bytes() }),
            libsql::Value::Blob(bytes) => Ok(RawColumn { type_name: "blob", bytes }),
            value => Err(type_mismatch("RawColumn", value)),
        }
    }

    pub(crate) fn decode_bool(&self, index: usize) -> crate::Result<bool> {
        match self.value_ref(index)? {
            libsql::Value::Integer(value) => Ok(*value != 0),
            value => Err(type_mismatch("bool", value)),
        }
    }
    pub(crate) fn decode_i64(&self, index: usize) -> crate::Result<i64> {
        match self.value_ref(index)? {
            libsql::Value::Integer(value) => Ok(*value),
            value => Err(type_mismatch("i64", value)),
        }
    }
    pub(crate) fn decode_f32(&self, index: usize) -> crate::Result<f32> {
        match self.value_ref(index)? {
            libsql::Value::Real(value) => Ok(*value as f32),
            libsql::Value::Integer(value) => Ok(*value as f32),
            value => Err(type_mismatch("f32", value)),
        }
    }
    pub(crate) fn decode_f64(&self, index: usize) -> crate::Result<f64> {
        match self.value_ref(index)? {
            libsql::Value::Real(value) => Ok(*value),
            libsql::Value::Integer(value) => Ok(*value as f64),
            value => Err(type_mismatch("f64", value)),
        }
    }
    pub(crate) fn decode_string(&self, index: usize) -> crate::Result<String> {
        match self.value_ref(index)? {
            libsql::Value::Text(value) => Ok(value.clone()),
            value => Err(type_mismatch("String", value)),
        }
    }
    pub(crate) fn decode_bytes(&self, index: usize) -> crate::Result<Vec<u8>> {
        match self.value_ref(index)? {
            libsql::Value::Blob(value) => Ok(value.clone()),
            libsql::Value::Text(value) => Ok(value.as_bytes().to_vec()),
            value => Err(type_mismatch("Vec<u8>", value)),
        }
    }
    pub(crate) fn decode_json<T: serde::de::DeserializeOwned>(&self, index: usize) -> crate::Result<T> {
        match self.value_ref(index)? {
            libsql::Value::Text(value) => Ok(serde_json::from_str(value)?),
            libsql::Value::Blob(value) => Ok(serde_json::from_slice(value)?),
            value => Err(type_mismatch("Json", value)),
        }
    }
    pub(crate) fn decode_uuid(&self, index: usize) -> crate::Result<Uuid> {
        Ok(self.decode_string(index)?.parse()?)
    }
    pub(crate) fn decode_decimal(&self, index: usize) -> crate::Result<Decimal> {
        match self.value_ref(index)? {
            libsql::Value::Integer(value) => Ok((*value).into()),
            libsql::Value::Real(value) => Ok(format!("{value:.14e}").parse::<Decimal>()?.normalized()),
            libsql::Value::Text(value) => Ok(value.parse()?),
            value => Err(type_mismatch("Decimal", value)),
        }
    }
    pub(crate) fn decode_date(&self, index: usize) -> crate::Result<Date> {
        self.decode_string(index)?.parse().map_err(Into::into)
    }
    pub(crate) fn decode_time(&self, index: usize) -> crate::Result<Time> {
        self.decode_string(index)?.parse().map_err(Into::into)
    }
    pub(crate) fn decode_datetime(&self, index: usize) -> crate::Result<DateTime> {
        self.decode_string(index)?.parse().map_err(Into::into)
    }
    pub(crate) fn decode_timestamp(&self, index: usize) -> crate::Result<Timestamp> {
        self.decode_string(index)?.parse().map_err(Into::into)
    }
    pub(crate) fn value(&self, index: usize) -> crate::Result<crate::db::Value<'static>> {
        match self.values.get(index) {
            Some(libsql::Value::Null) => Ok(crate::db::Value::Text(None)),
            Some(libsql::Value::Integer(value)) => Ok((*value).into()),
            Some(libsql::Value::Real(value)) => Ok((*value).into()),
            Some(libsql::Value::Text(value)) => Ok(value.clone().into()),
            Some(libsql::Value::Blob(value)) => Ok(value.clone().into()),
            None => Err(DatabaseError::ColumnNotFound(index.to_string()).into()),
        }
    }
}

fn type_mismatch(expected: &str, actual: &libsql::Value) -> crate::Error {
    let kind = match actual {
        libsql::Value::Null => "NULL",
        libsql::Value::Integer(_) => "INTEGER",
        libsql::Value::Real(_) => "REAL",
        libsql::Value::Text(_) => "TEXT",
        libsql::Value::Blob(_) => "BLOB",
    };
    crate::error::fail(format!(
        "mismatched types; Rust type `{expected}` is not compatible with Turso type `{kind}`"
    ))
}


#[cfg(test)]
mod tests {
    use super::*;

    fn row(values: Vec<libsql::Value>) -> TursoRow {
        let columns = (0..values.len()).map(|index| format!("column_{index}")).collect();
        TursoRow { columns, values }
    }

    #[test]
    fn decodes_sqlite_compatible_scalars() {
        let row = row(vec![
            libsql::Value::Integer(1),
            libsql::Value::Integer(42),
            libsql::Value::Real(3.5),
            libsql::Value::Text("hello".into()),
            libsql::Value::Blob(vec![1, 2, 3]),
        ]);
        assert!(row.decode_bool(0).unwrap());
        assert_eq!(row.decode_i64(1).unwrap(), 42);
        assert_eq!(row.decode_f64(2).unwrap(), 3.5);
        assert_eq!(row.decode_string(3).unwrap(), "hello");
        assert_eq!(row.decode_bytes(4).unwrap(), vec![1, 2, 3]);
    }

    #[test]
    fn nulls_and_missing_columns_are_distinguished() {
        let row = row(vec![libsql::Value::Null]);
        assert!(row.is_null(0).unwrap());
        assert!(row.decode_i64(0).is_err());
        assert!(row.check_position(1).is_err());
    }

    #[test]
    fn decodes_json_and_decimal_text() {
        let row = row(vec![
            libsql::Value::Text(r#"{"answer":42}"#.into()),
            libsql::Value::Text("12.50".into()),
        ]);
        let json: serde_json::Value = row.decode_json(0).unwrap();
        assert_eq!(json["answer"], 42);
        assert_eq!(row.decode_decimal(1).unwrap().to_string(), "12.5");
    }
}
