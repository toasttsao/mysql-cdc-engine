#![allow(clippy::too_many_arguments)]

use mysql_binlog_connector_rust::{
    column::column_value::ColumnValue, event::row_event::RowEvent,
};
use serde_json::{Map, Value};

/// The crate returns TIMESTAMP as microseconds since epoch (UTC).
/// Output format: "YYYY-MM-DD HH:MM:SS" (MySQL DATETIME style), which is
/// also accepted by ClickHouse DateTime64 and readable everywhere.
fn timestamp_micros_to_string(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let nsecs = (micros.rem_euclid(1_000_000) * 1000) as u32;
    match chrono::DateTime::from_timestamp(secs, nsecs) {
        Some(dt) => dt.format("%Y-%m-%d %H:%M:%S%.3f").to_string(),
        None => micros.to_string(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeOp {
    Insert,
    Update,
    Delete,
    Ddl,
}

impl ChangeOp {
    pub fn as_str(&self) -> &'static str {
        match self {
            ChangeOp::Insert => "insert",
            ChangeOp::Update => "update",
            ChangeOp::Delete => "delete",
            ChangeOp::Ddl => "ddl",
        }
    }
}

/// Debezium-style change event, serialized as JSON (one per line for file sink).
#[derive(Debug, Clone, serde::Serialize)]
pub struct ChangeEvent {
    pub op: &'static str,
    pub database: String,
    pub table: String,
    pub timestamp: i64,
    pub gtid: Option<String>,
    /// For update: the row before the change. For insert/delete: None.
    pub before: Option<Value>,
    /// For update: the row after the change. For insert: the new row. For delete: the removed row.
    pub after: Option<Value>,
    /// For DDL events: the SQL statement.
    pub sql: Option<String>,
    /// Primary key columns of the table (for sinks to build upsert/delete filters)
    pub pk_columns: Vec<String>,
    /// MySQL server timestamp of the event (unix seconds)
    pub source_ts: u32,
    /// binlog file/position at the event (best-effort, for debugging)
    pub source_file: String,
    pub source_pos: u32,
}

impl ChangeEvent {
    fn new(
        op: ChangeOp,
        database: &str,
        table: &str,
        pk_columns: &[String],
        before: Option<Value>,
        after: Option<Value>,
        sql: Option<String>,
        ts: u32,
        gtid: Option<String>,
        file: &str,
        pos: u32,
    ) -> Self {
        Self {
            op: op.as_str(),
            database: database.to_string(),
            table: table.to_string(),
            timestamp: ts as i64,
            gtid,
            before,
            after,
            sql,
            pk_columns: pk_columns.to_vec(),
            source_ts: ts,
            source_file: file.to_string(),
            source_pos: pos,
        }
    }

    pub fn insert(
        database: &str,
        table: &str,
        pk: &[String],
        after: Value,
        ts: u32,
        gtid: Option<String>,
        file: &str,
        pos: u32,
    ) -> Self {
        Self::new(
            ChangeOp::Insert, database, table, pk, None, Some(after), None, ts, gtid, file, pos,
        )
    }

    pub fn update(
        database: &str,
        table: &str,
        pk: &[String],
        before: Value,
        after: Value,
        ts: u32,
        gtid: Option<String>,
        file: &str,
        pos: u32,
    ) -> Self {
        Self::new(
            ChangeOp::Update,
            database,
            table,
            pk,
            Some(before),
            Some(after),
            None,
            ts,
            gtid,
            file,
            pos,
        )
    }

    pub fn delete(
        database: &str,
        table: &str,
        pk: &[String],
        before: Value,
        ts: u32,
        gtid: Option<String>,
        file: &str,
        pos: u32,
    ) -> Self {
        Self::new(
            ChangeOp::Delete,
            database,
            table,
            pk,
            Some(before),
            None,
            None,
            ts,
            gtid,
            file,
            pos,
        )
    }

    pub fn ddl(
        database: &str,
        sql: &str,
        ts: u32,
        gtid: Option<String>,
        file: &str,
        pos: u32,
    ) -> Self {
        Self::new(
            ChangeOp::Ddl,
            database,
            "",
            &[],
            None,
            None,
            Some(sql.to_string()),
            ts,
            gtid,
            file,
            pos,
        )
    }
}

/// Convert a MySQL binlog ColumnValue to a JSON value.
pub fn column_value_to_json(v: &ColumnValue) -> Value {
    match v {
        ColumnValue::None => Value::Null,
        ColumnValue::Tiny(i) => Value::from(*i as i64),
        ColumnValue::Short(i) => Value::from(*i as i64),
        ColumnValue::Long(i) => Value::from(*i),
        ColumnValue::LongLong(i) => Value::from(*i),
        ColumnValue::Float(f) => Value::from(*f as f64),
        ColumnValue::Double(f) => Value::from(*f),
        ColumnValue::Decimal(s) => Value::String(s.clone()),
        ColumnValue::Time(s) => Value::String(s.clone()),
        ColumnValue::Date(s) => Value::String(s.clone()),
        ColumnValue::DateTime(s) => Value::String(s.clone()),
        ColumnValue::Timestamp(micros) => Value::String(timestamp_micros_to_string(*micros)),
        ColumnValue::Year(i) => Value::from(*i as i64),
        ColumnValue::String(b) => Value::String(String::from_utf8_lossy(b).into_owned()),
        ColumnValue::Blob(b) => Value::String(String::from_utf8_lossy(b).into_owned()),
        ColumnValue::Bit(i) => Value::from(*i as i64),
        ColumnValue::Set(i) => Value::from(*i as i64),
        ColumnValue::Enum(i) => Value::from(*i as i64),
        ColumnValue::Json(b) => match std::str::from_utf8(b) {
            Ok(s) => serde_json::from_str(s).unwrap_or_else(|_| Value::String(s.to_string())),
            Err(_) => Value::String(String::from_utf8_lossy(b).into_owned()),
        },
    }
}

/// Convert a RowEvent to a JSON object.
/// Uses real column names when available; falls back to col_0, col_1, ...
pub fn row_to_json(row: &RowEvent, columns: Option<&[String]>) -> Value {
    let mut map = Map::with_capacity(row.column_values.len());
    for (i, v) in row.column_values.iter().enumerate() {
        let key = match columns {
            Some(names) if i < names.len() => names[i].clone(),
            _ => format!("col_{i}"),
        };
        map.insert(key, column_value_to_json(v));
    }
    Value::Object(map)
}

/// For flat-store sinks (MySQL/ClickHouse): stringify any row value that is
/// an object or array. Row values are always scalars in MySQL, so an
/// object/array can only come from a JSON column — encode it as a compact
/// JSON string for storage.
pub fn stringify_json_columns(row: &Value) -> Value {
    let Value::Object(map) = row else {
        return row.clone();
    };
    let mut out = Map::with_capacity(map.len());
    for (k, v) in map {
        let val = match v {
            Value::Object(_) | Value::Array(_) => {
                Value::String(serde_json::to_string(v).unwrap_or_default())
            }
            _ => v.clone(),
        };
        out.insert(k.clone(), val);
    }
    Value::Object(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_value_types() {
        assert_eq!(column_value_to_json(&ColumnValue::Long(42)), serde_json::json!(42));
        assert_eq!(column_value_to_json(&ColumnValue::None), Value::Null);
        assert_eq!(
            column_value_to_json(&ColumnValue::String(b"hello".to_vec())),
            serde_json::json!("hello")
        );
        assert_eq!(
            column_value_to_json(&ColumnValue::Json(b"{\"a\":1}".to_vec())),
            serde_json::json!({"a": 1})
        );
    }

    #[test]
    fn row_with_column_names() {
        let row = RowEvent {
            column_values: vec![ColumnValue::Long(1), ColumnValue::String(b"x".to_vec())],
        };
        let json = row_to_json(&row, Some(&["id".to_string(), "name".to_string()]));
        assert_eq!(json["id"], serde_json::json!(1));
        assert_eq!(json["name"], serde_json::json!("x"));
    }

    #[test]
    fn stringify_json_columns_encodes_nested() {
        let row = serde_json::json!({
            "id": 1,
            "meta": {"a": 1},
            "tags": ["x", "y"]
        });
        let out = stringify_json_columns(&row);
        assert_eq!(out["id"], serde_json::json!(1));
        assert_eq!(out["meta"], serde_json::json!("{\"a\":1}"));
        assert_eq!(out["tags"], serde_json::json!("[\"x\",\"y\"]"));
    }

    #[test]
    fn change_event_operations() {
        let pk = vec!["id".to_string()];
        let before = serde_json::json!({"id": 1, "v": 1});
        let after = serde_json::json!({"id": 1, "v": 2});

        let ins = ChangeEvent::insert("db", "t", &pk, after.clone(), 10, None, "f", 1);
        assert_eq!(ins.op, "insert");
        assert!(ins.before.is_none());
        assert!(ins.after.is_some());

        let upd = ChangeEvent::update("db", "t", &pk, before.clone(), after.clone(), 10, None, "f", 1);
        assert_eq!(upd.op, "update");
        assert!(upd.before.is_some());
        assert!(upd.after.is_some());

        let del = ChangeEvent::delete("db", "t", &pk, before, 10, None, "f", 1);
        assert_eq!(del.op, "delete");
        assert!(del.before.is_some());
        assert!(del.after.is_none());

        let ddl = ChangeEvent::ddl("db", "ALTER TABLE t ADD COLUMN c INT", 10, None, "f", 1);
        assert_eq!(ddl.op, "ddl");
        assert_eq!(ddl.sql.unwrap(), "ALTER TABLE t ADD COLUMN c INT");
    }

    #[test]
    fn timestamp_converts_to_datetime_string() {
        // 2024-01-01 00:00:00 UTC
        let micros = 1_704_067_200_000_000i64;
        let v = column_value_to_json(&ColumnValue::Timestamp(micros));
        assert_eq!(v, serde_json::json!("2024-01-01 00:00:00.000"));
    }
}