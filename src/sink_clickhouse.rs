use async_trait::async_trait;
use log::{error, info};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};

use crate::converter::{stringify_json_columns, ChangeEvent};
use crate::schema::TableMeta;
use crate::sink::{Sink, SinkResult};

const BATCH_SIZE: usize = 1000;

struct TableStructure {
    columns: Vec<String>,
    column_types: Vec<u8>,
    pk_columns: Vec<String>,
}

/// Writes CDC changes to ClickHouse via HTTP JSONEachRow.
///
/// Auto-creates each target table as:
///   ReplacingMergeTree(_cdc_seq) ORDER BY (primary key)
/// with three extra columns:
///   _cdc_op   UInt8        (1=insert, 2=update, 3=delete)
///   _cdc_ts   DateTime64(3)
///   _cdc_seq  UInt64       (monotonic version; latest change for a row wins)
///
/// Query pattern for latest state (handles updates + deletes):
///   SELECT ... FROM table FINAL WHERE _cdc_op != 3
///
/// Tables without a primary key get ORDER BY tuple() — dedup only removes
/// exact duplicate rows, not old versions. Give such tables a PK if you can.
/// DDL events are skipped (v1) — apply schema changes manually.
pub struct ClickHouseSink {
    client: reqwest::Client,
    base_url: String,
    database: String,
    user: Option<String>,
    password: Option<String>,
    structures: HashMap<String, TableStructure>,
    created: HashSet<String>,
    pending: Vec<(String, Value)>,
    /// Monotonic sequence assigned in binlog (arrival) order. Used as the
    /// ReplacingMergeTree version so the latest change for a row always wins,
    /// even when multiple ops on the same row share the same source second.
    next_seq: u64,
}

impl ClickHouseSink {
    pub fn new(
        url: &str,
        database: &str,
        user: Option<String>,
        password: Option<String>,
    ) -> Self {
        Self {
            client: reqwest::Client::new(),
            base_url: url.trim_end_matches('/').to_string(),
            database: database.to_string(),
            user,
            password,
            structures: HashMap::new(),
            created: HashSet::new(),
            pending: Vec::new(),
            next_seq: 0,
        }
    }

    async fn ensure_table(&mut self, table: &str) -> Result<(), String> {
        if self.created.contains(table) {
            return Ok(());
        }
        let Some(structure) = self.structures.get(table) else {
            return Err(format!("no structure known for table '{table}'"));
        };

        let mut col_defs: Vec<String> = Vec::new();
        for (name, ty) in structure.columns.iter().zip(&structure.column_types) {
            let ch_type = mysql_type_to_ch(*ty);
            let ch_type = if structure.pk_columns.contains(name) {
                // PK columns cannot be Nullable in ORDER BY
                strip_nullable(&ch_type)
            } else {
                format!("Nullable({ch_type})")
            };
            col_defs.push(format!("`{}` {ch_type}", escape_ident(name)));
        }
        col_defs.push("`_cdc_op` UInt8".to_string());
        col_defs.push("`_cdc_ts` DateTime64(3)".to_string());
        col_defs.push("`_cdc_seq` UInt64".to_string());

        let order_by = if structure.pk_columns.is_empty() {
            "tuple()".to_string()
        } else {
            format!(
                "({})",
                structure
                    .pk_columns
                    .iter()
                    .map(|c| format!("`{}`", escape_ident(c)))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };

        let ddl = format!(
            "CREATE TABLE IF NOT EXISTS `{}`.`{}` ({}) ENGINE = ReplacingMergeTree(_cdc_seq) ORDER BY {order_by}",
            escape_ident(&self.database),
            escape_ident(table),
            col_defs.join(", ")
        );

        self.exec(&ddl).await.map_err(|e| format!("create table {table}: {e}"))?;
        self.created.insert(table.to_string());
        info!("clickhouse sink: ensured table {}.{}", self.database, table);
        Ok(())
    }

    async fn exec(&self, sql: &str) -> Result<String, String> {
        let mut req = self.client.post(&self.base_url);
        if let Some(u) = &self.user {
            req = req.query(&[("user", u.as_str())]);
        }
        if let Some(p) = &self.password {
            req = req.query(&[("password", p.as_str())]);
        }
        // Send the SQL in the body (not the ?query= URL param) so reqwest sets
        // Content-Length; ClickHouse rejects requests without it (HTTP 411) and
        // executes the body as the query.
        let resp = req
            .body(sql.to_string())
            .send()
            .await
            .map_err(|e| e.to_string())?;
        let status = resp.status();
        let body = resp.text().await.map_err(|e| e.to_string())?;
        if !status.is_success() {
            return Err(format!("HTTP {status}: {body}"));
        }
        Ok(body)
    }

    async fn flush_pending(&mut self) -> SinkResult {
        if self.pending.is_empty() {
            return Ok(());
        }

        let mut by_table: HashMap<String, Vec<Value>> = HashMap::new();
        for (table, row) in self.pending.drain(..) {
            by_table.entry(table).or_default().push(row);
        }

        for (table, rows) in &by_table {
            if let Err(e) = self.ensure_table(table).await {
                error!("clickhouse sink: {e} — dropping {} rows", rows.len());
                continue;
            }

            let body: String = rows
                .iter()
                .filter_map(|v| serde_json::to_string(v).ok())
                .map(|s| s + "\n")
                .collect();

            let sql = format!(
                "INSERT INTO `{}`.`{}` FORMAT JSONEachRow",
                escape_ident(&self.database),
                escape_ident(table)
            );
            if let Err(e) = self.exec_with_body(&sql, &body).await {
                error!("clickhouse sink insert failed on {table}: {e}");
            }
        }
        Ok(())
    }

    async fn exec_with_body(&self, sql: &str, body: &str) -> Result<(), String> {
        let mut req = self.client.post(&self.base_url).query(&[("query", sql)]);
        if let Some(u) = &self.user {
            req = req.query(&[("user", u.as_str())]);
        }
        if let Some(p) = &self.password {
            req = req.query(&[("password", p.as_str())]);
        }
        let resp = req
            .header("Content-Type", "text/plain; charset=utf-8")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| e.to_string())?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("HTTP {status}: {text}"));
        }
        Ok(())
    }
}

#[async_trait]
impl Sink for ClickHouseSink {
    async fn emit(&mut self, event: &ChangeEvent) -> SinkResult {
        if event.op == "ddl" {
            return Ok(());
        }

        let row = match event.op {
            "delete" => event.before.as_ref(),
            _ => event.after.as_ref(),
        };
        let Some(row) = row else {
            return Ok(());
        };

        let row = stringify_json_columns(row);
        let Value::Object(map) = row else {
            return Ok(());
        };

        let mut out = Map::with_capacity(map.len() + 2);
        for (k, v) in map {
            out.insert(k.clone(), v.clone());
        }
        out.insert(
            "_cdc_op".to_string(),
            Value::from(match event.op {
                "insert" => 1,
                "update" => 2,
                _ => 3,
            }),
        );
        out.insert(
            "_cdc_ts".to_string(),
            Value::String(format_cdc_ts(event.source_ts)),
        );
        self.next_seq += 1;
        out.insert("_cdc_seq".to_string(), Value::from(self.next_seq));

        self.pending.push((event.table.clone(), Value::Object(out)));
        if self.pending.len() >= BATCH_SIZE {
            self.flush_pending().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> SinkResult {
        self.flush_pending().await
    }

    async fn on_table_meta(&mut self, meta: &TableMeta) -> SinkResult {
        self.structures.insert(
            meta.table.clone(),
            TableStructure {
                columns: meta.columns.clone(),
                column_types: meta.column_types.clone(),
                pk_columns: meta.pk_columns.clone(),
            },
        );
        Ok(())
    }
}

/// MySQL binlog column type code -> ClickHouse type.
/// Codes per mysql-binlog-connector-rust ColumnType enum.
fn mysql_type_to_ch(code: u8) -> String {
    match code {
        1 => "Int8".into(),        // TINYINT
        2 => "Int16".into(),       // SMALLINT
        3 => "Int32".into(),       // INT
        4 => "Float32".into(),     // FLOAT
        5 => "Float64".into(),     // DOUBLE
        8 => "Int64".into(),       // BIGINT
        9 => "Int32".into(),       // MEDIUMINT
        10 => "Date32".into(),     // DATE
        11 | 19 => "String".into(), // TIME / TIME2
        12 | 18 => "DateTime64(3)".into(), // DATETIME / DATETIME2
        7 | 17 => "DateTime64(3)".into(),  // TIMESTAMP / TIMESTAMP2
        13 => "UInt16".into(),     // YEAR
        16 => "UInt64".into(),     // BIT
        0 | 246 => "Decimal(38, 10)".into(), // DECIMAL / NEWDECIMAL
        245 => "String".into(),    // JSON (stored as string)
        247 => "UInt32".into(),    // ENUM (binlog stores index)
        248 => "UInt64".into(),    // SET
        15 | 253 | 254 => "String".into(), // VARCHAR / VAR_STRING / STRING
        _ => "String".into(),      // BLOB family, geometry, unknown
    }
}

fn strip_nullable(ty: &str) -> String {
    ty.to_string() // base types are already non-nullable
}

fn format_cdc_ts(unix_secs: u32) -> String {
    match chrono::DateTime::from_timestamp(unix_secs as i64, 0) {
        Some(dt) => dt.format("%Y-%m-%d %H:%M:%S").to_string(),
        None => "1970-01-01 00:00:00".to_string(),
    }
}

fn escape_ident(s: &str) -> String {
    s.replace('`', "``")
}