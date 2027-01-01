use async_trait::async_trait;
use log::error;
use mysql_async::prelude::*;
use serde_json::Value;
use std::collections::HashMap;

use crate::converter::{stringify_json_columns, ChangeEvent};
use crate::sink::{Sink, SinkResult};

const BATCH_SIZE: usize = 200;

enum PendingChange {
    Upsert {
        table: String,
        columns: Vec<String>,
        values: Vec<Option<String>>,
    },
    Delete {
        table: String,
        pk_columns: Vec<String>,
        params: Vec<Option<String>>,
    },
}

/// Applies CDC changes to a target MySQL database.
///
/// - insert/update -> INSERT ... ON DUPLICATE KEY UPDATE (upsert)
/// - delete        -> DELETE BY primary key
///
/// Requires the target table to mirror the source schema (same PK/unique
/// keys). DDL events are skipped (v1) — apply schema changes manually.
pub struct MySqlSink {
    url: String,
    conn: Option<mysql_async::Conn>,
    database: String,
    pending: Vec<PendingChange>,
}

impl MySqlSink {
    pub fn new(url: &str, database: &str) -> Result<Self, String> {
        Ok(Self {
            url: url.to_string(),
            conn: None,
            database: database.to_string(),
            pending: Vec::new(),
        })
    }

    async fn ensure_conn(&mut self) -> Result<&mut mysql_async::Conn, String> {
        if self.conn.is_none() {
            let opts = mysql_async::Opts::from_url(&self.url)
                .map_err(|e| format!("mysql sink url: {e}"))?;
            self.conn = Some(
                mysql_async::Conn::new(opts)
                    .await
                    .map_err(|e| format!("mysql sink connect: {e}"))?,
            );
        }
        Ok(self.conn.as_mut().unwrap())
    }
}

#[async_trait]
impl Sink for MySqlSink {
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

        if event.op == "delete" {
            if event.pk_columns.is_empty() {
                log::warn!(
                    "delete event for {} without pk_columns — cannot build WHERE, skipping",
                    event.table
                );
                return Ok(());
            }
            let params: Vec<Option<String>> = event
                .pk_columns
                .iter()
                .map(|c| map.get(c).and_then(json_to_sql_string))
                .collect();
            self.pending.push(PendingChange::Delete {
                table: event.table.clone(),
                pk_columns: event.pk_columns.clone(),
                params,
            });
        } else {
            let columns: Vec<String> = map.keys().cloned().collect();
            let values: Vec<Option<String>> = map.values().map(|v| json_to_sql_string(v)).collect();
            self.pending.push(PendingChange::Upsert {
                table: event.table.clone(),
                columns,
                values,
            });
        }

        if self.pending.len() >= BATCH_SIZE {
            self.flush().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> SinkResult {
        if self.pending.is_empty() {
            return Ok(());
        }
        // Take pending out first so ensure_conn's &mut self borrow doesn't
        // conflict with draining self.pending. Clone database since conn
        // keeps self mutably borrowed.
        let pending = std::mem::take(&mut self.pending);
        let database = self.database.clone();
        let conn = match self.ensure_conn().await {
            Ok(c) => c,
            Err(e) => {
                error!("mysql sink: {e}");
                return Ok(());
            }
        };

        let mut upserts_by_table: HashMap<String, Vec<(Vec<String>, Vec<Option<String>>)>> =
            HashMap::new();
        let mut deletes = Vec::new();

        for change in pending {
            match change {
                PendingChange::Upsert {
                    table,
                    columns,
                    values,
                } => {
                    upserts_by_table.entry(table).or_default().push((columns, values));
                }
                PendingChange::Delete {
                    table,
                    pk_columns,
                    params,
                } => deletes.push((table, pk_columns, params)),
            }
        }

        for (table, rows) in &upserts_by_table {
            let columns = &rows[0].0;
            let col_list: Vec<String> =
                columns.iter().map(|c| format!("`{}`", escape_ident(c))).collect();
            let update_list: Vec<String> = columns
                .iter()
                .map(|c| {
                    format!(
                        "`{}` = VALUES(`{}`)",
                        escape_ident(c),
                        escape_ident(c)
                    )
                })
                .collect();

            let row_placeholders = vec!["?".to_string(); columns.len()];
            let values_sql: Vec<String> = rows
                .iter()
                .map(|_| format!("({})", row_placeholders.join(", ")))
                .collect();

            let sql = format!(
                "INSERT INTO `{}`.`{}` ({}) VALUES {} ON DUPLICATE KEY UPDATE {}",
                escape_ident(&database),
                table,
                col_list.join(", "),
                values_sql.join(", "),
                update_list.join(", ")
            );

            let params: Vec<mysql_async::Value> = rows
                .iter()
                .flat_map(|(_, vals)| vals.iter())
                .map(|v| match v {
                    Some(s) => mysql_async::Value::Bytes(s.as_bytes().to_vec()),
                    None => mysql_async::Value::NULL,
                })
                .collect();

            if let Err(e) = conn.exec_drop(sql.as_str(), params).await {
                error!("mysql sink upsert failed on {table}: {e}");
            }
        }

        for (table, pk_columns, params) in &deletes {
            let conds: Vec<String> = pk_columns
                .iter()
                .map(|c| format!("`{}` = ?", escape_ident(c)))
                .collect();
            let sql = format!(
                "DELETE FROM `{}`.`{}` WHERE {}",
                escape_ident(&database),
                table,
                conds.join(" AND ")
            );
            let params: Vec<mysql_async::Value> = params
                .iter()
                .map(|v| match v {
                    Some(s) => mysql_async::Value::Bytes(s.as_bytes().to_vec()),
                    None => mysql_async::Value::NULL,
                })
                .collect();
            if let Err(e) = conn.exec_drop(sql.as_str(), params).await {
                error!("mysql sink delete failed on {table}: {e}");
            }
        }

        Ok(())
    }
}

fn escape_ident(s: &str) -> String {
    s.replace('`', "``")
}

fn json_to_sql_string(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}