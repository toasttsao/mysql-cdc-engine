use std::collections::HashMap;

use log::warn;
use mysql_async::prelude::*;

#[derive(Debug, Clone)]
pub struct TableRef {
    pub database: String,
    pub table: String,
}

/// Full table metadata: column names + primary key, resolved from
/// information_schema. Needed by DB sinks (Mongo/MySQL/ClickHouse).
#[derive(Debug, Clone)]
pub struct TableMeta {
    pub database: String,
    pub table: String,
    /// Column names in ordinal position order
    pub columns: Vec<String>,
    /// Primary key column names (may be empty if table has no PK)
    pub pk_columns: Vec<String>,
    /// MySQL binlog type codes per column (from TABLE_MAP event)
    pub column_types: Vec<u8>,
}

/// Tracks table_id -> (database, table) mappings from TABLE_MAP events,
/// plus cached column/PK metadata per (database, table).
///
/// NOTE: table_id is connection-scoped; the engine clears the id map on
/// every reconnect. The meta cache survives reconnects (refreshed when a
/// TABLE_MAP reports a different column count, i.e. after DDL).
#[derive(Debug, Default)]
pub struct SchemaRegistry {
    table_id_map: HashMap<u64, TableRef>,
    meta_cache: HashMap<(String, String), TableMeta>,
}

impl SchemaRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, table_id: u64, database: &str, table: &str) {
        self.table_id_map.insert(
            table_id,
            TableRef {
                database: database.to_string(),
                table: table.to_string(),
            },
        );
    }

    pub fn resolve(&self, table_id: u64) -> Option<&TableRef> {
        self.table_id_map.get(&table_id)
    }

    pub fn clear(&mut self) {
        self.table_id_map.clear();
    }

    /// True if we need to (re)fetch metadata for this table:
    /// never seen, or column count changed (DDL may have happened).
    pub fn needs_meta(&self, database: &str, table: &str, column_count: usize) -> bool {
        match self.meta_cache.get(&(database.to_string(), table.to_string())) {
            None => true,
            Some(meta) => meta.columns.len() != column_count,
        }
    }

    pub fn store_meta(&mut self, meta: TableMeta) {
        self.meta_cache
            .insert((meta.database.clone(), meta.table.clone()), meta);
    }

    pub fn meta(&self, database: &str, table: &str) -> Option<&TableMeta> {
        self.meta_cache
            .get(&(database.to_string(), table.to_string()))
    }

    pub fn meta_mut(&mut self, database: &str, table: &str) -> Option<&mut TableMeta> {
        self.meta_cache
            .get_mut(&(database.to_string(), table.to_string()))
    }
}

/// Fetch column names + PK columns from the source MySQL's information_schema.
///
/// NOTE: the connected user needs at least SELECT privilege on the table,
/// otherwise information_schema returns no rows (MySQL filters by privilege).
pub async fn fetch_table_meta(
    mysql_url: &str,
    database: &str,
    table: &str,
) -> Result<TableMeta, Box<dyn std::error::Error + Send + Sync>> {
    let opts = mysql_async::Opts::from_url(mysql_url)?;
    let mut conn = mysql_async::Conn::new(opts).await?;

    let columns_sql = "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
        WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION";
    let columns: Vec<String> = conn
        .exec(columns_sql, (database, table))
        .await
        .unwrap_or_default();

    let pk_sql = "SELECT k.COLUMN_NAME \
        FROM information_schema.KEY_COLUMN_USAGE k \
        JOIN information_schema.TABLE_CONSTRAINTS t \
          ON k.CONSTRAINT_NAME = t.CONSTRAINT_NAME \
         AND k.CONSTRAINT_SCHEMA = t.CONSTRAINT_SCHEMA \
         AND k.TABLE_NAME = t.TABLE_NAME \
        WHERE k.TABLE_SCHEMA = ? AND k.TABLE_NAME = ? \
          AND t.CONSTRAINT_TYPE = 'PRIMARY KEY' \
        ORDER BY k.ORDINAL_POSITION";
    let pk_columns: Vec<String> = conn
        .exec(pk_sql, (database, table))
        .await
        .unwrap_or_default();

    if columns.is_empty() {
        warn!(
            "no columns found for {database}.{table} — does the CDC user have SELECT privilege?"
        );
    }

    Ok(TableMeta {
        database: database.to_string(),
        table: table.to_string(),
        columns,
        pk_columns,
        column_types: Vec::new(), // filled by engine from TABLE_MAP event
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_and_resolve_table_id() {
        let mut reg = SchemaRegistry::new();
        reg.register(4, "recs", "products");
        let r = reg.resolve(4).unwrap();
        assert_eq!(r.database, "recs");
        assert_eq!(r.table, "products");
        assert!(reg.resolve(99).is_none());
    }

    #[test]
    fn clear_drops_id_map_but_keeps_meta() {
        let mut reg = SchemaRegistry::new();
        reg.register(4, "recs", "products");
        reg.store_meta(TableMeta {
            database: "recs".into(),
            table: "products".into(),
            columns: vec!["id".into(), "name".into()],
            pk_columns: vec!["id".into()],
            column_types: vec![],
        });
        reg.clear();
        assert!(reg.resolve(4).is_none());
        // meta cache survives reconnect
        assert!(reg.meta("recs", "products").is_some());
    }

    #[test]
    fn needs_meta_detects_ddl_column_change() {
        let mut reg = SchemaRegistry::new();
        assert!(reg.needs_meta("recs", "products", 2));
        reg.store_meta(TableMeta {
            database: "recs".into(),
            table: "products".into(),
            columns: vec!["id".into(), "name".into()],
            pk_columns: vec!["id".into()],
            column_types: vec![],
        });
        assert!(!reg.needs_meta("recs", "products", 2));
        // column count changed -> DDL suspected, refetch
        assert!(reg.needs_meta("recs", "products", 3));
    }
}