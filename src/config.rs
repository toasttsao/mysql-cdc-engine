use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    pub mysql: MySqlConfig,
    #[serde(default)]
    pub engine: EngineConfig,
    #[serde(default)]
    pub filter: FilterConfig,
    /// One or more sinks; every change event is broadcast to all of them.
    /// Configured as `[[sink]]` array-of-tables in TOML.
    pub sink: Vec<SinkConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MySqlConfig {
    /// mysql://user:password@host:port
    pub url: String,
    /// Must be unique among all replication clients on the same MySQL server
    pub server_id: u64,
    /// Use GTID-based replication (recommended: reliable resume across reconnects)
    #[serde(default = "default_true")]
    pub use_gtid: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EngineConfig {
    #[serde(default = "default_heartbeat")]
    pub heartbeat_interval_secs: u64,
    #[serde(default = "default_read_timeout")]
    pub read_timeout_secs: u64,
    #[serde(default = "default_min_delay")]
    pub reconnect_min_delay_secs: u64,
    #[serde(default = "default_max_delay")]
    pub reconnect_max_delay_secs: u64,
    #[serde(default = "default_flush_interval")]
    pub checkpoint_flush_interval_secs: u64,
    #[serde(default = "default_checkpoint_path")]
    pub checkpoint_path: String,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval_secs: default_heartbeat(),
            read_timeout_secs: default_read_timeout(),
            reconnect_min_delay_secs: default_min_delay(),
            reconnect_max_delay_secs: default_max_delay(),
            checkpoint_flush_interval_secs: default_flush_interval(),
            checkpoint_path: default_checkpoint_path(),
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct FilterConfig {
    /// Empty = all databases
    #[serde(default)]
    pub databases: Vec<String>,
    /// Empty = all tables
    #[serde(default)]
    pub tables: Vec<String>,
}

impl FilterConfig {
    pub fn allows(&self, database: &str, table: &str) -> bool {
        let db_ok = self.databases.is_empty() || self.databases.iter().any(|d| d == database);
        let tb_ok = self.tables.is_empty() || self.tables.iter().any(|t| t == table);
        db_ok && tb_ok
    }

    pub fn allows_db(&self, database: &str) -> bool {
        self.databases.is_empty() || self.databases.iter().any(|d| d == database)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum SinkConfig {
    Stdout,
    File {
        path: String,
        #[serde(default = "default_buffer_events")]
        buffer_flush_events: usize,
    },
    /// Target MySQL must mirror the source schema (same PK/unique keys).
    MySql {
        url: String,
        /// Target database name (tables keep their source names)
        database: String,
    },
    /// One MongoDB collection per table; upsert filter = primary key fields.
    Mongo {
        url: String,
        database: String,
    },
    /// Auto-creates tables as ReplacingMergeTree(_cdc_seq).
    /// Query latest state: SELECT ... FROM t FINAL WHERE _cdc_op != 3
    ClickHouse {
        url: String,
        database: String,
        #[serde(default)]
        user: Option<String>,
        #[serde(default)]
        password: Option<String>,
    },
}

impl AppConfig {
    pub fn load(path: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let content = std::fs::read_to_string(path)?;
        Ok(toml::from_str(&content)?)
    }
}

fn default_true() -> bool {
    true
}
fn default_heartbeat() -> u64 {
    5
}
fn default_read_timeout() -> u64 {
    60
}
fn default_min_delay() -> u64 {
    1
}
fn default_max_delay() -> u64 {
    60
}
fn default_flush_interval() -> u64 {
    5
}
fn default_checkpoint_path() -> String {
    "data/checkpoint.json".to_string()
}
fn default_buffer_events() -> usize {
    100
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str =
        "[mysql]\nurl = \"mysql://cdc:pass@localhost:3306\"\nserver_id = 10001\n";

    #[test]
    fn parses_single_file_sink_with_defaults() {
        let toml = format!("{BASE}\n[[sink]]\ntype = \"file\"\npath = \"data/events.jsonl\"\n");
        let cfg: AppConfig = toml::from_str(&toml).unwrap();
        assert_eq!(cfg.mysql.server_id, 10001);
        assert!(cfg.mysql.use_gtid);
        assert_eq!(cfg.sink.len(), 1);
        match &cfg.sink[0] {
            SinkConfig::File {
                path,
                buffer_flush_events,
            } => {
                assert_eq!(path, "data/events.jsonl");
                assert_eq!(*buffer_flush_events, 100);
            }
            other => panic!("expected file sink, got {other:?}"),
        }
    }

    #[test]
    fn parses_multiple_sinks_broadcast() {
        let toml = format!(
            "{BASE}\n[[sink]]\ntype = \"stdout\"\n\n\
             [[sink]]\ntype = \"mongo\"\nurl = \"mongodb://localhost:27017\"\ndatabase = \"recs\"\n\n\
             [[sink]]\ntype = \"clickhouse\"\nurl = \"http://localhost:8123\"\ndatabase = \"recs\"\n"
        );
        let cfg: AppConfig = toml::from_str(&toml).unwrap();
        assert_eq!(cfg.sink.len(), 3);
        assert!(matches!(cfg.sink[0], SinkConfig::Stdout));
        assert!(matches!(cfg.sink[1], SinkConfig::Mongo { .. }));
        assert!(matches!(cfg.sink[2], SinkConfig::ClickHouse { .. }));
    }

    #[test]
    fn engine_and_filter_defaults() {
        let toml = format!("{BASE}\n[[sink]]\ntype = \"stdout\"\n");
        let cfg: AppConfig = toml::from_str(&toml).unwrap();
        assert_eq!(cfg.engine.heartbeat_interval_secs, 5);
        assert_eq!(cfg.engine.reconnect_max_delay_secs, 60);
        assert_eq!(cfg.engine.checkpoint_path, "data/checkpoint.json");
        assert!(cfg.filter.databases.is_empty());
        assert!(cfg.filter.tables.is_empty());
    }

    #[test]
    fn filter_allows_logic() {
        let f = FilterConfig {
            databases: vec!["recs".to_string()],
            tables: vec![],
        };
        assert!(f.allows("recs", "products"));
        assert!(!f.allows("other", "products"));
        assert!(f.allows_db("recs"));
        assert!(!f.allows_db("other"));

        let f = FilterConfig {
            databases: vec![],
            tables: vec!["products".to_string()],
        };
        assert!(f.allows("anydb", "products"));
        assert!(!f.allows("anydb", "members"));
    }

    #[test]
    fn empty_filter_allows_everything() {
        let f = FilterConfig::default();
        assert!(f.allows("any_db", "any_table"));
        assert!(f.allows_db("any_db"));
    }
}