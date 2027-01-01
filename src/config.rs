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