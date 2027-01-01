use crate::config::SinkConfig;
use crate::converter::ChangeEvent;
use crate::schema::TableMeta;
use async_trait::async_trait;
use std::io::Write;

pub type SinkResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

#[async_trait]
pub trait Sink: Send {
    async fn emit(&mut self, event: &ChangeEvent) -> SinkResult;
    async fn flush(&mut self) -> SinkResult;

    /// Optional: engine notifies sinks of resolved table structure
    /// (column names, PK, MySQL type codes). Used by ClickHouse auto-DDL.
    async fn on_table_meta(&mut self, _meta: &TableMeta) -> SinkResult {
        Ok(())
    }
}

pub async fn build_sink(config: &SinkConfig) -> Result<Box<dyn Sink>, String> {
    match config {
        SinkConfig::Stdout => Ok(Box::new(StdoutSink)),
        SinkConfig::File {
            path,
            buffer_flush_events,
        } => FileSink::new(path, *buffer_flush_events)
            .map(|s| Box::new(s) as Box<dyn Sink>)
            .map_err(|e| format!("file sink: {e}")),
        SinkConfig::MySql { url, database } => {
            Ok(Box::new(crate::sink_mysql::MySqlSink::new(url, database)?))
        }
        SinkConfig::Mongo { url, database } => {
            match crate::sink_mongo::MongoSink::new(url, database).await {
                Ok(s) => Ok(Box::new(s)),
                Err(e) => Err(format!("mongodb sink: {e}")),
            }
        }
        SinkConfig::ClickHouse {
            url,
            database,
            user,
            password,
        } => Ok(Box::new(crate::sink_clickhouse::ClickHouseSink::new(
            url, database, user.clone(), password.clone(),
        ))),
    }
}

pub struct StdoutSink;

#[async_trait]
impl Sink for StdoutSink {
    async fn emit(&mut self, event: &ChangeEvent) -> SinkResult {
        let line = serde_json::to_string(event)?;
        println!("{line}");
        Ok(())
    }

    async fn flush(&mut self) -> SinkResult {
        Ok(())
    }
}

pub struct FileSink {
    writer: std::fs::File,
    buffer: Vec<u8>,
    flush_threshold: usize,
    since_flush: usize,
}

impl FileSink {
    pub fn new(path: &str, flush_threshold: usize) -> Result<Self, Box<dyn std::error::Error>> {
        if let Some(parent) = std::path::Path::new(path).parent() {
            std::fs::create_dir_all(parent)?;
        }
        let writer = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        Ok(Self {
            writer,
            buffer: Vec::with_capacity(64 * 1024),
            flush_threshold: flush_threshold.max(1),
            since_flush: 0,
        })
    }
}

#[async_trait]
impl Sink for FileSink {
    async fn emit(&mut self, event: &ChangeEvent) -> SinkResult {
        let mut line = serde_json::to_vec(event)?;
        line.push(b'\n');
        self.buffer.extend_from_slice(&line);
        self.since_flush += 1;
        if self.since_flush >= self.flush_threshold {
            self.flush().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> SinkResult {
        if !self.buffer.is_empty() {
            self.writer.write_all(&self.buffer)?;
            self.writer.flush()?;
            self.buffer.clear();
            self.since_flush = 0;
        }
        Ok(())
    }
}