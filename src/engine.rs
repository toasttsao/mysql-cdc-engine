use std::time::{Duration, Instant};

use log::{error, info, warn};
use mysql_binlog_connector_rust::{
    binlog_client::{BinlogClient, StartPosition},
    event::event_data::EventData,
    event::event_header::EventHeader,
};

use crate::{
    checkpoint::CheckpointStore,
    config::AppConfig,
    converter::{row_to_json, ChangeEvent},
    gtid::GtidSet,
    schema::{fetch_table_meta, SchemaRegistry, TableRef},
    sink::{build_sink, Sink},
};

/// If a stream stays connected longer than this, reset the reconnect backoff.
const STABLE_CONNECTION_SECS: u64 = 60;

enum StreamOutcome {
    Shutdown,
    Failed(String, Duration),
}

pub struct CdcEngine {
    config: AppConfig,
    checkpoint: CheckpointStore,
    schema: SchemaRegistry,
    sinks: Vec<Box<dyn Sink>>,
    gtid_set: GtidSet,
    binlog_file: String,
    binlog_pos: u32,
    current_gtid: Option<String>,
    last_ts: u32,
}

impl CdcEngine {
    pub async fn new(config: AppConfig) -> Self {
        let checkpoint = CheckpointStore::new(&config.engine.checkpoint_path);

        let gtid_set = checkpoint.gtid_set();
        let binlog_file = checkpoint.binlog_file().to_string();
        let binlog_pos = checkpoint.binlog_pos();

        if checkpoint.has_checkpoint() {
            info!(
                "resuming from checkpoint: gtid_set=[{}] file={} pos={}",
                gtid_set.to_string(),
                binlog_file,
                binlog_pos
            );
        } else {
            info!("no checkpoint found, starting from latest binlog position");
        }

        let mut sinks: Vec<Box<dyn Sink>> = Vec::new();
        for sink_config in &config.sink {
            match build_sink(sink_config).await {
                Ok(sink) => sinks.push(sink),
                Err(e) => {
                    eprintln!("failed to init sink: {e}");
                    std::process::exit(1);
                }
            }
        }
        if sinks.is_empty() {
            eprintln!("no sinks configured — nothing to do");
            std::process::exit(1);
        }
        info!("sinks configured: {}", sinks.len());

        Self {
            config,
            checkpoint,
            schema: SchemaRegistry::new(),
            sinks,
            gtid_set,
            binlog_file,
            binlog_pos,
            current_gtid: None,
            last_ts: 0,
        }
    }

    /// Main loop: connect, stream, and reconnect with exponential backoff on failure.
    pub async fn run(&mut self) {
        let mut attempt: u32 = 0;

        loop {
            // table_id mappings are connection-scoped; rebuild after every (re)connect
            self.schema.clear();

            match self.run_stream().await {
                StreamOutcome::Shutdown => break,
                StreamOutcome::Failed(msg, uptime) => {
                    if uptime.as_secs() >= STABLE_CONNECTION_SECS {
                        attempt = 0;
                    }
                    attempt += 1;
                    let delay = self.reconnect_delay(attempt);
                    error!("stream failed: {msg} — reconnecting in {delay:?} (attempt #{attempt})");

                    // persist progress before reconnecting
                    self.flush_all().await;
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }

    async fn run_stream(&mut self) -> StreamOutcome {
        let start_pos = self.build_start_position();

        info!(
            "connecting to MySQL (server_id={}, gtid_mode={})",
            self.config.mysql.server_id, self.config.mysql.use_gtid
        );

        let client = BinlogClient::new(
            &self.config.mysql.url,
            self.config.mysql.server_id,
            start_pos,
        )
        .with_master_heartbeat(Duration::from_secs(
            self.config.engine.heartbeat_interval_secs,
        ))
        .with_read_timeout(Duration::from_secs(self.config.engine.read_timeout_secs))
        .with_keepalive(Duration::from_secs(60), Duration::from_secs(10))
        .connect()
        .await;

        let mut client = match client {
            Ok(c) => c,
            Err(e) => return StreamOutcome::Failed(format!("connect: {e}"), Duration::ZERO),
        };

        info!("connected, streaming binlog events");
        let stream_start = Instant::now();

        let flush_interval =
            Duration::from_secs(self.config.engine.checkpoint_flush_interval_secs);
        let mut last_flush = Instant::now();

        let ctrl_c = tokio::signal::ctrl_c();
        tokio::pin!(ctrl_c);

        loop {
            tokio::select! {
                result = client.read() => {
                    let (header, data) = match result {
                        Ok(v) => v,
                        Err(e) => {
                            return StreamOutcome::Failed(
                                format!("read: {e}"),
                                stream_start.elapsed(),
                            )
                        }
                    };

                    self.track_position(&header);

                    match &data {
                        EventData::Gtid(g) => {
                            self.current_gtid = Some(g.gtid.clone());
                            self.gtid_set.add(&g.gtid);
                        }
                        EventData::Rotate(r) => {
                            self.binlog_file = r.binlog_filename.clone();
                            self.binlog_pos = r.binlog_position as u32;
                        }
                        EventData::TableMap(tm) => {
                            self.schema
                                .register(tm.table_id, &tm.database_name, &tm.table_name);
                            self.ensure_table_meta(
                                &tm.database_name,
                                &tm.table_name,
                                &tm.column_types,
                            )
                            .await;
                        }
                        EventData::Query(q) => {
                            self.handle_ddl(&q.schema, &q.query).await;
                        }
                        EventData::WriteRows(w) => {
                            if let Some(table) = self.resolve_table(w.table_id) {
                                if self.config.filter.allows(&table.database, &table.table) {
                                    for row in &w.rows {
                                        let event = self.build_insert(&table, row, header.timestamp);
                                        self.send(event).await;
                                    }
                                }
                            }
                        }
                        EventData::UpdateRows(u) => {
                            if let Some(table) = self.resolve_table(u.table_id) {
                                if self.config.filter.allows(&table.database, &table.table) {
                                    for (before, after) in &u.rows {
                                        let event = self.build_update(&table, before, after, header.timestamp);
                                        self.send(event).await;
                                    }
                                }
                            }
                        }
                        EventData::DeleteRows(d) => {
                            if let Some(table) = self.resolve_table(d.table_id) {
                                if self.config.filter.allows(&table.database, &table.table) {
                                    for row in &d.rows {
                                        let event = self.build_delete(&table, row, header.timestamp);
                                        self.send(event).await;
                                    }
                                }
                            }
                        }
                        EventData::Xid(_) => {
                            // transaction commit boundary; checkpoint flushes on interval
                        }
                        EventData::HeartBeat | EventData::NotSupported => {}
                        _ => {}
                    }

                    if last_flush.elapsed() >= flush_interval {
                        self.flush_all().await;
                        last_flush = Instant::now();
                    }
                }
                _ = &mut ctrl_c => {
                    info!("ctrl-c received, shutting down");
                    self.flush_all().await;
                    return StreamOutcome::Shutdown;
                }
            }
        }
    }

    /// Fetch column/PK metadata for a table if needed, notify sinks.
    async fn ensure_table_meta(&mut self, database: &str, table: &str, column_types: &[u8]) {
        if !self.schema.needs_meta(database, table, column_types.len()) {
            // keep type codes fresh on the cached meta
            if let Some(meta) = self.schema.meta_mut(database, table) {
                meta.column_types = column_types.to_vec();
            }
            return;
        }

        match fetch_table_meta(&self.config.mysql.url, database, table).await {
            Ok(mut meta) => {
                meta.column_types = column_types.to_vec();
                self.schema.store_meta(meta.clone());
                for sink in &mut self.sinks {
                    if let Err(e) = sink.on_table_meta(&meta).await {
                        error!("sink on_table_meta failed: {e}");
                    }
                }
            }
            Err(e) => {
                warn!(
                    "failed to fetch metadata for {database}.{table}: {e} — \
                    falling back to positional column names (col_0, col_1, ...)"
                );
            }
        }
    }

    fn build_insert(&self, table: &TableRef, row: &mysql_binlog_connector_rust::event::row_event::RowEvent, ts: u32) -> ChangeEvent {
        let (columns, pk) = self.row_schema(table);
        ChangeEvent::insert(
            &table.database,
            &table.table,
            &pk,
            row_to_json(row, Some(&columns)),
            ts,
            self.current_gtid.clone(),
            &self.binlog_file,
            self.binlog_pos,
        )
    }

    fn build_update(&self, table: &TableRef, before: &mysql_binlog_connector_rust::event::row_event::RowEvent, after: &mysql_binlog_connector_rust::event::row_event::RowEvent, ts: u32) -> ChangeEvent {
        let (columns, pk) = self.row_schema(table);
        ChangeEvent::update(
            &table.database,
            &table.table,
            &pk,
            row_to_json(before, Some(&columns)),
            row_to_json(after, Some(&columns)),
            ts,
            self.current_gtid.clone(),
            &self.binlog_file,
            self.binlog_pos,
        )
    }

    fn build_delete(&self, table: &TableRef, row: &mysql_binlog_connector_rust::event::row_event::RowEvent, ts: u32) -> ChangeEvent {
        let (columns, pk) = self.row_schema(table);
        ChangeEvent::delete(
            &table.database,
            &table.table,
            &pk,
            row_to_json(row, Some(&columns)),
            ts,
            self.current_gtid.clone(),
            &self.binlog_file,
            self.binlog_pos,
        )
    }

    fn row_schema(&self, table: &TableRef) -> (Vec<String>, Vec<String>) {
        match self.schema.meta(&table.database, &table.table) {
            Some(meta) => (meta.columns.clone(), meta.pk_columns.clone()),
            None => (Vec::new(), Vec::new()),
        }
    }

    fn build_start_position(&self) -> StartPosition {
        if self.config.mysql.use_gtid {
            // empty gtid_set -> crate fetches server's current GTID position (= latest)
            StartPosition::Gtid(self.gtid_set.to_string())
        } else if self.binlog_file.is_empty() {
            StartPosition::Latest
        } else {
            StartPosition::BinlogPosition(self.binlog_file.clone(), self.binlog_pos)
        }
    }

    fn track_position(&mut self, header: &EventHeader) {
        self.last_ts = header.timestamp;
        if header.next_event_position > 0 {
            self.binlog_pos = header.next_event_position;
        } else {
            self.binlog_pos = self.binlog_pos.saturating_add(header.event_length);
        }
    }

    fn resolve_table(&self, table_id: u64) -> Option<TableRef> {
        match self.schema.resolve(table_id) {
            Some(t) => Some(t.clone()),
            None => {
                warn!("row event for unknown table_id={table_id}, skipping");
                None
            }
        }
    }

    async fn handle_ddl(&mut self, database: &str, query: &str) {
        // In ROW format, BEGIN/COMMIT/ROLLBACK also appear as QUERY_EVENTs;
        // only emit actual DDL statements.
        let upper = query.trim().to_uppercase();
        let is_ddl = upper.starts_with("CREATE")
            || upper.starts_with("ALTER")
            || upper.starts_with("DROP")
            || upper.starts_with("TRUNCATE")
            || upper.starts_with("RENAME");
        if !is_ddl {
            return;
        }

        info!("DDL on '{database}': {query}");
        if !self.config.filter.allows_db(database) {
            return;
        }
        let event = ChangeEvent::ddl(
            database,
            query,
            self.last_ts,
            self.current_gtid.clone(),
            &self.binlog_file,
            self.binlog_pos,
        );
        self.send(event).await;
    }

    async fn send(&mut self, event: ChangeEvent) {
        for sink in &mut self.sinks {
            if let Err(e) = sink.emit(&event).await {
                error!("sink emit failed: {e}");
            }
        }
    }

    async fn flush_all(&mut self) {
        for sink in &mut self.sinks {
            if let Err(e) = sink.flush().await {
                error!("sink flush failed: {e}");
            }
        }
        self.checkpoint
            .update(&self.gtid_set, &self.binlog_file, self.binlog_pos);
        if let Err(e) = self.checkpoint.flush() {
            error!("checkpoint flush failed: {e}");
        }
    }

    fn reconnect_delay(&self, attempt: u32) -> Duration {
        let base = self.config.engine.reconnect_min_delay_secs;
        let max = self.config.engine.reconnect_max_delay_secs;
        let delay = base.saturating_mul(2u64.saturating_pow(attempt.min(10)));
        Duration::from_secs(delay.min(max))
    }
}