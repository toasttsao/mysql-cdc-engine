use async_trait::async_trait;
use log::error;
use mongodb::bson::{Bson, Document};
use mongodb::options::UpdateOptions;

use crate::converter::ChangeEvent;
use crate::sink::{Sink, SinkResult};

const BATCH_SIZE: usize = 500;

enum PendingChange {
    Upsert { collection: String, filter: Document, replacement: Document },
    Delete { collection: String, filter: Document },
}

/// Applies CDC changes to a MongoDB collection (one collection per table).
///
/// - insert/update -> update_one with upsert (replacement doc, filter = PK fields)
/// - delete        -> delete_one (filter = PK fields)
///
/// Tables without a primary key are skipped (logged) because we cannot build
/// a reliable filter. DDL events are skipped (v1).
pub struct MongoSink {
    client: mongodb::Client,
    database: String,
    pending: Vec<PendingChange>,
}

impl MongoSink {
    pub async fn new(url: &str, database: &str) -> Result<Self, String> {
        let client = mongodb::Client::with_uri_str(url)
            .await
            .map_err(|e| format!("mongodb connect: {e}"))?;
        Ok(Self {
            client,
            database: database.to_string(),
            pending: Vec::new(),
        })
    }
}

#[async_trait]
impl Sink for MongoSink {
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

        let serde_json::Value::Object(map) = row else {
            return Ok(());
        };

        if event.pk_columns.is_empty() {
            log::warn!(
                "change event for {} without pk_columns — cannot build filter, skipping",
                event.table
            );
            return Ok(());
        }

        let doc = json_map_to_bson(map);

        // Filter on primary key fields only
        let mut filter = Document::new();
        for pk in &event.pk_columns {
            if let Some(v) = doc.get(pk) {
                filter.insert(pk.clone(), v.clone());
            }
        }
        if filter.is_empty() {
            return Ok(());
        }

        let collection = event.table.clone();
        match event.op {
            "delete" => self.pending.push(PendingChange::Delete { collection, filter }),
            _ => {
                let mut replacement = doc;
                replacement.remove("_id");
                self.pending
                    .push(PendingChange::Upsert { collection, filter, replacement });
            }
        }

        if self.pending.len() >= BATCH_SIZE {
            self.flush().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> SinkResult {
        let pending = std::mem::take(&mut self.pending);
        for change in pending {
            let result = match change {
                PendingChange::Upsert {
                    collection,
                    filter,
                    replacement,
                } => {
                    let coll = self
                        .client
                        .database(&self.database)
                        .collection::<Document>(&collection);
                    // The driver requires update docs to start with '$';
                    // wrap the full row in $set (upsert-insert creates the doc,
                    // upsert-update sets every column).
                    let update = mongodb::bson::doc! { "$set": replacement };
                    coll.update_one(
                        filter,
                        update,
                        UpdateOptions::builder().upsert(true).build(),
                    )
                    .await
                    .map(|_| ())
                }
                PendingChange::Delete { collection, filter } => {
                    let coll = self
                        .client
                        .database(&self.database)
                        .collection::<Document>(&collection);
                    coll.delete_one(filter, None).await.map(|_| ())
                }
            };
            if let Err(e) = result {
                error!("mongodb write failed: {e}");
            }
        }
        Ok(())
    }
}

fn json_map_to_bson(map: &serde_json::Map<String, serde_json::Value>) -> Document {
    let mut doc = Document::new();
    for (k, v) in map {
        doc.insert(k.clone(), json_to_bson(v));
    }
    doc
}

fn json_to_bson(v: &serde_json::Value) -> Bson {
    match v {
        serde_json::Value::Null => Bson::Null,
        serde_json::Value::Bool(b) => Bson::Boolean(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Bson::Int64(i)
            } else if let Some(f) = n.as_f64() {
                Bson::Double(f)
            } else {
                Bson::Null
            }
        }
        serde_json::Value::String(s) => Bson::String(s.clone()),
        serde_json::Value::Array(a) => Bson::Array(a.iter().map(json_to_bson).collect()),
        serde_json::Value::Object(m) => Bson::Document(json_map_to_bson(m)),
    }
}