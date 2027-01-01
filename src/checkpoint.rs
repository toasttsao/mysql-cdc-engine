use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

use crate::gtid::GtidSet;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckpointData {
    pub gtid_set: String,
    pub binlog_file: String,
    pub binlog_pos: u32,
    pub updated_at: String,
}

impl Default for CheckpointData {
    fn default() -> Self {
        Self {
            gtid_set: String::new(),
            binlog_file: String::new(),
            binlog_pos: 0,
            updated_at: String::new(),
        }
    }
}

pub struct CheckpointStore {
    path: PathBuf,
    data: CheckpointData,
}

impl CheckpointStore {
    pub fn new(path: &str) -> Self {
        let path = PathBuf::from(path);
        let data = Self::load_from(&path).unwrap_or_default();
        Self { path, data }
    }

    fn load_from(path: &Path) -> Option<CheckpointData> {
        let content = std::fs::read_to_string(path).ok()?;
        serde_json::from_str(&content).ok()
    }

    pub fn gtid_set(&self) -> GtidSet {
        GtidSet::parse(&self.data.gtid_set)
    }

    pub fn binlog_file(&self) -> &str {
        &self.data.binlog_file
    }

    pub fn binlog_pos(&self) -> u32 {
        self.data.binlog_pos
    }

    pub fn has_checkpoint(&self) -> bool {
        !self.data.gtid_set.is_empty() || !self.data.binlog_file.is_empty()
    }

    pub fn update(&mut self, gtid_set: &GtidSet, binlog_file: &str, binlog_pos: u32) {
        self.data.gtid_set = gtid_set.to_string();
        self.data.binlog_file = binlog_file.to_string();
        self.data.binlog_pos = binlog_pos;
        self.data.updated_at = chrono::Utc::now().to_rfc3339();
    }

    /// Atomic write: write to .tmp then rename, so a crash mid-write
    /// never leaves a corrupted checkpoint file.
    pub fn flush(&self) -> std::io::Result<()> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let json = serde_json::to_string_pretty(&self.data)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
        let tmp = self.path.with_extension("tmp");
        std::fs::write(&tmp, json)?;
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }
}