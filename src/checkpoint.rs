use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

use crate::gtid::GtidSet;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CheckpointData {
    pub gtid_set: String,
    pub binlog_file: String,
    pub binlog_pos: u32,
    pub updated_at: String,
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
            .map_err(std::io::Error::other)?;
        let tmp = self.path.with_extension("tmp");
        std::fs::write(&tmp, json)?;
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_through_file() {
        let dir = std::env::temp_dir().join("cdc_test_checkpoint");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("checkpoint.json");
        let path_str = path.to_string_lossy().to_string();

        let mut store = CheckpointStore::new(&path_str);
        assert!(!store.has_checkpoint());
        assert_eq!(store.binlog_pos(), 0);

        let gtid = GtidSet::parse("36682cf3:1-5");
        store.update(&gtid, "mysql-bin.000003", 1234);
        store.flush().unwrap();

        let store2 = CheckpointStore::new(&path_str);
        assert!(store2.has_checkpoint());
        assert_eq!(store2.binlog_file(), "mysql-bin.000003");
        assert_eq!(store2.binlog_pos(), 1234);
        assert_eq!(store2.gtid_set().to_string(), "36682cf3:1-5");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn missing_file_is_empty_not_error() {
        let path = std::env::temp_dir().join("cdc_test_checkpoint_missing.json");
        let _ = std::fs::remove_file(&path);
        let store = CheckpointStore::new(path.to_string_lossy().as_ref());
        assert!(!store.has_checkpoint());
    }
}