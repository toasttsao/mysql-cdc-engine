use std::collections::BTreeMap;

/// A GTID executed-set, e.g. "uuid:1-5:8,uuid2:1-3".
///
/// Used for checkpoint/resume in GTID mode: MySQL's COM_BINLOG_DUMP_GTID
/// takes the set of already-executed GTIDs and only sends what comes after.
#[derive(Debug, Clone, Default)]
pub struct GtidSet {
    // uuid -> sorted, non-overlapping, non-adjacent inclusive intervals
    intervals: BTreeMap<String, Vec<(u64, u64)>>,
}

impl GtidSet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Parse a GTID set string like "uuid:1-5:8,uuid2:1-3"
    pub fn parse(s: &str) -> Self {
        let mut set = Self::new();
        for part in s.split([',', '\n', '\r', ' ', '\t']) {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            if let Some((uuid, rest)) = part.split_once(':') {
                let mut ivs = Vec::new();
                for iv in rest.split(':') {
                    if let Some((a, b)) = iv.split_once('-') {
                        if let (Ok(a), Ok(b)) = (a.trim().parse::<u64>(), b.trim().parse::<u64>()) {
                            ivs.push((a, b));
                        }
                    } else if let Ok(n) = iv.trim().parse::<u64>() {
                        ivs.push((n, n));
                    }
                }
                set.add_intervals(uuid, ivs);
            }
        }
        set
    }

    /// Add a single GTID like "uuid:123"
    pub fn add(&mut self, gtid: &str) {
        if let Some((uuid, id_str)) = gtid.split_once(':') {
            if let Ok(id) = id_str.trim().parse::<u64>() {
                self.add_intervals(uuid, vec![(id, id)]);
            }
        }
    }

    fn add_intervals(&mut self, uuid: &str, new: Vec<(u64, u64)>) {
        if new.is_empty() {
            return;
        }
        let entry = self.intervals.entry(uuid.to_string()).or_default();
        entry.extend(new);
        entry.sort();

        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(entry.len());
        for (s, e) in entry.drain(..) {
            if let Some(last) = merged.last_mut() {
                if s <= last.1.saturating_add(1) {
                    last.1 = last.1.max(e);
                    continue;
                }
            }
            merged.push((s, e));
        }
        *entry = merged;
    }

}

impl std::fmt::Display for GtidSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut parts = Vec::new();
        for (uuid, ivs) in &self.intervals {
            let iv_strs: Vec<String> = ivs
                .iter()
                .map(|(a, b)| {
                    if a == b {
                        a.to_string()
                    } else {
                        format!("{a}-{b}")
                    }
                })
                .collect();
            parts.push(format!("{uuid}:{}", iv_strs.join(":")));
        }
        write!(f, "{}", parts.join(","))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_format() {
        let set = GtidSet::parse("36682cf3-a048-11ed-b4b3-0242ac110004:1-5");
        assert_eq!(
            set.to_string(),
            "36682cf3-a048-11ed-b4b3-0242ac110004:1-5"
        );
    }

    #[test]
    fn add_merges_contiguous() {
        let mut set = GtidSet::new();
        set.add("uuid-1:1");
        set.add("uuid-1:2");
        set.add("uuid-1:3");
        assert_eq!(set.to_string(), "uuid-1:1-3");
    }

    #[test]
    fn add_keeps_gap() {
        let mut set = GtidSet::new();
        set.add("uuid-1:1");
        set.add("uuid-1:5");
        assert_eq!(set.to_string(), "uuid-1:1:5");
    }

    #[test]
    fn add_merges_overlapping_range() {
        let mut set = GtidSet::new();
        set.add_intervals("u", vec![(1, 5)]);
        set.add_intervals("u", vec![(3, 8)]);
        assert_eq!(set.to_string(), "u:1-8");
    }

    #[test]
    fn multiple_uuids() {
        let mut set = GtidSet::new();
        set.add("a:1");
        set.add("b:2");
        set.add("a:2");
        assert_eq!(set.to_string(), "a:1-2,b:2");
    }
}