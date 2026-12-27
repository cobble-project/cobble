use super::DbSnapshot;
use crate::config::MemtableType;
use crate::error::{Error, Result};
use crate::file::{FileManager, MetadataReader};
use crate::paths::snapshot_db_file_path;
use bytes::{Buf, Bytes};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct ActiveMemtableSnapshotData {
    /// Snapshot-owned metadata file path that stores the incremental payload segment.
    pub(crate) path: String,
    /// Active memtable implementation type this segment belongs to.
    pub(crate) memtable_type: MemtableType,
    /// Active memtable identity this segment belongs to.
    pub(crate) memtable_id: String,
    /// Inclusive start offset of KV bytes in memtable data stream.
    pub(crate) start_offset: u64,
    /// Exclusive end offset of KV bytes in memtable data stream.
    pub(crate) end_offset: u64,
}

/// Replay the manifest's complete active stream in write order. Each entry is a
/// slice of its verified segment; the caller decides whether to index or flush it.
pub(crate) fn read_active_memtable_segments(
    file_manager: &FileManager,
    manifest_path: Option<&str>,
    segments: &[ActiveMemtableSnapshotData],
    mut visit: impl FnMut(Bytes, Bytes) -> Result<()>,
) -> Result<()> {
    let Some(first) = segments.first() else {
        return Ok(());
    };
    let mut expected_start = 0;
    for segment in segments {
        if segment.memtable_type != first.memtable_type || segment.memtable_id != first.memtable_id
        {
            return Err(Error::InvalidState(
                "active memtable snapshot segment metadata mismatch".into(),
            ));
        }
        if segment.end_offset < segment.start_offset || segment.start_offset != expected_start {
            return Err(Error::InvalidState(
                "active memtable snapshot data offsets are discontinuous".into(),
            ));
        }
        let reader = match manifest_path {
            Some(path) => file_manager
                .open_metadata_file_reader_at_path(&snapshot_db_file_path(path, &segment.path)?)?,
            None => file_manager.open_metadata_file_reader_untracked(&segment.path)?,
        };
        let mut data = MetadataReader::new(reader).read_all()?;
        let expected_len = segment.end_offset - segment.start_offset;
        if data.len() as u64 != expected_len {
            return Err(Error::InvalidState(format!(
                "active memtable kv bytes mismatch: {} != {expected_len}",
                data.len()
            )));
        }
        while !data.is_empty() {
            if data.len() < 8 {
                return Err(Error::InvalidState(
                    "truncated active memtable kv entry header".into(),
                ));
            }
            let (key_len, value_len) = match segment.memtable_type {
                MemtableType::Hash => (data.get_u32(), data.get_u32()),
                MemtableType::Skiplist | MemtableType::Vec | MemtableType::Adaptive => {
                    (data.get_u32_le(), data.get_u32_le())
                }
            };
            if u64::from(key_len) + u64::from(value_len) > data.len() as u64 {
                return Err(Error::InvalidState(
                    "truncated active memtable kv entry body".into(),
                ));
            }
            visit(
                data.split_to(key_len as usize),
                data.split_to(value_len as usize),
            )?;
        }
        expected_start = segment.end_offset;
    }
    Ok(())
}

pub(super) fn collect_active_memtable_snapshot_segments(
    snapshots: &BTreeMap<u64, Arc<DbSnapshot>>,
    base_snapshot_id: Option<u64>,
    memtable_type: MemtableType,
    memtable_id: &str,
) -> Vec<ActiveMemtableSnapshotData> {
    let mut current = base_snapshot_id;
    let mut visited = HashSet::new();
    let mut expected_end: Option<u64> = None;
    let mut collected_rev = Vec::new();
    let mut discontinuous = false;
    while let Some(id) = current {
        if !visited.insert(id) {
            break;
        }
        let Some(snapshot) = snapshots.get(&id) else {
            break;
        };
        let mut matched_in_snapshot = false;
        for segment in snapshot.active_memtable_data.iter().rev() {
            if segment.memtable_type != memtable_type || segment.memtable_id != memtable_id {
                continue;
            }
            if segment.end_offset < segment.start_offset {
                discontinuous = true;
                break;
            }
            if let Some(end) = expected_end
                && segment.end_offset != end
            {
                discontinuous = true;
                break;
            }
            matched_in_snapshot = true;
            expected_end = Some(segment.start_offset);
            collected_rev.push(segment.clone());
            if expected_end == Some(0) {
                break;
            }
        }
        if discontinuous || expected_end == Some(0) {
            break;
        }
        if !matched_in_snapshot {
            break;
        }
        current = snapshot.base_snapshot_id;
    }
    if discontinuous || expected_end != Some(0) {
        return Vec::new();
    }
    collected_rev.reverse();
    collected_rev
}
