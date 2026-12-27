//! Immutable index of the active MemTable captured by one snapshot.

use crate::error::Result;
use crate::file::FileManager;
use crate::iterator::{
    ColumnMaskingIterator, KvIterator, SchemaTaggedIterator, selects_all_columns,
};
use crate::lsm::DynKvIterator;
use crate::row_merge::SchemaValue;
use crate::snapshot::{ManifestSnapshot, read_active_memtable_segments};
use crate::sst::row_codec::decode_value_masked;
use crate::r#type::KvValue;
use bytes::Bytes;
use std::sync::Arc;

pub(super) struct SnapshotMemtable {
    entries: Vec<(Bytes, Bytes)>,
    schema_id: u64,
}

impl SnapshotMemtable {
    pub(super) fn load(
        file_manager: &FileManager,
        manifest_path: Option<&str>,
        manifest: &ManifestSnapshot,
    ) -> Result<Option<Arc<Self>>> {
        let segments = &manifest.active_memtable_data;
        if segments.is_empty() {
            return Ok(None);
        }
        let mut entries = Vec::new();
        read_active_memtable_segments(file_manager, manifest_path, segments, |key, value| {
            entries.push((key, value));
            Ok(())
        })?;
        // Stable sorting after reversal puts newer operands first for equal keys.
        entries.reverse();
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(Some(Arc::new(Self {
            entries,
            schema_id: manifest.latest_schema_id,
        })))
    }

    fn lower_bound(&self, target: &[u8]) -> usize {
        self.entries
            .partition_point(|(key, _)| key.as_ref() < target)
    }

    /// Accumulate newer values before looking in the SSTs. A terminal row or
    /// complete coverage of the projection hides the remaining history.
    pub(super) fn collect_values(
        &self,
        key: &[u8],
        num_columns: usize,
        decode_mask: &[u8],
        mut terminal_mask: Option<&mut [u8]>,
        values: &mut Vec<SchemaValue>,
    ) -> Result<bool> {
        for (candidate, raw) in &self.entries[self.lower_bound(key)..] {
            if candidate.as_ref() != key {
                break;
            }
            let value = decode_value_masked(
                &mut raw.clone(),
                num_columns,
                decode_mask,
                terminal_mask.as_deref_mut(),
            )?;
            let stopped = value.is_terminal()
                || terminal_mask.as_ref().is_some_and(|terminal| {
                    terminal
                        .iter()
                        .zip(decode_mask)
                        .all(|(done, wanted)| done & wanted == *wanted)
                });
            values.push(SchemaValue {
                schema_id: self.schema_id,
                value,
            });
            if stopped {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) fn scan(
        self: &Arc<Self>,
        num_columns: usize,
        columns: Option<&[usize]>,
        schema_aware: bool,
    ) -> DynKvIterator {
        let cursor = SnapshotCursor {
            memtable: Arc::clone(self),
            position: 0,
        };
        if schema_aware {
            Box::new(SchemaTaggedIterator::new(cursor, self.schema_id))
        } else if let Some(columns) = columns
            && !selects_all_columns(columns, num_columns)
        {
            Box::new(ColumnMaskingIterator::new(cursor, num_columns, columns))
        } else {
            Box::new(cursor)
        }
    }
}

struct SnapshotCursor {
    memtable: Arc<SnapshotMemtable>,
    position: usize,
}

impl SnapshotCursor {
    fn current(&self) -> Option<&(Bytes, Bytes)> {
        self.memtable.entries.get(self.position)
    }
}

impl<'a> KvIterator<'a> for SnapshotCursor {
    fn seek(&mut self, target: &[u8]) -> Result<()> {
        self.position = self.memtable.lower_bound(target);
        Ok(())
    }

    fn seek_to_first(&mut self) -> Result<()> {
        self.position = 0;
        Ok(())
    }

    fn next(&mut self) -> Result<bool> {
        self.position += 1;
        Ok(self.valid())
    }

    fn valid(&self) -> bool {
        self.position < self.memtable.entries.len()
    }

    fn key(&self) -> Result<Option<&[u8]>> {
        Ok(self.current().map(|(key, _)| key.as_ref()))
    }

    fn take_key(&mut self) -> Result<Option<Bytes>> {
        Ok(self.current().map(|(key, _)| key.clone()))
    }

    fn take_value(&mut self) -> Result<Option<KvValue>> {
        Ok(self
            .current()
            .map(|(_, value)| KvValue::encoded(value.clone())))
    }
}
