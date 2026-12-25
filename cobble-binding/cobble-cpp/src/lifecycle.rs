use cobble_binding::{MemoryBudget, MemoryUsage};
use std::sync::Arc;

use crate::{
    BridgeResult, database::NativeDatabase, error::format_cobble_error, error::input_error, ffi,
};

impl From<MemoryUsage> for ffi::NativeMemoryUsage {
    fn from(usage: MemoryUsage) -> Self {
        let bytes = |value: i64| u64::try_from(value).expect("DB memory usage is nonnegative");
        Self {
            block_cache_size_bytes: bytes(usage.budget.block_cache_size.bytes()),
            block_cache_used_bytes: bytes(usage.block_cache_used.bytes()),
            memtable_buffer_count: usage.budget.memtable_buffer_count,
            memtable_budget_bytes: bytes(usage.memtable_budget.bytes()),
            memtable_used_bytes: bytes(usage.memtable_used.bytes()),
        }
    }
}

fn require_exclusive_owner<T>(db: &Arc<T>) -> BridgeResult<()> {
    if Arc::strong_count(db) != 1 {
        return Err(format_cobble_error(cobble_binding::Error::InvalidState(
            "release all scan cursors and schema builders before reconfiguring memory".into(),
        )));
    }
    Ok(())
}

pub(crate) fn native_database_reconfigure_memory(
    db: &NativeDatabase,
    block_cache_size_bytes: u64,
    memtable_buffer_count: usize,
) -> BridgeResult<()> {
    require_exclusive_owner(&db.db)?;
    MemoryBudget::from_bytes(block_cache_size_bytes, memtable_buffer_count)
        .and_then(|budget| db.db.reconfigure_memory(budget))
        .map_err(format_cobble_error)
}

pub(crate) fn native_database_memory_usage(db: &NativeDatabase) -> ffi::NativeMemoryUsage {
    db.db.memory_usage().into()
}

pub(crate) fn native_database_now_seconds(db: &NativeDatabase) -> u32 {
    db.db.now_seconds()
}

pub(crate) fn native_database_switch_memtable_type(
    db: &NativeDatabase,
    kind: u8,
    flush_current: bool,
) -> BridgeResult<()> {
    let memtable_type = match kind {
        0 => cobble_binding::MemtableType::Hash,
        1 => cobble_binding::MemtableType::Skiplist,
        2 => cobble_binding::MemtableType::Vec,
        3 => cobble_binding::MemtableType::Adaptive,
        _ => return Err(input_error("unknown memtable type")),
    };
    db.db
        .switch_memtable_type(memtable_type, flush_current)
        .map_err(format_cobble_error)
}

pub(crate) fn native_database_load_readonly_files_to_primary(
    db: &NativeDatabase,
) -> BridgeResult<u64> {
    db.db
        .load_readonly_files_to_primary()
        .and_then(|count| {
            u64::try_from(count).map_err(|_| {
                cobble_binding::Error::InvalidState(
                    "readonly file count does not fit in u64".to_string(),
                )
            })
        })
        .map_err(format_cobble_error)
}

pub(crate) fn native_sharded_database_now_seconds(
    db: &crate::sharded_db::NativeShardedDatabase,
) -> u32 {
    db.db.now_seconds()
}

pub(crate) fn native_sharded_database_reconfigure_memory(
    db: &crate::sharded_db::NativeShardedDatabase,
    block_cache_size_bytes: u64,
    memtable_buffer_count: usize,
) -> BridgeResult<()> {
    require_exclusive_owner(&db.db)?;
    MemoryBudget::from_bytes(block_cache_size_bytes, memtable_buffer_count)
        .and_then(|budget| db.db.reconfigure_memory(budget))
        .map_err(format_cobble_error)
}

pub(crate) fn native_sharded_database_memory_usage(
    db: &crate::sharded_db::NativeShardedDatabase,
) -> ffi::NativeMemoryUsage {
    db.db.memory_usage().into()
}

pub(crate) fn native_sharded_database_set_time(
    db: &crate::sharded_db::NativeShardedDatabase,
    unix_seconds: u32,
) {
    db.db.set_time(unix_seconds);
}

pub(crate) fn native_sharded_database_switch_memtable_type(
    db: &crate::sharded_db::NativeShardedDatabase,
    kind: u8,
    flush_current: bool,
) -> BridgeResult<()> {
    let memtable_type = match kind {
        0 => cobble_binding::MemtableType::Hash,
        1 => cobble_binding::MemtableType::Skiplist,
        2 => cobble_binding::MemtableType::Vec,
        3 => cobble_binding::MemtableType::Adaptive,
        _ => return Err(input_error("unknown memtable type")),
    };
    db.db
        .switch_memtable_type(memtable_type, flush_current)
        .map_err(format_cobble_error)
}

pub(crate) fn native_sharded_database_load_readonly_files_to_primary(
    db: &crate::sharded_db::NativeShardedDatabase,
) -> BridgeResult<u64> {
    db.db
        .load_readonly_files_to_primary()
        .and_then(|count| {
            u64::try_from(count).map_err(|_| {
                cobble_binding::Error::InvalidState(
                    "readonly file count does not fit in u64".to_string(),
                )
            })
        })
        .map_err(format_cobble_error)
}
