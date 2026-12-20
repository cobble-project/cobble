use cobble_binding::Db;

use crate::{
    BridgeResult,
    database::NativeDatabase,
    error::{format_cobble_error, input_error},
    ffi::{NativeColumnBatchOperation, NativeColumnEntry, NativeWriteOptions},
    options::to_write_options,
    sharded_db::NativeShardedDatabase,
};

fn write_column_batch(
    db: &Db,
    bucket: u16,
    column: u16,
    entries: &[NativeColumnEntry<'_>],
    operation: NativeColumnBatchOperation,
    options: &NativeWriteOptions,
) -> BridgeResult<()> {
    let options = to_write_options(options);
    let key_values = entries.iter().map(|entry| (entry.key, entry.value));
    match operation {
        NativeColumnBatchOperation::Put => {
            db.put_column_batch_with_options(bucket, column, key_values, &options)
        }
        NativeColumnBatchOperation::Merge => {
            db.merge_column_batch_with_options(bucket, column, key_values, &options)
        }
        NativeColumnBatchOperation::Delete => db.delete_column_batch_with_options(
            bucket,
            column,
            entries.iter().map(|entry| entry.key),
            &options,
        ),
        _ => return Err(input_error("unknown column batch operation")),
    }
    .map_err(format_cobble_error)
}

pub(crate) fn native_database_column_batch(
    db: &NativeDatabase,
    bucket: u16,
    column: u16,
    entries: &[NativeColumnEntry<'_>],
    operation: NativeColumnBatchOperation,
    options: &NativeWriteOptions,
) -> BridgeResult<()> {
    write_column_batch(db.db.db(), bucket, column, entries, operation, options)
}

pub(crate) fn native_sharded_database_column_batch(
    db: &NativeShardedDatabase,
    bucket: u16,
    column: u16,
    entries: &[NativeColumnEntry<'_>],
    operation: NativeColumnBatchOperation,
    options: &NativeWriteOptions,
) -> BridgeResult<()> {
    write_column_batch(&db.db, bucket, column, entries, operation, options)
}
