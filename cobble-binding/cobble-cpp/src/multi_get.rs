use bytes::Bytes;
use cobble_binding::{ReadOptions, ffi::encode_raw_batch};

use crate::{
    BridgeResult,
    database::NativeDatabase,
    encoding::encoded_buffer_result,
    error::{format_cobble_error, input_error},
    ffi,
    options::{checked_u64, checked_usize, to_read_options},
    sharded_db::NativeShardedDatabase,
};

type MultiGetRows = Vec<Option<Vec<Option<Bytes>>>>;

pub(crate) struct NativeMultiGetResult {
    rows: MultiGetRows,
}

fn fetch_rows(
    keys: &[ffi::NativeMultiGetKey<'_>],
    options: &ffi::NativeReadOptions,
    fetch: impl FnOnce(&[(u16, &[u8])], &ReadOptions) -> cobble_binding::Result<MultiGetRows>,
) -> BridgeResult<MultiGetRows> {
    let keys: Vec<_> = keys.iter().map(|key| (key.bucket, key.key)).collect();
    fetch(&keys, &to_read_options(options)?).map_err(format_cobble_error)
}

pub(crate) fn multi_get_owned(
    keys: &[ffi::NativeMultiGetKey<'_>],
    options: &ffi::NativeReadOptions,
    fetch: impl FnOnce(&[(u16, &[u8])], &ReadOptions) -> cobble_binding::Result<MultiGetRows>,
) -> BridgeResult<Box<NativeMultiGetResult>> {
    Ok(Box::new(NativeMultiGetResult {
        rows: fetch_rows(keys, options, fetch)?,
    }))
}

pub(crate) fn multi_get_into(
    keys: &[ffi::NativeMultiGetKey<'_>],
    output: &mut [u8],
    options: &ffi::NativeReadOptions,
    fetch: impl FnOnce(&[(u16, &[u8])], &ReadOptions) -> cobble_binding::Result<MultiGetRows>,
) -> BridgeResult<ffi::NativeBufferResult> {
    let rows = fetch_rows(keys, options, fetch)?;
    debug_assert_eq!(rows.len(), keys.len());
    let required = encode_raw_batch(
        keys.iter()
            .zip(&rows)
            .map(|(key, row)| (key.bucket, key.key, row.as_deref())),
        false,
        false,
        output,
    )
    .map_err(input_error)?;
    encoded_buffer_result(required, output.len(), rows.len())
}

pub(crate) fn native_database_multi_get(
    db: &NativeDatabase,
    keys: &[ffi::NativeMultiGetKey<'_>],
    options: &ffi::NativeReadOptions,
) -> BridgeResult<Box<NativeMultiGetResult>> {
    multi_get_owned(keys, options, |keys, options| {
        db.db.multi_get_with_options(keys, options)
    })
}

pub(crate) fn native_database_multi_get_into(
    db: &NativeDatabase,
    keys: &[ffi::NativeMultiGetKey<'_>],
    output: &mut [u8],
    options: &ffi::NativeReadOptions,
) -> BridgeResult<ffi::NativeBufferResult> {
    multi_get_into(keys, output, options, |keys, options| {
        db.db.multi_get_with_options(keys, options)
    })
}

pub(crate) fn native_sharded_database_multi_get(
    db: &NativeShardedDatabase,
    keys: &[ffi::NativeMultiGetKey<'_>],
    options: &ffi::NativeReadOptions,
) -> BridgeResult<Box<NativeMultiGetResult>> {
    multi_get_owned(keys, options, |keys, options| {
        db.db.multi_get_with_options(keys, options)
    })
}

pub(crate) fn native_sharded_database_multi_get_into(
    db: &NativeShardedDatabase,
    keys: &[ffi::NativeMultiGetKey<'_>],
    output: &mut [u8],
    options: &ffi::NativeReadOptions,
) -> BridgeResult<ffi::NativeBufferResult> {
    multi_get_into(keys, output, options, |keys, options| {
        db.db.multi_get_with_options(keys, options)
    })
}

fn row(rows: &NativeMultiGetResult, index: u64) -> BridgeResult<&Option<Vec<Option<Bytes>>>> {
    rows.rows
        .get(checked_usize(index, "multi-get row index")?)
        .ok_or_else(|| input_error("multi-get row index is out of bounds"))
}

pub(crate) fn native_multi_get_row_count(rows: &NativeMultiGetResult) -> u64 {
    u64::try_from(rows.rows.len()).unwrap_or(u64::MAX)
}

pub(crate) fn native_multi_get_found(rows: &NativeMultiGetResult, index: u64) -> bool {
    row(rows, index).ok().is_some_and(Option::is_some)
}

pub(crate) fn native_multi_get_column_count(
    rows: &NativeMultiGetResult,
    index: u64,
) -> BridgeResult<u64> {
    checked_u64(
        row(rows, index)?.as_ref().map_or(0, Vec::len),
        "multi-get column count",
    )
}

pub(crate) fn native_multi_get_has_column(
    rows: &NativeMultiGetResult,
    index: u64,
    column: u64,
) -> bool {
    checked_usize(column, "column index")
        .ok()
        .and_then(|column| row(rows, index).ok()?.as_ref()?.get(column))
        .is_some_and(Option::is_some)
}

pub(crate) fn native_multi_get_column(
    rows: &NativeMultiGetResult,
    index: u64,
    column: u64,
) -> BridgeResult<&[u8]> {
    let column = checked_usize(column, "column index")?;
    row(rows, index)?
        .as_ref()
        .and_then(|row| row.get(column))
        .and_then(Option::as_ref)
        .map(Bytes::as_ref)
        .ok_or_else(|| input_error("requested multi-get column is absent"))
}
