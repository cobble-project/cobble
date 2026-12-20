use crate::{BridgeResult, options::checked_u64};

pub(crate) const STATUS_OK: u8 = 0;
pub(crate) const STATUS_NOT_FOUND: u8 = 1;
pub(crate) const STATUS_END: u8 = 2;
pub(crate) const STATUS_BUFFER_TOO_SMALL: u8 = 3;
pub(crate) const STATUS_BLOCK_BOUNDARY: u8 = 4;

pub(crate) fn buffer_result(
    status: u8,
    bytes_written: u64,
    bytes_required: u64,
    row_count: u64,
) -> crate::ffi::NativeBufferResult {
    crate::ffi::NativeBufferResult {
        status,
        bytes_written,
        bytes_required,
        row_count,
    }
}

pub(crate) fn encoded_buffer_result(
    required: usize,
    available: usize,
    rows: usize,
) -> BridgeResult<crate::ffi::NativeBufferResult> {
    let fits = required <= available;
    let required = checked_u64(required, "batch encoded length")?;
    let rows = checked_u64(rows, "batch row count")?;
    Ok(if fits {
        buffer_result(STATUS_OK, required, required, rows)
    } else {
        buffer_result(STATUS_BUFFER_TOO_SMALL, 0, required, rows)
    })
}
