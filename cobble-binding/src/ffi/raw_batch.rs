//! CBRB v1: the raw caller-buffer format shared by scans and multi-get.

use bytes::{BufMut, Bytes};

const HEADER_LEN: usize = 24;
const ROW_MISSING: u16 = 1;

/// Preflight borrowed rows before touching the output. A short buffer is left
/// intact and returns the required size. Cloning the iterator only rewinds the
/// slice traversal; no row data or intermediate encoded batch is allocated.
pub fn encode_raw_batch<'a>(
    rows: impl ExactSizeIterator<Item = (u16, &'a [u8], Option<&'a [Option<Bytes>]>)> + Clone,
    end: bool,
    stopped_at_block_boundary: bool,
    output: &mut [u8],
) -> Result<usize, &'static str> {
    let count = u32::try_from(rows.len()).map_err(|_| "batch row count exceeds u32")?;
    let mut required = HEADER_LEN;
    for (_, key, columns) in rows.clone() {
        let columns = columns.unwrap_or_default();
        u32::try_from(key.len()).map_err(|_| "key length exceeds u32")?;
        u32::try_from(columns.len()).map_err(|_| "column count exceeds u32")?;
        required = add(required, 12)?;
        required = add(required, key.len())?;
        for column in columns {
            required = add(required, 8)?;
            if let Some(value) = column {
                required = add(required, value.len())?;
            }
        }
    }
    if output.len() < required {
        return Ok(required);
    }

    let flags = u32::from(end) | (u32::from(stopped_at_block_boundary) << 1);
    let mut out = &mut output[..required];
    out.put_slice(b"CBRB");
    out.put_u16_le(1);
    out.put_u16_le(HEADER_LEN as u16);
    out.put_u32_le(flags);
    out.put_u32_le(count);
    out.put_u64_le(required as u64);
    for (bucket, key, columns) in rows {
        out.put_u16_le(bucket);
        out.put_u16_le(if columns.is_none() { ROW_MISSING } else { 0 });
        let columns = columns.unwrap_or_default();
        out.put_u32_le(key.len() as u32);
        out.put_u32_le(columns.len() as u32);
        out.put_slice(key);
        for column in columns {
            if let Some(value) = column {
                out.put_u64_le(value.len() as u64);
                out.put_slice(value);
            } else {
                out.put_u64_le(u64::MAX);
            }
        }
    }
    debug_assert!(out.is_empty());
    Ok(required)
}

fn add(size: usize, extra: usize) -> Result<usize, &'static str> {
    size.checked_add(extra).ok_or("encoded batch size overflow")
}
