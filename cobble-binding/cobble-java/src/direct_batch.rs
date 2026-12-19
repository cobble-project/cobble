use crate::db::db_from_handle_or_throw;
use crate::read_options::read_options_from_handle_or_throw;
use crate::structured::{db_from_handle, decode_direct_buffer_slice};
use crate::structured_read_options::structured_read_options_from_handle_or_throw;
use crate::structured_write_options::structured_write_options_from_handle_or_throw;
use crate::util::{
    decode_u16, encode_to_io_or_cached_overflow, throw_illegal_argument, throw_illegal_state,
};
use crate::write_options::write_options_from_handle_or_throw;
use cobble_binding::structured::StructuredColumnValue;
use cobble_binding::structured::ffi as structured_ffi;
use jni::JNIEnv;
use jni::objects::{JClass, JIntArray, JLongArray, JObject};
use jni::sys::{jint, jlong};
use std::borrow::Cow;

// The wire formats are independent of the database flavor and write operation.
macro_rules! direct_write_bindings {
    ($batch:ident, $chunks:ident, $resolve_db:ident, $resolve_options:ident, $write:path) => {
        #[unsafe(no_mangle)]
        pub extern "system" fn $batch(
            mut env: JNIEnv,
            _class: JClass,
            handle: jlong,
            bucket: jint,
            column: jint,
            // Keeps the buffer alive during JNI; its numeric address is not a GC root.
            _encoded_owner: JObject,
            encoded_address: jlong,
            encoded_capacity: jint,
            encoded_length: jint,
            entry_count: jint,
            write_options_handle: jlong,
        ) {
            let Some(db) = $resolve_db(&mut env, handle) else {
                return;
            };
            let Some(encoded) = decode_direct_buffer_slice(
                &mut env,
                "encoded",
                encoded_address,
                encoded_capacity,
                encoded_length,
            ) else {
                return;
            };
            let (bucket, column, entry_count) =
                match decode_write_batch(bucket, column, entry_count) {
                    Ok(values) => values,
                    Err(error) => return throw_illegal_argument(&mut env, error),
                };
            if let Err(error) = validate_batch(encoded, entry_count) {
                return throw_illegal_state(&mut env, error);
            }
            let default_options;
            let options = if write_options_handle == 0 {
                default_options = Default::default();
                &default_options
            } else {
                let Some(handle) = $resolve_options(&mut env, write_options_handle) else {
                    return;
                };
                handle.write_options()
            };
            let entries = DirectBatchEntries::new(encoded, entry_count);
            if let Err(error) = $write(db, bucket, column, entries, options) {
                throw_illegal_state(&mut env, error.to_string());
            }
        }

        #[unsafe(no_mangle)]
        pub extern "system" fn $chunks(
            mut env: JNIEnv,
            _class: JClass,
            handle: jlong,
            bucket: jint,
            column: jint,
            // Keeps chunk buffers alive during JNI; numeric addresses are not GC roots.
            _chunks_owner: JObject,
            chunk_addresses: JLongArray,
            chunk_lengths: JIntArray,
            key_lengths: JIntArray,
            value_lengths: JIntArray,
            entry_count: jint,
            write_options_handle: jlong,
        ) {
            let Some(db) = $resolve_db(&mut env, handle) else {
                return;
            };
            let (bucket, column, entry_count) =
                match decode_write_batch(bucket, column, entry_count) {
                    Ok(values) => values,
                    Err(error) => return throw_illegal_argument(&mut env, error),
                };
            let entries = match decode_write_chunks(
                &mut env,
                &chunk_addresses,
                &chunk_lengths,
                &key_lengths,
                &value_lengths,
                entry_count,
            ) {
                Ok(entries) => entries,
                Err(error) => return throw_illegal_argument(&mut env, error),
            };
            let default_options;
            let options = if write_options_handle == 0 {
                default_options = Default::default();
                &default_options
            } else {
                let Some(handle) = $resolve_options(&mut env, write_options_handle) else {
                    return;
                };
                handle.write_options()
            };
            let borrowed = entries
                .iter()
                .map(|(key, value)| (key.as_ref(), value.as_ref()));
            if let Err(error) = $write(db, bucket, column, borrowed, options) {
                throw_illegal_state(&mut env, error.to_string());
            }
        }
    };
}

direct_write_bindings!(
    Java_io_cobble_Db_putBytesDirectBatchWithOptions,
    Java_io_cobble_Db_putBytesDirectChunksWithOptions,
    db_from_handle_or_throw,
    write_options_from_handle_or_throw,
    cobble_binding::Db::put_column_batch_with_options
);
direct_write_bindings!(
    Java_io_cobble_Db_mergeBytesDirectBatchWithOptions,
    Java_io_cobble_Db_mergeBytesDirectChunksWithOptions,
    db_from_handle_or_throw,
    write_options_from_handle_or_throw,
    cobble_binding::Db::merge_column_batch_with_options
);
direct_write_bindings!(
    Java_io_cobble_structured_Db_putBytesDirectBatchWithOptions,
    Java_io_cobble_structured_Db_putBytesDirectChunksWithOptions,
    db_from_handle,
    structured_write_options_from_handle_or_throw,
    structured_ffi::db_put_bytes_batch_with_options
);
direct_write_bindings!(
    Java_io_cobble_structured_Db_mergeBytesDirectBatchWithOptions,
    Java_io_cobble_structured_Db_mergeBytesDirectChunksWithOptions,
    db_from_handle,
    structured_write_options_from_handle_or_throw,
    structured_ffi::db_merge_bytes_batch_with_options
);

fn decode_write_batch(
    bucket: jint,
    column: jint,
    entry_count: jint,
) -> Result<(u16, u16, usize), String> {
    Ok((
        decode_u16("bucket", bucket)?,
        decode_u16("column", column)?,
        decode_count("entryCount", entry_count)?,
    ))
}

type ChunkField<'a> = Cow<'a, [u8]>;

fn decode_write_chunks<'a>(
    env: &mut JNIEnv,
    chunk_addresses: &JLongArray,
    chunk_lengths: &JIntArray,
    key_lengths: &JIntArray,
    value_lengths: &JIntArray,
    entry_count: usize,
) -> Result<Vec<(ChunkField<'a>, ChunkField<'a>)>, String> {
    let chunks = decode_direct_chunks(env, chunk_addresses, chunk_lengths)?;
    let key_lengths = decode_non_negative_lengths(env, key_lengths, "keyLengths", entry_count)?;
    let value_lengths =
        decode_non_negative_lengths(env, value_lengths, "valueLengths", entry_count)?;

    let mut cursor = DirectChunksCursor::new(chunks);
    let mut entries = Vec::with_capacity(entry_count);
    for (key_length, value_length) in key_lengths.into_iter().zip(value_lengths) {
        entries.push((cursor.take(key_length)?, cursor.take(value_length)?));
    }
    cursor.ensure_exhausted()?;
    Ok(entries)
}

macro_rules! direct_multi_get_binding {
    ($name:ident, $resolve_db:ident, $resolve_options:ident, $as_bytes:expr) => {
        #[unsafe(no_mangle)]
        pub extern "system" fn $name(
            mut env: JNIEnv,
            _class: JClass,
            handle: jlong,
            // Keeps chunk buffers alive during JNI; numeric addresses are not GC roots.
            _chunks_owner: JObject,
            chunk_addresses: JLongArray,
            chunk_lengths: JIntArray,
            buckets: JIntArray,
            key_lengths: JIntArray,
            key_count: jint,
            _result_owner: JObject,
            result_address: jlong,
            result_capacity: jint,
            read_options_handle: jlong,
        ) -> jint {
            let Some(db) = $resolve_db(&mut env, handle) else {
                return 0;
            };
            let keys = match decode_read_chunks(
                &mut env,
                &chunk_addresses,
                &chunk_lengths,
                &buckets,
                &key_lengths,
                key_count,
            ) {
                Ok(keys) => keys,
                Err(error) => {
                    throw_illegal_argument(&mut env, error);
                    return 0;
                }
            };
            let rows = match if read_options_handle == 0 {
                db.multi_get(&keys)
            } else {
                let Some(options) = $resolve_options(&mut env, read_options_handle) else {
                    return 0;
                };
                db.multi_get_with_options(&keys, options.read_options())
            } {
                Ok(rows) => rows,
                Err(error) => {
                    throw_illegal_state(&mut env, error.to_string());
                    return 0;
                }
            };
            encode_streaming_result(&mut env, &rows, result_address, result_capacity, $as_bytes)
        }
    };
}

direct_multi_get_binding!(
    Java_io_cobble_Db_multiGetBytesDirectChunksNative,
    db_from_handle_or_throw,
    read_options_from_handle_or_throw,
    |value| Some(value.as_ref())
);
direct_multi_get_binding!(
    Java_io_cobble_structured_Db_multiGetBytesDirectChunksNative,
    db_from_handle,
    structured_read_options_from_handle_or_throw,
    |value| match value {
        StructuredColumnValue::Bytes(value) => Some(value.as_ref()),
        StructuredColumnValue::List(_) => None,
    }
);

fn decode_read_chunks<'a>(
    env: &mut JNIEnv,
    chunk_addresses: &JLongArray,
    chunk_lengths: &JIntArray,
    buckets: &JIntArray,
    key_lengths: &JIntArray,
    key_count: jint,
) -> Result<Vec<(u16, ChunkField<'a>)>, String> {
    let chunks = decode_direct_chunks(env, chunk_addresses, chunk_lengths)?;
    let key_count = decode_count("keyCount", key_count)?;
    let key_lengths = decode_non_negative_lengths(env, key_lengths, "keyLengths", key_count)?;
    let buckets = decode_buckets(env, buckets, key_count)?;
    let mut cursor = DirectChunksCursor::new(chunks);
    let mut keys = Vec::with_capacity(key_count);
    for (bucket, key_length) in buckets.into_iter().zip(key_lengths) {
        keys.push((bucket, cursor.take(key_length)?));
    }
    cursor.ensure_exhausted()?;
    Ok(keys)
}

fn encode_streaming_result<V>(
    env: &mut JNIEnv,
    rows: &[Option<Vec<Option<V>>>],
    result_address: jlong,
    result_capacity: jint,
    as_bytes: impl Fn(&V) -> Option<&[u8]> + Copy,
) -> jint {
    let required = match streaming_values_encoded_length(rows, as_bytes) {
        Ok(value) => value,
        Err(error) => {
            throw_illegal_state(env, error);
            return 0;
        }
    };
    let capacity = match decode_count("resultCapacity", result_capacity) {
        Ok(value) => value,
        Err(error) => {
            throw_illegal_argument(env, error);
            return 0;
        }
    };
    let address = match usize::try_from(result_address) {
        Ok(value) if value != 0 => value as *mut u8,
        _ => {
            throw_illegal_argument(env, "resultAddress must be > 0".to_string());
            return 0;
        }
    };
    match encode_to_io_or_cached_overflow(env, address, capacity, required, |output| {
        write_streaming_values(rows, output, as_bytes);
        Ok(())
    }) {
        Ok(length) => length,
        Err(error) => {
            throw_illegal_state(env, error);
            0
        }
    }
}

fn validate_batch(encoded: &[u8], entry_count: usize) -> Result<(), String> {
    let mut offset = 0;
    for entry_index in 0..entry_count {
        let key_length = read_length(encoded, &mut offset, entry_index, "key")?;
        let value_length = read_length(encoded, &mut offset, entry_index, "value")?;
        let entry_length = key_length
            .checked_add(value_length)
            .ok_or_else(|| format!("direct write batch entry {entry_index} length overflow"))?;
        if entry_length > encoded.len().saturating_sub(offset) {
            return Err(format!(
                "direct write batch entry {entry_index} exceeds encoded payload"
            ));
        }
        offset += entry_length;
    }
    if offset != encoded.len() {
        return Err(format!(
            "direct write batch has {} trailing bytes",
            encoded.len() - offset
        ));
    }
    Ok(())
}

struct DirectBatchEntries<'a> {
    encoded: &'a [u8],
    offset: usize,
    remaining: usize,
}

impl<'a> DirectBatchEntries<'a> {
    fn new(encoded: &'a [u8], entry_count: usize) -> Self {
        Self {
            encoded,
            offset: 0,
            remaining: entry_count,
        }
    }
}

impl<'a> Iterator for DirectBatchEntries<'a> {
    type Item = (&'a [u8], &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let key_length = read_validated_length(self.encoded, &mut self.offset);
        let value_length = read_validated_length(self.encoded, &mut self.offset);
        let key = &self.encoded[self.offset..self.offset + key_length];
        self.offset += key_length;
        let value = &self.encoded[self.offset..self.offset + value_length];
        self.offset += value_length;
        self.remaining -= 1;
        Some((key, value))
    }
}

fn read_validated_length(encoded: &[u8], offset: &mut usize) -> usize {
    let end = *offset + std::mem::size_of::<u32>();
    let bytes: [u8; 4] = encoded[*offset..end]
        .try_into()
        .expect("validated direct batch length");
    *offset = end;
    u32::from_be_bytes(bytes) as usize
}

fn read_length(
    encoded: &[u8],
    offset: &mut usize,
    entry_index: usize,
    role: &str,
) -> Result<usize, String> {
    let end = offset
        .checked_add(std::mem::size_of::<u32>())
        .ok_or_else(|| "direct write batch offset overflow".to_string())?;
    let bytes: [u8; 4] = encoded
        .get(*offset..end)
        .ok_or_else(|| format!("direct write batch entry {entry_index} is missing {role} length"))?
        .try_into()
        .expect("four-byte slice");
    *offset = end;
    Ok(u32::from_be_bytes(bytes) as usize)
}

fn decode_direct_chunks<'a>(
    env: &mut JNIEnv,
    addresses: &JLongArray,
    lengths: &JIntArray,
) -> Result<Vec<&'a [u8]>, String> {
    let address_count = env
        .get_array_length(addresses)
        .map_err(|error| error.to_string())? as usize;
    let length_count = env
        .get_array_length(lengths)
        .map_err(|error| error.to_string())? as usize;
    if address_count != length_count {
        return Err("chunkAddresses and chunkLengths differ in size".to_string());
    }
    let mut raw_addresses = vec![0i64; address_count];
    let mut raw_lengths = vec![0i32; length_count];
    env.get_long_array_region(addresses, 0, &mut raw_addresses)
        .map_err(|error| error.to_string())?;
    env.get_int_array_region(lengths, 0, &mut raw_lengths)
        .map_err(|error| error.to_string())?;

    raw_addresses
        .into_iter()
        .zip(raw_lengths)
        .enumerate()
        .map(|(index, (address, length))| {
            let length = usize::try_from(length)
                .map_err(|_| format!("chunkLengths[{index}] must be >= 0"))?;
            let address = usize::try_from(address)
                .ok()
                .filter(|value| *value != 0)
                .ok_or_else(|| format!("chunkAddresses[{index}] must be > 0"))?;
            // The Java caller retains every direct ByteBuffer for the duration of this JNI call.
            // These slices never escape the call or outlive their backing buffers.
            Ok(unsafe { std::slice::from_raw_parts(address as *const u8, length) })
        })
        .collect()
}

fn decode_non_negative_lengths(
    env: &mut JNIEnv,
    values: &JIntArray,
    name: &str,
    count: usize,
) -> Result<Vec<usize>, String> {
    let available = env
        .get_array_length(values)
        .map_err(|error| error.to_string())? as usize;
    if count > available {
        return Err(format!(
            "{name} contains {available} values but {count} are required"
        ));
    }
    let mut raw = vec![0i32; count];
    env.get_int_array_region(values, 0, &mut raw)
        .map_err(|error| error.to_string())?;
    raw.into_iter()
        .enumerate()
        .map(|(index, value)| {
            usize::try_from(value).map_err(|_| format!("{name}[{index}] must be >= 0"))
        })
        .collect()
}

fn decode_buckets(env: &mut JNIEnv, values: &JIntArray, count: usize) -> Result<Vec<u16>, String> {
    let available = env
        .get_array_length(values)
        .map_err(|error| error.to_string())? as usize;
    if count > available {
        return Err(format!(
            "buckets contains {available} values but {count} are required"
        ));
    }
    let mut raw = vec![0i32; count];
    env.get_int_array_region(values, 0, &mut raw)
        .map_err(|error| error.to_string())?;
    raw.into_iter()
        .enumerate()
        .map(|(index, value)| {
            u16::try_from(value).map_err(|_| format!("buckets[{index}] out of range: {value}"))
        })
        .collect()
}

fn decode_count(name: &str, value: jint) -> Result<usize, String> {
    usize::try_from(value).map_err(|_| format!("{name} must be >= 0"))
}

fn streaming_values_encoded_length<V>(
    rows: &[Option<Vec<Option<V>>>],
    as_bytes: impl Fn(&V) -> Option<&[u8]> + Copy,
) -> Result<usize, String> {
    i32::try_from(rows.len()).map_err(|_| "too many streaming multi-get rows".to_string())?;
    let mut length = std::mem::size_of::<i32>();
    for (index, row) in rows.iter().enumerate() {
        length = length
            .checked_add(std::mem::size_of::<i32>())
            .ok_or_else(|| "streaming multi-get result length overflow".to_string())?;
        if let Some(value) = streaming_bytes_value(row, index, as_bytes)? {
            i32::try_from(value.len())
                .map_err(|_| format!("streaming value {index} is too large"))?;
            length = length
                .checked_add(value.len())
                .ok_or_else(|| "streaming multi-get result length overflow".to_string())?;
        }
    }
    Ok(length)
}

fn write_streaming_values<V>(
    rows: &[Option<Vec<Option<V>>>],
    output: &mut [u8],
    as_bytes: impl Fn(&V) -> Option<&[u8]> + Copy,
) {
    let mut offset = 0;
    write_streaming_i32(output, &mut offset, rows.len() as i32);
    for (index, row) in rows.iter().enumerate() {
        let value = streaming_bytes_value(row, index, as_bytes).expect("validated streaming value");
        match value {
            Some(value) => {
                write_streaming_i32(output, &mut offset, value.len() as i32);
                output[offset..offset + value.len()].copy_from_slice(value);
                offset += value.len();
            }
            None => write_streaming_i32(output, &mut offset, -1),
        }
    }
    debug_assert_eq!(offset, output.len());
}

fn streaming_bytes_value<V>(
    row: &Option<Vec<Option<V>>>,
    index: usize,
    as_bytes: impl Fn(&V) -> Option<&[u8]>,
) -> Result<Option<&[u8]>, String> {
    let Some(columns) = row else {
        return Ok(None);
    };
    if columns.len() != 1 {
        return Err(format!(
            "streaming multi-get row {index} has {} projected columns; expected one",
            columns.len()
        ));
    }
    columns[0]
        .as_ref()
        .map(|value| {
            as_bytes(value).ok_or_else(|| {
                format!("streaming multi-get row {index} is a list; expected a bytes column")
            })
        })
        .transpose()
}

fn write_streaming_i32(output: &mut [u8], offset: &mut usize, value: i32) {
    let end = *offset + std::mem::size_of::<i32>();
    output[*offset..end].copy_from_slice(&value.to_be_bytes());
    *offset = end;
}

struct DirectChunksCursor<'a> {
    chunks: Vec<&'a [u8]>,
    chunk_index: usize,
    offset: usize,
    remaining: usize,
}

impl<'a> DirectChunksCursor<'a> {
    fn new(chunks: Vec<&'a [u8]>) -> Self {
        let remaining = chunks.iter().map(|chunk| chunk.len()).sum();
        Self {
            chunks,
            chunk_index: 0,
            offset: 0,
            remaining,
        }
    }

    fn take(&mut self, length: usize) -> Result<Cow<'a, [u8]>, String> {
        if length == 0 {
            return Ok(Cow::Borrowed(&[]));
        }
        if length > self.remaining {
            return Err(format!(
                "streaming direct chunks ended with {} bytes still required",
                length - self.remaining
            ));
        }
        self.remaining -= length;
        self.advance_empty_chunks();
        if let Some(chunk) = self.chunks.get(self.chunk_index) {
            let remaining = chunk.len().saturating_sub(self.offset);
            if length <= remaining {
                let start = self.offset;
                self.offset += length;
                return Ok(Cow::Borrowed(&chunk[start..start + length]));
            }
        }

        let mut value = Vec::with_capacity(length);
        let mut remaining = length;
        while remaining > 0 {
            self.advance_empty_chunks();
            let Some(chunk) = self.chunks.get(self.chunk_index) else {
                return Err(format!(
                    "streaming direct chunks ended with {remaining} bytes still required"
                ));
            };
            let copied = remaining.min(chunk.len() - self.offset);
            value.extend_from_slice(&chunk[self.offset..self.offset + copied]);
            self.offset += copied;
            remaining -= copied;
        }
        Ok(Cow::Owned(value))
    }

    fn ensure_exhausted(&self) -> Result<(), String> {
        if self.remaining == 0 {
            Ok(())
        } else {
            Err(format!(
                "streaming direct chunks have {} trailing bytes",
                self.remaining
            ))
        }
    }

    fn advance_empty_chunks(&mut self) {
        while let Some(chunk) = self.chunks.get(self.chunk_index) {
            if self.offset < chunk.len() {
                return;
            }
            self.chunk_index += 1;
            self.offset = 0;
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/direct_batch.rs"]
mod tests;
