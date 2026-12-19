use crate::util::{
    decode_column_index, decode_java_bytes, decode_java_string, decode_optional_java_bytes,
    decode_u16, parse_config_json, take_owned_overflow_direct_buffer, throw_illegal_argument,
    throw_illegal_state, write_payload_to_io_or_cached_overflow,
};
use bytes::Bytes;
use cobble_binding::{
    ColumnFamilyOptions, Config, DbIterator, Result, ScanOptions, ScanSplit, ScanSplitScanner,
};
use jni::JNIEnv;
use jni::objects::{JByteArray, JClass, JIntArray, JObject, JString};
use jni::sys::{jint, jlong, jobject};
use size::Size;

pub(crate) struct ScanOptionsHandle {
    scan_options: ScanOptions,
}

pub(crate) fn bind_to_table_schema(
    env: &mut JNIEnv,
    native_handle: jlong,
    options: &ColumnFamilyOptions,
    physical_columns: usize,
) -> bool {
    let Some(handle) = scan_options_from_handle_mut_or_throw(env, native_handle) else {
        return false;
    };
    handle.scan_options = handle
        .scan_options
        .clone()
        .bound_to_column_family_schema(options.clone(), physical_columns);
    true
}

impl ScanOptionsHandle {
    fn new() -> ScanOptionsHandle {
        ScanOptionsHandle {
            scan_options: ScanOptions::default(),
        }
    }

    pub(crate) fn scan_options(&self) -> &ScanOptions {
        &self.scan_options
    }
}

fn rebuild_scan_options(
    column_family: Option<String>,
    column_indices: Option<Vec<usize>>,
    read_ahead_bytes: Size,
    max_rows: Option<usize>,
) -> ScanOptions {
    let mut scan_options = match column_indices {
        Some(column_indices) => match column_family {
            Some(column_family) => {
                ScanOptions::for_columns(column_indices).with_column_family(column_family)
            }
            None => ScanOptions::for_columns(column_indices),
        },
        None => match column_family {
            Some(column_family) => ScanOptions::default().with_column_family(column_family),
            None => ScanOptions::default(),
        },
    };
    scan_options.read_ahead_bytes = read_ahead_bytes;
    if let Some(max_rows) = max_rows {
        scan_options.set_max_rows(max_rows);
    }
    scan_options
}

pub(crate) struct ScanOpenArgs {
    pub(crate) bucket: u16,
    pub(crate) start_key_inclusive: Vec<u8>,
    pub(crate) end_key_exclusive: Vec<u8>,
    pub(crate) scan_options_handle: Option<&'static ScanOptionsHandle>,
}

pub(crate) struct ScanOpenBoundsArgs {
    pub(crate) bucket: u16,
    pub(crate) start_key_inclusive: Option<Vec<u8>>,
    pub(crate) end_key_exclusive: Option<Vec<u8>>,
    pub(crate) scan_options_handle: Option<&'static ScanOptionsHandle>,
}

pub(crate) fn decode_scan_open_args(
    env: &mut JNIEnv,
    bucket: jint,
    start_key_inclusive: JByteArray,
    end_key_exclusive: JByteArray,
    scan_options_handle: jlong,
) -> Option<ScanOpenArgs> {
    let bucket = match decode_u16("bucket", bucket) {
        Ok(v) => v,
        Err(err) => {
            throw_illegal_argument(env, err);
            return None;
        }
    };
    let start_key_inclusive = match decode_java_bytes(env, start_key_inclusive) {
        Ok(v) => v,
        Err(err) => {
            throw_illegal_argument(env, err);
            return None;
        }
    };
    let end_key_exclusive = match decode_java_bytes(env, end_key_exclusive) {
        Ok(v) => v,
        Err(err) => {
            throw_illegal_argument(env, err);
            return None;
        }
    };
    let scan_options_handle = if scan_options_handle == 0 {
        None
    } else {
        Some(scan_options_from_handle_or_throw(env, scan_options_handle)?)
    };
    Some(ScanOpenArgs {
        bucket,
        start_key_inclusive,
        end_key_exclusive,
        scan_options_handle,
    })
}

pub(crate) fn decode_scan_open_bounds_args(
    env: &mut JNIEnv,
    bucket: jint,
    start_key_inclusive: JByteArray,
    end_key_exclusive: JByteArray,
    scan_options_handle: jlong,
) -> Option<ScanOpenBoundsArgs> {
    let bucket = match decode_u16("bucket", bucket) {
        Ok(v) => v,
        Err(err) => {
            throw_illegal_argument(env, err);
            return None;
        }
    };
    let start_key_inclusive = match decode_optional_java_bytes(env, start_key_inclusive) {
        Ok(v) => v,
        Err(err) => {
            throw_illegal_argument(env, err);
            return None;
        }
    };
    let end_key_exclusive = match decode_optional_java_bytes(env, end_key_exclusive) {
        Ok(v) => v,
        Err(err) => {
            throw_illegal_argument(env, err);
            return None;
        }
    };
    let scan_options_handle = if scan_options_handle == 0 {
        None
    } else {
        Some(scan_options_from_handle_or_throw(env, scan_options_handle)?)
    };
    Some(ScanOpenBoundsArgs {
        bucket,
        start_key_inclusive,
        end_key_exclusive,
        scan_options_handle,
    })
}

pub(crate) fn decode_scan_open_direct_bounds_args(
    env: &mut JNIEnv,
    bucket: jint,
    start_key_address: jlong,
    start_key_length: jint,
    end_key_address: jlong,
    end_key_length: jint,
    scan_options_handle: jlong,
) -> Option<ScanOpenBoundsArgs> {
    let bucket = match decode_u16("bucket", bucket) {
        Ok(v) => v,
        Err(err) => {
            throw_illegal_argument(env, err);
            return None;
        }
    };
    let start_key_inclusive = decode_optional_direct_bytes(
        env,
        "startKeyInclusive",
        start_key_address,
        start_key_length,
    )?;
    let end_key_exclusive =
        decode_optional_direct_bytes(env, "endKeyExclusive", end_key_address, end_key_length)?;
    let scan_options_handle = if scan_options_handle == 0 {
        None
    } else {
        Some(scan_options_from_handle_or_throw(env, scan_options_handle)?)
    };
    Some(ScanOpenBoundsArgs {
        bucket,
        start_key_inclusive,
        end_key_exclusive,
        scan_options_handle,
    })
}

fn decode_optional_direct_bytes(
    env: &mut JNIEnv,
    name: &str,
    address: jlong,
    length: jint,
) -> Option<Option<Vec<u8>>> {
    let length = match usize::try_from(length) {
        Ok(v) => v,
        Err(_) => {
            throw_illegal_argument(env, format!("{name} length must be >= 0"));
            return None;
        }
    };
    if address == -1 {
        if length != 0 {
            throw_illegal_argument(
                env,
                format!("{name} length must be 0 when {name} address is -1"),
            );
            return None;
        }
        return Some(None);
    }
    let address = match usize::try_from(address) {
        Ok(v) if v != 0 => v as *const u8,
        _ => {
            throw_illegal_argument(env, format!("{name} address must be > 0 or -1"));
            return None;
        }
    };
    let bytes = unsafe { std::slice::from_raw_parts(address, length) };
    Some(Some(bytes.to_vec()))
}

pub(crate) struct ScanCursorHandle {
    inner: Box<StaticScanCursorInner>,
}

enum ScanCursorIter {
    Db(Box<DbIterator>),
    Split(Box<ScanSplitScanner>),
}

impl ScanCursorHandle {
    pub(crate) fn from_static_iter(iter: DbIterator) -> ScanCursorHandle {
        ScanCursorHandle {
            inner: Box::new(StaticScanCursorInner {
                iter: ScanCursorIter::Db(Box::new(iter)),
                exhausted: false,
            }),
        }
    }

    pub(crate) fn from_split_scanner(iter: ScanSplitScanner) -> ScanCursorHandle {
        ScanCursorHandle {
            inner: Box::new(StaticScanCursorInner {
                iter: ScanCursorIter::Split(Box::new(iter)),
                exhausted: false,
            }),
        }
    }

    fn next_entry_direct<'local>(
        &mut self,
        env: &mut JNIEnv<'local>,
        io_addr: *mut u8,
        io_capacity: usize,
    ) -> jint {
        self.inner.next_entry_direct(env, io_addr, io_capacity)
    }
}

struct StaticScanCursorInner {
    iter: ScanCursorIter,
    exhausted: bool,
}

impl StaticScanCursorInner {
    fn next_entry_direct<'local>(
        &mut self,
        env: &mut JNIEnv<'local>,
        io_addr: *mut u8,
        io_capacity: usize,
    ) -> jint {
        if self.exhausted {
            return 0;
        }
        let encoded = match self.consume_next_live_row(|bucket, key, columns| {
            raw_frame(bucket, key, columns)?.write(env, io_addr, io_capacity, |dst| {
                encode_optional_columns_payload_into(columns, dst);
                Ok(())
            })
        }) {
            Ok(row) => row,
            Err(err) => {
                throw_illegal_state(env, err.to_string());
                return 0;
            }
        };
        let Some(encoded) = encoded else {
            self.exhausted = true;
            return 0;
        };
        encoded
    }

    fn consume_next_live_row<T, F>(&mut self, mut consumer: F) -> Result<Option<T>>
    where
        F: FnMut(u16, &Bytes, &[Option<Bytes>]) -> Result<T>,
    {
        match &mut self.iter {
            ScanCursorIter::Db(iter) => {
                iter.as_mut()
                    .consume_next_row_with_bucket(|bucket, key, columns| {
                        consumer(bucket, key, columns)
                    })
            }
            ScanCursorIter::Split(iter) => {
                iter.as_mut()
                    .consume_next_row_with_bucket(|bucket, key, columns| {
                        consumer(bucket, key, columns)
                    })
            }
        }
    }
}

/// Raw and structured scans share the same [key length, key, columns length,
/// columns, bucket] envelope. Only the encoding inside the columns differs.
pub(crate) struct ScanFrame<'a> {
    key: &'a [u8],
    bucket: u16,
    length: usize,
}

impl<'a> ScanFrame<'a> {
    pub(crate) fn new(bucket: u16, key: &'a [u8], columns_len: usize) -> Result<Self> {
        let length = key
            .len()
            .checked_add(columns_len)
            .and_then(|n| n.checked_add(12))
            .filter(|&n| n <= i32::MAX as usize)
            .ok_or_else(|| cobble_binding::Error::IoError("direct scan row too large".into()))?;
        Ok(Self {
            key,
            bucket,
            length,
        })
    }

    fn columns<'b>(&self, dst: &'b mut [u8]) -> &'b mut [u8] {
        debug_assert_eq!(dst.len(), self.length);
        let key_end = 4 + self.key.len();
        let row_end = self.length - 4;
        let columns_len = row_end - key_end - 4;
        dst[..4].copy_from_slice(&(self.key.len() as u32).to_be_bytes());
        dst[4..key_end].copy_from_slice(self.key);
        dst[key_end..key_end + 4].copy_from_slice(&(columns_len as u32).to_be_bytes());
        dst[row_end..].copy_from_slice(&(self.bucket as u32).to_be_bytes());
        &mut dst[key_end + 4..row_end]
    }

    pub(crate) fn write(
        &self,
        env: &mut JNIEnv,
        address: *mut u8,
        capacity: usize,
        encode: impl FnOnce(&mut [u8]) -> Result<(), String>,
    ) -> Result<jint> {
        crate::util::encode_to_io_or_cached_overflow(env, address, capacity, self.length, |dst| {
            encode(self.columns(dst))
        })
        .map_err(cobble_binding::Error::IoError)
    }

    pub(crate) fn in_batch<'b>(&self, batch: &'b mut ScanBatchWriter<'_>) -> Result<&'b mut [u8]> {
        Ok(self.columns(batch.row(self.length)?))
    }
}

fn raw_frame<'a>(bucket: u16, key: &'a [u8], columns: &[Option<Bytes>]) -> Result<ScanFrame<'a>> {
    let len =
        encoded_optional_columns_payload_size(columns).map_err(cobble_binding::Error::IoError)?;
    ScanFrame::new(bucket, key, len)
}

fn encoded_optional_columns_payload_size<T: AsRef<[u8]>>(
    columns: &[Option<T>],
) -> Result<usize, String> {
    let mut total = 4usize;
    for column in columns {
        total = total
            .checked_add(1)
            .ok_or_else(|| "encoded columns size overflow".to_string())?;
        if let Some(bytes) = column {
            total = total
                .checked_add(4)
                .and_then(|v| v.checked_add(bytes.as_ref().len()))
                .ok_or_else(|| "encoded column size overflow".to_string())?;
        }
    }
    Ok(total)
}

fn encode_optional_columns_payload_into(columns: &[Option<Bytes>], dst: &mut [u8]) {
    dst[0..4].copy_from_slice(&(columns.len() as u32).to_be_bytes());
    let mut cursor = 4usize;
    for column in columns {
        match column {
            None => {
                dst[cursor] = 0;
                cursor += 1;
            }
            Some(bytes) => {
                let bytes = bytes.as_ref();
                dst[cursor] = 1;
                cursor += 1;
                dst[cursor..cursor + 4].copy_from_slice(&(bytes.len() as u32).to_be_bytes());
                cursor += 4;
                dst[cursor..cursor + bytes.len()].copy_from_slice(bytes);
                cursor += bytes.len();
            }
        }
    }
    debug_assert_eq!(cursor, dst.len());
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_ScanOptions_createHandle(
    _env: JNIEnv,
    _class: JClass,
) -> jlong {
    Box::into_raw(Box::new(ScanOptionsHandle::new())) as jlong
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_ScanOptions_disposeInternal(
    mut env: JNIEnv,
    _obj: JObject,
    native_handle: jlong,
) {
    if native_handle == 0 {
        throw_illegal_state(
            &mut env,
            "scan options handle is already disposed".to_string(),
        );
        return;
    }
    let ptr = native_handle as *mut ScanOptionsHandle;
    // SAFETY: `native_handle` is returned by `ScanOptions.createHandle` from `Box<...>`.
    let _boxed = unsafe { Box::from_raw(ptr) };
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_ScanOptions_setReadAheadBytes(
    mut env: JNIEnv,
    _class: JClass,
    native_handle: jlong,
    read_ahead_bytes: jint,
) {
    let Some(scan_options) = scan_options_from_handle_mut_or_throw(&mut env, native_handle) else {
        return;
    };
    if read_ahead_bytes < 0 {
        throw_illegal_argument(
            &mut env,
            format!("readAheadBytes out of range: {}", read_ahead_bytes),
        );
        return;
    }
    scan_options.scan_options.read_ahead_bytes = Size::from_const(read_ahead_bytes as i64);
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_ScanOptions_setColumns(
    mut env: JNIEnv,
    _class: JClass,
    native_handle: jlong,
    columns: JIntArray,
) {
    let Some(scan_options) = scan_options_from_handle_mut_or_throw(&mut env, native_handle) else {
        return;
    };
    let len = match env.get_array_length(&columns) {
        Ok(v) => v,
        Err(err) => {
            throw_illegal_argument(&mut env, format!("invalid columns array: {}", err));
            return;
        }
    };
    if len <= 0 {
        throw_illegal_argument(&mut env, "columns must not be empty".to_string());
        return;
    }
    let mut raw = vec![0i32; len as usize];
    if let Err(err) = env.get_int_array_region(&columns, 0, &mut raw) {
        throw_illegal_argument(&mut env, format!("invalid columns array: {}", err));
        return;
    }
    let mut decoded = Vec::with_capacity(raw.len());
    for value in raw {
        match decode_column_index(value) {
            Ok(v) => decoded.push(v),
            Err(err) => {
                throw_illegal_argument(&mut env, err);
                return;
            }
        }
    }
    scan_options.scan_options = rebuild_scan_options(
        scan_options.scan_options.column_family.clone(),
        Some(decoded),
        scan_options.scan_options.read_ahead_bytes,
        scan_options.scan_options.max_rows(),
    );
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_ScanOptions_setColumnFamily(
    mut env: JNIEnv,
    _class: JClass,
    native_handle: jlong,
    column_family: JString,
) {
    let Some(scan_options) = scan_options_from_handle_mut_or_throw(&mut env, native_handle) else {
        return;
    };
    let column_family = match decode_java_string(&mut env, column_family) {
        Ok(value) => value,
        Err(err) => {
            throw_illegal_argument(&mut env, err);
            return;
        }
    };
    scan_options.scan_options = rebuild_scan_options(
        Some(column_family),
        scan_options.scan_options.column_indices.clone(),
        scan_options.scan_options.read_ahead_bytes,
        scan_options.scan_options.max_rows(),
    );
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_ScanOptions_clearColumnFamily(
    mut env: JNIEnv,
    _class: JClass,
    native_handle: jlong,
) {
    let Some(scan_options) = scan_options_from_handle_mut_or_throw(&mut env, native_handle) else {
        return;
    };
    scan_options.scan_options = rebuild_scan_options(
        None,
        scan_options.scan_options.column_indices.clone(),
        scan_options.scan_options.read_ahead_bytes,
        scan_options.scan_options.max_rows(),
    );
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_ScanOptions_setMaxRows(
    mut env: JNIEnv,
    _class: JClass,
    native_handle: jlong,
    max_rows: jint,
) {
    let Some(scan_options) = scan_options_from_handle_mut_or_throw(&mut env, native_handle) else {
        return;
    };
    if max_rows <= 0 {
        throw_illegal_argument(&mut env, format!("maxRows must be > 0: {}", max_rows));
        return;
    }
    scan_options.scan_options.set_max_rows(max_rows as usize);
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_ScanCursor_disposeInternal(
    mut env: JNIEnv,
    _obj: JObject,
    native_handle: jlong,
) {
    if native_handle == 0 {
        throw_illegal_state(
            &mut env,
            "scan cursor handle is already disposed".to_string(),
        );
        return;
    }
    let ptr = native_handle as *mut ScanCursorHandle;
    // SAFETY: `native_handle` is returned by openScanCursor methods from `Box<...>`.
    let _boxed = unsafe { Box::from_raw(ptr) };
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_DirectScanCursor_disposeInternal(
    env: JNIEnv,
    obj: JObject,
    native_handle: jlong,
) {
    Java_io_cobble_ScanCursor_disposeInternal(env, obj, native_handle);
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_ScanCursor_nextEntryDirectInternal(
    env: JNIEnv,
    class: JClass,
    native_handle: jlong,
    // Keeps the buffer alive during JNI; its numeric address is not a GC root.
    _io_owner: JObject,
    io_address: jlong,
    io_capacity: jint,
) -> jint {
    Java_io_cobble_DirectScanCursor_nextEntryDirectInternal(
        env,
        class,
        native_handle,
        _io_owner,
        io_address,
        io_capacity,
    )
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_DirectScanCursor_nextEntryDirectInternal(
    mut env: JNIEnv,
    _class: JClass,
    native_handle: jlong,
    // Keeps the buffer alive during JNI; its numeric address is not a GC root.
    _io_owner: JObject,
    io_address: jlong,
    io_capacity: jint,
) -> jint {
    let Some(cursor) = scan_cursor_from_handle_or_throw(&mut env, native_handle) else {
        return 0;
    };
    let io_capacity = match usize::try_from(io_capacity) {
        Ok(v) => v,
        Err(_) => {
            throw_illegal_argument(&mut env, "ioCapacity must be >= 0".to_string());
            return 0;
        }
    };
    let io_address = match usize::try_from(io_address) {
        Ok(v) if v != 0 => v as *mut u8,
        _ => {
            throw_illegal_argument(&mut env, "ioAddress must be > 0".to_string());
            return 0;
        }
    };
    cursor.next_entry_direct(&mut env, io_address, io_capacity)
}

/// A batch is [count][row length, row]... . Encode directly in Java's reusable
/// buffer. Only spill when a consumed row no longer fits: it cannot be rewound.
pub(crate) struct ScanBatchWriter<'a> {
    output: &'a mut [u8],
    spill: Vec<u8>,
    used: usize,
}

impl<'a> ScanBatchWriter<'a> {
    fn new(output: &'a mut [u8]) -> Self {
        Self {
            output,
            spill: Vec::new(),
            used: 4,
        }
    }

    pub(crate) fn row(&mut self, length: usize) -> Result<&mut [u8]> {
        let end = self
            .used
            .checked_add(4)
            .and_then(|n| n.checked_add(length))
            .filter(|&n| n <= i32::MAX as usize)
            .ok_or_else(|| cobble_binding::Error::IoError("direct scan batch too large".into()))?;
        let dst = if end <= self.output.len() {
            &mut self.output[..end]
        } else {
            if self.spill.is_empty() {
                self.spill.reserve(end);
                if self.used > 4 {
                    self.spill.extend_from_slice(&self.output[..self.used]);
                }
            }
            self.spill.resize(end, 0);
            &mut self.spill[..]
        };
        let start = self.used + 4;
        dst[self.used..start].copy_from_slice(&(length as u32).to_be_bytes());
        self.used = end;
        Ok(&mut dst[start..])
    }

    fn finish(&mut self, count: u32) -> &[u8] {
        let bytes = if self.spill.is_empty() {
            &mut self.output[..self.used]
        } else {
            &mut self.spill[..]
        };
        bytes[..4].copy_from_slice(&count.to_be_bytes());
        bytes
    }
}

pub(crate) fn read_direct_scan_batch(
    env: &mut JNIEnv,
    address: jlong,
    capacity: jint,
    max_rows: jint,
    mut next: impl FnMut(&mut ScanBatchWriter<'_>) -> Result<Option<()>>,
) -> jint {
    if address <= 0 || capacity < 0 || max_rows <= 0 {
        throw_illegal_argument(env, "invalid direct scan buffer or maxRows".to_string());
        return 0;
    }
    // The JNI owner argument keeps the direct buffer alive through this call.
    let output = unsafe { std::slice::from_raw_parts_mut(address as *mut u8, capacity as usize) };
    let mut batch = ScanBatchWriter::new(output);
    let mut count = 0;
    while count < max_rows as u32 {
        match next(&mut batch) {
            Ok(Some(())) => count += 1,
            Ok(None) => break,
            Err(err) => {
                throw_illegal_state(env, err.to_string());
                return 0;
            }
        }
    }
    if count == 0 {
        return 0;
    }
    let payload = batch.finish(count);
    if payload.len() <= capacity as usize {
        return payload.len() as jint;
    }
    match write_payload_to_io_or_cached_overflow(
        env,
        address as *mut u8,
        capacity as usize,
        payload,
    ) {
        Ok(length) => length,
        Err(error) => {
            throw_illegal_state(env, error);
            0
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/scan_batch.rs"]
mod batch_tests;

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_DirectScanCursor_nextBatchDirectInternal(
    mut env: JNIEnv,
    _class: JClass,
    native_handle: jlong,
    _io_owner: JObject,
    io_address: jlong,
    io_capacity: jint,
    max_rows: jint,
) -> jint {
    let Some(cursor) = scan_cursor_from_handle_or_throw(&mut env, native_handle) else {
        return 0;
    };
    let cursor = &mut cursor.inner;
    if cursor.exhausted {
        return 0;
    }
    read_direct_scan_batch(&mut env, io_address, io_capacity, max_rows, |batch| {
        let row = cursor.consume_next_live_row(|bucket, key, columns| {
            let dst = raw_frame(bucket, key, columns)?.in_batch(batch)?;
            encode_optional_columns_payload_into(columns, dst);
            Ok(())
        })?;
        cursor.exhausted = row.is_none();
        Ok(row)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_DirectScanCursor_takeOwnedOverflowNative(
    mut env: JNIEnv,
    _class: JClass,
) -> jobject {
    match take_owned_overflow_direct_buffer(&mut env) {
        Ok(buffer) => buffer,
        Err(error) => {
            throw_illegal_state(&mut env, error);
            std::ptr::null_mut()
        }
    }
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_Db_openDirectScanCursor(
    mut env: JNIEnv,
    _class: JClass,
    native_handle: jlong,
    bucket: jint,
    // Keeps the buffer alive during JNI; its numeric address is not a GC root.
    _start_key_owner: JObject,
    start_key_address: jlong,
    start_key_length: jint,
    // Keeps the buffer alive during JNI; its numeric address is not a GC root.
    _end_key_owner: JObject,
    end_key_address: jlong,
    end_key_length: jint,
    scan_options_handle: jlong,
) -> jlong {
    let Some(db) = super::db::db_from_handle_or_throw(&mut env, native_handle) else {
        return 0;
    };
    let Some(args) = decode_scan_open_direct_bounds_args(
        &mut env,
        bucket,
        start_key_address,
        start_key_length,
        end_key_address,
        end_key_length,
        scan_options_handle,
    ) else {
        return 0;
    };
    let iter = match args.scan_options_handle {
        Some(scan_options_handle) => match db.scan_with_options_bounds(
            args.bucket,
            args.start_key_inclusive.as_deref(),
            args.end_key_exclusive.as_deref(),
            scan_options_handle.scan_options(),
        ) {
            Ok(v) => v,
            Err(err) => {
                throw_illegal_state(&mut env, err.to_string());
                return 0;
            }
        },
        None => match db.scan_bounds(
            args.bucket,
            args.start_key_inclusive.as_deref(),
            args.end_key_exclusive.as_deref(),
        ) {
            Ok(v) => v,
            Err(err) => {
                throw_illegal_state(&mut env, err.to_string());
                return 0;
            }
        },
    };
    Box::into_raw(Box::new(ScanCursorHandle::from_static_iter(iter))) as jlong
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_ScanSplit_openSplitScanCursor(
    mut env: JNIEnv,
    _class: JClass,
    config_path: JString,
    split_json: JString,
    scan_options_handle: jlong,
) -> jlong {
    let config_path = match decode_java_string(&mut env, config_path) {
        Ok(v) => v,
        Err(err) => {
            throw_illegal_argument(&mut env, err);
            return 0;
        }
    };
    let config = match Config::from_path(&config_path) {
        Ok(v) => v,
        Err(err) => {
            throw_illegal_state(&mut env, err.to_string());
            return 0;
        }
    };
    open_split_scan_cursor(&mut env, config, split_json, scan_options_handle)
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_cobble_ScanSplit_openSplitScanCursorFromJson(
    mut env: JNIEnv,
    _class: JClass,
    config_json: JString,
    split_json: JString,
    scan_options_handle: jlong,
) -> jlong {
    let config_json = match decode_java_string(&mut env, config_json) {
        Ok(v) => v,
        Err(err) => {
            throw_illegal_argument(&mut env, err);
            return 0;
        }
    };
    let Some(config) = parse_config_json(&mut env, &config_json) else {
        return 0;
    };
    open_split_scan_cursor(&mut env, config, split_json, scan_options_handle)
}

fn open_split_scan_cursor(
    env: &mut JNIEnv,
    config: Config,
    split_json: JString,
    scan_options_handle: jlong,
) -> jlong {
    let split_json = match decode_java_string(env, split_json) {
        Ok(v) => v,
        Err(err) => {
            throw_illegal_argument(env, err);
            return 0;
        }
    };
    let split = match serde_json::from_str::<ScanSplit>(&split_json) {
        Ok(v) => v,
        Err(err) => {
            throw_illegal_argument(env, format!("invalid scan split json: {}", err));
            return 0;
        }
    };
    let scanner = if scan_options_handle == 0 {
        match split.create_scanner_without_options(config) {
            Ok(v) => v,
            Err(err) => {
                throw_illegal_state(env, err.to_string());
                return 0;
            }
        }
    } else {
        let Some(options_handle) = scan_options_from_handle_or_throw(env, scan_options_handle)
        else {
            return 0;
        };
        match split.create_scanner(config, options_handle.scan_options()) {
            Ok(v) => v,
            Err(err) => {
                throw_illegal_state(env, err.to_string());
                return 0;
            }
        }
    };
    Box::into_raw(Box::new(ScanCursorHandle::from_split_scanner(scanner))) as jlong
}

pub(crate) fn scan_options_from_handle_or_throw(
    env: &mut JNIEnv,
    native_handle: jlong,
) -> Option<&'static ScanOptionsHandle> {
    if native_handle == 0 {
        throw_illegal_state(env, "scan options handle is disposed".to_string());
        return None;
    }
    // SAFETY: `native_handle` is created from `Box<ScanOptionsHandle>` and valid until dispose.
    Some(unsafe { &*(native_handle as *const ScanOptionsHandle) })
}

fn scan_options_from_handle_mut_or_throw(
    env: &mut JNIEnv,
    native_handle: jlong,
) -> Option<&'static mut ScanOptionsHandle> {
    if native_handle == 0 {
        throw_illegal_state(env, "scan options handle is disposed".to_string());
        return None;
    }
    // SAFETY: `native_handle` is created from `Box<ScanOptionsHandle>` and valid until dispose.
    Some(unsafe { &mut *(native_handle as *mut ScanOptionsHandle) })
}

fn scan_cursor_from_handle_or_throw(
    env: &mut JNIEnv,
    native_handle: jlong,
) -> Option<&'static mut ScanCursorHandle> {
    if native_handle == 0 {
        throw_illegal_state(env, "scan cursor handle is disposed".to_string());
        return None;
    }
    // SAFETY: `native_handle` is created from `Box<ScanCursorHandle>` and valid until dispose.
    Some(unsafe { &mut *(native_handle as *mut ScanCursorHandle) })
}
