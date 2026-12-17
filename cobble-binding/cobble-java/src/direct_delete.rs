use crate::db::db_from_handle_or_throw;
use crate::structured::{db_from_handle, decode_direct_buffer_slice};
use crate::structured_write_options::structured_write_options_from_handle_or_throw;
use crate::util::{decode_u16, throw_illegal_argument, throw_illegal_state};
use crate::write_options::write_options_from_handle_or_throw;
use jni::JNIEnv;
use jni::objects::{JClass, JObject};
use jni::sys::{jint, jlong};

enum DeleteKeys<'a> {
    Single(&'a [u8]),
    Batch(Vec<&'a [u8]>),
}

// Validate the entire frame before applying any deletion. Only slice descriptors are owned.
fn decode_keys(mut encoded: &[u8], count: jint) -> Result<DeleteKeys<'_>, String> {
    // Empty batches never cross JNI. Zero denotes a single, unframed key.
    if count == 0 {
        return Ok(DeleteKeys::Single(encoded));
    }
    let count = count as usize;
    if count > encoded.len() / 4 {
        return Err("Invalid delete batch size".into());
    }
    let mut keys = Vec::with_capacity(count);
    for _ in 0..count {
        let (len, rest) = encoded
            .split_first_chunk::<4>()
            .ok_or("Missing delete key length")?;
        let (key, rest) = rest
            .split_at_checked(u32::from_be_bytes(*len) as usize)
            .ok_or("Truncated delete key")?;
        keys.push(key);
        encoded = rest;
    }
    if !encoded.is_empty() {
        return Err("Trailing bytes in delete batch".into());
    }
    Ok(DeleteKeys::Batch(keys))
}

fn delete_direct(
    env: &mut JNIEnv,
    bucket: jint,
    column: jint,
    encoded: &[u8],
    count: jint,
    apply: impl FnOnce(u16, u16, DeleteKeys<'_>) -> cobble_binding::Result<()>,
) {
    let decode = || {
        let bucket = decode_u16("bucket", bucket)?;
        let column = decode_u16("column", column)?;
        Ok::<_, String>((bucket, column, decode_keys(encoded, count)?))
    };
    let (bucket, column, keys) = match decode() {
        Ok(args) => args,
        Err(err) => return throw_illegal_argument(env, err),
    };
    if let Err(err) = apply(bucket, column, keys) {
        throw_illegal_state(env, err.to_string());
    }
}

// Raw and structured handles have different types, but share the same delete protocol.
macro_rules! direct_delete_binding {
    ($name:ident, $resolve_db:ident, $resolve_options:ident) => {
        #[unsafe(no_mangle)]
        pub extern "system" fn $name(
            mut env: JNIEnv,
            _class: JClass,
            handle: jlong,
            bucket: jint,
            column: jint,
            // Keep the Java buffer alive for as long as its address is borrowed.
            _buffer_owner: JObject,
            address: jlong,
            capacity: jint,
            length: jint,
            count: jint,
            options_handle: jlong,
        ) {
            let Some(db) = $resolve_db(&mut env, handle) else {
                return;
            };
            let Some(encoded) =
                decode_direct_buffer_slice(&mut env, "buffer", address, capacity, length)
            else {
                return;
            };
            let options = if options_handle == 0 {
                None
            } else {
                let Some(handle) = $resolve_options(&mut env, options_handle) else {
                    return;
                };
                Some(handle.write_options())
            };
            delete_direct(
                &mut env,
                bucket,
                column,
                encoded,
                count,
                |bucket, column, keys| match (keys, options) {
                    (DeleteKeys::Single(key), None) => db.delete(bucket, key, column),
                    (DeleteKeys::Single(key), Some(opts)) => {
                        db.delete_with_options(bucket, key, column, opts)
                    }
                    (DeleteKeys::Batch(keys), None) => db.delete_column_batch(bucket, column, keys),
                    (DeleteKeys::Batch(keys), Some(opts)) => {
                        db.delete_column_batch_with_options(bucket, column, keys, opts)
                    }
                },
            );
        }
    };
}

direct_delete_binding!(
    Java_io_cobble_Db_deleteDirectNative,
    db_from_handle_or_throw,
    write_options_from_handle_or_throw
);
direct_delete_binding!(
    Java_io_cobble_structured_Db_deleteDirectNative,
    db_from_handle,
    structured_write_options_from_handle_or_throw
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_malformed_delete_batches() {
        assert!(decode_keys(&[0, 0, 0, 2, 1], 1).is_err());
        assert!(decode_keys(&[0, 0, 0, 0, 1], 1).is_err());
        assert!(decode_keys(&[0, 0, 0, 0], i32::MAX).is_err());
        assert!(decode_keys(&[0, 0, 0, 0], -1).is_err());
    }
}
