use crate::util::{decode_u32, decode_u64_from_jlong, throw_illegal_argument, throw_illegal_state};
use cobble_binding::{MemoryBudget, MemoryUsage};
use jni::JNIEnv;
use jni::objects::{JClass, JValue};
use jni::sys::{jint, jlong, jobject};

fn decode_budget(cache_bytes: jlong, buffer_count: jint) -> Result<MemoryBudget, String> {
    let cache_bytes = decode_u64_from_jlong("blockCacheSizeBytes", cache_bytes)?;
    let count = decode_u32("memtableBufferCount", buffer_count)?;
    MemoryBudget::from_bytes(cache_bytes, count as usize).map_err(|err| err.to_string())
}

fn to_java_usage(env: &mut JNIEnv, usage: MemoryUsage) -> jobject {
    let Ok(count) = jint::try_from(usage.budget.memtable_buffer_count) else {
        throw_illegal_state(env, "memtableBufferCount exceeds Integer.MAX_VALUE".into());
        return std::ptr::null_mut();
    };
    match env.new_object(
        "io/cobble/MemoryUsage",
        "(JJIJJ)V",
        &[
            JValue::Long(usage.budget.block_cache_size.bytes()),
            JValue::Long(usage.block_cache_used.bytes()),
            JValue::Int(count),
            JValue::Long(usage.memtable_budget.bytes()),
            JValue::Long(usage.memtable_used.bytes()),
        ],
    ) {
        Ok(value) => value.into_raw(),
        Err(err) => {
            throw_illegal_state(env, err.to_string());
            std::ptr::null_mut()
        }
    }
}

// Each writer owns a different native handle but exposes the same DB-wide budget.
macro_rules! memory_bindings {
    ($resolve:path, $resize:ident, $usage:ident) => {
        #[unsafe(no_mangle)]
        pub extern "system" fn $resize(
            mut env: JNIEnv,
            _class: JClass,
            handle: jlong,
            cache_bytes: jlong,
            buffer_count: jint,
        ) {
            let Some(writer) = $resolve(&mut env, handle) else {
                return;
            };
            let budget = match decode_budget(cache_bytes, buffer_count) {
                Ok(budget) => budget,
                Err(err) => return throw_illegal_argument(&mut env, err),
            };
            if let Err(err) = writer.reconfigure_memory(budget) {
                throw_illegal_state(&mut env, err.to_string());
            }
        }

        #[unsafe(no_mangle)]
        pub extern "system" fn $usage(mut env: JNIEnv, _class: JClass, handle: jlong) -> jobject {
            let Some(writer) = $resolve(&mut env, handle) else {
                return std::ptr::null_mut();
            };
            to_java_usage(&mut env, writer.memory_usage())
        }
    };
}

memory_bindings!(
    crate::db::db_from_handle_or_throw,
    Java_io_cobble_Db_reconfigureMemoryNative,
    Java_io_cobble_Db_memoryUsageNative
);
memory_bindings!(
    crate::single_db::single_db_from_handle_or_throw,
    Java_io_cobble_SingleDb_reconfigureMemoryNative,
    Java_io_cobble_SingleDb_memoryUsageNative
);
memory_bindings!(
    crate::structured::db_from_handle,
    Java_io_cobble_structured_Db_reconfigureMemoryNative,
    Java_io_cobble_structured_Db_memoryUsageNative
);
memory_bindings!(
    crate::structured_single_db::single_db_from_handle,
    Java_io_cobble_structured_SingleDb_reconfigureMemoryNative,
    Java_io_cobble_structured_SingleDb_memoryUsageNative
);
memory_bindings!(
    crate::table::table_handle_from_handle_or_throw,
    Java_io_cobble_table_Table_reconfigureMemoryNative,
    Java_io_cobble_table_Table_memoryUsageNative
);
memory_bindings!(
    crate::table_store::store_from_handle_or_throw,
    Java_io_cobble_table_TableStore_reconfigureMemoryNative,
    Java_io_cobble_table_TableStore_memoryUsageNative
);
