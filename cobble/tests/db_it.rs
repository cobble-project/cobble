use std::collections::{BTreeSet, HashMap};

use bytes::Bytes;
use cobble::paths::bucket_snapshot_manifest_path;
use cobble::test_utils::{
    encode_metadata_payload_for_test, read_metadata_payload_from_path_for_test,
};
use cobble::{
    ColumnFamilyOptions, CompactionPolicyKind, Config, Db, MemtableType, MergeOperator,
    MetricValue, ReadOnlyDbBuilder, ReadOptions, Reader, ReaderConfig, ScanOptions, SingleDb,
    TimeProvider, TimeProviderKind, U64CounterMergeOperator, ValueType, VolumeDescriptor,
    VolumeUsageKind, WriteBatch, load_shard_snapshot_metadata,
};
use serde_json::Value as JsonValue;
use size::Size;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const ASYNC_TEST_TIMEOUT: Duration = Duration::from_secs(10);
const ASYNC_TEST_POLL_INTERVAL: Duration = Duration::from_millis(20);

fn cleanup_test_root(path: &str) {
    let _ = std::fs::remove_dir_all(path);
}

fn wait_for_manifest_in_db(root: &str, db_id: &str, snapshot_id: u64) -> String {
    let full_path = format!(
        "{}/{}",
        root,
        bucket_snapshot_manifest_path(db_id, snapshot_id)
    );
    let deadline = Instant::now() + ASYNC_TEST_TIMEOUT;
    loop {
        let last_error = match read_metadata_payload_from_path_for_test(&full_path) {
            Ok(payload) => match std::str::from_utf8(&payload) {
                Ok(contents) => return contents.to_string(),
                Err(error) => format!("manifest is not valid UTF-8: {error}"),
            },
            Err(error) => error.to_string(),
        };
        if Instant::now() >= deadline {
            panic!(
                "timed out waiting for snapshot manifest at {full_path}; last error: {last_error}"
            );
        }
        std::thread::sleep(ASYNC_TEST_POLL_INTERVAL);
    }
}

fn wait_for_missing(path: &str) {
    for _ in 0..50 {
        if !Path::new(path).exists() {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(!Path::new(path).exists(), "path still exists: {}", path);
}

fn local_snapshot_manifest_ids(root: &str, db_id: &str) -> Vec<u64> {
    let mut ids = std::fs::read_dir(Path::new(root).join(db_id).join("snapshot"))
        .expect("read snapshot directory")
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            entry
                .file_name()
                .to_str()?
                .strip_prefix("SNAPSHOT-")?
                .parse()
                .ok()
        })
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids
}

fn decode_u64_counter(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().expect("u64 counter bytes"))
}

struct TimeAwareMergeOperator;

impl MergeOperator for TimeAwareMergeOperator {
    fn merge(
        &self,
        existing_value: bytes::Bytes,
        value: bytes::Bytes,
        time_provider: Option<&dyn TimeProvider>,
    ) -> cobble::Result<(bytes::Bytes, Option<ValueType>)> {
        let base = if existing_value.is_empty() {
            0
        } else {
            decode_u64_counter(existing_value.as_ref())
        };
        let delta = decode_u64_counter(value.as_ref());
        let now = time_provider.map_or(0, TimeProvider::now_seconds) as u64;
        Ok(((base + delta + now).to_le_bytes().to_vec().into(), None))
    }
}

fn schema_file_path(root: &str, db_id: &str, schema_id: u64) -> String {
    format!("{}/{}/schema/schema-{}", root, db_id, schema_id)
}

type ActiveSnapshotSegment = (String, String, String, u64, u64);

fn active_snapshot_segments_from_manifest(
    manifest_json: &JsonValue,
) -> Option<Vec<ActiveSnapshotSegment>> {
    let segments = manifest_json.get("active_memtable_data")?.as_array()?;
    let mut out = Vec::with_capacity(segments.len());
    for segment in segments {
        let path = segment.get("path")?.as_str()?.to_string();
        let memtable_type = segment.get("memtable_type")?.as_str()?.to_string();
        let memtable_id = segment.get("memtable_id")?.as_str()?.to_string();
        let start_offset = segment.get("start_offset")?.as_u64()?;
        let end_offset = segment.get("end_offset")?.as_u64()?;
        out.push((path, memtable_type, memtable_id, start_offset, end_offset));
    }
    Some(out)
}

fn snapshot_tree_file_paths(manifest_json: &JsonValue) -> Vec<String> {
    let mut paths = Vec::new();
    if let Some(tree_levels) = manifest_json
        .get("tree_levels")
        .and_then(|value| value.as_array())
    {
        for levels in tree_levels {
            for level in levels.as_array().into_iter().flatten() {
                for file in level
                    .get("files")
                    .and_then(|value| value.as_array())
                    .into_iter()
                    .flatten()
                {
                    if let Some(path) = file.get("path").and_then(|value| value.as_str()) {
                        paths.push(path.to_string());
                    }
                }
            }
        }
    }
    if let Some(tree_edits) = manifest_json
        .get("tree_level_edits")
        .and_then(|value| value.as_array())
    {
        for tree_edit in tree_edits {
            for level_edit in tree_edit
                .get("level_edits")
                .and_then(|value| value.as_array())
                .into_iter()
                .flatten()
            {
                for file in level_edit
                    .get("new_files")
                    .and_then(|value| value.as_array())
                    .into_iter()
                    .flatten()
                {
                    if let Some(path) = file.get("path").and_then(|value| value.as_str()) {
                        paths.push(path.to_string());
                    }
                }
            }
        }
    }
    paths
}

fn snapshot_vlog_file_paths(manifest_json: &JsonValue) -> Vec<String> {
    manifest_json
        .get("vlog_files")
        .and_then(|value| value.as_array())
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.get("path").and_then(|value| value.as_str()))
        .map(str::to_string)
        .collect()
}

fn make_snapshot_cf_value(family: &str, round: u8, idx: u8, fill: u8) -> Vec<u8> {
    let mut value = format!("{family}-round-{round:02}-row-{idx:02}").into_bytes();
    if idx.is_multiple_of(2) {
        value.extend(std::iter::repeat_n(fill, 96));
    }
    value
}

fn config_with_data_file_type(config: Config, data_file_type: &str) -> Config {
    let mut json = serde_json::to_value(config).expect("serialize config");
    json["data_file_type"] = JsonValue::String(data_file_type.to_string());
    serde_json::from_value(json).expect("deserialize config with data_file_type")
}

fn snapshot_tree_file_types(manifest_json: &JsonValue) -> Vec<String> {
    let mut kinds = Vec::new();
    if let Some(tree_levels) = manifest_json
        .get("tree_levels")
        .and_then(|value| value.as_array())
    {
        for levels in tree_levels {
            for level in levels.as_array().into_iter().flatten() {
                for file in level
                    .get("files")
                    .and_then(|value| value.as_array())
                    .into_iter()
                    .flatten()
                {
                    if let Some(file_type) = file.get("file_type").and_then(|value| value.as_str())
                    {
                        kinds.push(file_type.to_string());
                    }
                }
            }
        }
    }
    if let Some(tree_edits) = manifest_json
        .get("tree_level_edits")
        .and_then(|value| value.as_array())
    {
        for tree_edit in tree_edits {
            for level_edit in tree_edit
                .get("level_edits")
                .and_then(|value| value.as_array())
                .into_iter()
                .flatten()
            {
                for file in level_edit
                    .get("new_files")
                    .and_then(|value| value.as_array())
                    .into_iter()
                    .flatten()
                {
                    if let Some(file_type) = file.get("file_type").and_then(|value| value.as_str())
                    {
                        kinds.push(file_type.to_string());
                    }
                }
            }
        }
    }
    kinds
}

fn open_db(config: Config) -> Db {
    let total_buckets = config.total_buckets;
    let full_range = 0u16..=u16::try_from(total_buckets - 1).expect("total_buckets must fit u16");
    Db::open(config, std::iter::once(full_range).collect()).unwrap()
}

#[test]
#[serial_test::serial(file)]
fn test_db_put_get_large_dataset() {
    let root = "/tmp/db_it_large_put_get";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_mib(4),
        memtable_buffer_count: 2,
        num_columns: 1,
        l0_file_limit: 2,
        write_stall_limit: None,
        l1_base_bytes: Size::from_mib(16),
        level_size_multiplier: 2,
        max_level: 4,
        compaction_policy: CompactionPolicyKind::RoundRobin,
        block_cache_size: Size::from_const(0),
        base_file_size: Size::from_mib(4),
        log_path: None,
        log_console: true,
        log_level: log::LevelFilter::Debug,
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    let target_bytes = 256 * 1024 * 1024;
    let value_len = 64 * 1024;
    let mut total = 0usize;
    let mut expected: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let mut idx = 0u32;

    while total < target_bytes {
        let key = format!("user:{:08}", idx).into_bytes();
        let value = vec![b'v'; value_len];
        db.put(0, &key, 0, value.clone())
            .expect("Put should succeed");
        expected.insert(key, value);
        total += value_len;
        idx += 1;
    }

    for (key, expected_value) in expected.iter() {
        let value = db.get(0, key).unwrap().expect("Value present");
        let col = value[0].as_ref().unwrap();
        assert_eq!(col.as_ref(), expected_value.as_slice());
    }

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_writebatch_get_large_dataset() {
    let root = "/tmp/db_it_large_writebatch_get";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_mib(4),
        memtable_buffer_count: 2,
        num_columns: 1,
        l0_file_limit: 2,
        write_stall_limit: None,
        l1_base_bytes: Size::from_mib(16),
        level_size_multiplier: 2,
        max_level: 4,
        compaction_policy: CompactionPolicyKind::RoundRobin,
        block_cache_size: Size::from_const(0),
        base_file_size: Size::from_mib(4),
        log_path: None,
        log_console: true,
        log_level: log::LevelFilter::Debug,
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    let target_bytes = 256 * 1024 * 1024;
    let value_len = 64 * 1024;
    let mut total = 0usize;
    let mut expected: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let mut idx = 0u32;

    while total < target_bytes {
        let key = format!("user:{:08}", idx).into_bytes();
        let value = vec![b'v'; value_len];
        let mut batch = WriteBatch::new();
        batch.put(0, &key, 0, value.clone());
        db.write_batch(batch).unwrap();
        expected.insert(key, value);
        total += value_len;
        idx += 1;
    }

    for (key, expected_value) in expected.iter() {
        let value = db.get(0, key).unwrap().expect("value present");
        let col = value[0].as_ref().unwrap();
        assert_eq!(col.as_ref(), expected_value.as_slice());
    }

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_put_get_large_dataset_with_separated_values() {
    let root = "/tmp/db_it_large_put_get_separated";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_mib(4),
        memtable_buffer_count: 2,
        num_columns: 1,
        l0_file_limit: 2,
        write_stall_limit: None,
        l1_base_bytes: Size::from_mib(16),
        level_size_multiplier: 2,
        max_level: 4,
        compaction_policy: CompactionPolicyKind::RoundRobin,
        block_cache_size: Size::from_const(0),
        base_file_size: Size::from_mib(4),
        value_separation_threshold: Some(Size::from_kib(1)),
        log_path: None,
        log_console: true,
        log_level: log::LevelFilter::Debug,
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    let target_bytes = 256 * 1024 * 1024;
    let value_len = 8 * 1024;
    let mut total = 0usize;
    let mut expected: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let mut idx = 0u32;

    while total < target_bytes {
        let key = format!("user:{:08}", idx).into_bytes();
        let value = vec![b's'; value_len];
        db.put(0, &key, 0, value.clone())
            .expect("Put should succeed");
        expected.insert(key, value);
        total += value_len;
        idx += 1;
    }

    for (key, expected_value) in expected.iter() {
        let value = db.get(0, key).unwrap().expect("Value present");
        let col = value[0].as_ref().unwrap();
        assert_eq!(col.as_ref(), expected_value.as_slice());
    }

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_writebatch_get_large_dataset_with_separated_values() {
    let root = "/tmp/db_it_large_writebatch_get_separated";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_mib(4),
        memtable_buffer_count: 2,
        num_columns: 1,
        l0_file_limit: 2,
        write_stall_limit: None,
        l1_base_bytes: Size::from_mib(16),
        level_size_multiplier: 2,
        max_level: 4,
        compaction_policy: CompactionPolicyKind::RoundRobin,
        block_cache_size: Size::from_const(0),
        base_file_size: Size::from_mib(4),
        value_separation_threshold: Some(Size::from_kib(1)),
        log_path: None,
        log_console: true,
        log_level: log::LevelFilter::Debug,
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    let target_bytes = 256 * 1024 * 1024;
    let value_len = 8 * 1024;
    let mut total = 0usize;
    let mut expected: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let mut idx = 0u32;

    while total < target_bytes {
        let key = format!("user:{:08}", idx).into_bytes();
        let value = vec![b's'; value_len];
        let mut batch = WriteBatch::new();
        batch.put(0, &key, 0, value.clone());
        db.write_batch(batch).unwrap();
        expected.insert(key, value);
        total += value_len;
        idx += 1;
    }

    for (key, expected_value) in expected.iter() {
        let value = db.get(0, key).unwrap().expect("value present");
        let col = value[0].as_ref().unwrap();
        assert_eq!(col.as_ref(), expected_value.as_slice());
    }

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_counter_merge_large_dataset_with_compaction_and_file_read() {
    let root = "/tmp/db_it_counter_merge_compaction";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_kib(8),
        memtable_buffer_count: 2,
        num_columns: 1,
        l0_file_limit: 2,
        write_stall_limit: None,
        l1_base_bytes: Size::from_kib(64),
        level_size_multiplier: 2,
        max_level: 4,
        compaction_policy: CompactionPolicyKind::RoundRobin,
        block_cache_size: Size::from_const(0),
        base_file_size: Size::from_kib(32),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);
    let mut schema = db.update_schema();
    schema
        .set_column_operator(None, 0, Arc::new(U64CounterMergeOperator))
        .unwrap();
    let _ = schema.commit();

    let key_count = 2_000u32;
    let mut expected = HashMap::new();
    for i in 0..key_count {
        let key = format!("counter:{:05}", i).into_bytes();
        let base = (i % 7 + 1) as u64;
        db.put(0, &key, 0, base.to_le_bytes()).unwrap();
        let mut sum = base;
        for delta in 1..=4u64 {
            db.merge(0, &key, 0, delta.to_le_bytes()).unwrap();
            sum += delta;
        }
        expected.insert(key, sum);
    }

    let db_id = db.id().to_string();

    let mut compaction_happened = false;
    for _ in 0..200 {
        let metrics = db.metrics();
        compaction_happened = metrics.iter().any(|sample| {
            sample.name == "compaction_write_bytes_total"
                && sample
                    .labels
                    .iter()
                    .any(|(key, value)| key == "db_id" && value == &db_id)
                && matches!(sample.value, MetricValue::Counter(v) if v > 0)
        });
        if compaction_happened {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(
        compaction_happened,
        "expected compaction_write_bytes_total > 0"
    );

    for i in 0..200u32 {
        let key = format!("counter:{:05}", i).into_bytes();
        db.merge(0, &key, 0, 10u64.to_le_bytes()).unwrap();
        *expected.get_mut(&key).unwrap() += 10;
    }

    for (key, expected_sum) in expected {
        let value = db.get(0, &key).unwrap().expect("value present");
        let bytes = value[0].as_ref().unwrap();
        let actual = u64::from_le_bytes(bytes.as_ref().try_into().unwrap());
        assert_eq!(actual, expected_sum);
    }
    db.close().unwrap();

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_schema_persisted_and_restored_across_open_modes() {
    let root = "/tmp/db_schema_persistence";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_kib(8),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    let mut schema = db.update_schema();
    schema
        .set_column_operator(None, 0, Arc::new(U64CounterMergeOperator))
        .unwrap();
    let _ = schema.commit();

    db.put(0, b"counter", 0, 3u64.to_le_bytes()).unwrap();
    db.merge(0, b"counter", 0, 4u64.to_le_bytes()).unwrap();

    let snapshot_id = db.snapshot().unwrap();
    let manifest = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    let manifest_json: JsonValue = serde_json::from_str(&manifest).unwrap();
    let schema_id = manifest_json
        .get("latest_schema_id")
        .and_then(|value| value.as_u64())
        .expect("manifest latest_schema_id");
    let schema_path = format!("{}/{}/schema/schema-{}", root, db.id(), schema_id);
    assert!(Path::new(&schema_path).exists(), "missing schema file");
    db.close().unwrap();

    let db_id = db.id().to_string();
    let expected = 7u64;
    let read_counter = |value: Option<Vec<Option<bytes::Bytes>>>| -> u64 {
        let value = value.expect("value present");
        let bytes = value[0].as_ref().expect("column value");
        u64::from_le_bytes(bytes.as_ref().try_into().unwrap())
    };

    let read_only = Db::open_read_only(config.clone(), snapshot_id, db_id.clone()).unwrap();
    assert_eq!(
        read_counter(read_only.get(0, b"counter").unwrap()),
        expected
    );

    let from_snapshot =
        Db::resume_from_snapshot(config.clone(), snapshot_id, db_id.clone()).unwrap();
    assert_eq!(
        read_counter(from_snapshot.get(0, b"counter").unwrap()),
        expected
    );
    from_snapshot.close().unwrap();

    let resumed = Db::resume(config, db_id).unwrap();
    assert_eq!(read_counter(resumed.get(0, b"counter").unwrap()), expected);
    resumed.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_get_filters_columns() {
    let root = "/tmp/db_it_get_filter_columns";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_kib(4),
        memtable_buffer_count: 2,
        num_columns: 3,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    for i in 0..1000 {
        let key = format!("key{:04}", i).into_bytes();
        db.put(0, &key, 0, format!("v1:{:04}", i).into_bytes())
            .expect("Put should succeed");
        db.put(0, &key, 1, format!("v2:{:04}", i).into_bytes())
            .expect("Put should succeed");
        db.put(0, &key, 2, format!("v3:{:04}", i).into_bytes())
            .expect("Put should succeed");
    }

    let options = ReadOptions::for_columns(vec![2, 0]);
    for i in 0..1000 {
        let key = format!("key{:04}", i).into_bytes();
        let value = db
            .get_with_options(0, &key, &options)
            .unwrap()
            .expect("Value should present");
        assert_eq!(value.len(), 2);
        assert_eq!(
            value[0].as_ref().unwrap().as_ref(),
            format!("v3:{:04}", i).into_bytes()
        );
        assert_eq!(
            value[1].as_ref().unwrap().as_ref(),
            format!("v1:{:04}", i).into_bytes()
        );
    }

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_delete_with_large_values() {
    let root = "/tmp/db_it_delete_large_values";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_kib(4),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);
    let payload = vec![b'd'; 64];

    db.put(0, b"key", 0, payload.clone()).unwrap();
    for i in 0..200 {
        let key = format!("fill{:02}", i);
        db.put(0, key.as_bytes(), 0, payload.clone()).unwrap();
    }
    db.delete(0, b"key", 0).unwrap();
    for i in 200..400 {
        let key = format!("fill{:03}", i);
        db.put(0, key.as_bytes(), 0, payload.clone()).unwrap();
    }

    assert!(db.get(0, b"key").unwrap().is_none());
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_merge_after_delete_preserves_barrier_across_flush() {
    for memtable_type in [
        MemtableType::Skiplist,
        MemtableType::Hash,
        MemtableType::Vec,
    ] {
        let root = tempfile::tempdir().unwrap();
        let root_path = root.path().to_str().unwrap();
        let config = Config {
            volumes: VolumeDescriptor::single_volume(format!("file://{root_path}")),
            memtable_type,
            active_memtable_incremental_snapshot_ratio: 0.0,
            num_columns: 1,
            ..Config::default()
        };
        let db = open_db(config.clone());
        db.put(0, b"key", 0, b"old,".as_slice()).unwrap();
        let old_snapshot = db.snapshot().unwrap();
        wait_for_manifest_in_db(root_path, db.id(), old_snapshot);

        db.delete(0, b"key", 0).unwrap();
        db.merge(0, b"key", 0, b"new,".as_slice()).unwrap();
        let assert_new = |value: Option<Vec<Option<bytes::Bytes>>>| {
            assert_eq!(value.unwrap()[0].as_deref(), Some(b"new,".as_slice()));
        };
        assert_new(db.get(0, b"key").unwrap());

        let snapshot = db.snapshot().unwrap();
        wait_for_manifest_in_db(root_path, db.id(), snapshot);
        assert_new(db.get(0, b"key").unwrap());
        let restored = Db::open_read_only(config.clone(), snapshot, db.id().to_string()).unwrap();
        assert_new(restored.get(0, b"key").unwrap());
        let old = Db::open_read_only(config, old_snapshot, db.id().to_string()).unwrap();
        assert_eq!(
            old.get(0, b"key").unwrap().unwrap()[0].as_deref(),
            Some(b"old,".as_slice())
        );
        db.close().unwrap();
    }
}

#[test]
#[serial_test::serial(file)]
fn test_db_merge_with_large_values() {
    let root = "/tmp/db_it_merge_large_values";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_kib(4),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);
    let base = vec![b'a'; 64];
    let suffix = vec![b'b'; 32];

    db.put(0, b"key", 0, base.clone()).unwrap();
    for i in 0..200 {
        let key = format!("fill{:02}", i);
        db.put(0, key.as_bytes(), 0, base.clone()).unwrap();
    }
    db.merge(0, b"key", 0, suffix.clone()).unwrap();
    for i in 200..400 {
        let key = format!("fill{:03}", i);
        db.put(0, key.as_bytes(), 0, base.clone()).unwrap();
    }

    let value = db.get(0, b"key").unwrap().expect("value present");
    let mut expected = base;
    expected.extend_from_slice(&suffix);
    assert_eq!(value[0].as_ref().unwrap().as_ref(), expected.as_slice());
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_ttl_put_get_with_manual_time() {
    let root = "/tmp/db_it_ttl_manual";
    cleanup_test_root(root);

    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_mib(4),
        memtable_buffer_count: 2,
        num_columns: 1,
        l0_file_limit: 2,
        write_stall_limit: None,
        l1_base_bytes: Size::from_mib(16),
        level_size_multiplier: 2,
        max_level: 4,
        compaction_policy: CompactionPolicyKind::RoundRobin,
        block_cache_size: Size::from_const(0),
        base_file_size: Size::from_mib(4),
        ttl_enabled: true,
        default_ttl_seconds: None,
        time_provider: TimeProviderKind::Manual,
        log_path: None,
        log_console: false,
        log_level: log::LevelFilter::Info,
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    // Put with explicit TTL of 10 seconds
    let mut batch = WriteBatch::new();
    batch.put_with_options(0, b"key", 0, b"value", &cobble::WriteOptions::with_ttl(10));
    db.write_batch(batch).unwrap();

    // At t=1000, value should be visible
    let v = db.get(0, b"key").unwrap().unwrap();
    assert_eq!(v[0].as_ref().unwrap().as_ref(), b"value");

    // Advance time past expiry
    db.set_time(1_011);
    assert!(db.get(0, b"key").unwrap().is_none());

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_snapshot_manifest_captures_manual_time() {
    let root = "/tmp/db_it_snapshot_timestamp";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_mib(1),
        memtable_buffer_count: 2,
        num_columns: 1,
        time_provider: TimeProviderKind::Manual,
        block_cache_size: Size::from_const(0),
        ..Config::default()
    };
    let db = open_db(config);
    db.set_time(1_234);
    db.put(0, b"key", 0, b"value").unwrap();

    let snapshot_id = db.snapshot().unwrap();
    let manifest: JsonValue =
        serde_json::from_str(&wait_for_manifest_in_db(root, db.id(), snapshot_id)).unwrap();
    assert_eq!(
        manifest
            .get("timestamp_seconds")
            .and_then(JsonValue::as_u64),
        Some(1_234)
    );
    assert_eq!(
        db.shard_snapshot_metadata(snapshot_id)
            .unwrap()
            .timestamp_seconds,
        1_234
    );

    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_ttl_default_ttl_with_manual_time() {
    let root = "/tmp/db_it_ttl_default";
    cleanup_test_root(root);

    let config = Config {
        memtable_capacity: Size::from_mib(4),
        memtable_buffer_count: 2,
        num_columns: 1,
        l0_file_limit: 2,
        write_stall_limit: None,
        l1_base_bytes: Size::from_mib(16),
        level_size_multiplier: 2,
        max_level: 4,
        compaction_policy: CompactionPolicyKind::RoundRobin,
        block_cache_size: Size::from_const(0),
        base_file_size: Size::from_mib(4),
        ttl_enabled: true,
        default_ttl_seconds: Some(5),
        time_provider: cobble::TimeProviderKind::Manual,
        log_path: None,
        log_console: false,
        log_level: log::LevelFilter::Info,
        sst_bloom_filter_enabled: true,
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        ..Config::default()
    };
    let db = open_db(config);

    // Put without explicit TTL uses default (5s)
    let mut batch = WriteBatch::new();
    batch.put(0, b"foo", 0, b"bar");
    db.write_batch(batch).unwrap();

    // Before expiry
    assert!(db.get(0, b"foo").unwrap().is_some());

    // Move to expiry boundary
    db.set_time(5_005);
    assert!(db.get(0, b"foo").unwrap().is_none());

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_ttl_is_ignored_when_column_family_ttl_disabled() {
    let root = "/tmp/db_it_ttl_cf_disabled";
    cleanup_test_root(root);

    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_mib(4),
        memtable_buffer_count: 2,
        num_columns: 1,
        l0_file_limit: 2,
        write_stall_limit: None,
        l1_base_bytes: Size::from_mib(16),
        level_size_multiplier: 2,
        max_level: 4,
        compaction_policy: CompactionPolicyKind::RoundRobin,
        block_cache_size: Size::from_const(0),
        base_file_size: Size::from_mib(4),
        ttl_enabled: true,
        default_ttl_seconds: None,
        time_provider: TimeProviderKind::Manual,
        log_path: None,
        log_console: false,
        log_level: log::LevelFilter::Info,
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    let mut schema = db.update_schema();
    schema
        .set_column_family_options(
            None,
            ColumnFamilyOptions {
                value_has_ttl: false,
                ..ColumnFamilyOptions::default()
            },
        )
        .unwrap();
    schema.commit();

    let options = cobble::WriteOptions::with_ttl(10);
    db.put_with_options(0, b"key", 0, b"value", &options)
        .unwrap();

    db.set_time(1_011);
    let v = db.get(0, b"key").unwrap().unwrap();
    assert_eq!(v[0].as_ref().unwrap().as_ref(), b"value");

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_merge_keeps_old_ttl_behavior_when_family_ttl_disabled() {
    let root = "/tmp/db_it_ttl_merge_disable_family";
    cleanup_test_root(root);

    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_mib(4),
        memtable_buffer_count: 2,
        num_columns: 1,
        ttl_enabled: true,
        default_ttl_seconds: None,
        time_provider: TimeProviderKind::Manual,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);
    db.set_time(1_000);

    let mut schema = db.update_schema();
    schema
        .set_column_operator(None, 0, Arc::new(U64CounterMergeOperator))
        .unwrap();
    schema.commit();

    db.put_with_options(
        0,
        b"counter",
        0,
        10u64.to_le_bytes(),
        &cobble::WriteOptions::with_ttl(5),
    )
    .unwrap();

    let mut schema = db.update_schema();
    schema
        .set_column_family_options(
            None,
            ColumnFamilyOptions {
                value_has_ttl: false,
                ..ColumnFamilyOptions::default()
            },
        )
        .unwrap();
    schema.commit();

    db.merge_with_options(
        0,
        b"counter",
        0,
        4u64.to_le_bytes(),
        &cobble::WriteOptions::with_ttl(100),
    )
    .unwrap();
    db.snapshot().unwrap();

    let before_expire = db.get(0, b"counter").unwrap().expect("value before expiry");
    assert_eq!(
        decode_u64_counter(before_expire[0].as_ref().unwrap().as_ref()),
        14
    );

    db.set_time(1_006);
    let after_old_expire = db
        .get(0, b"counter")
        .unwrap()
        .expect("new merge value should still exist");
    assert_eq!(
        decode_u64_counter(after_old_expire[0].as_ref().unwrap().as_ref()),
        4
    );

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_merge_respects_ttl_after_family_ttl_reenabled() {
    let root = "/tmp/db_it_ttl_merge_reenable_family";
    cleanup_test_root(root);

    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_mib(4),
        memtable_buffer_count: 2,
        num_columns: 1,
        ttl_enabled: true,
        default_ttl_seconds: None,
        time_provider: TimeProviderKind::Manual,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);
    db.set_time(2_000);

    let mut schema = db.update_schema();
    schema
        .set_column_operator(None, 0, Arc::new(U64CounterMergeOperator))
        .unwrap();
    schema
        .set_column_family_options(
            None,
            ColumnFamilyOptions {
                value_has_ttl: false,
                ..ColumnFamilyOptions::default()
            },
        )
        .unwrap();
    schema.commit();

    db.put_with_options(
        0,
        b"counter",
        0,
        10u64.to_le_bytes(),
        &cobble::WriteOptions::with_ttl(5),
    )
    .unwrap();

    let mut schema = db.update_schema();
    schema
        .set_column_family_options(
            None,
            ColumnFamilyOptions {
                value_has_ttl: true,
                ..ColumnFamilyOptions::default()
            },
        )
        .unwrap();
    schema.commit();

    db.merge_with_options(
        0,
        b"counter",
        0,
        4u64.to_le_bytes(),
        &cobble::WriteOptions::with_ttl(3),
    )
    .unwrap();
    db.snapshot().unwrap();

    let before_new_expire = db.get(0, b"counter").unwrap().expect("value before expiry");
    assert_eq!(
        decode_u64_counter(before_new_expire[0].as_ref().unwrap().as_ref()),
        14
    );

    db.set_time(2_004);
    let after_new_expire = db
        .get(0, b"counter")
        .unwrap()
        .expect("old value without ttl should remain");
    assert_eq!(
        decode_u64_counter(after_new_expire[0].as_ref().unwrap().as_ref()),
        10
    );

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_merge_operator_still_receives_time_provider_when_family_ttl_disabled() {
    let root = "/tmp/db_it_ttl_merge_time_provider";
    cleanup_test_root(root);

    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_mib(4),
        memtable_buffer_count: 2,
        num_columns: 1,
        ttl_enabled: true,
        default_ttl_seconds: None,
        time_provider: TimeProviderKind::Manual,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);
    db.set_time(7);

    let mut schema = db.update_schema();
    schema
        .set_column_operator(None, 0, Arc::new(TimeAwareMergeOperator))
        .unwrap();
    schema
        .set_column_family_options(
            None,
            ColumnFamilyOptions {
                value_has_ttl: false,
                ..ColumnFamilyOptions::default()
            },
        )
        .unwrap();
    schema.commit();

    db.put(0, b"counter", 0, 10u64.to_le_bytes()).unwrap();
    db.merge_with_options(
        0,
        b"counter",
        0,
        5u64.to_le_bytes(),
        &cobble::WriteOptions::with_ttl(30),
    )
    .unwrap();

    let value = db.get(0, b"counter").unwrap().expect("value present");
    assert_eq!(decode_u64_counter(value[0].as_ref().unwrap().as_ref()), 22);

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_creates_manifest() {
    let root = "/tmp/db_snapshot_manifest";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        total_buckets: 8,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"v1");
    db.write_batch(batch).unwrap();

    let snapshot_id = db.snapshot().unwrap();
    let manifest = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    assert!(manifest.contains("\"id\":"));
    assert!(manifest.contains("\"tree_levels\""));
    assert!(manifest.contains("\"lsm_tree_bucket_ranges\""));
    assert!(manifest.contains("\"path\":\""));

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_single_db_snapshot_updates_global_manifest() {
    let root = "/tmp/single_db_snapshot";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        total_buckets: 8,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = SingleDb::open(config.clone()).unwrap();

    db.put(0, b"k1", 0, b"v1").unwrap();
    db.put(0, b"k2", 0, b"v2").unwrap();
    db.put(0, b"x1", 0, b"vx").unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let global_id = db
        .snapshot_with_callback(move |result| {
            let _ = tx.send(result);
        })
        .unwrap();
    let manifest = rx
        .recv()
        .expect("snapshot callback dropped")
        .expect("snapshot materialized");
    assert_eq!(global_id, manifest.id);

    let mut proxy = Reader::open_current(ReaderConfig::from_config(&config)).unwrap();
    let value = proxy.get(0, b"k1").unwrap().expect("value present");
    let col = value[0].as_ref().unwrap();
    assert_eq!(col.as_ref(), b"v1");
    let iter = proxy.scan(0, b"k1".as_slice()..b"kz".as_slice()).unwrap();
    let mut rows = Vec::new();
    for row in iter {
        rows.push(row.unwrap());
    }
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0.as_ref(), b"k1");
    assert_eq!(rows[0].1[0].as_ref().unwrap().as_ref(), b"v1");
    assert_eq!(rows[1].0.as_ref(), b"k2");
    assert_eq!(rows[1].1[0].as_ref().unwrap().as_ref(), b"v2");
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_single_db_close_waits_snapshot_global_materialization() {
    let root = "/tmp/single_db_close_waits_snapshot";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        total_buckets: 8,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = SingleDb::open(config.clone()).unwrap();
    db.put(0, b"k1", 0, b"v1").unwrap();
    let _global_snapshot_id = db.snapshot().unwrap();
    db.close().unwrap();

    let mut proxy = Reader::open_current(ReaderConfig::from_config(&config)).unwrap();
    let value = proxy.get(0, b"k1").unwrap().expect("value present");
    assert_eq!(value[0].as_ref().unwrap().as_ref(), b"v1");
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_resume_from_snapshot_ignores_config_num_columns_after_initialization() {
    let root = "/tmp/db_resume_from_snapshot_ignore_num_columns";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        num_columns: 2,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    let db_id = db.id().to_string();
    db.put(0, b"k1", 0, b"v1").unwrap();
    db.put(0, b"k1", 1, b"v2").unwrap();
    let snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    db.close().unwrap();

    let reopen_config = Config {
        num_columns: 1,
        ..config.clone()
    };
    let reopened = Db::resume_from_snapshot(reopen_config, snapshot_id, db_id).unwrap();
    let value = reopened.get(0, b"k1").unwrap().expect("value present");
    assert_eq!(value.len(), 2);
    assert_eq!(value[0].as_deref(), Some(&b"v1"[..]));
    assert_eq!(value[1].as_deref(), Some(&b"v2"[..]));

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_read_only_ignores_config_num_columns_after_initialization() {
    let root = "/tmp/db_snapshot_readonly_ignore_num_columns";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        num_columns: 2,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    db.put(0, b"k1", 0, b"v1").unwrap();
    db.put(0, b"k1", 1, b"v2").unwrap();

    let snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    db.close().unwrap();

    let read_only_config = Config {
        num_columns: 1,
        ..config.clone()
    };
    let ro = Db::open_read_only(read_only_config, snapshot_id, db.id()).unwrap();
    let value = ro.get(0, b"k1").unwrap().expect("value present");
    assert_eq!(value.len(), 2);
    assert_eq!(value[0].as_deref(), Some(&b"v1"[..]));
    assert_eq!(value[1].as_deref(), Some(&b"v2"[..]));

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_read_only_with_column_family() {
    let root = "/tmp/db_snapshot_readonly_cf";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(2048),
        memtable_buffer_count: 2,
        num_columns: 1,
        value_separation_threshold: Some(Size::from_const(16)),
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());

    let mut schema = db.update_schema();
    schema
        .add_column(0, None, None, Some("metrics".to_string()))
        .unwrap();
    schema
        .add_column(0, None, None, Some("blobs".to_string()))
        .unwrap();
    let _schema = schema.commit();

    let mut expected_default = HashMap::new();
    let mut expected_metrics = HashMap::new();
    let mut expected_blobs = HashMap::new();
    let mut manifest_chain = Vec::new();
    let mut latest_snapshot_id = 0;
    for round in 0..3u8 {
        let mut batch = WriteBatch::new();
        for idx in 0..6u8 {
            let key = format!("r{round:02}:k{idx:02}").into_bytes();
            let default_value = make_snapshot_cf_value("default", round, idx, b'd');
            let metrics_value = make_snapshot_cf_value("metrics", round, idx, b'm');
            let blobs_value = make_snapshot_cf_value("blobs", round, idx, b'b');
            batch.put(0, &key, 0, &default_value);
            batch.put_with_options(
                0,
                &key,
                0,
                &metrics_value,
                &cobble::WriteOptions::with_column_family("metrics"),
            );
            batch.put_with_options(
                0,
                &key,
                0,
                &blobs_value,
                &cobble::WriteOptions::with_column_family("blobs"),
            );
            expected_default.insert(key.clone(), default_value);
            expected_metrics.insert(key.clone(), metrics_value);
            expected_blobs.insert(key, blobs_value);
        }
        db.write_batch(batch).unwrap();

        latest_snapshot_id = db.snapshot().unwrap();
        let manifest = wait_for_manifest_in_db(root, db.id(), latest_snapshot_id);
        let manifest_json = serde_json::from_str::<JsonValue>(&manifest).expect("manifest json");
        assert!(snapshot_tree_file_paths(&manifest_json).len() >= 3);
        manifest_chain.push(manifest_json);
    }
    db.close().unwrap();

    let total_tree_files: usize = manifest_chain
        .iter()
        .map(snapshot_tree_file_paths)
        .map(|paths| paths.len())
        .sum();
    assert!(total_tree_files >= 9);
    let final_manifest = manifest_chain.last().expect("final manifest");
    assert!(snapshot_vlog_file_paths(final_manifest).len() >= 3);

    let ro = Db::open_read_only(config, latest_snapshot_id, db.id()).unwrap();
    let metrics_large = make_snapshot_cf_value("metrics", 2, 4, b'm');
    let metrics_value = ro
        .get_with_options(
            0,
            b"r02:k04",
            &ReadOptions::for_column_in_family("metrics", 0),
        )
        .unwrap()
        .expect("value present");
    assert_eq!(metrics_value.len(), 1);
    assert_eq!(metrics_value[0].as_deref(), Some(metrics_large.as_slice()));

    let blobs_large = make_snapshot_cf_value("blobs", 1, 2, b'b');
    let blobs_value = ro
        .get_with_options(
            0,
            b"r01:k02",
            &ReadOptions::for_column_in_family("blobs", 0),
        )
        .unwrap()
        .expect("value present");
    assert_eq!(blobs_value.len(), 1);
    assert_eq!(blobs_value[0].as_deref(), Some(blobs_large.as_slice()));

    let scan_range = b"r".as_slice()..b"s".as_slice();
    let default_rows: Vec<_> = ro
        .scan(0, scan_range.clone())
        .unwrap()
        .map(|row| row.unwrap())
        .collect();
    assert_eq!(default_rows.len(), expected_default.len());
    for (key, value) in default_rows {
        assert_eq!(
            value[0].as_deref(),
            Some(
                expected_default
                    .get(key.as_ref())
                    .expect("default expected value")
                    .as_slice()
            )
        );
    }

    let metrics_rows: Vec<_> = ro
        .scan_with_options(
            0,
            scan_range.clone(),
            &ScanOptions::for_column(0).with_column_family("metrics"),
        )
        .unwrap()
        .map(|row| row.unwrap())
        .collect();
    assert_eq!(metrics_rows.len(), expected_metrics.len());
    for (key, value) in metrics_rows {
        assert_eq!(
            value[0].as_deref(),
            Some(
                expected_metrics
                    .get(key.as_ref())
                    .expect("metrics expected value")
                    .as_slice()
            )
        );
    }

    let blobs_rows: Vec<_> = ro
        .scan_with_options(
            0,
            scan_range,
            &ScanOptions::for_column(0).with_column_family("blobs"),
        )
        .unwrap()
        .map(|row| row.unwrap())
        .collect();
    assert_eq!(blobs_rows.len(), expected_blobs.len());
    for (key, value) in blobs_rows {
        assert_eq!(
            value[0].as_deref(),
            Some(
                expected_blobs
                    .get(key.as_ref())
                    .expect("blobs expected value")
                    .as_slice()
            )
        );
    }

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_read_only_get_with_vec_memtable() {
    let root = "/tmp/db_snapshot_readonly_vec_memtable";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(256),
        memtable_buffer_count: 2,
        memtable_type: MemtableType::Vec,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    let mut expected = HashMap::new();
    for i in 0..128u32 {
        let key = format!("k{:04}", i).into_bytes();
        let value = format!("value-{:04}", i).into_bytes();
        db.put(0, &key, 0, value.clone()).unwrap();
        expected.insert(key, value);
    }

    let snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    db.close().unwrap();

    let ro = Db::open_read_only(config, snapshot_id, db.id()).unwrap();
    for (key, expected_value) in expected.iter() {
        let value = ro.get(0, key).unwrap().expect("value present");
        let col = value[0].as_ref().unwrap();
        assert_eq!(col.as_ref(), expected_value.as_slice());
    }
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_read_only_get_with_vec_memtable_separated_values() {
    let root = "/tmp/db_snapshot_readonly_vec_memtable_separated";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(256),
        memtable_buffer_count: 2,
        memtable_type: MemtableType::Vec,
        num_columns: 1,
        value_separation_threshold: Some(Size::from_const(8)),
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    let mut expected = HashMap::new();
    for i in 0..64u32 {
        let key = format!("k{:04}", i).into_bytes();
        let value = vec![b'a' + (i % 26) as u8; 96];
        db.put(0, &key, 0, value.clone()).unwrap();
        expected.insert(key, value);
    }

    let snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    db.close().unwrap();

    let ro = Db::open_read_only(config, snapshot_id, db.id()).unwrap();
    for (key, expected_value) in expected.iter() {
        let value = ro.get(0, key).unwrap().expect("value present");
        let col = value[0].as_ref().unwrap();
        assert_eq!(col.as_ref(), expected_value.as_slice());
    }
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_read_only_get_with_skiplist_memtable() {
    let root = "/tmp/db_snapshot_readonly_skiplist_memtable";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(256),
        memtable_buffer_count: 2,
        memtable_type: MemtableType::Skiplist,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    let mut expected = HashMap::new();
    for i in 0..128u32 {
        let key = format!("k{:04}", i).into_bytes();
        let value = format!("value-{:04}", i).into_bytes();
        db.put(0, &key, 0, value.clone()).unwrap();
        expected.insert(key, value);
    }

    let snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    db.close().unwrap();

    let ro = Db::open_read_only(config, snapshot_id, db.id()).unwrap();
    for (key, expected_value) in expected.iter() {
        let value = ro.get(0, key).unwrap().expect("value present");
        let col = value[0].as_ref().unwrap();
        assert_eq!(col.as_ref(), expected_value.as_slice());
    }
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_read_only_get_with_skiplist_memtable_separated_values() {
    let root = "/tmp/db_snapshot_readonly_skiplist_memtable_separated";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(256),
        memtable_buffer_count: 2,
        memtable_type: MemtableType::Skiplist,
        num_columns: 1,
        value_separation_threshold: Some(Size::from_const(8)),
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    let mut expected = HashMap::new();
    for i in 0..64u32 {
        let key = format!("k{:04}", i).into_bytes();
        let value = vec![b'a' + (i % 26) as u8; 96];
        db.put(0, &key, 0, value.clone()).unwrap();
        expected.insert(key, value);
    }

    let snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    db.close().unwrap();

    let ro = Db::open_read_only(config, snapshot_id, db.id()).unwrap();
    for (key, expected_value) in expected.iter() {
        let value = ro.get(0, key).unwrap().expect("value present");
        let col = value[0].as_ref().unwrap();
        assert_eq!(col.as_ref(), expected_value.as_slice());
    }
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_read_only_get() {
    let root = "/tmp/db_snapshot_readonly";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"v1");
    db.write_batch(batch).unwrap();

    let snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    db.close().unwrap();

    let ro = Db::open_read_only(config, snapshot_id, db.id()).unwrap();
    let value = ro.get(0, b"k1").unwrap().expect("value present");
    let col = value[0].as_ref().unwrap();
    assert_eq!(col.as_ref(), b"v1");

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_read_only_get_with_separated_value() {
    let root = "/tmp/db_snapshot_readonly_separated";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        value_separation_threshold: Some(Size::from_const(8)),
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    let large = b"value-larger-than-threshold";

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, large);
    db.write_batch(batch).unwrap();

    let snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    db.close().unwrap();

    let ro = Db::open_read_only(config, snapshot_id, db.id()).unwrap();
    let value = ro.get(0, b"k1").unwrap().expect("value present");
    let col = value[0].as_ref().unwrap();
    assert_eq!(col.as_ref(), large);

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_read_only_scan_with_separated_value() {
    let root = "/tmp/db_snapshot_readonly_scan_separated";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        value_separation_threshold: Some(Size::from_const(8)),
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    let huge = vec![b'h'; 128];
    db.put(0, b"aa", 0, b"ignore-left").unwrap();
    db.put(0, b"k1", 0, b"v1").unwrap();
    db.put(0, b"k2", 0, huge.clone()).unwrap();
    db.put(0, b"z1", 0, b"ignore-right").unwrap();

    let snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    db.close().unwrap();

    let ro = Db::open_read_only(config, snapshot_id, db.id()).unwrap();
    let iter = ro.scan(0, b"k1".as_slice()..b"kz".as_slice()).unwrap();
    let mut rows = Vec::new();
    for row in iter {
        rows.push(row.unwrap());
    }
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0.as_ref(), b"k1");
    assert_eq!(rows[0].1[0].as_ref().unwrap().as_ref(), b"v1");
    assert_eq!(rows[1].0.as_ref(), b"k2");
    assert_eq!(rows[1].1[0].as_ref().unwrap().as_ref(), huge.as_slice());

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_incremental_snapshot_restore() {
    let root = "/tmp/db_snapshot_incremental_restore";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    db.put(0, b"k1", 0, b"v1").unwrap();
    let base_snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), base_snapshot_id);

    db.put(0, b"k2", 0, b"v2").unwrap();
    let incremental_snapshot_id = db.snapshot().unwrap();
    let incremental_manifest = wait_for_manifest_in_db(root, db.id(), incremental_snapshot_id);
    let manifest_json: JsonValue = serde_json::from_str(&incremental_manifest).unwrap();
    assert_eq!(
        manifest_json
            .get("base_snapshot_id")
            .and_then(|value| value.as_u64()),
        Some(base_snapshot_id)
    );
    assert!(manifest_json.get("vlog_files").is_some());
    let captured_metadata = db.shard_snapshot_metadata(incremental_snapshot_id).unwrap();
    db.close().unwrap();

    let ro =
        Db::open_read_only(config.clone(), incremental_snapshot_id, db.id().to_string()).unwrap();
    let value1 = ro.get(0, b"k1").unwrap().expect("k1 value present");
    assert_eq!(value1[0].as_ref().unwrap().as_ref(), b"v1");
    let value2 = ro.get(0, b"k2").unwrap().expect("k2 value present");
    assert_eq!(value2[0].as_ref().unwrap().as_ref(), b"v2");

    let writable =
        Db::resume_from_snapshot(config.clone(), incremental_snapshot_id, db.id()).unwrap();
    let value1 = writable.get(0, b"k1").unwrap().expect("k1 value present");
    assert_eq!(value1[0].as_ref().unwrap().as_ref(), b"v1");
    let value2 = writable.get(0, b"k2").unwrap().expect("k2 value present");
    assert_eq!(value2[0].as_ref().unwrap().as_ref(), b"v2");
    drop(ro);
    drop(writable);

    let source_manifest_path = Path::new(root).join(bucket_snapshot_manifest_path(
        db.id(),
        incremental_snapshot_id,
    ));
    let expected_metadata = load_shard_snapshot_metadata(
        &config,
        db.id(),
        source_manifest_path.to_string_lossy().as_ref(),
    )
    .unwrap();
    let mut expected_captured = captured_metadata;
    expected_captured.manifest_path = source_manifest_path.to_string_lossy().into_owned();
    assert_eq!(expected_metadata, expected_captured);
    let metadata_copy = tempfile::Builder::new()
        .prefix("snapshot metadata space ")
        .tempdir()
        .unwrap();
    let copied_manifest_path = metadata_copy
        .path()
        .join("snapshot")
        .join(format!("SNAPSHOT-{incremental_snapshot_id}"));
    let copied_schema_path = metadata_copy
        .path()
        .join("schema")
        .join(format!("schema-{}", expected_metadata.schema_id));
    std::fs::create_dir_all(copied_manifest_path.parent().unwrap()).unwrap();
    std::fs::create_dir_all(copied_schema_path.parent().unwrap()).unwrap();
    std::fs::copy(&source_manifest_path, &copied_manifest_path).unwrap();
    std::fs::copy(
        schema_file_path(root, db.id(), expected_metadata.schema_id),
        &copied_schema_path,
    )
    .unwrap();
    let mut schema_json: JsonValue = serde_json::from_slice(
        &read_metadata_payload_from_path_for_test(&copied_schema_path).unwrap(),
    )
    .unwrap();
    schema_json["column_families"][0]["merge_operator_ids"][0] =
        JsonValue::String("unregistered-merge-operator".into());
    std::fs::write(
        &copied_schema_path,
        encode_metadata_payload_for_test(&serde_json::to_vec(&schema_json).unwrap()),
    )
    .unwrap();
    let absolute_manifest_path = copied_manifest_path.to_string_lossy().into_owned();
    let file_url_manifest_path = url::Url::from_file_path(&copied_manifest_path)
        .unwrap()
        .to_string();
    let metadata_only_config = Config {
        volumes: vec![
            VolumeDescriptor::new(
                format!("file://{}", metadata_copy.path().display()),
                vec![VolumeUsageKind::Meta],
            ),
            VolumeDescriptor::new(
                format!("file://{}/missing-sst", metadata_copy.path().display()),
                vec![VolumeUsageKind::PrimaryDataPriorityHigh],
            ),
        ],
        ..Config::default()
    };
    let mut expected_absolute = expected_metadata.clone();
    expected_absolute.manifest_path = absolute_manifest_path.clone();
    assert_eq!(
        load_shard_snapshot_metadata(&metadata_only_config, db.id(), &absolute_manifest_path)
            .unwrap(),
        expected_absolute
    );
    let mut expected_file_url = expected_metadata;
    expected_file_url.manifest_path = file_url_manifest_path.clone();
    assert_eq!(
        load_shard_snapshot_metadata(&metadata_only_config, db.id(), &file_url_manifest_path)
            .unwrap(),
        expected_file_url
    );

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_volume_uploads_files_and_keeps_incremental_manifest() {
    let root = "/tmp/db_snapshot_volume_upload";
    let primary_root = format!("{}/primary", root);
    let snapshot_root = format!("{}/snapshot", root);
    cleanup_test_root(root);
    let snapshot_volume_prefix = format!("file://{}", snapshot_root);
    let config = Config {
        volumes: vec![
            VolumeDescriptor::new(
                format!("file://{}", primary_root),
                vec![VolumeUsageKind::PrimaryDataPriorityHigh],
            ),
            VolumeDescriptor::new(
                format!("file://{}", snapshot_root),
                vec![VolumeUsageKind::Snapshot, VolumeUsageKind::Meta],
            ),
        ],
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        value_separation_threshold: Some(Size::from_const(16)),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);
    db.put(0, b"k1", 0, vec![b'a'; 128]).unwrap();
    let first_snapshot_id = db.snapshot().unwrap();
    let first_manifest = wait_for_manifest_in_db(&snapshot_root, db.id(), first_snapshot_id);
    let first_manifest_json: JsonValue = serde_json::from_str(&first_manifest).unwrap();
    let first_tree_paths = snapshot_tree_file_paths(&first_manifest_json);
    assert!(!first_tree_paths.is_empty());
    assert!(
        first_tree_paths
            .iter()
            .all(|path| path.starts_with(&snapshot_volume_prefix))
    );
    let first_vlog_paths = snapshot_vlog_file_paths(&first_manifest_json);
    assert!(!first_vlog_paths.is_empty());
    assert!(
        first_vlog_paths
            .iter()
            .all(|path| path.starts_with(&snapshot_volume_prefix))
    );

    db.put(0, b"k2", 0, vec![b'b'; 128]).unwrap();
    let second_snapshot_id = db.snapshot().unwrap();
    let second_manifest = wait_for_manifest_in_db(&snapshot_root, db.id(), second_snapshot_id);
    let second_manifest_json: JsonValue = serde_json::from_str(&second_manifest).unwrap();
    assert_eq!(
        second_manifest_json
            .get("base_snapshot_id")
            .and_then(|value| value.as_u64()),
        Some(first_snapshot_id)
    );
    let second_tree_paths = snapshot_tree_file_paths(&second_manifest_json);
    assert!(!second_tree_paths.is_empty());
    assert!(
        second_tree_paths
            .iter()
            .all(|path| path.starts_with(&snapshot_volume_prefix))
    );
    let second_vlog_paths = snapshot_vlog_file_paths(&second_manifest_json);
    assert!(!second_vlog_paths.is_empty());
    assert!(
        second_vlog_paths
            .iter()
            .all(|path| path.starts_with(&snapshot_volume_prefix))
    );
    assert!(Path::new(&format!("{}/{}/data", primary_root, db.id())).exists());
    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_resume_reuses_residual_primary_files_from_snapshot_volume() {
    let root = "/tmp/db_resume_reuse_residual_primary";
    let primary_root = format!("{root}/primary");
    let snapshot_root = format!("{root}/snapshot");
    cleanup_test_root(root);
    let config = Config {
        volumes: vec![
            VolumeDescriptor::new(
                format!("file://{primary_root}"),
                vec![VolumeUsageKind::PrimaryDataPriorityHigh],
            ),
            VolumeDescriptor::new(
                format!("file://{snapshot_root}"),
                vec![
                    VolumeUsageKind::PrimaryDataPriorityLow,
                    VolumeUsageKind::Snapshot,
                    VolumeUsageKind::Meta,
                ],
            ),
        ],
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        value_separation_threshold: Some(Size::from_const(16)),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    db.put(0, b"key", 0, vec![b'v'; 128]).unwrap();
    let snapshot_id = db.snapshot().unwrap();
    let db_id = db.id().to_string();
    let manifest = wait_for_manifest_in_db(&snapshot_root, &db_id, snapshot_id);
    let manifest_json: JsonValue = serde_json::from_str(&manifest).unwrap();
    let snapshot_file_names: BTreeSet<_> = snapshot_tree_file_paths(&manifest_json)
        .into_iter()
        .chain(snapshot_vlog_file_paths(&manifest_json))
        .map(|path| path.rsplit('/').next().unwrap().to_string())
        .collect();
    assert!(!snapshot_file_names.is_empty());

    // Simulate a stopped process whose high-primary directory has been retained by its caller.
    // The manifest and its source replicas remain on the snapshot-capable low-primary volume;
    // only immutable data-file replicas are placed back into the high-primary directory.
    db.close().unwrap();
    drop(db);
    let primary_data_dir = format!("{primary_root}/{db_id}/data");
    let deadline = Instant::now() + ASYNC_TEST_TIMEOUT;
    loop {
        let is_empty = !Path::new(&primary_data_dir).exists()
            || std::fs::read_dir(&primary_data_dir)
                .unwrap()
                .next()
                .is_none();
        if is_empty {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "old primary files were not released before residual handoff simulation"
        );
        std::thread::sleep(ASYNC_TEST_POLL_INTERVAL);
    }
    std::fs::create_dir_all(&primary_data_dir).unwrap();
    for file_name in &snapshot_file_names {
        let snapshot_file = format!("{snapshot_root}/{db_id}/data/{file_name}");
        let primary_file = format!("{primary_data_dir}/{file_name}");
        if !Path::new(&primary_file).exists() {
            std::fs::copy(&snapshot_file, &primary_file).unwrap();
        }
    }

    let resumed = Db::resume_from_snapshot(config.clone(), snapshot_id, db_id.clone()).unwrap();
    assert!(resumed.get(0, b"key").unwrap().is_some());
    let primary_file_names: BTreeSet<_> = std::fs::read_dir(&primary_data_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(primary_file_names, snapshot_file_names);
    resumed.close().unwrap();
    drop(resumed);
    let deadline = Instant::now() + ASYNC_TEST_TIMEOUT;
    while snapshot_file_names
        .iter()
        .any(|file_name| Path::new(&format!("{primary_data_dir}/{file_name}")).exists())
    {
        assert!(
            Instant::now() < deadline,
            "adopted residual primary files were not released after close"
        );
        std::thread::sleep(ASYNC_TEST_POLL_INTERVAL);
    }
    for file_name in &snapshot_file_names {
        assert!(
            Path::new(&format!("{snapshot_root}/{db_id}/data/{file_name}")).exists(),
            "snapshot replica must outlive the adopted primary replica"
        );
    }

    // Disabling the scan leaves same-name residuals unowned and falls back to fresh-UUID copies.
    for file_name in &snapshot_file_names {
        std::fs::copy(
            format!("{snapshot_root}/{db_id}/data/{file_name}"),
            format!("{primary_data_dir}/{file_name}"),
        )
        .unwrap();
    }
    let mut scan_disabled = config;
    scan_disabled.resume_primary_residual_scan_enabled = false;
    let resumed = Db::resume_from_snapshot(scan_disabled, snapshot_id, db_id.clone()).unwrap();
    assert!(resumed.get(0, b"key").unwrap().is_some());
    let disabled_names: BTreeSet<_> = std::fs::read_dir(&primary_data_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert!(snapshot_file_names.is_subset(&disabled_names));
    assert!(disabled_names.len() > snapshot_file_names.len());
    resumed.close().unwrap();
    drop(resumed);
    for file_name in &snapshot_file_names {
        assert!(Path::new(&format!("{primary_data_dir}/{file_name}")).exists());
    }
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_resume_falls_back_without_touching_size_mismatched_residual_primary_file() {
    let root = "/tmp/db_resume_fallback_mismatched_residual_primary";
    let primary_root = format!("{root}/primary");
    let snapshot_root = format!("{root}/snapshot");
    cleanup_test_root(root);
    let config = Config {
        volumes: vec![
            VolumeDescriptor::new(
                format!("file://{primary_root}"),
                vec![VolumeUsageKind::PrimaryDataPriorityHigh],
            ),
            VolumeDescriptor::new(
                format!("file://{snapshot_root}"),
                vec![VolumeUsageKind::Snapshot, VolumeUsageKind::Meta],
            ),
        ],
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        value_separation_threshold: Some(Size::from_const(16)),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    db.put(0, b"key", 0, vec![b'v'; 128]).unwrap();
    let snapshot_id = db.snapshot().unwrap();
    let db_id = db.id().to_string();
    let manifest = wait_for_manifest_in_db(&snapshot_root, &db_id, snapshot_id);
    let manifest_json: JsonValue = serde_json::from_str(&manifest).unwrap();
    let tree_file_names: BTreeSet<_> = snapshot_tree_file_paths(&manifest_json)
        .into_iter()
        .map(|path| path.rsplit('/').next().unwrap().to_string())
        .collect();
    let bad_file_name = tree_file_names.iter().next().unwrap().clone();

    db.close().unwrap();
    drop(db);
    let primary_data_dir = format!("{primary_root}/{db_id}/data");
    let deadline = Instant::now() + ASYNC_TEST_TIMEOUT;
    loop {
        let is_empty = !Path::new(&primary_data_dir).exists()
            || std::fs::read_dir(&primary_data_dir)
                .unwrap()
                .next()
                .is_none();
        if is_empty {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "old primary files were not released before residual handoff simulation"
        );
        std::thread::sleep(ASYNC_TEST_POLL_INTERVAL);
    }
    std::fs::create_dir_all(&primary_data_dir).unwrap();
    for file_name in &tree_file_names {
        std::fs::copy(
            format!("{snapshot_root}/{db_id}/data/{file_name}"),
            format!("{primary_data_dir}/{file_name}"),
        )
        .unwrap();
    }
    let bad_primary_file = format!("{primary_data_dir}/{bad_file_name}");
    let expected_restored_bytes =
        std::fs::read(format!("{snapshot_root}/{db_id}/data/{bad_file_name}")).unwrap();
    std::fs::write(&bad_primary_file, b"bad residual").unwrap();

    let resumed = Db::resume_from_snapshot(config, snapshot_id, db_id).unwrap();
    assert!(resumed.get(0, b"key").unwrap().is_some());
    assert_eq!(std::fs::read(&bad_primary_file).unwrap(), b"bad residual");

    let restored_names: Vec<_> = std::fs::read_dir(&primary_data_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| !tree_file_names.contains(name))
        .filter(|name| {
            std::fs::read(format!("{primary_data_dir}/{name}"))
                .is_ok_and(|bytes| bytes == expected_restored_bytes)
        })
        .collect();
    assert_eq!(restored_names.len(), 1);
    let restored_file_name = restored_names[0].clone();
    assert_ne!(restored_file_name, bad_file_name);
    let restored_primary_file = format!("{primary_data_dir}/{restored_file_name}");
    assert!(Path::new(&restored_primary_file).exists());

    resumed.close().unwrap();
    drop(resumed);
    let deadline = Instant::now() + ASYNC_TEST_TIMEOUT;
    while Path::new(&restored_primary_file).exists() {
        assert!(
            Instant::now() < deadline,
            "managed fallback replica was not released after close"
        );
        std::thread::sleep(ASYNC_TEST_POLL_INTERVAL);
    }
    assert_eq!(std::fs::read(&bad_primary_file).unwrap(), b"bad residual");
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_restore_from_readonly_snapshot_volume_migrates_files_and_disables_first_incremental() {
    let root = "/tmp/db_restore_readonly_snapshot_volume";
    let old_root = format!("{}/old", root);
    let new_primary_root = format!("{}/new-primary", root);
    let new_snapshot_root = format!("{}/new-snapshot", root);
    cleanup_test_root(root);

    let source_config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", old_root)),
        memtable_capacity: Size::from_const(64),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let source_db = open_db(source_config);
    for idx in 0..64u16 {
        let key = format!("k{:04}", idx);
        source_db.put(0, key.as_bytes(), 0, b"value").unwrap();
    }
    let snapshot_id = source_db.snapshot().unwrap();
    let source_manifest = wait_for_manifest_in_db(&old_root, source_db.id(), snapshot_id);
    let source_manifest_json: JsonValue = serde_json::from_str(&source_manifest).unwrap();
    assert!(
        !snapshot_tree_file_paths(&source_manifest_json).is_empty(),
        "expected source snapshot to contain tree files"
    );
    let db_id = source_db.id().to_string();
    source_db.close().unwrap();

    let manifest_rel_path = bucket_snapshot_manifest_path(&db_id, snapshot_id);
    let old_manifest_path = format!("{}/{}", old_root, manifest_rel_path);
    let new_manifest_path = format!("{}/{}", new_snapshot_root, manifest_rel_path);
    if let Some(parent) = Path::new(&new_manifest_path).parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::copy(&old_manifest_path, &new_manifest_path).unwrap();
    let old_schema_dir = format!("{}/{}/schema", old_root, db_id);
    let new_schema_dir = format!("{}/{}/schema", new_snapshot_root, db_id);
    std::fs::create_dir_all(&new_schema_dir).unwrap();
    for entry in std::fs::read_dir(&old_schema_dir).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            std::fs::copy(
                entry.path(),
                format!("{}/{}", new_schema_dir, entry.file_name().to_string_lossy()),
            )
            .unwrap();
        }
    }

    let restore_config = Config {
        volumes: vec![
            VolumeDescriptor::new(
                format!("file://{}", new_primary_root),
                vec![VolumeUsageKind::PrimaryDataPriorityHigh],
            ),
            VolumeDescriptor::new(
                format!("file://{}", new_snapshot_root),
                vec![VolumeUsageKind::Snapshot, VolumeUsageKind::Meta],
            ),
            VolumeDescriptor::new(
                format!("file://{}", old_root),
                vec![VolumeUsageKind::Readonly],
            ),
        ],
        memtable_capacity: Size::from_const(64),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let restored = Db::resume_from_snapshot(restore_config, snapshot_id, db_id.clone()).unwrap();
    let restored_value = restored.get(0, b"k0001").unwrap().expect("restored value");
    assert_eq!(restored_value[0].as_ref().unwrap().as_ref(), b"value");
    let new_primary_data_dir = format!("{}/{}/data", new_primary_root, db_id);
    assert!(Path::new(&new_primary_data_dir).exists());
    assert!(
        std::fs::read_dir(&new_primary_data_dir)
            .unwrap()
            .next()
            .is_some(),
        "expected restored files to be migrated into new primary volume"
    );

    let first_snapshot_after_restore = restored.snapshot().unwrap();
    assert!(
        first_snapshot_after_restore > snapshot_id,
        "first snapshot after restore must advance beyond restored snapshot id"
    );
    let restore_manifest = wait_for_manifest_in_db(
        &new_snapshot_root,
        restored.id(),
        first_snapshot_after_restore,
    );
    let restore_manifest_json: JsonValue = serde_json::from_str(&restore_manifest).unwrap();
    assert!(
        restore_manifest_json.get("base_snapshot_id").is_none(),
        "first snapshot after restore should not use incremental base"
    );
    restored.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_multi_volume_selection_reuse_and_expire_regression() {
    let root = "/tmp/db_snapshot_multi_volume_regression";
    let primary_root = format!("{}/primary", root);
    let snapshot_a_root = format!("{}/snapshot-a", root);
    let snapshot_b_root = format!("{}/snapshot-b", root);
    cleanup_test_root(root);
    let snapshot_a_prefix = format!("file://{}", snapshot_a_root);
    let config = Config {
        volumes: vec![
            VolumeDescriptor::new(
                format!("file://{}", primary_root),
                vec![VolumeUsageKind::PrimaryDataPriorityHigh],
            ),
            VolumeDescriptor::new(
                format!("file://{}", snapshot_a_root),
                vec![VolumeUsageKind::Snapshot],
            ),
            VolumeDescriptor::new(
                format!("file://{}", snapshot_b_root),
                vec![VolumeUsageKind::Snapshot],
            ),
        ],
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        value_separation_threshold: Some(Size::from_const(16)),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    db.put(0, b"k1", 0, vec![b'a'; 128]).unwrap();
    let first_snapshot_id = db.snapshot().unwrap();
    let first_manifest = wait_for_manifest_in_db(&snapshot_a_root, db.id(), first_snapshot_id);
    let first_manifest_json: JsonValue = serde_json::from_str(&first_manifest).unwrap();
    assert!(
        snapshot_tree_file_paths(&first_manifest_json)
            .iter()
            .all(|path| path.starts_with(&snapshot_a_prefix))
    );
    assert!(
        snapshot_vlog_file_paths(&first_manifest_json)
            .iter()
            .all(|path| path.starts_with(&snapshot_a_prefix))
    );

    db.put(0, b"k2", 0, vec![b'b'; 128]).unwrap();
    let second_snapshot_id = db.snapshot().unwrap();
    let second_manifest = wait_for_manifest_in_db(&snapshot_a_root, db.id(), second_snapshot_id);
    let second_manifest_json: JsonValue = serde_json::from_str(&second_manifest).unwrap();
    assert_eq!(
        second_manifest_json
            .get("base_snapshot_id")
            .and_then(|value| value.as_u64()),
        Some(first_snapshot_id)
    );
    assert!(
        snapshot_tree_file_paths(&second_manifest_json)
            .iter()
            .all(|path| path.starts_with(&snapshot_a_prefix))
    );
    assert!(
        snapshot_vlog_file_paths(&second_manifest_json)
            .iter()
            .all(|path| path.starts_with(&snapshot_a_prefix))
    );

    let first_manifest_path = format!(
        "{}/{}",
        snapshot_a_root,
        bucket_snapshot_manifest_path(db.id(), first_snapshot_id)
    );
    assert!(db.expire_snapshot(first_snapshot_id).unwrap());
    assert!(Path::new(&first_manifest_path).exists());
    assert!(db.expire_snapshot(second_snapshot_id).unwrap());
    let _ = db.expire_snapshot(first_snapshot_id).unwrap();
    wait_for_missing(&first_manifest_path);
    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_incremental_snapshot_keeps_base_manifest_live() {
    let root = "/tmp/db_snapshot_incremental_dependency";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);
    db.put(0, b"k1", 0, b"v1").unwrap();
    let base_snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), base_snapshot_id);
    db.put(0, b"k2", 0, b"v2").unwrap();
    let incremental_snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), incremental_snapshot_id);

    let base_manifest_path = format!(
        "{}/{}",
        root,
        bucket_snapshot_manifest_path(db.id(), base_snapshot_id)
    );
    assert!(db.expire_snapshot(base_snapshot_id).unwrap());
    assert!(Path::new(&base_manifest_path).exists());

    assert!(db.expire_snapshot(incremental_snapshot_id).unwrap());
    let _ = db.expire_snapshot(base_snapshot_id).unwrap();
    wait_for_missing(&base_manifest_path);

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_resume_from_snapshot_allows_writes() {
    let root = "/tmp/db_snapshot_write";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"v1");
    db.write_batch(batch).unwrap();

    let snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    db.close().unwrap();

    let writable = Db::resume_from_snapshot(config, snapshot_id, db.id()).unwrap();
    let mut batch = WriteBatch::new();
    batch.put(0, b"k2", 0, b"v2");
    writable.write_batch(batch).unwrap();

    let value = writable.get(0, b"k1").unwrap().expect("value present");
    let col = value[0].as_ref().unwrap();
    assert_eq!(col.as_ref(), b"v1");

    let value = writable.get(0, b"k2").unwrap().expect("value present");
    let col = value[0].as_ref().unwrap();
    assert_eq!(col.as_ref(), b"v2");

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_same_id_snapshot_restore_close_preserves_source_ssts() {
    let root = "/tmp/db_same_id_snapshot_restore_close";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    for index in 0..64 {
        let key = format!("key-{index:03}");
        let value = format!("value-{index:03}-{}", "x".repeat(64));
        db.put(0, key.as_bytes(), 0, value.as_bytes()).unwrap();
    }

    let snapshot_id = db.snapshot().unwrap();
    let manifest = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    let manifest_json: JsonValue = serde_json::from_str(&manifest).unwrap();
    assert!(
        !snapshot_tree_file_paths(&manifest_json).is_empty(),
        "test requires a flushed SST in the source snapshot"
    );
    let db_id = db.id().to_string();
    db.close().unwrap();

    let restored = Db::resume_from_snapshot(config.clone(), snapshot_id, db_id.clone()).unwrap();
    assert!(restored.get(0, b"key-000").unwrap().is_some());
    restored.close().unwrap();

    let resumed = Db::resume(config, db_id).unwrap();
    assert!(resumed.get(0, b"key-000").unwrap().is_some());
    resumed.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_open_new_with_snapshot_uses_fresh_db_id_and_starts_new_snapshot_chain() {
    let root = "/tmp/db_open_new_with_snapshot";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    db.put(0, b"k1", 0, b"v1").unwrap();
    let snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    let source_db_id = db.id().to_string();
    db.close().unwrap();

    let restored = Db::open_new_with_snapshot(
        config.clone(),
        &source_db_id,
        snapshot_id,
        None,
        cobble::ImportStorageMode::ReferencePersistent,
    )
    .unwrap();
    assert_ne!(restored.id(), source_db_id);
    let value = restored
        .get(0, b"k1")
        .unwrap()
        .expect("restored value present");
    assert_eq!(value[0].as_ref().unwrap().as_ref(), b"v1");

    let first_new_manifest = wait_for_manifest_in_db(root, restored.id(), 0);
    let manifest_json: JsonValue = serde_json::from_str(&first_new_manifest).unwrap();
    assert!(
        manifest_json.get("base_snapshot_id").is_none(),
        "the imported baseline must start the target's independent chain"
    );
    assert!(restored.snapshot().unwrap() > 0);

    restored.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_open_new_with_manifest_path_uses_fresh_db_id_and_starts_new_snapshot_chain() {
    let root = "/tmp/db_open_new_with_manifest_path";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    db.put(0, b"k1", 0, b"v1").unwrap();
    let snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    let source_db_id = db.id().to_string();
    let manifest_path = format!(
        "{}/{}",
        root,
        bucket_snapshot_manifest_path(&source_db_id, snapshot_id)
    );
    db.close().unwrap();

    let restored = Db::open_new_with_manifest_path(
        config.clone(),
        manifest_path,
        None,
        cobble::ImportStorageMode::ReferencePersistent,
    )
    .unwrap();
    assert_ne!(restored.id(), source_db_id);
    let value = restored
        .get(0, b"k1")
        .unwrap()
        .expect("restored value present");
    assert_eq!(value[0].as_ref().unwrap().as_ref(), b"v1");

    let first_new_manifest = wait_for_manifest_in_db(root, restored.id(), 0);
    let manifest_json: JsonValue = serde_json::from_str(&first_new_manifest).unwrap();
    assert!(
        manifest_json.get("base_snapshot_id").is_none(),
        "the imported baseline must start the target's independent chain"
    );
    assert!(restored.snapshot().unwrap() > 0);

    restored.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_resume_takes_over_snapshot_lifecycle() {
    let root = "/tmp/db_snapshot_takeover";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        total_buckets: 8,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    db.put(0, b"k1", 0, b"v1").unwrap();
    let snapshot_id = db.snapshot().unwrap();
    assert!(db.retain_snapshot(snapshot_id));
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    db.close().unwrap();

    let writable = Db::resume_from_snapshot(config.clone(), snapshot_id, db.id()).unwrap();
    assert_eq!(writable.id(), db.id());
    assert_eq!(
        writable
            .shard_snapshot_metadata(snapshot_id)
            .unwrap()
            .snapshot_id,
        snapshot_id
    );
    assert_eq!(
        writable.get(0, b"k1").unwrap().unwrap()[0].as_deref(),
        Some(b"v1".as_slice())
    );
    writable.close().unwrap();

    let resume_config = config;
    let writable = Db::resume(resume_config, db.id()).unwrap();
    let bucket_snapshot = writable.shard_snapshot_metadata(snapshot_id).unwrap();
    assert_eq!(bucket_snapshot.ranges, vec![0u16..=7u16]);

    let manifest_path = format!(
        "{}/{}",
        root,
        bucket_snapshot_manifest_path(writable.id(), snapshot_id)
    );
    assert!(writable.expire_snapshot(snapshot_id).unwrap());
    wait_for_missing(&manifest_path);
    writable.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_resume_from_historical_snapshot_keeps_snapshot_lifecycle() {
    let root = "/tmp/db_resume_from_historical_snapshot";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        total_buckets: 8,
        block_cache_size: Size::from_const(0),
        snapshot_on_flush: false,
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    db.put(0, b"base", 0, b"base-value").unwrap();
    let base_snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), base_snapshot_id);

    db.put(0, b"selected", 0, b"selected-value").unwrap();
    let selected_snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), selected_snapshot_id);

    let mut newer_schema = db.update_schema();
    newer_schema.add_column(1, None, None, None).unwrap();
    newer_schema.commit();
    db.put(0, b"newer-1", 0, b"newer-value-1").unwrap();
    db.put(0, b"newer-schema", 1, b"newer-schema-value")
        .unwrap();
    let newer_snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), newer_snapshot_id);
    db.put(0, b"newer-2", 0, b"newer-value-2").unwrap();
    let latest_snapshot_id = db.snapshot().unwrap();
    let latest_manifest = wait_for_manifest_in_db(root, db.id(), latest_snapshot_id);
    let latest_manifest_json: JsonValue = serde_json::from_str(&latest_manifest).unwrap();
    let latest_state_seq_id = latest_manifest_json
        .get("seq_id")
        .and_then(JsonValue::as_u64)
        .expect("latest snapshot seq_id");
    let db_id = db.id().to_string();
    db.close().unwrap();

    let newer_manifest_path = format!(
        "{}/{}",
        root,
        bucket_snapshot_manifest_path(&db_id, newer_snapshot_id)
    );
    let latest_manifest_path = format!(
        "{}/{}",
        root,
        bucket_snapshot_manifest_path(&db_id, latest_snapshot_id)
    );
    let mut resume_config = config.clone();
    resume_config.snapshot_retention = Some(1);
    let resumed = Db::resume_from_snapshot(resume_config, selected_snapshot_id, db_id.clone())
        .expect("resume historical snapshot");
    assert!(resumed.get(0, b"base").unwrap().is_some());
    assert!(resumed.get(0, b"selected").unwrap().is_some());
    assert!(resumed.get(0, b"newer-1").unwrap().is_none());
    assert!(resumed.get(0, b"newer-2").unwrap().is_none());

    // The full registry is retained for lifecycle accounting, but the writable schema is the one
    // selected by the historical manifest. Its next id still skips the newer persisted schema.
    let mut restored_schema = resumed.update_schema();
    restored_schema.add_column(1, None, None, None).unwrap();
    restored_schema.commit();
    resumed
        .put(0, b"restored-schema", 1, b"restored-schema-value")
        .unwrap();

    // Snapshots newer than the selected state are still owned by the resumed manager.
    assert_eq!(
        resumed
            .shard_snapshot_metadata(latest_snapshot_id)
            .unwrap()
            .snapshot_id,
        latest_snapshot_id
    );
    assert!(resumed.expire_snapshot(latest_snapshot_id).unwrap());
    wait_for_missing(&latest_manifest_path);

    // Allocation advances past every manifest found at resume time, even after the latest one is
    // explicitly expired. Creating the new snapshot also runs normal retention over the imported
    // chain, which expires the remaining newer snapshot.
    resumed
        .put(0, b"after-resume", 0, b"after-resume-value")
        .unwrap();
    resumed
        .advance_truncation_cursor_by_id(0, 0, b"after-historical-resume")
        .unwrap();
    let new_snapshot_id = resumed.snapshot().unwrap();
    assert!(new_snapshot_id > latest_snapshot_id);
    let new_manifest = wait_for_manifest_in_db(root, resumed.id(), new_snapshot_id);
    let new_manifest_json: JsonValue = serde_json::from_str(&new_manifest).unwrap();
    assert!(
        new_manifest_json
            .get("seq_id")
            .and_then(JsonValue::as_u64)
            .is_some_and(|seq_id| seq_id > latest_state_seq_id),
        "new state sequence must advance past snapshots newer than the resume target"
    );
    wait_for_missing(&newer_manifest_path);
    resumed.close().unwrap();

    let missing_snapshot_id = new_snapshot_id.saturating_add(100);
    let error = match Db::resume_from_snapshot(config, missing_snapshot_id, db_id) {
        Ok(db) => {
            db.close().unwrap();
            panic!("missing snapshot id should fail");
        }
        Err(error) => error,
    };
    assert!(
        error.to_string().contains(&format!(
            "Snapshot {} manifest not found",
            missing_snapshot_id
        )),
        "unexpected error: {error}"
    );

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_failed_snapshot_publication_does_not_run_retention() {
    let root = "/tmp/db_failed_snapshot_publication_retention";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        total_buckets: 8,
        block_cache_size: Size::from_const(0),
        snapshot_retention: None,
        snapshot_on_flush: false,
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    db.put(0, b"s1", 0, b"value-1").unwrap();
    let first_snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), first_snapshot_id);
    db.put(0, b"s2", 0, b"value-2").unwrap();
    let second_snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), second_snapshot_id);
    db.put(0, b"s3", 0, b"value-3").unwrap();
    let third_snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), third_snapshot_id);
    let db_id = db.id().to_string();
    db.close().unwrap();

    let mut resume_config = config.clone();
    resume_config.snapshot_retention = Some(1);
    let resumed = Db::resume_from_snapshot(resume_config, first_snapshot_id, db_id.clone())
        .expect("resume historical snapshot");
    resumed.put(0, b"s4", 0, b"value-4").unwrap();

    let failed_snapshot_id = third_snapshot_id + 1;
    let failed_manifest_path =
        Path::new(root).join(bucket_snapshot_manifest_path(&db_id, failed_snapshot_id));
    std::fs::create_dir_all(&failed_manifest_path).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let allocated_snapshot_id = resumed
        .snapshot_with_callback(move |result| tx.send(result).unwrap())
        .unwrap();
    assert_eq!(allocated_snapshot_id, failed_snapshot_id);
    assert!(
        rx.recv_timeout(Duration::from_secs(10))
            .expect("failed snapshot callback")
            .is_err(),
        "manifest publication must fail while its destination is a directory"
    );

    let second_manifest_path =
        Path::new(root).join(bucket_snapshot_manifest_path(&db_id, second_snapshot_id));
    let third_manifest_path =
        Path::new(root).join(bucket_snapshot_manifest_path(&db_id, third_snapshot_id));
    assert!(second_manifest_path.is_file());
    assert!(third_manifest_path.is_file());
    assert!(!failed_manifest_path.is_file());
    if failed_manifest_path.exists() {
        std::fs::remove_dir(&failed_manifest_path).unwrap();
    }
    assert_eq!(
        local_snapshot_manifest_ids(root, &db_id),
        vec![first_snapshot_id, second_snapshot_id, third_snapshot_id]
    );
    resumed.close().unwrap();

    let latest = Db::resume(config, db_id).expect("resume latest successful snapshot");
    assert!(latest.get(0, b"s1").unwrap().is_some());
    assert!(latest.get(0, b"s2").unwrap().is_some());
    assert!(latest.get(0, b"s3").unwrap().is_some());
    assert!(latest.get(0, b"s4").unwrap().is_none());
    latest.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_switch_to_snapshot_requires_explicit_resume_until_next_snapshot() {
    let root = "/tmp/db_switch_to_snapshot";
    cleanup_test_root(root);
    let mut config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(256),
        memtable_buffer_count: 2,
        num_columns: 1,
        total_buckets: 8,
        block_cache_size: Size::from_const(0),
        snapshot_retention: Some(3),
        snapshot_on_flush: false,
        value_separation_threshold: Some(Size::from_const(8)),
        active_memtable_incremental_snapshot_ratio: 0.0,
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let mut db = open_db(config.clone());
    let base_value = vec![b'a'; 96];
    let newer_value_1 = vec![b'b'; 96];
    let newer_value_2 = vec![b'c'; 96];

    db.put(0, b"base", 0, &base_value).unwrap();
    let first_snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), first_snapshot_id);
    db.put(0, b"newer-1", 0, &newer_value_1).unwrap();
    let second_snapshot_id = db.snapshot().unwrap();
    let second_manifest = wait_for_manifest_in_db(root, db.id(), second_snapshot_id);
    let second_manifest_json: JsonValue = serde_json::from_str(&second_manifest).unwrap();
    assert_eq!(
        second_manifest_json
            .get("base_snapshot_id")
            .and_then(JsonValue::as_u64),
        Some(first_snapshot_id)
    );
    db.put(0, b"newer-2", 0, &newer_value_2).unwrap();
    let third_snapshot_id = db.snapshot().unwrap();
    let third_manifest = wait_for_manifest_in_db(root, db.id(), third_snapshot_id);
    let third_manifest_json: JsonValue = serde_json::from_str(&third_manifest).unwrap();
    assert_eq!(
        third_manifest_json
            .get("base_snapshot_id")
            .and_then(JsonValue::as_u64),
        Some(second_snapshot_id)
    );
    let max_vlog_seq_before_switch = third_manifest_json
        .get("vlog_files")
        .and_then(JsonValue::as_array)
        .into_iter()
        .flatten()
        .filter_map(|file| file.get("file_seq").and_then(JsonValue::as_u64))
        .max()
        .expect("forced VLOG file before switch");
    let db_id = db.id().to_string();

    let missing_snapshot_id = third_snapshot_id.saturating_add(100);
    let error = db
        .switch_to_snapshot(missing_snapshot_id)
        .expect_err("missing switch target must fail preflight");
    let error_message = error.to_string();
    assert!(error_message.contains(&missing_snapshot_id.to_string()));
    assert!(error_message.contains("not found"));
    assert!(db.get(0, b"newer-2").unwrap().is_some());
    db.put(0, b"after-failed-preflight", 0, b"still-open")
        .unwrap();

    db.switch_to_snapshot(first_snapshot_id)
        .expect("switch to first snapshot");
    assert_eq!(
        db.get(0, b"base").unwrap().unwrap()[0].as_deref(),
        Some(base_value.as_slice())
    );
    assert!(db.get(0, b"newer-1").unwrap().is_none());
    assert!(db.get(0, b"newer-2").unwrap().is_none());
    assert!(db.get(0, b"after-failed-preflight").unwrap().is_none());
    assert_eq!(
        local_snapshot_manifest_ids(root, &db_id),
        vec![first_snapshot_id, second_snapshot_id, third_snapshot_id],
        "switch must not publish an extra snapshot"
    );

    let second_manifest_path = format!(
        "{}/{}",
        root,
        bucket_snapshot_manifest_path(&db_id, second_snapshot_id)
    );
    let third_manifest_path = format!(
        "{}/{}",
        root,
        bucket_snapshot_manifest_path(&db_id, third_snapshot_id)
    );
    db.close().unwrap();

    let latest = Db::resume(config.clone(), db_id.clone()).expect("resume latest snapshot");
    assert_eq!(
        latest.get(0, b"base").unwrap().unwrap()[0].as_deref(),
        Some(base_value.as_slice())
    );
    assert_eq!(
        latest.get(0, b"newer-1").unwrap().unwrap()[0].as_deref(),
        Some(newer_value_1.as_slice())
    );
    assert_eq!(
        latest.get(0, b"newer-2").unwrap().unwrap()[0].as_deref(),
        Some(newer_value_2.as_slice())
    );
    latest.close().unwrap();

    config.snapshot_retention = Some(1);
    let db = Db::resume_from_snapshot(config.clone(), first_snapshot_id, db_id.clone())
        .expect("explicitly resume switched snapshot");
    assert_eq!(
        db.get(0, b"base").unwrap().unwrap()[0].as_deref(),
        Some(base_value.as_slice())
    );
    assert!(db.get(0, b"newer-1").unwrap().is_none());
    assert!(db.get(0, b"newer-2").unwrap().is_none());

    let post_switch_value = vec![b'd'; 96];
    db.put(0, b"post-switch", 0, &post_switch_value).unwrap();
    let post_switch_snapshot_id = db.snapshot().unwrap();
    assert_eq!(post_switch_snapshot_id, third_snapshot_id + 1);
    let post_switch_manifest = wait_for_manifest_in_db(root, db.id(), post_switch_snapshot_id);
    let post_switch_manifest_json: JsonValue = serde_json::from_str(&post_switch_manifest).unwrap();
    let max_vlog_seq_after_switch = post_switch_manifest_json
        .get("vlog_files")
        .and_then(JsonValue::as_array)
        .into_iter()
        .flatten()
        .filter_map(|file| file.get("file_seq").and_then(JsonValue::as_u64))
        .max()
        .expect("forced VLOG file after switch");
    assert!(max_vlog_seq_after_switch > max_vlog_seq_before_switch);
    wait_for_missing(&second_manifest_path);
    wait_for_missing(&third_manifest_path);
    db.close().unwrap();

    let resumed = Db::resume(config, db_id).expect("resume new active snapshot");
    assert_eq!(
        resumed.get(0, b"base").unwrap().unwrap()[0].as_deref(),
        Some(base_value.as_slice())
    );
    assert!(resumed.get(0, b"newer-1").unwrap().is_none());
    assert!(resumed.get(0, b"newer-2").unwrap().is_none());
    assert_eq!(
        resumed.get(0, b"post-switch").unwrap().unwrap()[0].as_deref(),
        Some(post_switch_value.as_slice())
    );
    resumed.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_multi_lsm_snapshot_restore_and_resume() {
    let root = "/tmp/db_multi_lsm_snapshot_restore_resume";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(256),
        memtable_buffer_count: 2,
        num_columns: 1,
        total_buckets: 4,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let ranges = vec![0u16..=1u16, 2u16..=3u16];
    let db = Db::open(config.clone(), ranges.clone()).unwrap();
    db.put(0, b"k-left", 0, b"v-left").unwrap();
    db.put(3, b"k-right", 0, b"v-right").unwrap();
    let snapshot_id = db.snapshot().unwrap();
    let manifest = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    let manifest_json: JsonValue = serde_json::from_str(&manifest).unwrap();
    assert_eq!(
        manifest_json
            .get("bucket_ranges")
            .and_then(|v| v.as_array())
            .map_or(0, |v| v.len()),
        2
    );
    assert_eq!(
        manifest_json
            .get("tree_levels")
            .and_then(|v| v.as_array())
            .map_or(0, |v| v.len()),
        2
    );
    assert_eq!(
        manifest_json
            .get("lsm_tree_bucket_ranges")
            .and_then(|v| v.as_array())
            .map_or(0, |v| v.len()),
        2
    );
    db.close().unwrap();

    let restored = Db::resume_from_snapshot(config.clone(), snapshot_id, db.id()).unwrap();
    let left = restored.get(0, b"k-left").unwrap().expect("left value");
    assert_eq!(left[0].as_ref().unwrap().as_ref(), b"v-left");
    let right = restored.get(3, b"k-right").unwrap().expect("right value");
    assert_eq!(right[0].as_ref().unwrap().as_ref(), b"v-right");
    restored.close().unwrap();

    let resumed = Db::resume(config, db.id()).unwrap();
    let left = resumed
        .get(0, b"k-left")
        .unwrap()
        .expect("left value after resume");
    assert_eq!(left[0].as_ref().unwrap().as_ref(), b"v-left");
    let right = resumed
        .get(3, b"k-right")
        .unwrap()
        .expect("right value after resume");
    assert_eq!(right[0].as_ref().unwrap().as_ref(), b"v-right");
    let bucket_snapshot = resumed.shard_snapshot_metadata(snapshot_id).unwrap();
    assert_eq!(bucket_snapshot.ranges, ranges);
    resumed.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_parquet_snapshot_restore_and_read_only() {
    let root = "/tmp/db_parquet_snapshot_restore_readonly";
    cleanup_test_root(root);
    let config = config_with_data_file_type(
        Config {
            volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
            memtable_capacity: Size::from_const(256),
            memtable_buffer_count: 2,
            num_columns: 1,
            total_buckets: 4,
            block_cache_size: Size::from_const(0),
            ..Config::default()
        },
        "parquet",
    );
    let ranges = vec![0u16..=1u16, 2u16..=3u16];
    let db = Db::open(config.clone(), ranges.clone()).unwrap();
    db.put(0, b"k-left", 0, b"v-left").unwrap();
    db.put(3, b"k-right", 0, b"v-right").unwrap();
    let snapshot_id = db.snapshot().unwrap();
    let manifest = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    let manifest_json: JsonValue = serde_json::from_str(&manifest).unwrap();
    let file_types = snapshot_tree_file_types(&manifest_json);
    assert!(
        !file_types.is_empty() && file_types.iter().all(|t| t == "parquet"),
        "expected parquet files in manifest, got {:?}",
        file_types
    );
    db.close().unwrap();

    let read_only = Db::open_read_only(config.clone(), snapshot_id, db.id()).unwrap();
    let left = read_only.get(0, b"k-left").unwrap().expect("left value");
    assert_eq!(left[0].as_ref().unwrap().as_ref(), b"v-left");
    let right = read_only.get(3, b"k-right").unwrap().expect("right value");
    assert_eq!(right[0].as_ref().unwrap().as_ref(), b"v-right");

    let restored = Db::resume_from_snapshot(config.clone(), snapshot_id, db.id()).unwrap();
    let left = restored
        .get(0, b"k-left")
        .unwrap()
        .expect("left value after restore");
    assert_eq!(left[0].as_ref().unwrap().as_ref(), b"v-left");
    let right = restored
        .get(3, b"k-right")
        .unwrap()
        .expect("right value after restore");
    assert_eq!(right[0].as_ref().unwrap().as_ref(), b"v-right");
    restored.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_metrics_list() {
    let root = "/tmp/db_metrics_list";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(1024),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"v1");
    db.write_batch(batch).unwrap();

    let snapshot_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);

    let metrics = db.metrics();
    let db_id = db.id();
    let matches_db = |labels: &[(String, String)]| {
        labels
            .iter()
            .any(|(key, value)| key == "db_id" && value == db_id)
    };

    let flushes = metrics
        .iter()
        .find(|sample| sample.name == "memtable_flushes_total" && matches_db(&sample.labels));
    assert!(flushes.is_some());
    if let Some(sample) = flushes {
        match &sample.value {
            MetricValue::Counter(value) => assert!(*value >= 1),
            _ => panic!("expected counter"),
        }
    }

    let bytes = metrics
        .iter()
        .find(|sample| sample.name == "memtable_flush_bytes_total" && matches_db(&sample.labels));
    assert!(bytes.is_some());
    if let Some(sample) = bytes {
        match &sample.value {
            MetricValue::Counter(value) => assert!(*value > 0),
            _ => panic!("expected counter"),
        }
    }

    let storage_bytes = metrics.iter().find(|sample| {
        sample.name == "storage_file_bytes"
            && matches_db(&sample.labels)
            && sample
                .labels
                .iter()
                .any(|(key, value)| key == "volume" && value == "0")
    });
    assert!(matches!(
        storage_bytes.map(|sample| &sample.value),
        Some(MetricValue::Gauge(_))
    ));

    let cache_usage = metrics.iter().find(|sample| {
        sample.name == "block_cache_usage_bytes"
            && matches_db(&sample.labels)
            && sample
                .labels
                .iter()
                .any(|(key, value)| key == "kind" && value == "data")
    });
    assert!(matches!(
        cache_usage.map(|sample| &sample.value),
        Some(MetricValue::Gauge(_))
    ));

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_expire_snapshot_releases_manifest() {
    let root = "/tmp/db_snapshot_expire";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        ..Config::default()
    };
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"v1");
    db.write_batch(batch).unwrap();

    let snapshot_id = db.snapshot().unwrap();
    let manifest_path = format!(
        "{}/{}",
        root,
        bucket_snapshot_manifest_path(db.id(), snapshot_id)
    );
    let _ = wait_for_manifest_in_db(root, db.id(), snapshot_id);

    assert!(db.expire_snapshot(snapshot_id).unwrap());
    wait_for_missing(&manifest_path);

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_expire_snapshot_releases_schema_files() {
    let root = "/tmp/db_snapshot_expire_schema_gc";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);
    let mut schema = db.update_schema();
    schema.add_column(1, None, None, None).unwrap();
    let _ = schema.commit();

    db.put(0, b"k1", 1, b"v1").unwrap();
    let snapshot_id = db.snapshot().unwrap();
    let manifest = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    let manifest_json: JsonValue = serde_json::from_str(&manifest).unwrap();
    let latest_schema_id = manifest_json
        .get("latest_schema_id")
        .and_then(|value| value.as_u64())
        .expect("manifest latest_schema_id");
    let latest_schema_path = schema_file_path(root, db.id(), latest_schema_id);
    assert!(
        Path::new(&latest_schema_path).exists(),
        "missing latest schema file {}",
        latest_schema_path
    );
    let schema0_path = schema_file_path(root, db.id(), 0);
    let schema0_exists = Path::new(&schema0_path).exists();

    let manifest_path = format!(
        "{}/{}",
        root,
        bucket_snapshot_manifest_path(db.id(), snapshot_id)
    );
    assert!(db.expire_snapshot(snapshot_id).unwrap());
    wait_for_missing(&manifest_path);
    wait_for_missing(&latest_schema_path);
    if schema0_exists {
        wait_for_missing(&schema0_path);
    }

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_uses_active_memtable_incremental_data_when_under_threshold() {
    let root = "/tmp/db_snapshot_active_incremental";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_kib(1),
        memtable_buffer_count: 2,
        num_columns: 1,
        active_memtable_incremental_snapshot_ratio: 0.9,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);
    db.put(0, b"k1", 0, b"v1").unwrap();

    let first_snapshot = db.snapshot().unwrap();
    let first_manifest = wait_for_manifest_in_db(root, db.id(), first_snapshot);
    let first_manifest_json: JsonValue = serde_json::from_str(&first_manifest).unwrap();
    let first_manifest_segments = first_manifest_json
        .get("active_memtable_data")
        .and_then(|value| value.as_array())
        .expect("missing active_memtable_data array");
    assert_eq!(first_manifest_segments.len(), 1);
    for field in [
        "vlog_file_seq",
        "vlog_start_offset",
        "vlog_end_offset",
        "vlog_data_file_offset",
    ] {
        assert!(first_manifest_segments[0].get(field).is_none());
    }
    let first_segments = active_snapshot_segments_from_manifest(&first_manifest_json)
        .expect("missing active memtable snapshot data");
    assert_eq!(first_segments.len(), 1);
    let (first_path, first_type, first_memtable_id, first_start, first_end) = &first_segments[0];
    assert!(!first_type.is_empty());
    assert_eq!(*first_start, 0);
    assert!(first_end > first_start);
    let first_file = format!("{}/{}/{}", root, db.id(), first_path);
    let first_data = read_metadata_payload_from_path_for_test(&first_file).unwrap();
    assert_eq!(first_data.len() as u64, *first_end - *first_start);

    db.put(0, b"k2", 0, b"v2").unwrap();
    let second_snapshot = db.snapshot().unwrap();
    let second_manifest = wait_for_manifest_in_db(root, db.id(), second_snapshot);
    let second_manifest_json: JsonValue = serde_json::from_str(&second_manifest).unwrap();
    let second_manifest_segments = second_manifest_json
        .get("active_memtable_data")
        .and_then(|value| value.as_array())
        .expect("missing second active_memtable_data array");
    for segment in second_manifest_segments {
        for field in [
            "vlog_file_seq",
            "vlog_start_offset",
            "vlog_end_offset",
            "vlog_data_file_offset",
        ] {
            assert!(segment.get(field).is_none());
        }
    }
    let second_segments = active_snapshot_segments_from_manifest(&second_manifest_json)
        .expect("missing second active memtable snapshot data");
    assert_eq!(second_segments.len(), 2);
    let (_, second_first_type, second_first_memtable_id, second_first_start, second_first_end) =
        &second_segments[0];
    assert_eq!(*second_first_type, *first_type);
    assert_eq!(second_first_memtable_id, first_memtable_id);
    assert_eq!(*second_first_start, *first_start);
    assert_eq!(*second_first_end, *first_end);
    let (second_path, second_type, second_memtable_id, second_start, second_end) =
        &second_segments[1];
    assert_eq!(*second_type, *first_type);
    assert_eq!(second_memtable_id, first_memtable_id);
    assert_eq!(*second_start, *first_end);
    assert!(second_end > second_start);
    let second_file = format!("{}/{}/{}", root, db.id(), second_path);
    let second_data = read_metadata_payload_from_path_for_test(&second_file).unwrap();
    assert_eq!(second_data.len() as u64, *second_end - *second_start);

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_read_only_reads_active_memtable_snapshot_segments() {
    for memtable_type in [
        MemtableType::Skiplist,
        MemtableType::Hash,
        MemtableType::Vec,
    ] {
        let root = tempfile::tempdir().unwrap();
        let root_path = root.path().to_str().unwrap();
        let config = Config {
            volumes: VolumeDescriptor::single_volume(format!("file://{root_path}")),
            memtable_type,
            memtable_capacity: Size::from_kib(16),
            active_memtable_incremental_snapshot_ratio: 1.0,
            num_columns: 1,
            ..Config::default()
        };
        let db = open_db(config.clone());
        let snapshot = || {
            let id = db.snapshot().unwrap();
            let manifest = wait_for_manifest_in_db(root_path, db.id(), id);
            (id, serde_json::from_str::<JsonValue>(&manifest).unwrap())
        };

        db.put(0, b"merge", 0, b"base").unwrap();
        db.put(0, b"overwritten", 0, b"base").unwrap();
        db.put(0, b"deleted", 0, b"base").unwrap();
        db.put(0, b"sst", 0, b"flushed").unwrap();
        db.put(0, b"a", 0, b"outside").unwrap();
        db.put(0, b"z", 0, b"outside").unwrap();
        db.switch_memtable_type(memtable_type, true).unwrap();
        let (_, base) = snapshot();
        assert!(!snapshot_tree_file_paths(&base).is_empty());
        assert!(base["active_memtable_data"].as_array().unwrap().is_empty());

        db.merge(0, b"merge", 0, b"+one").unwrap();
        db.put(0, b"overwritten", 0, b"first").unwrap();
        db.put(0, b"first", 0, b"one").unwrap();
        let (first_id, first) = snapshot();
        assert_eq!(first["active_memtable_data"].as_array().unwrap().len(), 1);

        db.merge(0, b"merge", 0, b"+two").unwrap();
        db.put(0, b"overwritten", 0, b"second").unwrap();
        db.put(0, b"second", 0, b"two").unwrap();
        db.delete(0, b"deleted", 0).unwrap();
        let (second_id, second) = snapshot();
        assert_eq!(second["active_memtable_data"].as_array().unwrap().len(), 2);
        let manifest_path = db.shard_snapshot_metadata(second_id).unwrap().manifest_path;

        db.put(0, b"overwritten", 0, b"not snapshotted").unwrap();
        let storage_files = || {
            let data_files = std::fs::read_dir(root.path().join(db.id()).join("data"))
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect::<BTreeSet<_>>();
            (local_snapshot_manifest_ids(root_path, db.id()), data_files)
        };
        let before = storage_files();

        let reader_config = Config {
            active_memtable_incremental_snapshot_ratio: 0.0,
            ..config
        };
        let older = Db::open_read_only(reader_config.clone(), first_id, db.id()).unwrap();
        let newest = ReadOnlyDbBuilder::new(reader_config.clone())
            .open_with_manifest_path(manifest_path)
            .unwrap();
        let row = |value| vec![Some(Bytes::from_static(value))];
        assert_eq!(older.get(0, b"merge").unwrap(), Some(row(b"base+one")));
        assert_eq!(older.get(0, b"overwritten").unwrap(), Some(row(b"first")));
        assert_eq!(older.get(0, b"deleted").unwrap(), Some(row(b"base")));
        assert_eq!(older.get(0, b"second").unwrap(), None);
        assert_eq!(newest.get(0, b"merge").unwrap(), Some(row(b"base+one+two")));
        assert_eq!(newest.get(0, b"overwritten").unwrap(), Some(row(b"second")));
        assert_eq!(newest.get(0, b"deleted").unwrap(), None);

        let keys: [&[u8]; 6] = [b"second", b"deleted", b"sst", b"merge", b"first", b"second"];
        let keys = keys.map(|key| (0, key));
        assert_eq!(
            newest.multi_get(&keys).unwrap(),
            vec![
                Some(row(b"two")),
                None,
                Some(row(b"flushed")),
                Some(row(b"base+one+two")),
                Some(row(b"one")),
                Some(row(b"two")),
            ]
        );
        let scanned = newest
            .scan(0, b"deleted".as_slice()..b"z".as_slice())
            .unwrap()
            .collect::<cobble::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            scanned,
            vec![
                (Bytes::from_static(b"first"), row(b"one")),
                (Bytes::from_static(b"merge"), row(b"base+one+two")),
                (Bytes::from_static(b"overwritten"), row(b"second")),
                (Bytes::from_static(b"second"), row(b"two")),
                (Bytes::from_static(b"sst"), row(b"flushed")),
            ]
        );
        assert_eq!(storage_files(), before);
        drop((older, newest));

        let mut schema = db.update_schema();
        schema.add_column(1, None, None, None).unwrap();
        schema.commit();
        let (next_id, next) = snapshot();
        assert!(next["active_memtable_data"].as_array().unwrap().is_empty());
        assert!(!snapshot_tree_file_paths(&next).is_empty());
        let evolved = Db::open_read_only(reader_config, next_id, db.id()).unwrap();
        assert_eq!(
            evolved.get(0, b"overwritten").unwrap(),
            Some(vec![Some(Bytes::from_static(b"not snapshotted")), None])
        );
        db.close().unwrap();
    }
}

#[test]
#[serial_test::serial(file)]
fn test_db_read_only_projects_exported_memtable_snapshot_and_rejects_bad_segments() {
    let source = tempfile::tempdir().unwrap();
    let exports = tempfile::tempdir().unwrap();
    let destination = exports.path().join("archives");
    let source_path = source.path().to_str().unwrap();
    let config = Config {
        volumes: VolumeDescriptor::single_volume(source_path),
        memtable_capacity: Size::from_kib(16),
        active_memtable_incremental_snapshot_ratio: 1.0,
        num_columns: 3,
        ..Config::default()
    };
    let db = open_db(config.clone());
    db.put(0, b"row", 0, b"zero").unwrap();
    db.put(0, b"row", 1, b"one").unwrap();
    let first = db.snapshot().unwrap();
    wait_for_manifest_in_db(source_path, db.id(), first);
    db.put(0, b"row", 2, b"two").unwrap();
    let second = db.snapshot().unwrap();
    wait_for_manifest_in_db(source_path, db.id(), second);

    let destination_volume = VolumeDescriptor::single_volume(destination.to_str().unwrap())
        .pop()
        .unwrap();
    let exported = db
        .export_snapshot(second, destination_volume)
        .unwrap()
        .wait()
        .unwrap();
    db.close().unwrap();
    source.close().unwrap();

    let manifest_path = destination.join(bucket_snapshot_manifest_path(&exported.db_id, second));
    let payload = read_metadata_payload_from_path_for_test(manifest_path).unwrap();
    let manifest: JsonValue = serde_json::from_slice(&payload).unwrap();
    assert!(snapshot_tree_file_paths(&manifest).is_empty());
    let segments = active_snapshot_segments_from_manifest(&manifest).unwrap();
    assert_eq!(segments.len(), 2);

    let reader_config = Config {
        volumes: VolumeDescriptor::single_volume(exports.path().to_str().unwrap()),
        active_memtable_incremental_snapshot_ratio: 0.0,
        ..config
    };
    // The reader's configured volume is a parent of the export destination, so active
    // segments must resolve relative to the explicit manifest rather than the volume root.
    let open = || {
        ReadOnlyDbBuilder::new(reader_config.clone())
            .open_with_manifest_path(&exported.manifest_path)
    };
    let readonly = open().unwrap();
    let projected = vec![
        Some(Bytes::from_static(b"two")),
        Some(Bytes::from_static(b"zero")),
    ];
    let read_options = ReadOptions::for_columns(vec![2, 0]);
    assert_eq!(
        readonly.get_with_options(0, b"row", &read_options).unwrap(),
        Some(projected.clone())
    );
    assert_eq!(
        readonly
            .multi_get_with_options(
                &[(0, b"row".as_slice()), (0, b"missing".as_slice())],
                &read_options
            )
            .unwrap(),
        vec![Some(projected.clone()), None]
    );
    let scan_options = ScanOptions::for_columns(vec![2, 0]);
    let cursor = readonly
        .scan_with_options(0, b"r".as_slice()..b"s".as_slice(), &scan_options)
        .unwrap();
    drop(readonly);
    assert_eq!(
        cursor.collect::<cobble::Result<Vec<_>>>().unwrap(),
        vec![(Bytes::from_static(b"row"), projected)]
    );

    let last_segment = destination.join(&exported.db_id).join(&segments[1].0);
    std::fs::write(&last_segment, encode_metadata_payload_for_test(&[])).unwrap();
    assert!(matches!(open(), Err(cobble::Error::InvalidState(_))));
    std::fs::remove_file(&last_segment).unwrap();
    assert!(matches!(open(), Err(cobble::Error::IoError(_))));
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_active_incremental_flushes_vlog_entries() {
    let root = "/tmp/db_snapshot_active_incremental_vlog";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_kib(2),
        memtable_buffer_count: 2,
        num_columns: 1,
        value_separation_threshold: Some(Size::from_const(8)),
        active_memtable_incremental_snapshot_ratio: 0.9,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    let v1 = vec![b'a'; 128];
    db.put(0, b"k1", 0, v1.clone()).unwrap();

    let first_snapshot = db.snapshot().unwrap();
    let first_manifest = wait_for_manifest_in_db(root, db.id(), first_snapshot);
    let first_manifest_json: JsonValue = serde_json::from_str(&first_manifest).unwrap();
    assert_eq!(
        first_manifest_json
            .get("vlog_files")
            .and_then(|v| v.as_array())
            .map_or(0, |v| v.len()),
        0
    );
    let first_segments = active_snapshot_segments_from_manifest(&first_manifest_json)
        .expect("missing active_memtable_data");
    assert_eq!(first_segments.len(), 1);
    let (first_path, first_type, first_memtable_id, first_data_start, first_data_end) =
        &first_segments[0];
    assert!(!first_type.is_empty());
    assert_eq!(*first_data_start, 0);
    assert!(first_data_end > first_data_start);
    let first_file = format!("{}/{}/{}", root, db.id(), first_path);
    let first_data = read_metadata_payload_from_path_for_test(first_file).unwrap();
    let expected_first_size = first_data_end - first_data_start;
    assert_eq!(first_data.len() as u64, expected_first_size);
    let value1 = db.get(0, b"k1").unwrap().expect("k1 value");
    assert_eq!(value1[0].as_ref().unwrap().as_ref(), v1.as_slice());

    let v2 = vec![b'b'; 128];
    db.put(0, b"k2", 0, v2.clone()).unwrap();
    let second_snapshot = db.snapshot().unwrap();
    let second_manifest = wait_for_manifest_in_db(root, db.id(), second_snapshot);
    let second_manifest_json: JsonValue = serde_json::from_str(&second_manifest).unwrap();
    assert_eq!(
        second_manifest_json
            .get("vlog_files")
            .and_then(|v| v.as_array())
            .map_or(0, |v| v.len()),
        0
    );
    let second_segments = active_snapshot_segments_from_manifest(&second_manifest_json)
        .expect("missing second active_memtable_data");
    assert_eq!(second_segments.len(), 2);
    let (
        _,
        second_first_type,
        second_first_memtable_id,
        second_first_data_start,
        second_first_data_end,
    ) = &second_segments[0];
    assert_eq!(*second_first_type, *first_type);
    assert_eq!(second_first_memtable_id, first_memtable_id);
    assert_eq!(*second_first_data_start, *first_data_start);
    assert_eq!(*second_first_data_end, *first_data_end);
    let (second_path, second_type, second_memtable_id, second_data_start, second_data_end) =
        &second_segments[1];
    assert_eq!(*second_type, *first_type);
    assert_eq!(second_memtable_id, first_memtable_id);
    assert_eq!(*second_data_start, *first_data_end);
    assert!(second_data_end > second_data_start);
    let second_file = format!("{}/{}/{}", root, db.id(), second_path);
    let second_data = read_metadata_payload_from_path_for_test(second_file).unwrap();
    let expected_second_size = second_data_end - second_data_start;
    assert_eq!(second_data.len() as u64, expected_second_size);
    let value2 = db.get(0, b"k2").unwrap().expect("k2 value");
    assert_eq!(value2[0].as_ref().unwrap().as_ref(), v2.as_slice());

    let db_id = db.id().to_string();
    db.close().unwrap();

    let from_snapshot = Db::resume_from_snapshot(config.clone(), second_snapshot, db_id.clone())
        .expect("open from snapshot with active memtable replay");
    let restored_v1 = from_snapshot.get(0, b"k1").unwrap().expect("restored k1");
    assert_eq!(restored_v1[0].as_ref().unwrap().as_ref(), v1.as_slice());
    let restored_v2 = from_snapshot.get(0, b"k2").unwrap().expect("restored k2");
    assert_eq!(restored_v2[0].as_ref().unwrap().as_ref(), v2.as_slice());
    from_snapshot.close().unwrap();

    let resumed = Db::resume(config, db_id).expect("resume with active memtable replay");
    let resumed_v1 = resumed.get(0, b"k1").unwrap().expect("resumed k1");
    assert_eq!(resumed_v1[0].as_ref().unwrap().as_ref(), v1.as_slice());
    let resumed_v2 = resumed.get(0, b"k2").unwrap().expect("resumed k2");
    assert_eq!(resumed_v2[0].as_ref().unwrap().as_ref(), v2.as_slice());
    resumed.close().unwrap();

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_resume_can_continue_writes_after_active_memtable_snapshot() {
    let root = "/tmp/db_resume_after_active_memtable_snapshot";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_kib(1),
        memtable_buffer_count: 2,
        num_columns: 1,
        active_memtable_incremental_snapshot_ratio: 0.9,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());
    db.put(0, b"k1", 0, b"v1").unwrap();
    db.put(0, b"k2", 0, b"v2").unwrap();

    let snapshot_id = db.snapshot().unwrap();
    let manifest = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    let manifest_json: JsonValue = serde_json::from_str(&manifest).unwrap();
    let active_segments =
        active_snapshot_segments_from_manifest(&manifest_json).expect("active memtable snapshot");
    assert!(!active_segments.is_empty());
    let db_id = db.id().to_string();
    db.close().unwrap();

    let resumed = Db::resume(config.clone(), db_id.clone()).expect("resume db");
    resumed.put(0, b"k3", 0, b"v3").unwrap();
    resumed.put(0, b"k4", 0, b"v4").unwrap();
    for (key, expected) in [
        (b"k1".as_slice(), b"v1".as_slice()),
        (b"k2".as_slice(), b"v2".as_slice()),
        (b"k3".as_slice(), b"v3".as_slice()),
        (b"k4".as_slice(), b"v4".as_slice()),
    ] {
        let value = resumed
            .get(0, key)
            .unwrap()
            .expect("value present after resume");
        assert_eq!(value[0].as_ref().unwrap().as_ref(), expected);
    }
    resumed.close().unwrap();

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_falls_back_to_sst_when_active_memtable_above_threshold() {
    let root = "/tmp/db_snapshot_active_incremental_fallback";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_kib(1),
        memtable_buffer_count: 2,
        num_columns: 1,
        active_memtable_incremental_snapshot_ratio: 0.05,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);
    for idx in 0..16u8 {
        let key = format!("k{}", idx);
        db.put(0, key.as_bytes(), 0, b"v").unwrap();
    }

    let snapshot_id = db.snapshot().unwrap();
    let manifest = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    let manifest_json: JsonValue = serde_json::from_str(&manifest).unwrap();
    assert_eq!(
        active_snapshot_segments_from_manifest(&manifest_json).unwrap_or_default(),
        Vec::new()
    );
    let level_files: usize = manifest_json
        .get("tree_levels")
        .and_then(|v| v.as_array())
        .map_or(0, |trees| {
            trees
                .iter()
                .map(|levels| {
                    levels.as_array().map_or(0, |levels| {
                        levels
                            .iter()
                            .map(|level| {
                                level
                                    .get("files")
                                    .and_then(|files| files.as_array())
                                    .map_or(0, |files| files.len())
                            })
                            .sum::<usize>()
                    })
                })
                .sum()
        });
    assert!(level_files > 0);

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_auto_expire() {
    let root = "/tmp/db_snapshot_auto_expire";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        snapshot_retention: Some(1),
        snapshot_on_flush: false,
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"v1");
    db.write_batch(batch).unwrap();

    let (first_snapshot_tx, first_snapshot_rx) = std::sync::mpsc::channel();
    let first_id = db
        .snapshot_with_callback(move |result| {
            let _ = first_snapshot_tx.send(result);
        })
        .unwrap();
    let first_snapshot = first_snapshot_rx
        .recv_timeout(ASYNC_TEST_TIMEOUT)
        .expect("first snapshot callback timed out")
        .expect("first snapshot materialization failed");
    assert_eq!(first_id, first_snapshot.snapshot_id);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k2", 0, b"v2");
    db.write_batch(batch).unwrap();

    let second_id = db.snapshot().unwrap();
    let second_manifest = wait_for_manifest_in_db(root, db.id(), second_id);
    let second_manifest_json: JsonValue = serde_json::from_str(&second_manifest).unwrap();
    assert_eq!(
        second_manifest_json
            .get("base_snapshot_id")
            .and_then(|value| value.as_u64()),
        Some(first_id),
        "second snapshot must retain its published incremental base"
    );

    let first_path = format!(
        "{}/{}",
        root,
        bucket_snapshot_manifest_path(db.id(), first_id)
    );
    let second_path = format!(
        "{}/{}",
        root,
        bucket_snapshot_manifest_path(db.id(), second_id)
    );
    let _ = wait_for_manifest_in_db(root, db.id(), first_id);
    assert!(!db.expire_snapshot(first_id).unwrap());
    assert!(db.expire_snapshot(second_id).unwrap());
    wait_for_missing(&first_path);
    wait_for_missing(&second_path);

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_snapshot_retain_skips_auto_expire() {
    let root = "/tmp/db_snapshot_retain_auto";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        snapshot_retention: Some(1),
        snapshot_on_flush: true,
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"v1");
    db.write_batch(batch).unwrap();

    let first_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), first_id);
    assert!(db.retain_snapshot(first_id));

    let mut batch = WriteBatch::new();
    batch.put(0, b"k2", 0, b"v2");
    db.write_batch(batch).unwrap();

    let second_id = db.snapshot().unwrap();
    let _ = wait_for_manifest_in_db(root, db.id(), second_id);

    let _ = wait_for_manifest_in_db(root, db.id(), first_id);
    let _ = wait_for_manifest_in_db(root, db.id(), second_id);
    assert!(db.expire_snapshot(first_id).unwrap());
    assert!(db.expire_snapshot(second_id).unwrap());
    let _ = db.expire_snapshot(first_id).unwrap();

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_scan_put_reads_from_memtable_and_sst() {
    let root = "/tmp/db_it_scan_memtable_sst";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_kib(1),
        memtable_buffer_count: 2,
        num_columns: 1,
        value_separation_threshold: Some(Size::from_const(64)),
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    let huge_sst = vec![b's'; 512];
    let huge_mem = vec![b'm'; 768];

    db.put(0, b"aaa:outside", 0, b"ignore-left").unwrap();
    db.put(0, b"mix:key", 0, b"old").unwrap();
    db.put(0, b"mix:huge-sst", 0, huge_sst.clone()).unwrap();
    for i in 0..200u32 {
        let key = format!("fill:{:04}", i).into_bytes();
        db.put(0, &key, 0, vec![b'f'; 96]).unwrap();
    }
    db.put(0, b"mix:key", 0, b"new").unwrap();
    db.put(0, b"mix:huge-mem", 0, huge_mem.clone()).unwrap();
    db.put(0, b"mix:tail", 0, b"tail").unwrap();
    db.put(0, b"zzz:outside", 0, b"ignore-right").unwrap();

    let iter = db
        .scan(0, b"fill:0000".as_slice()..b"mix;".as_slice())
        .unwrap();
    let mut seen: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    for row in iter {
        let (key, columns) = row.unwrap();
        if let Some(value) = columns[0].as_ref() {
            seen.insert(key.to_vec(), value.to_vec());
        }
    }

    assert_eq!(seen.len(), 204);
    for i in 0..200u32 {
        let key = format!("fill:{:04}", i).into_bytes();
        assert_eq!(
            seen.get(&key).unwrap().as_slice(),
            vec![b'f'; 96].as_slice()
        );
    }
    assert_eq!(seen.get(b"mix:key".as_slice()).unwrap().as_slice(), b"new");
    assert_eq!(
        seen.get(b"mix:huge-sst".as_slice()).unwrap().as_slice(),
        huge_sst.as_slice()
    );
    assert_eq!(
        seen.get(b"mix:huge-mem".as_slice()).unwrap().as_slice(),
        huge_mem.as_slice()
    );
    assert_eq!(
        seen.get(b"mix:tail".as_slice()).unwrap().as_slice(),
        b"tail"
    );
    assert!(!seen.contains_key(b"aaa:outside".as_slice()));
    assert!(!seen.contains_key(b"zzz:outside".as_slice()));

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_scan_put_range_keeps_latest_value() {
    let root = "/tmp/db_it_scan_range_latest";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_kib(1),
        memtable_buffer_count: 2,
        num_columns: 1,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config);

    for i in 0..160u32 {
        let key = format!("r:{:04}", i).into_bytes();
        db.put(0, &key, 0, format!("v:{:04}", i).into_bytes())
            .unwrap();
    }
    db.put(0, b"q:outside", 0, b"left").unwrap();
    db.put(0, b"r:0050", 0, b"latest").unwrap();
    db.put(0, b"s:outside", 0, b"right").unwrap();

    let iter = db
        .scan(0, b"r:0000".as_slice()..b"r:0100".as_slice())
        .unwrap();
    let mut seen: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    for row in iter {
        let (key, columns) = row.unwrap();
        if let Some(value) = columns[0].as_ref() {
            seen.insert(key.to_vec(), value.to_vec());
        }
    }

    assert_eq!(seen.len(), 100);
    assert_eq!(
        seen.get(b"r:0050".as_slice()).unwrap().as_slice(),
        b"latest"
    );
    assert_eq!(
        seen.get(b"r:0000".as_slice()).unwrap().as_slice(),
        b"v:0000"
    );
    assert_eq!(
        seen.get(b"r:0099".as_slice()).unwrap().as_slice(),
        b"v:0099"
    );
    assert!(!seen.contains_key(b"q:outside".as_slice()));
    assert!(!seen.contains_key(b"s:outside".as_slice()));

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_scan_with_column_indices_flush_and_read_only_sst() {
    for num_columns in [3, 8, 16] {
        run_scan_with_column_indices_flush_and_read_only_case(
            "/tmp/db_it_scan_column_indices_flush_ro_sst",
            "sst",
            num_columns,
        );
    }
}

#[test]
#[serial_test::serial(file)]
fn test_db_scan_with_column_indices_flush_and_read_only_parquet() {
    run_scan_with_column_indices_flush_and_read_only_case(
        "/tmp/db_it_scan_column_indices_flush_ro_parquet",
        "parquet",
        3,
    );
}

fn run_scan_with_column_indices_flush_and_read_only_case(
    root: &str,
    data_file_type: &str,
    num_columns: usize,
) {
    cleanup_test_root(root);
    let config = config_with_data_file_type(
        Config {
            volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
            memtable_capacity: Size::from_kib(1),
            memtable_buffer_count: 2,
            num_columns,
            block_cache_size: Size::from_const(0),
            sst_bloom_filter_enabled: true,
            ..Config::default()
        },
        data_file_type,
    );
    let db = open_db(config.clone());

    for i in 0..256u32 {
        let key = format!("proj:{:04}", i).into_bytes();
        for column in 0..num_columns {
            db.put(
                0,
                &key,
                column as u16,
                format!("c{column}-{i:04}").into_bytes(),
            )
            .unwrap();
        }
        if i == 0 {
            // Exercise projection before the explicit snapshot/restore below.
            let row = db
                .scan_with_options(
                    0,
                    b"proj:0000".as_slice()..b"proj:9999".as_slice(),
                    &ScanOptions::for_columns(vec![num_columns - 1]),
                )
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            assert_eq!(
                row.1,
                vec![Some(bytes::Bytes::from(format!(
                    "c{}-0000",
                    num_columns - 1
                )))]
            );
        }
    }
    db.put(0, b"proj:0042", 0, b"c0-updated").unwrap();
    db.put(0, b"proj:0042", 2, b"c2-updated").unwrap();

    let snapshot_id = db.snapshot().unwrap();
    let manifest = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    let manifest_json: JsonValue = serde_json::from_str(&manifest).unwrap();
    let file_types = snapshot_tree_file_types(&manifest_json);
    assert!(
        !file_types.is_empty() && file_types.iter().all(|t| t == data_file_type),
        "expected {data_file_type} files in manifest, got {:?}",
        file_types
    );

    let expected: Vec<_> = (0..num_columns)
        .map(|column| Some(bytes::Bytes::from(format!("c{column}-0000"))))
        .collect();
    let keys = [(0, b"proj:0000".as_slice()), (0, b"missing".as_slice())];
    assert_eq!(db.get(0, b"proj:0000").unwrap(), Some(expected.clone()));
    assert_eq!(
        db.multi_get(&keys).unwrap(),
        vec![Some(expected.clone()), None]
    );
    for (column, value) in expected.iter().enumerate() {
        let options = ReadOptions::for_column(column);
        let projected = Some(vec![value.clone()]);
        assert_eq!(
            db.get_with_options(0, b"proj:0000", &options).unwrap(),
            projected
        );
        assert_eq!(
            db.multi_get_with_options(&keys, &options).unwrap(),
            vec![projected, None]
        );
    }

    let mut scan_options = ScanOptions::for_columns(vec![2, 0]);
    scan_options.read_ahead_bytes = Size::from_const(256);
    let iter = db
        .scan_with_options(
            0,
            b"proj:0000".as_slice()..b"proj:9999".as_slice(),
            &scan_options,
        )
        .unwrap();
    let mut seen: HashMap<Vec<u8>, (Vec<u8>, Vec<u8>)> = HashMap::new();
    for row in iter {
        let (key, columns) = row.unwrap();
        assert_eq!(columns.len(), 2);
        let col2 = columns[0]
            .as_ref()
            .expect("projected col2 present")
            .to_vec();
        let col0 = columns[1]
            .as_ref()
            .expect("projected col0 present")
            .to_vec();
        seen.insert(key.to_vec(), (col2, col0));
    }
    assert_eq!(seen.len(), 256);
    for i in 0..256u32 {
        let key = format!("proj:{:04}", i).into_bytes();
        let expected_col0 = if i == 42 {
            b"c0-updated".to_vec()
        } else {
            format!("c0-{i:04}").into_bytes()
        };
        let expected_col2 = if i == 42 {
            b"c2-updated".to_vec()
        } else {
            format!("c2-{i:04}").into_bytes()
        };
        let (actual_col2, actual_col0) = seen.get(&key).expect("row exists");
        assert_eq!(actual_col2.as_slice(), expected_col2.as_slice());
        assert_eq!(actual_col0.as_slice(), expected_col0.as_slice());
    }

    db.close().unwrap();

    let ro = Db::open_read_only(config, snapshot_id, db.id()).unwrap();
    assert_eq!(ro.get(0, b"proj:0000").unwrap(), Some(expected.clone()));
    assert_eq!(
        ro.multi_get(&keys).unwrap(),
        vec![Some(expected.clone()), None]
    );
    for (column, value) in expected.iter().enumerate() {
        let options = ReadOptions::for_column(column);
        let projected = Some(vec![value.clone()]);
        assert_eq!(
            ro.get_with_options(0, b"proj:0000", &options).unwrap(),
            projected
        );
        assert_eq!(
            ro.multi_get_with_options(&keys, &options).unwrap(),
            vec![projected, None]
        );
    }
    let ro_iter = ro
        .scan_with_options(
            0,
            b"proj:0000".as_slice()..b"proj:9999".as_slice(),
            &ScanOptions::for_columns(vec![2, 0]),
        )
        .unwrap();
    let mut ro_seen = 0usize;
    for row in ro_iter {
        let (key, columns) = row.unwrap();
        assert_eq!(columns.len(), 2);
        let key_str = std::str::from_utf8(key.as_ref()).unwrap();
        let i: u32 = key_str["proj:".len()..].parse().unwrap();
        let expected_col0 = if i == 42 {
            b"c0-updated".to_vec()
        } else {
            format!("c0-{i:04}").into_bytes()
        };
        let expected_col2 = if i == 42 {
            b"c2-updated".to_vec()
        } else {
            format!("c2-{i:04}").into_bytes()
        };
        assert_eq!(
            columns[0]
                .as_ref()
                .expect("projected col2 present")
                .as_ref(),
            expected_col2.as_slice()
        );
        assert_eq!(
            columns[1]
                .as_ref()
                .expect("projected col0 present")
                .as_ref(),
            expected_col0.as_slice()
        );
        ro_seen += 1;
    }
    assert_eq!(ro_seen, 256);

    cleanup_test_root(root);
}

#[test]
#[serial_test::serial(file)]
fn test_db_skiplist_large_write_flush_and_scan() {
    let root = "/tmp/db_it_skiplist_large_scan";
    cleanup_test_root(root);
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        memtable_capacity: Size::from_kib(16),
        memtable_buffer_count: 2,
        memtable_type: MemtableType::Skiplist,
        num_columns: 1,
        l0_file_limit: 2,
        write_stall_limit: None,
        l1_base_bytes: Size::from_kib(64),
        level_size_multiplier: 2,
        max_level: 4,
        block_cache_size: Size::from_const(0),
        sst_bloom_filter_enabled: true,
        ..Config::default()
    };
    let db = open_db(config.clone());

    let mut expected: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    for i in 0..2000u32 {
        let key = format!("scan:{:05}", i).into_bytes();
        let value = vec![b'a' + (i % 26) as u8; 256];
        db.put(0, &key, 0, value.clone()).unwrap();
        expected.insert(key, value);
    }
    db.put(0, b"scan:01000", 0, b"updated-1000").unwrap();
    expected.insert(b"scan:01000".to_vec(), b"updated-1000".to_vec());
    db.put(0, b"scan:01500", 0, b"updated-1500").unwrap();
    expected.insert(b"scan:01500".to_vec(), b"updated-1500".to_vec());

    let snapshot_id = db.snapshot().unwrap();
    let manifest = wait_for_manifest_in_db(root, db.id(), snapshot_id);
    let manifest_json: JsonValue = serde_json::from_str(&manifest).unwrap();
    let level_files: usize = manifest_json
        .get("tree_levels")
        .and_then(|v| v.as_array())
        .map_or(0, |trees| {
            trees
                .iter()
                .filter_map(|levels| levels.as_array())
                .flat_map(|levels| levels.iter())
                .filter_map(|level| level.get("files").and_then(|v| v.as_array()))
                .map(|files| files.len())
                .sum()
        });
    assert!(
        level_files > 0,
        "expected snapshot to include flushed files"
    );

    let iter = db
        .scan(0, b"scan:00000".as_slice()..b"scan:02000".as_slice())
        .unwrap();
    let mut seen: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    for row in iter {
        let (key, columns) = row.unwrap();
        if let Some(value) = columns[0].as_ref() {
            seen.insert(key.to_vec(), value.to_vec());
        }
    }

    assert_eq!(seen.len(), expected.len());
    for (key, value) in expected {
        assert_eq!(seen.get(&key).unwrap().as_slice(), value.as_slice());
    }

    cleanup_test_root(root);
}
