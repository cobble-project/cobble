use super::*;
use crate::MergeOperator;
use crate::db_state::full_bucket_range;
use crate::file::File;
use crate::paths::{GOVERNANCE_MANIFEST_POINTER_NAME, snapshot_active_data_relative_path};
use crate::row_merge::resolve_column_with_vlog;
use crate::snapshot::SnapshotLifecycleState;
use crate::r#type::encode_merge_separated_array;
use crate::vlog::VlogPointer;
use crate::{
    ColumnEvolution, ColumnFamilyOptions, CompactionMode, DbBuilder, DbGovernance, GovernanceMode,
    MemtableType, ReadOptions, RuntimeManifestMode, ScanOptions, TimeProviderKind, TransformSpec,
    U32CounterMergeOperator, U64CounterMergeOperator, VolumeDescriptor, VolumeUsageKind,
    WriteOptions,
};
use bytes::{Bytes, BytesMut};
use serial_test::serial;
use size::Size;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::time::Duration;

fn cleanup_test_root(path: &str) {
    let _ = std::fs::remove_dir_all(path);
}

fn config_with_small_memtable(path: &str) -> Config {
    Config {
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        sst_bloom_filter_enabled: true,
        volumes: VolumeDescriptor::single_volume(format!("file://{}", path)),
        ..Config::default()
    }
}

fn open_db(config: Config) -> Db {
    let total_buckets = config.total_buckets;
    Db::open(
        config,
        std::iter::once(full_bucket_range(total_buckets)).collect(),
    )
    .unwrap()
}

#[test]
fn single_column_memtable_put_preserves_payload_projection_and_owned_results() {
    for memtable_type in [
        MemtableType::Hash,
        MemtableType::Skiplist,
        MemtableType::Vec,
    ] {
        let root = tempfile::tempdir().unwrap();
        let db = open_db(Config {
            memtable_capacity: Size::from_mib(1),
            memtable_type,
            ..config_with_small_memtable(root.path().to_str().unwrap())
        });
        let mut schema = db.update_schema();
        schema.set_column_family_value_has_ttl(None, false).unwrap();
        schema.commit();
        let payload = b"\x00\xffarbitrary-length\x00payload";
        db.put(0, b"binary", 0, payload).unwrap();
        db.put(0, b"empty", 0, b"").unwrap();
        for options in [
            ReadOptions::default(),
            ReadOptions::for_column(0),
            ReadOptions::for_columns(vec![0, 0]),
            ReadOptions::for_columns(vec![]),
        ] {
            let keys = [(0, b"binary".as_slice()), (0, b"empty"), (0, b"missing")];
            let expected = db.multi_get_with_options(&keys, &options).unwrap();
            for ((bucket, key), expected) in keys.iter().zip(expected) {
                assert_eq!(
                    db.get_with_options(*bucket, key, &options).unwrap(),
                    expected,
                    "{memtable_type:?}"
                );
            }
        }
        assert_eq!(db.get(0, b"empty").unwrap(), Some(vec![Some(Bytes::new())]));
        let retained = db.get(0, b"binary").unwrap().unwrap();
        db.put(0, b"binary", 0, b"replacement").unwrap();
        assert_eq!(retained[0].as_deref(), Some(payload.as_slice()));
        assert_eq!(
            db.get(0, b"binary").unwrap().unwrap()[0].as_deref(),
            Some(b"replacement".as_slice())
        );
        db.delete(0, b"empty", 0).unwrap();
        assert_eq!(db.get(0, b"empty").unwrap(), None);
        assert!(
            db.get_with_options(0, b"binary", &ReadOptions::for_column(1))
                .is_err()
        );
        db.advance_truncation_cursor_by_id(0, 0, b"zz").unwrap();
        assert_eq!(db.get(0, b"binary").unwrap(), None);
        db.close().unwrap();
    }
}

#[test]
fn single_column_memtable_put_falls_back_for_merge_delete_ttl_and_vlog() {
    for memtable_type in [
        MemtableType::Hash,
        MemtableType::Skiplist,
        MemtableType::Vec,
    ] {
        for separated in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let db = open_db(Config {
                memtable_capacity: Size::from_mib(1),
                memtable_type,
                ttl_enabled: true,
                time_provider: TimeProviderKind::Manual,
                value_separation_threshold: separated.then(|| Size::from_const(1)),
                snapshot_on_flush: false,
                ..config_with_small_memtable(root.path().to_str().unwrap())
            });
            db.set_time(100);
            db.put(0, b"key", 0, b"old").unwrap();
            db.put_with_options(0, b"ttl", 0, b"older", &WriteOptions::with_ttl(1))
                .unwrap();
            db.memtable_manager.flush_active().unwrap();
            for result in db.memtable_manager.wait_for_flushes() {
                result.unwrap();
            }
            assert_eq!(
                db.get(0, b"key").unwrap().unwrap()[0].as_deref(),
                Some(b"old".as_slice())
            );
            db.put(0, b"key", 0, b"new").unwrap();
            assert_eq!(
                db.get(0, b"key").unwrap().unwrap()[0].as_deref(),
                Some(b"new".as_slice())
            );
            db.merge(0, b"key", 0, b"_operand").unwrap();
            assert_eq!(
                db.get(0, b"key").unwrap().unwrap()[0].as_deref(),
                Some(b"new_operand".as_slice())
            );
            db.delete(0, b"key", 0).unwrap();
            assert_eq!(db.get(0, b"key").unwrap(), None);
            // Valid expiry ordering: the older row expires before the newer terminal Put.
            db.put_with_options(0, b"ttl", 0, b"newer", &WriteOptions::with_ttl(2))
                .unwrap();
            assert_eq!(
                db.get(0, b"ttl").unwrap().unwrap()[0].as_deref(),
                Some(b"newer".as_slice())
            );
            db.set_time(103);
            assert_eq!(db.get(0, b"ttl").unwrap(), None);
            let large = [0x81; 129];
            db.put(0, b"large", 0, large).unwrap();
            assert_eq!(
                db.get(0, b"large").unwrap().unwrap()[0].as_deref(),
                Some(large.as_slice())
            );
            db.memtable_manager.flush_active().unwrap();
            for result in db.memtable_manager.wait_for_flushes() {
                result.unwrap();
            }
            assert_eq!(
                db.get(0, b"large").unwrap().unwrap()[0].as_deref(),
                Some(large.as_slice())
            );
            assert_eq!(db.get(0, b"missing").unwrap(), None);
            db.close().unwrap();
        }
    }
}

#[test]
fn single_column_memtable_put_preserves_same_width_schema_transform() {
    let root = tempfile::tempdir().unwrap();
    let db = open_db(Config {
        memtable_capacity: Size::from_mib(1),
        ..config_with_small_memtable(root.path().to_str().unwrap())
    });
    db.put(0, b"key", 0, b"old").unwrap();
    db.register_schema_transform("suffix", |_spec| {
        Ok(|value: Option<Bytes>| {
            Ok(value.map(|value| [value.as_ref(), b"-evolved"].concat().into()))
        })
    })
    .unwrap();
    let mut schema = db.update_schema();
    schema
        .remap_columns(
            None,
            vec![ColumnEvolution::Source {
                source_index: 0,
                transform: Some(TransformSpec {
                    transform_type: "suffix".into(),
                    spec: Bytes::new(),
                }),
            }],
        )
        .unwrap();
    schema.commit();
    assert_eq!(
        db.get(0, b"key").unwrap().unwrap()[0].as_deref(),
        Some(b"old-evolved".as_slice())
    );
    db.put(0, b"key", 0, b"new").unwrap();
    assert_eq!(
        db.get(0, b"key").unwrap().unwrap()[0].as_deref(),
        Some(b"new".as_slice())
    );
    db.close().unwrap();
}

#[test]
fn full_put_memtable_preserves_multicolumn_projections_and_owned_results() {
    for memtable_type in [
        MemtableType::Hash,
        MemtableType::Skiplist,
        MemtableType::Vec,
    ] {
        let root = tempfile::tempdir().unwrap();
        let db = open_db(Config {
            num_columns: 9,
            memtable_capacity: Size::from_mib(1),
            memtable_type,
            ..config_with_small_memtable(root.path().to_str().unwrap())
        });
        let mut schema = db.update_schema();
        schema.set_column_family_value_has_ttl(None, false).unwrap();
        schema.commit();
        let payloads: Vec<Vec<u8>> = (0..9)
            .map(|index| {
                if index == 4 {
                    vec![]
                } else {
                    vec![0, 255, index]
                }
            })
            .collect();
        db.put_columns_with_options(0, b"key", &payloads, &WriteOptions::default())
            .unwrap();
        let expected: Vec<_> = payloads
            .iter()
            .map(|data| Some(Bytes::copy_from_slice(data)))
            .collect();
        assert_eq!(db.get(0, b"key").unwrap(), Some(expected));
        for projection in [
            None,
            Some((0..9).collect()),
            Some((0..9).rev().collect()),
            Some(vec![0, 0, 8]),
            Some(vec![4]),
            Some(vec![]),
        ] {
            let options = projection.map(ReadOptions::for_columns).unwrap_or_default();
            let keys = [(0, b"key".as_slice()), (0, b"missing")];
            let reference = db.multi_get_with_options(&keys, &options).unwrap();
            for ((bucket, key), expected) in keys.iter().zip(reference) {
                assert_eq!(
                    db.get_with_options(*bucket, key, &options).unwrap(),
                    expected
                );
            }
        }
        let retained = db.get(0, b"key").unwrap().unwrap();
        let first_ptr = retained[0].as_ref().unwrap().as_ptr() as usize;
        // Full rows retain the canonical inter-column tag/length gaps in one shared buffer.
        assert_eq!(
            retained[1].as_ref().unwrap().as_ptr() as usize,
            first_ptr + payloads[0].len() + 5
        );
        let identity = db
            .get_with_options(0, b"key", &ReadOptions::for_columns((0..9).collect()))
            .unwrap()
            .unwrap();
        assert_eq!(identity, retained);
        assert_eq!(
            identity[1].as_ref().unwrap().as_ptr() as usize,
            identity[0].as_ref().unwrap().as_ptr() as usize + payloads[0].len() + 5
        );
        db.put_columns_with_options(0, b"key", &[b"new"; 9], &WriteOptions::default())
            .unwrap();
        for (value, expected) in retained.iter().zip(&payloads) {
            assert_eq!(value.as_deref(), Some(expected.as_slice()));
        }
        db.close().unwrap();
    }
}

#[test]
fn full_put_memtable_falls_back_for_partial_merge_delete_ttl_vlog_and_sst() {
    for memtable_type in [
        MemtableType::Hash,
        MemtableType::Skiplist,
        MemtableType::Vec,
    ] {
        for separated in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let db = open_db(Config {
                num_columns: 3,
                memtable_capacity: Size::from_mib(1),
                memtable_type,
                ttl_enabled: true,
                time_provider: TimeProviderKind::Manual,
                value_separation_threshold: separated.then(|| Size::from_const(1)),
                snapshot_on_flush: false,
                ..config_with_small_memtable(root.path().to_str().unwrap())
            });
            db.set_time(100);
            let base = [b"base-0".as_slice(), b"base-1", b"base-2"];
            db.put_columns_with_options(0, b"key", &base, &WriteOptions::default())
                .unwrap();
            db.put_columns_with_options(0, b"ttl", &base, &WriteOptions::with_ttl(1))
                .unwrap();
            db.memtable_manager.flush_active().unwrap();
            for result in db.memtable_manager.wait_for_flushes() {
                result.unwrap();
            }
            assert_eq!(
                db.get(0, b"key").unwrap().unwrap()[2].as_deref(),
                Some(base[2])
            );
            db.put_columns_with_options(0, b"active-merge", &base, &WriteOptions::default())
                .unwrap();
            db.merge(0, b"active-merge", 0, b"_operand").unwrap();
            let merged = db.get(0, b"active-merge").unwrap().unwrap();
            assert_eq!(merged[0].as_deref(), Some(b"base-0_operand".as_slice()));
            assert_eq!(merged[1].as_deref(), Some(base[1]));
            db.put(0, b"key", 1, b"changed").unwrap();
            let partial = db.get(0, b"key").unwrap().unwrap();
            assert_eq!(partial[0].as_deref(), Some(base[0]));
            assert_eq!(partial[1].as_deref(), Some(b"changed".as_slice()));
            assert_eq!(partial[2].as_deref(), Some(base[2]));
            db.merge(0, b"key", 0, b"_operand").unwrap();
            db.delete(0, b"key", 2).unwrap();
            let expected = vec![
                Some(Bytes::from_static(b"base-0_operand")),
                Some(Bytes::from_static(b"changed")),
                None,
            ];
            assert_eq!(db.get(0, b"key").unwrap(), Some(expected.clone()));
            assert_eq!(db.multi_get(&[(0, b"key")]).unwrap(), vec![Some(expected)]);
            db.put_columns_with_options(0, b"ttl", &[b"new"; 3], &WriteOptions::with_ttl(2))
                .unwrap();
            assert_eq!(
                db.get(0, b"ttl").unwrap().unwrap()[0].as_deref(),
                Some(b"new".as_slice())
            );
            db.set_time(103);
            assert_eq!(db.get(0, b"ttl").unwrap(), None);
            db.put_columns_with_options(0, b"full", &base, &WriteOptions::default())
                .unwrap();
            assert_eq!(
                db.get(0, b"full").unwrap(),
                db.multi_get(&[(0, b"full")]).unwrap().pop().unwrap()
            );
            db.memtable_manager.flush_active().unwrap();
            for result in db.memtable_manager.wait_for_flushes() {
                result.unwrap();
            }
            assert_eq!(
                db.get(0, b"full").unwrap().unwrap()[0].as_deref(),
                Some(base[0])
            );
            db.close().unwrap();
        }
    }
}

#[test]
fn full_put_memtable_preserves_multicolumn_schema_remapping() {
    let root = tempfile::tempdir().unwrap();
    let db = open_db(Config {
        num_columns: 2,
        memtable_capacity: Size::from_mib(1),
        ..config_with_small_memtable(root.path().to_str().unwrap())
    });
    db.put_columns_with_options(
        0,
        b"key",
        &[b"left".as_slice(), b"right"],
        &WriteOptions::default(),
    )
    .unwrap();
    let mut schema = db.update_schema();
    schema
        .remap_columns(
            None,
            vec![
                ColumnEvolution::Source {
                    source_index: 1,
                    transform: None,
                },
                ColumnEvolution::Source {
                    source_index: 0,
                    transform: None,
                },
            ],
        )
        .unwrap();
    schema.commit();
    assert_eq!(
        db.get(0, b"key").unwrap(),
        Some(vec![
            Some(Bytes::from_static(b"right")),
            Some(Bytes::from_static(b"left"))
        ])
    );
    db.put_columns_with_options(
        0,
        b"key",
        &[b"new-left".as_slice(), b"new-right"],
        &WriteOptions::default(),
    )
    .unwrap();
    assert_eq!(
        db.get(0, b"key").unwrap().unwrap()[0].as_deref(),
        Some(b"new-left".as_slice())
    );
    db.close().unwrap();
}

fn runtime_manifest_store(db: &Db) -> crate::runtime_manifest::RuntimeManifestStore {
    crate::runtime_manifest::RuntimeManifestStore::new(Arc::clone(&db.file_manager))
}

#[test]
#[serial(file)]
fn dedicated_compactor_reads_tiered_runtime_manifest_replica() {
    let root = tempfile::tempdir().unwrap();
    let high_root = root.path().join("high");
    let low_root = root.path().join("low");
    let config = Config {
        volumes: vec![
            VolumeDescriptor::new(
                format!("file://{}", high_root.display()),
                vec![
                    VolumeUsageKind::PrimaryDataPriorityHigh,
                    VolumeUsageKind::Meta,
                ],
            ),
            VolumeDescriptor::new(
                format!("file://{}", low_root.display()),
                vec![VolumeUsageKind::PrimaryDataPriorityLow],
            ),
        ],
        memtable_capacity: Size::from_mib(1),
        base_file_size: Size::from_mib(1),
        l0_file_limit: 2,
        compaction_mode: CompactionMode::Dedicated,
        compaction_policy: crate::CompactionPolicyKind::RoundRobin,
        ..Config::default()
    };
    let db_id = "tiered-runtime-manifest";
    let db = DbBuilder::new(config.clone())
        .db_id(db_id)
        .bucket_ranges(std::iter::once(full_bucket_range(config.total_buckets)).collect())
        .open()
        .unwrap();
    // This tests the durable replica route, not watermark scheduling. Stop the
    // periodic worker so backfill cannot race the explicitly controlled move.
    if let Some(worker) = &db.primary_tiering_worker {
        worker.stop();
        worker.join();
    }
    let value = vec![b'v'; 1024];
    for batch in 0..3 {
        for i in 0..4 {
            db.put(0, format!("key-{batch}-{i}").as_bytes(), 0, &value)
                .unwrap();
        }
        db.memtable_manager.flush_active().unwrap();
        let results = db.memtable_manager.wait_for_flushes();
        assert_eq!(results.len(), 1);
        results.into_iter().next().unwrap().unwrap();
    }
    db.runtime_manifest_publisher
        .as_ref()
        .unwrap()
        .publish_current()
        .unwrap();
    let store = runtime_manifest_store(&db);
    let before = store.load_current().unwrap().unwrap();
    let files: Vec<_> = before
        .manifest
        .tree_levels
        .iter()
        .flatten()
        .flat_map(|level| &level.files)
        .collect();
    assert_eq!(files.len(), 3);
    let low_volume = db
        .file_manager
        .data_volumes
        .iter()
        .find(|volume| !volume.supports_meta)
        .unwrap();
    for file in &files {
        assert!(
            file.path
                .starts_with(&format!("file://{}/", high_root.display()))
        );
        // Same move implementation as the background worker: copy, publish the
        // new durable route, then retire the old replica, all before returning.
        assert!(
            db.file_manager
                .move_file_to_primary_volume(file.file_id, low_volume)
                .unwrap()
        );
        assert!(
            db.file_manager
                .get_logical_file(file.file_id)
                .unwrap()
                .replica_at_absolute_path(&file.path)
                .is_none()
        );
        // Physical deletion is asynchronous. Remove any residual source now so
        // planner validation cannot accidentally succeed through the old path.
        match std::fs::remove_file(file.path.strip_prefix("file://").unwrap()) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => panic!("remove retired source: {err}"),
        }
    }
    // Do not publish here: the move itself must persist the new route before
    // deleting the source. Check resolved manifests, including delta chains.
    let after = store.load_current().unwrap().unwrap();
    assert!(after.generation > before.generation);
    let moved: Vec<_> = after
        .manifest
        .tree_levels
        .iter()
        .flatten()
        .flat_map(|level| &level.files)
        .collect();
    assert_eq!(moved.len(), files.len());
    for file in moved {
        assert!(files.iter().any(|source| source.file_id == file.file_id));
        assert!(
            file.path
                .starts_with(&format!("file://{}/", low_root.display()))
        );
        assert!(std::path::Path::new(file.path.strip_prefix("file://").unwrap()).is_file());
    }
    let planner = crate::DedicatedCompactionPlanner::open(config, db_id).unwrap();
    assert!(matches!(
        planner.plan().unwrap(),
        crate::DedicatedCompactionPlanning::Plan(_)
    ));
    for batch in 0..3 {
        for i in 0..4 {
            assert_eq!(
                db.get(0, format!("key-{batch}-{i}").as_bytes())
                    .unwrap()
                    .unwrap()[0]
                    .as_deref(),
                Some(value.as_slice())
            );
        }
    }
    db.close().unwrap();
}

#[test]
#[serial(file)]
fn snapshot_schema_is_fixed_when_snapshot_starts() {
    let root = "/tmp/db_snapshot_schema_cut";
    cleanup_test_root(root);
    let db = open_db(config_with_small_memtable(root));
    let schema_at_start = db.current_schema().version();

    let snapshot_id = db
        .create_snapshot_and_wait_with_before_flush("schema cut test", |_| {
            let mut builder = db.update_schema();
            builder.add_column(1, None, None, None)?;
            let committed = builder.commit();
            assert!(committed.version() > schema_at_start);
            Ok(())
        })
        .unwrap();

    let manifest = load_manifest_for_snapshot(&db.file_manager, snapshot_id).unwrap();
    assert_eq!(manifest.latest_schema_id, schema_at_start);

    let next_snapshot_id = db.create_snapshot_and_wait("schema cut follow-up").unwrap();
    let next_manifest = load_manifest_for_snapshot(&db.file_manager, next_snapshot_id).unwrap();
    assert_eq!(
        next_manifest.latest_schema_id,
        db.current_schema().version()
    );

    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn writer_persists_plain_db_properties_without_volume_credentials() {
    let root = "/tmp/db_writer_properties";
    cleanup_test_root(root);
    let mut volume = VolumeDescriptor::single_volume(format!("file://{root}")).remove(0);
    volume.access_id = Some("writer-ak".to_string());
    volume.secret_key = Some("writer-sk".to_string());
    let config = Config {
        volumes: vec![volume],
        l0_file_limit: 9,
        ..Config::default()
    };
    let db = DbBuilder::new(config.clone())
        .bucket_ranges(vec![0..=0])
        .db_id("properties-shard")
        .open()
        .unwrap();
    let properties_reader = db
        .file_manager
        .open_metadata_file_reader_untracked("PROPERTIES")
        .unwrap();
    let contents = String::from_utf8(
        properties_reader
            .read_at(0, properties_reader.size())
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    let parsed: toml::Value = toml::from_str(&contents).unwrap();

    assert_eq!(parsed["db_id"].as_str(), Some("properties-shard"));
    assert_eq!(parsed["config"]["l0_file_limit"].as_integer(), Some(9));
    assert!(parsed["config"]["volumes"][0].get("access_id").is_none());
    assert!(parsed["config"]["volumes"][0].get("secret_key").is_none());
    assert!(!contents.contains("writer-ak"));
    assert!(!contents.contains("writer-sk"));

    db.close().unwrap();

    let mut restarted_config = config;
    restarted_config.l0_file_limit = 15;
    restarted_config.volumes[0].access_id = Some("rotated-ak".to_string());
    restarted_config.volumes[0].secret_key = Some("rotated-sk".to_string());
    let restarted = DbBuilder::new(restarted_config)
        .bucket_ranges(vec![0..=0])
        .db_id("properties-shard")
        .open()
        .unwrap();
    let properties_reader = restarted
        .file_manager
        .open_metadata_file_reader_untracked("PROPERTIES")
        .unwrap();
    let refreshed_contents = String::from_utf8(
        properties_reader
            .read_at(0, properties_reader.size())
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    let refreshed: toml::Value = toml::from_str(&refreshed_contents).unwrap();

    assert_eq!(refreshed["config"]["l0_file_limit"].as_integer(), Some(15));
    assert!(!refreshed_contents.contains("rotated-ak"));
    assert!(!refreshed_contents.contains("rotated-sk"));

    restarted.close().unwrap();
    cleanup_test_root(root);
}

fn wait_for_runtime_generation_at_least(
    store: &crate::runtime_manifest::RuntimeManifestStore,
    generation: u64,
) -> crate::runtime_manifest::LoadedRuntimeManifest {
    for _ in 0..100 {
        if let Some(current) = store.load_current().unwrap()
            && current.generation >= generation
        {
            return current;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("runtime manifest did not reach generation {generation}");
}

type GovernanceCall = (String, Vec<RangeInclusive<u16>>, u32);

#[derive(Default)]
struct RecordingGovernance {
    register_calls: Mutex<Vec<GovernanceCall>>,
    unregister_calls: Mutex<Vec<String>>,
}

impl DbGovernance for RecordingGovernance {
    fn register_db(
        &self,
        db_id: &str,
        ranges: &[RangeInclusive<u16>],
        total_buckets: u32,
    ) -> Result<()> {
        self.register_calls
            .lock()
            .expect("recording governance register lock")
            .push((db_id.to_string(), ranges.to_vec(), total_buckets));
        Ok(())
    }

    fn unregister_db(&self, db_id: &str) -> Result<()> {
        self.unregister_calls
            .lock()
            .expect("recording governance unregister lock")
            .push(db_id.to_string());
        Ok(())
    }
}

#[test]
fn reconfigure_memory_drains_accesses_and_rotates_only_on_buffer_shrink() {
    let root = tempfile::tempdir().unwrap();
    let db = open_db(Config {
        snapshot_on_flush: true,
        active_memtable_incremental_snapshot_ratio: 1.0,
        memtable_capacity: Size::from_kib(8),
        block_cache_size: Size::from_mib(1),
        ..config_with_small_memtable(root.path().to_str().unwrap())
    });
    db.put(0, b"k", 0, b"v").unwrap();
    let mut budget = db.memory_usage().budget;
    budget.block_cache_size = Size::from_const(0);
    db.reconfigure_memory(budget).unwrap();
    budget.memtable_buffer_count = 3;
    db.reconfigure_memory(budget).unwrap();
    assert!(db.memtable_manager.wait_for_flushes().is_empty());

    budget.memtable_buffer_count = 2;
    std::thread::scope(|scope| {
        let cursor = db.scan_bounds(0, None, None).unwrap();
        let resize = scope.spawn(|| db.reconfigure_memory(budget));
        db.db_lifecycle.wait_for_access_waiters(1);
        assert!(matches!(db.get(0, b"k"), Err(Error::InvalidState(_))));
        assert!(matches!(
            db.put(0, b"k", 0, b"x"),
            Err(Error::InvalidState(_))
        ));
        drop(cursor);
        resize.join().unwrap().unwrap();
    });
    // Even with incremental snapshots enabled, the old active must reach L0.
    let results = db.memtable_manager.wait_for_flushes();
    assert!(matches!(results.as_slice(), [Ok(_)]));
    assert_eq!(db.lsm_tree.level_files(0).len(), 1);
    assert_eq!(
        db.get(0, b"k").unwrap().unwrap()[0].as_deref(),
        Some(&b"v"[..])
    );

    budget.memtable_buffer_count = 1;
    db.reconfigure_memory(budget).unwrap();
    // Only the non-empty shrink should have created an automatic snapshot.
    assert_eq!(db.create_snapshot_and_wait("after resize").unwrap(), 1);
    db.put(0, b"k", 0, b"updated").unwrap();
    db.close().unwrap();
}

#[test]
fn reconfigure_memory_keeps_existing_blocks_and_disables_admission_at_zero() {
    assert!(MemoryBudget::from_bytes(u64::MAX, 1).is_err());
    assert!(MemoryBudget::from_bytes(0, 0).is_err());
    let root = tempfile::tempdir().unwrap();
    let mut config = config_with_small_memtable(root.path().to_str().unwrap());
    config.block_cache_size = Size::from_const(0);
    config.memtable_capacity = Size::from_kib(8);
    let db = open_db(config);
    let initial = db.memory_usage();
    assert_eq!(initial.memtable_budget, Size::from_kib(16));
    assert_eq!(initial.memtable_used, Size::from_kib(8));

    db.put(0, b"k", 0, b"v").unwrap();
    db.create_snapshot_and_wait("memory budget test").unwrap();
    let read = || {
        assert_eq!(
            db.get(0, b"k").unwrap().unwrap()[0].as_deref(),
            Some(&b"v"[..])
        )
    };
    read();
    assert_eq!(db.memory_usage().block_cache_used, Size::from_const(0));

    let mut budget = MemoryBudget {
        block_cache_size: Size::from_mib(1),
        memtable_buffer_count: 3,
    };
    db.reconfigure_memory(budget).unwrap();
    read();
    let warm = db.memory_usage();
    assert_eq!(warm.budget, budget);
    assert_eq!(warm.memtable_budget, Size::from_kib(24));
    assert!(warm.block_cache_used.bytes() > 0);

    for invalid in [
        MemoryBudget {
            memtable_buffer_count: 0,
            ..initial.budget
        },
        MemoryBudget {
            memtable_buffer_count: usize::MAX,
            ..initial.budget
        },
        MemoryBudget {
            block_cache_size: Size::from_const(-1),
            ..initial.budget
        },
    ] {
        assert!(db.reconfigure_memory(invalid).is_err());
        assert_eq!(db.memory_usage().budget, budget);
    }
    budget.block_cache_size = Size::from_mib(2);
    db.reconfigure_memory(budget).unwrap();
    assert_eq!(db.memory_usage().block_cache_used, warm.block_cache_used);
    budget.block_cache_size = Size::from_const(8);
    db.reconfigure_memory(budget).unwrap();
    assert!(db.memory_usage().block_cache_used.bytes() <= 8);
    db.reconfigure_memory(initial.budget).unwrap();
    read();
    assert_eq!(db.memory_usage().block_cache_used, Size::from_const(0));
    db.reconfigure_memory(warm.budget).unwrap();
    read();
    assert!(db.memory_usage().block_cache_used.bytes() > 0);
    db.close().unwrap();
    assert!(matches!(
        db.reconfigure_memory(warm.budget),
        Err(Error::InvalidState(_))
    ));
}

#[test]
#[serial(file)]
fn test_db_rejects_mutation_and_read_after_close() {
    let root = "/tmp/db_state_after_close";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config);
    db.put(0, b"k1", 0, b"v1").unwrap();
    db.close().unwrap();
    db.close().unwrap();

    let put_err = db.put(0, b"k2", 0, b"v2").unwrap_err();
    assert!(matches!(put_err, Error::InvalidState(_)));
    let get_err = db.get(0, b"k1").unwrap_err();
    assert!(matches!(get_err, Error::InvalidState(_)));
    let snapshot_err = db.snapshot().unwrap_err();
    assert!(matches!(snapshot_err, Error::InvalidState(_)));
    let cancel_err = db.cancel_snapshot(0).unwrap_err();
    assert!(matches!(cancel_err, Error::InvalidState(_)));
    assert!(!db.retain_snapshot(0));

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_cancel_snapshot_returns_cancelled_error_and_consumes_snapshot_id() {
    let root = "/tmp/db_cancel_snapshot";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config);
    for i in 0..256 {
        let key = format!("k-{i}");
        let value = format!("value-{i}");
        db.put(0, key.as_bytes(), 0, value.as_bytes()).unwrap();
    }

    let (tx, rx) = mpsc::channel();
    let snapshot_id = db
        .snapshot_with_callback(move |result| {
            tx.send(result).expect("send cancelled snapshot result");
        })
        .unwrap();

    assert!(db.cancel_snapshot(snapshot_id).unwrap());
    let callback_result = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("receive cancelled snapshot result");
    assert!(matches!(callback_result, Err(Error::CancelledError(_))));
    let _ = db.memtable_manager.wait_for_flushes();
    assert!(
        db.snapshot_manager
            .wait_for_materialization(Duration::from_secs(10))
    );
    assert!(!db.expire_snapshot(snapshot_id).unwrap());
    let manifest_path = db
        .file_manager
        .metadata_path(&snapshot_manifest_name(snapshot_id));
    let active_data_path = db
        .file_manager
        .metadata_path(&snapshot_active_data_relative_path(snapshot_id));
    assert!(
        !db.file_manager
            .has_metadata_file(&snapshot_manifest_name(snapshot_id))
    );
    assert!(
        !db.file_manager
            .meta_volume
            .fs()
            .exists(&manifest_path)
            .expect("check cancelled snapshot manifest")
    );
    assert!(
        !db.file_manager
            .meta_volume
            .fs()
            .exists(&active_data_path)
            .expect("check cancelled active snapshot data")
    );

    let next_snapshot_id = db.snapshot().unwrap();
    assert_eq!(snapshot_id + 1, next_snapshot_id);

    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_cancel_snapshot_returns_false_once_publication_starts() {
    let root = "/tmp/db_cancel_snapshot_after_publication_start";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config);

    let snapshot = db.snapshot_manager.create_snapshot(None);
    assert_eq!(snapshot.try_begin_publication(), Ok(()));

    assert!(!db.cancel_snapshot(snapshot.id).unwrap());
    assert!(db.expire_snapshot(snapshot.id).unwrap());
    assert_eq!(
        snapshot.lifecycle_state(),
        SnapshotLifecycleState::CommitStartedExpireRequested
    );

    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn cancelled_snapshot_preserves_retained_schema_before_and_after_capture() {
    for (cancel_before_capture, persist_before_cancel) in
        [(true, false), (false, false), (false, true)]
    {
        let root = tempfile::tempdir().unwrap();
        let config = Config {
            volumes: VolumeDescriptor::single_volume(format!("file://{}", root.path().display())),
            total_buckets: 4,
            num_columns: 1,
            memtable_capacity: Size::from_mib(16),
            snapshot_retention: None,
            ..Config::default()
        };
        let db = open_db(config.clone());
        db.put(0, b"retained", 0, b"checkpoint-one").unwrap();
        db.switch_memtable_type(MemtableType::Skiplist, true)
            .unwrap();
        let first = db
            .create_snapshot_and_wait("retained schema regression")
            .unwrap();
        assert!(db.retain_snapshot(first));
        let schema_path = root.path().join(db.id()).join("schema/schema-0");
        assert!(schema_path.exists());
        let mut builder = db.update_schema();
        builder.add_column(1, None, None, None).unwrap();
        builder.commit();

        let pending = db.snapshot_manager.create_snapshot(None);
        if cancel_before_capture {
            assert!(db.cancel_snapshot(pending.id).unwrap());
            assert!(!db.cancel_snapshot(pending.id).unwrap());
        }
        let captured = db.snapshot_manager.finish_snapshot(
            pending.id,
            &db.db_state.load(),
            Vec::new(),
            &db.db_state,
            None,
            0,
            None,
        );
        assert_eq!(captured, !cancel_before_capture);
        if !cancel_before_capture {
            if persist_before_cancel {
                db.schema_manager
                    .persist_schemas_up_to(&db.file_manager, 1)
                    .unwrap();
                assert!(schema_path.with_file_name("schema-1").exists());
            }
            assert!(db.cancel_snapshot(pending.id).unwrap());
            assert!(!db.cancel_snapshot(pending.id).unwrap());
            assert!(matches!(
                db.snapshot_manager.materialize(pending.id),
                Err(Error::CancelledError(_))
            ));
        }
        assert!(!db.cancel_snapshot(pending.id).unwrap());
        assert!(!db.expire_snapshot(pending.id).unwrap());
        assert!(!schema_path.with_file_name("schema-1").exists());
        assert!(!db.expire_snapshot(pending.id).unwrap());
        assert!(
            schema_path.exists(),
            "cancel_before_capture={cancel_before_capture}"
        );
        let id = db.id().to_string();
        db.close().unwrap();
        drop(db);
        let reopened = DbBuilder::new(config)
            .db_id(id)
            .resume_from_snapshot(first)
            .unwrap();
        assert_eq!(
            reopened.get(0, b"retained").unwrap().unwrap()[0].as_deref(),
            Some(&b"checkpoint-one"[..])
        );
        assert_eq!(reopened.current_schema().version(), 0);
        reopened.close().unwrap();
    }
}

#[test]
#[serial(file)]
fn test_failed_snapshot_completes_callback_and_releases_snapshot() {
    let root = "/tmp/db_failed_snapshot_callback";
    cleanup_test_root(root);
    let db = open_db(config_with_small_memtable(root));
    let (tx, rx) = mpsc::channel();
    let snapshot = db
        .snapshot_manager
        .create_snapshot(Some(Arc::new(move |result| {
            tx.send(result).expect("send failed snapshot result");
        })));

    db.snapshot_manager.fail_snapshot(
        snapshot.id,
        Error::IoError("flush worker failed before materialization".to_string()),
    );

    let callback_result = rx
        .recv_timeout(Duration::from_secs(1))
        .expect("receive failed snapshot result");
    assert!(matches!(callback_result, Err(Error::IoError(_))));
    assert!(!db.expire_snapshot(snapshot.id).unwrap());

    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_zero_snapshot_retention_fails_before_db_runtime_start() {
    let root = "/tmp/db_zero_snapshot_retention";
    cleanup_test_root(root);
    let db_id = "zero-snapshot-retention";
    let mut invalid = config_with_small_memtable(root);
    invalid.snapshot_retention = Some(0);
    let total_buckets = invalid.total_buckets;
    let error = match DbBuilder::new(invalid)
        .db_id(db_id)
        .bucket_ranges(vec![full_bucket_range(total_buckets)])
        .open()
    {
        Ok(db) => {
            db.close().unwrap();
            panic!("zero snapshot retention unexpectedly opened a DB")
        }
        Err(error) => error,
    };
    assert!(matches!(error, Error::ConfigError(_)));
    assert!(error.to_string().contains("snapshot_retention"));
    assert!(
        !std::path::Path::new(root).join(db_id).exists(),
        "invalid retention must fail before the DB runtime creates its root"
    );

    let mut valid = config_with_small_memtable(root);
    valid.snapshot_retention = Some(1);
    let total_buckets = valid.total_buckets;
    let db = DbBuilder::new(valid)
        .db_id(db_id)
        .bucket_ranges(vec![full_bucket_range(total_buckets)])
        .open()
        .expect("retention of one snapshot is valid");
    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_snapshot_callback_completes_when_flush_worker_is_unavailable() {
    let root = "/tmp/db_snapshot_flush_worker_unavailable";
    cleanup_test_root(root);
    let db = open_db(config_with_small_memtable(root));
    db.memtable_manager.force_close();

    let (tx, rx) = mpsc::channel();
    let err = db
        .snapshot_with_callback(move |result| {
            tx.send(result).expect("send failed snapshot result");
        })
        .unwrap_err();
    assert!(matches!(err, Error::IoError(_)));
    let callback_result = rx
        .recv_timeout(Duration::from_secs(1))
        .expect("receive failed snapshot result");
    assert!(matches!(callback_result, Err(Error::IoError(_))));

    db.force_close();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_snapshot_completes_while_writer_rotates_multiple_memtables() {
    let root = "/tmp/db_snapshot_continuous_writes";
    cleanup_test_root(root);
    let primary = format!("file://{root}/primary");
    let snapshot = format!("file://{root}/snapshot");
    let db = Arc::new(open_db(Config {
        memtable_capacity: Size::from_kib(8),
        memtable_buffer_count: 2,
        l0_file_limit: 64,
        file_transfer_concurrency: 2,
        num_columns: 1,
        volumes: vec![
            VolumeDescriptor::new(primary, vec![VolumeUsageKind::PrimaryDataPriorityHigh]),
            VolumeDescriptor::new(
                snapshot,
                vec![VolumeUsageKind::Snapshot, VolumeUsageKind::Meta],
            ),
        ],
        ..Config::default()
    }));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer_db = Arc::clone(&db);
    let writer_stop = Arc::clone(&stop);
    let writer = std::thread::spawn(move || {
        let value = vec![b'v'; 512];
        let mut index = 0_u64;
        while !writer_stop.load(AtomicOrdering::Relaxed) {
            let key = format!("key-{}", index % 256);
            writer_db.put(0, key.as_bytes(), 0, &value)?;
            index += 1;
            if index.is_multiple_of(64) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        Ok::<(), Error>(())
    });

    std::thread::sleep(Duration::from_millis(50));
    let (tx, rx) = mpsc::channel();
    let mut snapshot_id = None;
    let snapshot_result = (|| -> Result<(u64, Result<crate::ShardSnapshotMetadata>)> {
        let id = db.snapshot_with_callback(move |result| {
            let _ = tx.send(result);
        })?;
        snapshot_id = Some(id);
        let result = rx.recv_timeout(Duration::from_secs(5)).map_err(|err| {
            Error::IoError(format!(
                "snapshot did not complete while writes continued: {err}"
            ))
        })?;
        Ok((id, result))
    })();
    stop.store(true, AtomicOrdering::Relaxed);
    let writer_result = writer.join().expect("continuous writer did not panic");

    if let Err(err) = &snapshot_result {
        if let Some(snapshot_id) = snapshot_id {
            let _ = db.cancel_snapshot(snapshot_id);
        }
        db.force_close();
        cleanup_test_root(root);
        panic!("snapshot result: {err}");
    }
    let (snapshot_id, result) = snapshot_result.expect("snapshot result");
    writer_result.expect("continuous writer result");
    assert!(result.is_ok(), "snapshot result: {result:?}");
    assert!(db.expire_snapshot(snapshot_id).unwrap());
    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_concurrent_snapshots_follow_id_order_during_writes() {
    const WRITER_COUNT: usize = 3;
    const SNAPSHOT_COUNT: usize = 8;
    const WRITES_PER_WRITER: usize = 300;

    let root = "/tmp/db_concurrent_snapshots";
    cleanup_test_root(root);
    let db = Arc::new(open_db(Config {
        memtable_capacity: Size::from_kib(8),
        memtable_buffer_count: 4,
        l0_file_limit: 128,
        write_stall_limit: Some(128),
        snapshot_retention: None,
        num_columns: 1,
        volumes: VolumeDescriptor::single_volume(format!("file://{root}")),
        ..Config::default()
    }));
    let start = Arc::new(Barrier::new(WRITER_COUNT + SNAPSHOT_COUNT + 1));

    let writers = (0..WRITER_COUNT)
        .map(|writer_id| {
            let writer_db = Arc::clone(&db);
            let writer_start = Arc::clone(&start);
            std::thread::spawn(move || {
                writer_start.wait();
                for sequence in 0..WRITES_PER_WRITER {
                    let key = format!("snapshot-writer-{writer_id}-{sequence:04}");
                    let value = vec![b'a' + writer_id as u8; 128];
                    writer_db
                        .put(0, key.as_bytes(), 0, &value)
                        .expect("write during concurrent snapshots");
                    if sequence.is_multiple_of(32) {
                        std::thread::yield_now();
                    }
                }
            })
        })
        .collect::<Vec<_>>();

    let snapshots = (0..SNAPSHOT_COUNT)
        .map(|snapshot_thread| {
            let snapshot_db = Arc::clone(&db);
            let snapshot_start = Arc::clone(&start);
            std::thread::spawn(move || {
                snapshot_start.wait();
                std::thread::sleep(Duration::from_millis((snapshot_thread % 4) as u64));
                let (tx, rx) = mpsc::channel();
                let snapshot_id = snapshot_db
                    .snapshot_with_callback(move |result| {
                        let _ = tx.send(result);
                    })
                    .expect("create concurrent snapshot");
                let input = rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("concurrent snapshot callback")
                    .expect("materialize concurrent snapshot");
                assert_eq!(input.snapshot_id, snapshot_id);
                assert!(snapshot_db.retain_snapshot(snapshot_id));
                snapshot_id
            })
        })
        .collect::<Vec<_>>();

    start.wait();
    for writer in writers {
        writer.join().expect("snapshot writer did not panic");
    }
    let mut snapshot_ids = snapshots
        .into_iter()
        .map(|snapshot| snapshot.join().expect("snapshot thread did not panic"))
        .collect::<Vec<_>>();
    snapshot_ids.sort_unstable();
    snapshot_ids.dedup();
    assert_eq!(snapshot_ids.len(), SNAPSHOT_COUNT);

    let mut previous_seq_id = None;
    for snapshot_id in &snapshot_ids {
        let manifest = load_manifest_for_snapshot(&db.file_manager, *snapshot_id)
            .expect("load concurrent snapshot manifest");
        if let Some(previous) = previous_seq_id {
            assert!(
                manifest.seq_id >= previous,
                "snapshot id order regressed from seq {previous} to {} at id {snapshot_id}",
                manifest.seq_id
            );
        }
        previous_seq_id = Some(manifest.seq_id);
    }

    for snapshot_id in snapshot_ids {
        assert!(db.expire_snapshot(snapshot_id).unwrap());
    }
    for writer_id in 0..WRITER_COUNT {
        for sequence in 0..WRITES_PER_WRITER {
            let key = format!("snapshot-writer-{writer_id}-{sequence:04}");
            assert!(db.get(0, key.as_bytes()).unwrap().is_some());
        }
    }
    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_single_writer_with_concurrent_gets_and_scans_across_memtable_rotation() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Db>();

    for memtable_type in [
        MemtableType::Hash,
        MemtableType::Skiplist,
        MemtableType::Vec,
    ] {
        let root = format!(
            "/tmp/db_concurrent_reads_{}",
            format!("{memtable_type:?}").to_lowercase()
        );
        cleanup_test_root(&root);
        let db = Arc::new(open_db(Config {
            memtable_capacity: Size::from_kib(16),
            memtable_buffer_count: 3,
            memtable_type,
            l0_file_limit: 64,
            num_columns: 1,
            volumes: VolumeDescriptor::single_volume(format!("file://{root}")),
            ..Config::default()
        }));
        let published = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let start = Arc::new(Barrier::new(6));

        let writer_db = Arc::clone(&db);
        let writer_published = Arc::clone(&published);
        let writer_done = Arc::clone(&done);
        let writer_start = Arc::clone(&start);
        let writer = std::thread::spawn(move || {
            writer_start.wait();
            for index in 1..=1_000usize {
                let key = format!("key-{index:05}");
                let value = format!("value-{index:05}-{}", "x".repeat(128));
                writer_db
                    .put(0, key.as_bytes(), 0, value.as_bytes())
                    .expect("single writer put");
                writer_published.store(index, AtomicOrdering::Release);
            }
            writer_done.store(true, AtomicOrdering::Release);
        });

        let readers = (0..4usize)
            .map(|reader_id| {
                let reader_db = Arc::clone(&db);
                let reader_published = Arc::clone(&published);
                let reader_done = Arc::clone(&done);
                let reader_start = Arc::clone(&start);
                std::thread::spawn(move || {
                    reader_start.wait();
                    let mut round = 0usize;
                    while !reader_done.load(AtomicOrdering::Acquire) {
                        let high = reader_published.load(AtomicOrdering::Acquire);
                        if high > 0 {
                            let index = 1 + (round.wrapping_mul(97).wrapping_add(reader_id)) % high;
                            let key = format!("key-{index:05}");
                            let expected_prefix = format!("value-{index:05}-");
                            let row = reader_db
                                .get(0, key.as_bytes())
                                .expect("concurrent get")
                                .expect("published key is visible");
                            assert!(
                                row[0]
                                    .as_ref()
                                    .expect("column exists")
                                    .starts_with(expected_prefix.as_bytes())
                            );
                        }
                        if round.is_multiple_of(32) {
                            let mut previous = None;
                            let iter = reader_db
                                .scan(0, b"".as_slice()..b"\xff".as_slice())
                                .expect("concurrent scan");
                            for row in iter {
                                let (key, columns) = row.expect("scan row");
                                if let Some(previous) = previous.as_ref() {
                                    assert!(previous < &key);
                                }
                                assert!(columns[0].is_some());
                                previous = Some(key);
                            }
                        }
                        round += 1;
                    }
                })
            })
            .collect::<Vec<_>>();

        start.wait();
        writer.join().expect("writer did not panic");
        for reader in readers {
            reader.join().expect("reader did not panic");
        }
        for index in 1..=1_000usize {
            let key = format!("key-{index:05}");
            assert!(db.get(0, key.as_bytes()).unwrap().is_some());
        }
        db.close().unwrap();
        cleanup_test_root(&root);
    }
}

#[test]
#[serial(file)]
fn test_concurrent_writers_and_readers_across_memtable_rotation() {
    const WRITER_COUNT: usize = 6;
    const READER_COUNT: usize = 2;
    const WRITES_PER_WRITER: usize = 200;

    for memtable_type in [
        MemtableType::Hash,
        MemtableType::Skiplist,
        MemtableType::Vec,
    ] {
        let root = format!(
            "/tmp/db_concurrent_writes_{}",
            format!("{memtable_type:?}").to_lowercase()
        );
        cleanup_test_root(&root);
        let db = Arc::new(open_db(Config {
            memtable_capacity: Size::from_kib(16),
            memtable_buffer_count: 4,
            memtable_type,
            l0_file_limit: 128,
            write_stall_limit: Some(128),
            num_columns: 1,
            volumes: VolumeDescriptor::single_volume(format!("file://{root}")),
            ..Config::default()
        }));
        let done = Arc::new(AtomicBool::new(false));
        let start = Arc::new(Barrier::new(WRITER_COUNT + READER_COUNT + 1));

        let writers = (0..WRITER_COUNT)
            .map(|writer_id| {
                let writer_db = Arc::clone(&db);
                let writer_start = Arc::clone(&start);
                std::thread::spawn(move || {
                    writer_start.wait();
                    for sequence in 0..WRITES_PER_WRITER {
                        let key = format!("writer-{writer_id}-key-{sequence:04}");
                        let value =
                            format!("writer-{writer_id}-value-{sequence:04}-{}", "x".repeat(128));
                        let latest_key = format!("writer-{writer_id}-latest");
                        let latest = format!("{sequence:04}");
                        match writer_id % 3 {
                            0 => {
                                writer_db
                                    .put(0, key.as_bytes(), 0, value.as_bytes())
                                    .expect("concurrent writer put");
                                writer_db
                                    .put(0, latest_key.as_bytes(), 0, latest.as_bytes())
                                    .expect("concurrent writer ordered put");
                            }
                            1 => {
                                let entries = [
                                    (key.as_bytes(), value.as_bytes()),
                                    (latest_key.as_bytes(), latest.as_bytes()),
                                ];
                                writer_db
                                    .put_column_batch_with_options(
                                        0,
                                        0,
                                        entries,
                                        &WriteOptions::default(),
                                    )
                                    .expect("concurrent column batch");
                            }
                            _ => {
                                let mut batch = WriteBatch::new();
                                batch.put(0, key.as_bytes(), 0, value.as_bytes());
                                batch.put(0, latest_key.as_bytes(), 0, latest.as_bytes());
                                writer_db
                                    .write_batch(batch)
                                    .expect("concurrent write batch");
                            }
                        }

                        if sequence.is_multiple_of(50) {
                            let deleted_key = format!("writer-{writer_id}-deleted-{sequence:04}");
                            writer_db
                                .put(0, deleted_key.as_bytes(), 0, b"temporary")
                                .expect("put before concurrent delete");
                            writer_db
                                .delete(0, deleted_key.as_bytes(), 0)
                                .expect("concurrent delete");

                            let merged_key = format!("writer-{writer_id}-merged-{sequence:04}");
                            writer_db
                                .put(0, merged_key.as_bytes(), 0, b"base")
                                .expect("put before concurrent merge");
                            writer_db
                                .merge(0, merged_key.as_bytes(), 0, b"-tail")
                                .expect("concurrent merge");
                        }
                    }
                })
            })
            .collect::<Vec<_>>();

        let readers = (0..READER_COUNT)
            .map(|reader_id| {
                let reader_db = Arc::clone(&db);
                let reader_done = Arc::clone(&done);
                let reader_start = Arc::clone(&start);
                std::thread::spawn(move || {
                    reader_start.wait();
                    let mut round = 0usize;
                    while !reader_done.load(AtomicOrdering::Acquire) {
                        let writer_id = (round + reader_id) % WRITER_COUNT;
                        let key = format!("writer-{writer_id}-latest");
                        let _ = reader_db.get(0, key.as_bytes()).expect("concurrent get");
                        if round.is_multiple_of(64) {
                            let iter = reader_db
                                .scan(0, b"writer-".as_slice()..b"writer.".as_slice())
                                .expect("concurrent scan");
                            for row in iter {
                                row.expect("concurrent scan row");
                            }
                        }
                        round += 1;
                    }
                })
            })
            .collect::<Vec<_>>();

        start.wait();
        for writer in writers {
            writer.join().expect("writer did not panic");
        }
        done.store(true, AtomicOrdering::Release);
        for reader in readers {
            reader.join().expect("reader did not panic");
        }

        for writer_id in 0..WRITER_COUNT {
            for sequence in 0..WRITES_PER_WRITER {
                let key = format!("writer-{writer_id}-key-{sequence:04}");
                assert!(
                    db.get(0, key.as_bytes()).unwrap().is_some(),
                    "missing {key} for {memtable_type:?}"
                );
            }
            let key = format!("writer-{writer_id}-latest");
            let value = db.get(0, key.as_bytes()).unwrap().unwrap();
            assert_eq!(
                value[0].as_deref(),
                Some(format!("{:04}", WRITES_PER_WRITER - 1).as_bytes())
            );
            for sequence in (0..WRITES_PER_WRITER).step_by(50) {
                let deleted_key = format!("writer-{writer_id}-deleted-{sequence:04}");
                assert!(db.get(0, deleted_key.as_bytes()).unwrap().is_none());
                let merged_key = format!("writer-{writer_id}-merged-{sequence:04}");
                let value = db.get(0, merged_key.as_bytes()).unwrap().unwrap();
                assert_eq!(value[0].as_deref(), Some(b"base-tail".as_slice()));
            }
        }
        db.close().unwrap();
        cleanup_test_root(&root);
    }
}

#[test]
#[serial(file)]
fn test_concurrent_oversized_writes_replace_empty_active_once() {
    const WRITER_COUNT: usize = 4;
    const WRITES_PER_WRITER: usize = 12;

    let root = "/tmp/db_concurrent_oversized_writes";
    cleanup_test_root(root);
    let db = Arc::new(open_db(Config {
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 3,
        memtable_type: MemtableType::Hash,
        l0_file_limit: 128,
        write_stall_limit: Some(128),
        num_columns: 1,
        volumes: VolumeDescriptor::single_volume(format!("file://{root}")),
        ..Config::default()
    }));
    let start = Arc::new(Barrier::new(WRITER_COUNT + 1));
    let writers = (0..WRITER_COUNT)
        .map(|writer_id| {
            let writer_db = Arc::clone(&db);
            let writer_start = Arc::clone(&start);
            std::thread::spawn(move || {
                writer_start.wait();
                for sequence in 0..WRITES_PER_WRITER {
                    let key = format!("oversized-{writer_id}-{sequence:03}");
                    let value = vec![b'a' + writer_id as u8; 1_024 + sequence];
                    writer_db
                        .put(0, key.as_bytes(), 0, &value)
                        .expect("concurrent oversized put");
                }
            })
        })
        .collect::<Vec<_>>();

    start.wait();
    for writer in writers {
        writer.join().expect("oversized writer did not panic");
    }
    for writer_id in 0..WRITER_COUNT {
        for sequence in 0..WRITES_PER_WRITER {
            let key = format!("oversized-{writer_id}-{sequence:03}");
            let expected = vec![b'a' + writer_id as u8; 1_024 + sequence];
            let value = db.get(0, key.as_bytes()).unwrap().unwrap();
            assert_eq!(value[0].as_deref(), Some(expected.as_slice()));
        }
    }
    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_switch_memtable_type_replaces_empty_and_flushes_nonempty_active() {
    let root = "/tmp/db_switch_memtable_type";
    cleanup_test_root(root);
    let db = open_db(Config {
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 1,
        memtable_type: MemtableType::Hash,
        volumes: VolumeDescriptor::single_volume(format!("file://{root}")),
        ..Config::default()
    });
    let active_type = || db.memtable_manager.active_memtable_type();

    assert_eq!(active_type(), Some(MemtableType::Hash));
    db.switch_memtable_type(MemtableType::Vec, true).unwrap();
    assert_eq!(active_type(), Some(MemtableType::Vec));
    assert!(db.db_state.load().immutables.is_empty());

    db.switch_memtable_type(MemtableType::Hash, true).unwrap();
    assert_eq!(active_type(), Some(MemtableType::Hash));

    let oversized = vec![b'x'; 1_024];
    db.put(0, b"oversized", 0, &oversized).unwrap();
    assert_eq!(active_type(), Some(MemtableType::Vec));
    assert_eq!(
        db.memtable_manager.target_memtable_type(),
        MemtableType::Hash
    );
    db.switch_memtable_type(MemtableType::Vec, true).unwrap();
    let flush_results = db.memtable_manager.wait_for_flushes();
    assert_eq!(flush_results.len(), 1);
    assert!(flush_results[0].is_ok());
    assert_eq!(
        db.memtable_manager.wait_for_active_memtable_type().unwrap(),
        MemtableType::Vec
    );
    assert_eq!(
        db.get(0, b"oversized").unwrap().unwrap()[0].as_deref(),
        Some(oversized.as_slice())
    );

    db.switch_memtable_type(MemtableType::Hash, true).unwrap();
    assert_eq!(active_type(), Some(MemtableType::Hash));
    db.put(0, b"flushed", 0, b"value").unwrap();
    db.switch_memtable_type(MemtableType::Skiplist, true)
        .unwrap();
    let flush_results = db.memtable_manager.wait_for_flushes();
    assert_eq!(flush_results.len(), 1);
    assert!(flush_results[0].is_ok());
    assert_eq!(
        db.memtable_manager.wait_for_active_memtable_type().unwrap(),
        MemtableType::Skiplist
    );
    assert_eq!(
        db.get(0, b"flushed").unwrap().unwrap()[0].as_deref(),
        Some(b"value".as_slice())
    );

    assert!(db.memtable_manager.wait_for_flushes().is_empty());
    db.put(0, b"same-target", 0, b"value").unwrap();
    db.switch_memtable_type(MemtableType::Skiplist, true)
        .unwrap();
    let flush_results = db.memtable_manager.wait_for_flushes();
    assert_eq!(flush_results.len(), 1);
    assert!(flush_results[0].is_ok());
    assert_eq!(
        db.memtable_manager.wait_for_active_memtable_type().unwrap(),
        MemtableType::Skiplist
    );
    assert_eq!(
        db.get(0, b"same-target").unwrap().unwrap()[0].as_deref(),
        Some(b"value".as_slice())
    );

    db.switch_memtable_type(MemtableType::Vec, true).unwrap();
    assert_eq!(active_type(), Some(MemtableType::Vec));
    db.switch_memtable_type(MemtableType::Hash, true).unwrap();
    assert_eq!(active_type(), Some(MemtableType::Hash));

    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_adaptive_memtable_switches_to_vec_on_pure_writes() {
    let root = "/tmp/db_adaptive_memtable";
    cleanup_test_root(root);
    let db = open_db(Config {
        memtable_capacity: Size::from_mib(8),
        memtable_buffer_count: 2,
        memtable_type: MemtableType::Adaptive,
        l0_file_limit: 64,
        num_columns: 1,
        volumes: VolumeDescriptor::single_volume(format!("file://{root}")),
        ..Config::default()
    });

    // Initial concrete type is Skiplist (Adaptive resolves to Skiplist).
    assert_eq!(
        db.memtable_manager.target_memtable_type(),
        MemtableType::Skiplist
    );

    // Empty flushes do not evaluate, and a non-empty flush before 4096 does not reset
    // statistics. Reaching 4096 alone still cannot specialize before the next flush.
    assert!(db.memtable_manager.flush_active().unwrap().is_none());
    for i in 0..4095u32 {
        let key = format!("key{i}");
        db.put(0, key.as_bytes(), 0, b"value").unwrap();
    }
    assert!(db.memtable_manager.flush_active().unwrap().is_some());
    assert_eq!(
        db.memtable_manager.target_memtable_type(),
        MemtableType::Skiplist
    );
    db.put(0, b"threshold", 0, b"value").unwrap();
    db.put(0, b"past_threshold", 0, b"value").unwrap();
    assert_eq!(
        db.memtable_manager.target_memtable_type(),
        MemtableType::Skiplist
    );
    assert!(db.memtable_manager.flush_active().unwrap().is_some());

    // The normal decision selects the replacement for this rotation, with no extra write/flush.
    assert_eq!(
        db.memtable_manager.target_memtable_type(),
        MemtableType::Vec
    );
    assert_eq!(
        db.memtable_manager.wait_for_active_memtable_type().unwrap(),
        MemtableType::Vec
    );

    // Switching to a concrete type pins it and disables adaptive statistics.
    db.switch_memtable_type(MemtableType::Skiplist, false)
        .unwrap();
    assert_eq!(
        db.memtable_manager.target_memtable_type(),
        MemtableType::Skiplist
    );
    assert!(!db.memtable_manager.adaptive_enabled());
    // Writes no longer trigger adaptive switches (stats disabled).
    for i in 0..8192u32 {
        let key = format!("pure{i}");
        db.put(0, key.as_bytes(), 0, b"value").unwrap();
    }
    assert_eq!(
        db.memtable_manager.target_memtable_type(),
        MemtableType::Skiplist
    );

    // Switching back to Adaptive re-enables statistics, resuming from Skiplist.
    db.switch_memtable_type(MemtableType::Adaptive, false)
        .unwrap();
    assert!(db.memtable_manager.adaptive_enabled());
    assert_eq!(
        db.memtable_manager.target_memtable_type(),
        MemtableType::Skiplist
    );
    // Re-enabling resets operation statistics, but normal evaluation still waits for flush.
    for i in 0..4097u32 {
        let key = format!("resume{i}");
        db.put(0, key.as_bytes(), 0, b"value").unwrap();
    }
    assert_eq!(
        db.memtable_manager.target_memtable_type(),
        MemtableType::Skiplist
    );
    assert!(db.memtable_manager.flush_active().unwrap().is_some());
    assert_eq!(
        db.memtable_manager.target_memtable_type(),
        MemtableType::Vec
    );
    assert_eq!(
        db.memtable_manager.wait_for_active_memtable_type().unwrap(),
        MemtableType::Vec
    );

    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_adaptive_memtable_no_deadlock_on_vec_rollback_during_writes() {
    // Regression test for P1 deadlock: recording a write while holding the active-memtable
    // write lock must not re-enter the manager to perform a flush. The adaptive decision is
    // applied only after the write completes and the lock is released.
    let root = "/tmp/db_adaptive_no_deadlock";
    cleanup_test_root(root);
    let db = open_db(Config {
        memtable_capacity: Size::from_kib(64),
        memtable_buffer_count: 2,
        memtable_type: MemtableType::Adaptive,
        l0_file_limit: 64,
        num_columns: 1,
        volumes: VolumeDescriptor::single_volume(format!("file://{root}")),
        ..Config::default()
    });

    // Phase 1: enter Vec via pure writes.
    for i in 0..4097u32 {
        db.put(0, format!("w{i}").as_bytes(), 0, b"value").unwrap();
    }
    db.memtable_manager.flush_active().unwrap();
    assert_eq!(
        db.memtable_manager.target_memtable_type(),
        MemtableType::Vec
    );

    // Phase 2: issue reads to trigger VEC rollback (flush_current=true).
    // This must not deadlock - the decision is applied after the read returns.
    for i in 0..20u32 {
        let _ = db.get(0, format!("w{i}").as_bytes());
    }
    // After reads on VEC, the controller should have rolled back to Skiplist.
    assert_eq!(
        db.memtable_manager.target_memtable_type(),
        MemtableType::Skiplist
    );

    // Phase 3: verify the DB is still usable after the rollback.
    db.put(0, b"after_rollback", 0, b"value").unwrap();
    assert_eq!(
        db.get(0, b"after_rollback").unwrap().unwrap()[0].as_deref(),
        Some(b"value".as_slice())
    );

    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_switch_memtable_type_without_flush_defers_until_natural_rotation() {
    let root = "/tmp/db_switch_memtable_type_deferred";
    cleanup_test_root(root);
    let db = open_db(Config {
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 1,
        memtable_type: MemtableType::Hash,
        volumes: VolumeDescriptor::single_volume(format!("file://{root}")),
        ..Config::default()
    });

    db.put(0, b"deferred", 0, b"value").unwrap();
    assert_eq!(
        db.memtable_manager.active_memtable_type(),
        Some(MemtableType::Hash)
    );
    db.switch_memtable_type(MemtableType::Vec, false).unwrap();
    assert_eq!(
        db.memtable_manager.target_memtable_type(),
        MemtableType::Vec
    );
    assert_eq!(
        db.memtable_manager.active_memtable_type(),
        Some(MemtableType::Hash)
    );
    assert!(db.db_state.load().immutables.is_empty());
    assert!(db.memtable_manager.wait_for_flushes().is_empty());
    assert_eq!(
        db.get(0, b"deferred").unwrap().unwrap()[0].as_deref(),
        Some(b"value".as_slice())
    );

    db.memtable_manager.flush_active().unwrap();
    let flush_results = db.memtable_manager.wait_for_flushes();
    assert_eq!(flush_results.len(), 1);
    assert!(flush_results[0].is_ok());
    assert_eq!(
        db.memtable_manager.wait_for_active_memtable_type().unwrap(),
        MemtableType::Vec
    );
    assert_eq!(
        db.get(0, b"deferred").unwrap().unwrap()[0].as_deref(),
        Some(b"value".as_slice())
    );

    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_builder_uses_custom_governance() {
    let root = "/tmp/db_builder_custom_governance";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let total_buckets = config.total_buckets;
    let ranges = vec![full_bucket_range(total_buckets)];
    let governance = Arc::new(RecordingGovernance::default());
    let db = DbBuilder::new(config)
        .db_id("db-builder-governed")
        .bucket_ranges(ranges.clone())
        .governance(Arc::clone(&governance) as Arc<dyn DbGovernance>)
        .open()
        .unwrap();
    db.close().unwrap();

    let register_calls = governance
        .register_calls
        .lock()
        .expect("recording governance register lock");
    assert_eq!(register_calls.len(), 1);
    assert_eq!(register_calls[0].0, "db-builder-governed");
    assert_eq!(register_calls[0].1, ranges);
    assert_eq!(register_calls[0].2, total_buckets);
    drop(register_calls);

    let unregister_calls = governance
        .unregister_calls
        .lock()
        .expect("recording governance unregister lock");
    assert_eq!(
        unregister_calls.as_slice(),
        &["db-builder-governed".to_string()]
    );
    drop(unregister_calls);
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_switch_to_snapshot_reregisters_existing_governance() {
    let root = "/tmp/db_switch_snapshot_governance";
    cleanup_test_root(root);
    let mut config = config_with_small_memtable(root);
    config.active_memtable_incremental_snapshot_ratio = 0.0;
    config.snapshot_on_flush = false;
    config.value_separation_threshold = Some(Size::from_const(1));
    let total_buckets = config.total_buckets;
    let ranges = vec![full_bucket_range(total_buckets)];
    let governance = Arc::new(RecordingGovernance::default());
    let mut db = DbBuilder::new(config)
        .db_id("db-switch-governed")
        .bucket_ranges(ranges.clone())
        .governance(Arc::clone(&governance) as Arc<dyn DbGovernance>)
        .open()
        .unwrap();
    let snapshot_and_wait = |db: &Db| {
        let (tx, rx) = mpsc::channel();
        let snapshot_id = db
            .snapshot_with_callback(move |result| tx.send(result).unwrap())
            .unwrap();
        rx.recv_timeout(Duration::from_secs(10))
            .expect("snapshot callback")
            .unwrap();
        snapshot_id
    };
    let separated_value = vec![b'x'; 96];
    db.put(0, b"before", 0, &separated_value).unwrap();
    let first_snapshot_id = snapshot_and_wait(&db);
    db.put(0, b"after", 0, &separated_value).unwrap();
    let _ = snapshot_and_wait(&db);
    db.put(0, b"uncheckpointed", 0, &separated_value).unwrap();
    db.memtable_manager.flush_active().unwrap();
    assert!(
        db.memtable_manager
            .wait_for_flushes()
            .into_iter()
            .all(|result| result.is_ok())
    );
    let old_next_file_id = db.file_manager.peek_next_file_id();
    let old_next_vlog_file_seq = db.vlog_store.next_file_seq();
    let old_next_state_seq_id = db.db_state.next_seq_id();

    let first_manifest = load_manifest_for_snapshot(&db.file_manager, first_snapshot_id).unwrap();
    let target_file_ids = crate::snapshot::manifest::manifest_data_file_refs(&first_manifest)
        .map(|(file_id, _, _)| file_id)
        .collect::<Vec<_>>();
    assert!(!target_file_ids.is_empty());
    assert!(
        target_file_ids
            .iter()
            .all(|file_id| db.file_manager.has_data_file(*file_id))
    );
    db.preflight_switch_to_snapshot(first_snapshot_id, None)
        .unwrap();
    assert!(
        target_file_ids
            .iter()
            .all(|file_id| db.file_manager.has_data_file(*file_id)),
        "preflight must not unregister active logical files"
    );
    assert!(db.get(0, b"before").unwrap().is_some());
    assert!(db.get(0, b"after").unwrap().is_some());

    db.switch_to_snapshot(first_snapshot_id).unwrap();
    assert!(db.get(0, b"before").unwrap().is_some());
    assert!(db.get(0, b"after").unwrap().is_none());
    assert!(db.get(0, b"uncheckpointed").unwrap().is_none());
    assert!(db.file_manager.peek_next_file_id() >= old_next_file_id);
    assert!(db.vlog_store.next_file_seq() >= old_next_vlog_file_seq);
    assert!(db.db_state.next_seq_id() >= old_next_state_seq_id);

    db.put(0, b"post-switch-allocation", 0, &separated_value)
        .unwrap();
    db.memtable_manager.flush_active().unwrap();
    assert!(
        db.memtable_manager
            .wait_for_flushes()
            .into_iter()
            .all(|result| result.is_ok())
    );
    assert!(db.file_manager.peek_next_file_id() > old_next_file_id);
    assert!(db.vlog_store.next_file_seq() > old_next_vlog_file_seq);
    assert!(db.db_state.next_seq_id() > old_next_state_seq_id);
    {
        let register_calls = governance.register_calls.lock().unwrap();
        assert_eq!(register_calls.len(), 2);
        assert_eq!(register_calls[1].0, "db-switch-governed");
        assert_eq!(register_calls[1].1, ranges);
        assert_eq!(register_calls[1].2, total_buckets);
    }
    assert_eq!(governance.unregister_calls.lock().unwrap().len(), 1);

    db.close().unwrap();
    assert_eq!(governance.unregister_calls.lock().unwrap().len(), 2);
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_uses_noop_governance_when_explicitly_configured() {
    let root = "/tmp/db_noop_governance";
    cleanup_test_root(root);
    let mut config = config_with_small_memtable(root);
    config.governance_mode = GovernanceMode::Noop;

    let db = open_db(config);
    db.close().unwrap();

    let fs = crate::file::FileSystemRegistry::new()
        .get_or_register(format!("file://{root}"))
        .unwrap();
    assert!(
        !crate::file::atomic_replace::exists(fs.as_ref(), GOVERNANCE_MANIFEST_POINTER_NAME)
            .unwrap()
    );
    cleanup_test_root(root);
}

fn decode_u32_counter(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes.try_into().expect("u32 counter bytes"))
}

fn decode_u64_counter(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().expect("u64 counter bytes"))
}

struct PipeMergeOperator;

impl MergeOperator for PipeMergeOperator {
    fn merge(
        &self,
        existing_value: Bytes,
        value: Bytes,
        _time_provider: Option<&dyn TimeProvider>,
    ) -> Result<(Bytes, Option<ValueType>)> {
        if existing_value.is_empty() {
            Ok((value, None))
        } else {
            let mut merged = BytesMut::with_capacity(existing_value.len() + 1 + value.len());
            merged.extend_from_slice(existing_value.as_ref());
            merged.extend_from_slice(b"|");
            merged.extend_from_slice(value.as_ref());
            Ok((merged.freeze(), None))
        }
    }
}

#[test]
fn new_import_preserves_custom_merge_resolver() {
    let root = tempfile::tempdir().unwrap();
    let config = Config {
        volumes: VolumeDescriptor::single_volume(root.path().to_str().unwrap()),
        num_columns: 1,
        snapshot_on_flush: false,
        ..Config::default()
    };
    let source = Db::open(config.clone(), vec![0..=0]).unwrap();
    let mut schema = source.update_schema();
    schema
        .set_column_operator(None, 0, Arc::new(PipeMergeOperator))
        .unwrap();
    schema.commit();
    source.put(0, b"key", 0, b"base").unwrap();
    source.merge(0, b"key", 0, b"operand").unwrap();
    let snapshot = source.create_snapshot_and_wait("custom operator").unwrap();
    let resolver = Arc::new(|id: &str, _: Option<&serde_json::Value>| {
        (id == PipeMergeOperator.id())
            .then(|| Arc::new(PipeMergeOperator) as Arc<dyn MergeOperator>)
    });
    let imported = DbBuilder::new(config)
        .merge_operator_resolver(resolver)
        .open_new_with_snapshot(
            source.id(),
            snapshot,
            None,
            crate::ImportStorageMode::ReferencePersistent,
        )
        .unwrap();
    imported.merge(0, b"key", 0, b"after").unwrap();
    assert_eq!(
        imported.get(0, b"key").unwrap().unwrap()[0].as_deref(),
        Some(b"base|operand|after".as_slice())
    );
    imported.close().unwrap();
    source.close().unwrap();
}

#[derive(Default)]
struct BatchCountingMergeOperator {
    merge_calls: AtomicUsize,
    merge_batch_calls: AtomicUsize,
}

impl MergeOperator for BatchCountingMergeOperator {
    fn merge(
        &self,
        existing_value: Bytes,
        value: Bytes,
        _time_provider: Option<&dyn TimeProvider>,
    ) -> Result<(Bytes, Option<ValueType>)> {
        self.merge_calls.fetch_add(1, AtomicOrdering::Relaxed);
        let mut merged = BytesMut::with_capacity(existing_value.len() + value.len());
        merged.extend_from_slice(existing_value.as_ref());
        merged.extend_from_slice(value.as_ref());
        Ok((merged.freeze(), None))
    }

    fn merge_batch(
        &self,
        existing_value: Bytes,
        operands: Vec<Bytes>,
        _time_provider: Option<&dyn TimeProvider>,
    ) -> Result<(Bytes, Option<ValueType>)> {
        self.merge_batch_calls.fetch_add(1, AtomicOrdering::Relaxed);
        let mut merged = BytesMut::with_capacity(
            existing_value.len() + operands.iter().map(Bytes::len).sum::<usize>(),
        );
        merged.extend_from_slice(existing_value.as_ref());
        for operand in operands {
            merged.extend_from_slice(operand.as_ref());
        }
        Ok((merged.freeze(), None))
    }
}

#[test]
fn test_write_batch_retains_shared_buffers_and_options() {
    use crate::WriteBatchOperationRef::{Delete, Merge, Put};

    let mut batch = WriteBatch::new();
    let data = Bytes::from(Vec::from(&b"keybaseoperand"[..]));
    let key = data.slice(..3);
    let mut options = WriteOptions::with_column_family("events");
    options.ttl_seconds = Some(60);
    batch.delete_bytes_with_options(0, key.clone(), 0, &options);
    batch.put_bytes_with_options(0, key.clone(), 0, data.slice(3..7), &options);
    batch.merge_bytes_with_options(0, key, 0, data.slice(7..), &options);
    drop(options);

    let ops = batch.operations().collect::<Vec<_>>();
    let [
        Delete { key: deleted, .. },
        Put {
            key,
            value,
            column_family,
            ttl_seconds,
            ..
        },
        Merge {
            key: merged,
            value: operand,
            ttl_seconds: merge_ttl,
            ..
        },
    ] = ops.as_slice()
    else {
        panic!("expected delete, put, merge in insertion order");
    };
    for stored in [deleted, key, merged] {
        assert!(std::ptr::eq(*stored, &data[..3]));
    }
    assert!(std::ptr::eq(*value, &data[3..7]));
    assert!(std::ptr::eq(*operand, &data[7..]));
    assert_eq!(*column_family, Some("events"));
    assert_eq!((*ttl_seconds, *merge_ttl), (Some(60), Some(60)));
}

#[test]
#[serial(file)]
fn test_db_write_batch_triggers_flush() {
    let root = "/tmp/db_write_batch_flush";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config);
    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, vec![b'a'; 64]);
    batch.put(0, b"k2", 0, vec![b'b'; 64]);
    db.write_batch(batch).unwrap();

    let results = db.memtable_manager.wait_for_flushes();
    assert_eq!(results.len(), 1);
    assert_eq!(db.lsm_tree.level_files(0).len(), 1);

    db.memtable_manager.flush_active().unwrap();
    let results = db.memtable_manager.wait_for_flushes();
    assert_eq!(results.len(), 1);
    assert_eq!(db.lsm_tree.level_files(0).len(), 2);

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn runtime_manifest_embedded_mode_publishes_initial_flush_and_final_state() {
    let root = "/tmp/db_runtime_manifest_embedded";
    cleanup_test_root(root);
    let mut config = config_with_small_memtable(root);
    config.runtime_manifest_mode = RuntimeManifestMode::Enabled;
    config.governance_mode = GovernanceMode::Noop;
    config.time_provider = TimeProviderKind::Manual;
    let db = open_db(config);
    let store = runtime_manifest_store(&db);

    let initial = store
        .load_current()
        .unwrap()
        .expect("initial runtime manifest");
    assert_eq!(initial.manifest.compaction_mode, CompactionMode::Embedded);
    assert!(
        initial
            .manifest
            .tree_levels
            .iter()
            .all(|levels| { levels.iter().all(|level| level.files.is_empty()) })
    );
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        store
            .load_current()
            .unwrap()
            .expect("unchanged manifest")
            .generation,
        initial.generation
    );

    let current_seq_id = db.db_state.load().seq_id;
    db.set_time(11);
    db.runtime_manifest_publisher
        .as_ref()
        .expect("enabled runtime manifest publisher")
        .publish_at_least(current_seq_id)
        .unwrap();
    let barrier = wait_for_runtime_generation_at_least(&store, initial.generation + 1);
    assert_eq!(
        barrier.generation,
        initial.generation + 1,
        "coalesced no-op observations must not consume generations"
    );
    assert!(barrier.manifest.seq_id >= current_seq_id);
    assert_eq!(barrier.manifest.timestamp_seconds, 11);

    db.set_time(22);
    db.put(0, b"runtime-key", 0, vec![b'x'; 96]).unwrap();
    db.memtable_manager.flush_active().unwrap();
    db.memtable_manager.wait_for_flushes();
    let flushed = wait_for_runtime_generation_at_least(&store, barrier.generation + 1);
    assert!(
        flushed
            .manifest
            .tree_levels
            .iter()
            .flat_map(|levels| levels.iter())
            .any(|level| !level.files.is_empty())
    );
    assert_eq!(flushed.manifest.timestamp_seconds, 22);

    db.advance_truncation_cursor_by_id(0, DEFAULT_COLUMN_FAMILY_ID, b"runtime-key")
        .unwrap();
    let with_cursor = wait_for_runtime_generation_at_least(&store, flushed.generation + 1);
    assert_eq!(with_cursor.manifest.truncation_cursors.len(), 1);

    db.close().unwrap();
    let final_manifest = store
        .load_current()
        .unwrap()
        .expect("final runtime manifest");
    assert!(final_manifest.generation >= with_cursor.generation);
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn runtime_manifest_dedicated_suspension_survives_failure_and_resumes_after_publish() {
    let root = "/tmp/db_runtime_manifest_dedicated_suspension";
    cleanup_test_root(root);
    let mut config = config_with_small_memtable(root);
    config.runtime_manifest_mode = RuntimeManifestMode::Enabled;
    config.governance_mode = GovernanceMode::Noop;
    let db = open_db(config);
    let store = runtime_manifest_store(&db);
    let initial = store.load_current().unwrap().unwrap();
    let publisher = db
        .runtime_manifest_publisher
        .as_ref()
        .expect("enabled runtime manifest publisher");

    assert!(publisher.suspend_for_owner("test-job").unwrap());
    assert!(
        !publisher.suspend_for_owner("test-job").unwrap(),
        "same-job retry must reuse the existing suspension"
    );
    assert!(
        publisher.suspend_for_owner("other-job").is_err(),
        "another job cannot take over an unproven edit"
    );
    db.put(0, b"suspended-key", 0, vec![b'x'; 96]).unwrap();
    db.memtable_manager.flush_active().unwrap();
    db.memtable_manager.wait_for_flushes();
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        store.load_current().unwrap().unwrap().generation,
        initial.generation,
        "background publication must stay suspended after the persisted state changes"
    );

    assert!(
        publisher
            .publish_at_least_and_resume("test-job", u64::MAX)
            .is_err()
    );
    assert!(
        publisher.publish_current().is_err(),
        "a failed barrier publish must leave suspension active"
    );
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        store.load_current().unwrap().unwrap().generation,
        initial.generation
    );

    let current_seq_id = db.db_state.load().seq_id;
    publisher
        .publish_at_least_and_resume("test-job", current_seq_id)
        .unwrap();
    let published =
        wait_for_runtime_generation_at_least(&store, initial.generation.saturating_add(1));
    assert!(published.manifest.seq_id >= current_seq_id);
    publisher
        .publish_current()
        .expect("successful barrier publication must clear suspension");

    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn runtime_manifest_close_rejects_suspended_dedicated_apply() {
    let root = "/tmp/db_runtime_manifest_suspended_close";
    cleanup_test_root(root);
    let mut config = config_with_small_memtable(root);
    config.runtime_manifest_mode = RuntimeManifestMode::Enabled;
    config.governance_mode = GovernanceMode::Noop;
    let db = open_db(config);
    db.runtime_manifest_publisher
        .as_ref()
        .unwrap()
        .suspend_for_owner("close-test-job")
        .unwrap();

    let err = db.close().expect_err("close must reject suspended publish");
    assert!(err.to_string().contains("suspended for close-test-job"));
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn runtime_manifest_auto_mode_only_enables_dedicated_compaction() {
    let embedded_root = "/tmp/db_runtime_manifest_auto_embedded";
    cleanup_test_root(embedded_root);
    let mut embedded = config_with_small_memtable(embedded_root);
    embedded.governance_mode = GovernanceMode::Noop;
    let db = open_db(embedded);
    assert!(
        runtime_manifest_store(&db)
            .load_current()
            .unwrap()
            .is_none()
    );
    db.close().unwrap();
    cleanup_test_root(embedded_root);

    let dedicated_root = "/tmp/db_runtime_manifest_auto_dedicated";
    cleanup_test_root(dedicated_root);
    let mut dedicated = config_with_small_memtable(dedicated_root);
    dedicated.governance_mode = GovernanceMode::Noop;
    dedicated.compaction_mode = CompactionMode::Dedicated;
    let db = open_db(dedicated);
    assert!(
        runtime_manifest_store(&db)
            .load_current()
            .unwrap()
            .is_some()
    );
    db.close().unwrap();
    cleanup_test_root(dedicated_root);

    let disabled_root = "/tmp/db_runtime_manifest_dedicated_disabled";
    cleanup_test_root(disabled_root);
    let mut disabled = config_with_small_memtable(disabled_root);
    disabled.governance_mode = GovernanceMode::Noop;
    disabled.compaction_mode = CompactionMode::Dedicated;
    disabled.runtime_manifest_mode = RuntimeManifestMode::Disabled;
    let db = open_db(disabled);
    assert!(
        runtime_manifest_store(&db)
            .load_current()
            .unwrap()
            .is_none()
    );
    db.close().unwrap();
    cleanup_test_root(disabled_root);
}

#[test]
#[serial(file)]
fn dedicated_runtime_mode_publishes_flush_without_auto_snapshot() {
    let root = "/tmp/db_runtime_manifest_dedicated_flush";
    cleanup_test_root(root);
    let mut config = config_with_small_memtable(root);
    config.governance_mode = GovernanceMode::Noop;
    config.compaction_mode = CompactionMode::Dedicated;
    let db = open_db(config);

    db.put(0, b"runtime-flush", 0, vec![b'x'; 96]).unwrap();
    db.memtable_manager.flush_active().unwrap();
    db.memtable_manager.wait_for_flushes();

    let store = runtime_manifest_store(&db);
    let runtime = wait_for_runtime_generation_at_least(&store, 2);
    assert_eq!(runtime.manifest.compaction_mode, CompactionMode::Dedicated);
    assert!(
        runtime
            .manifest
            .tree_levels
            .iter()
            .flat_map(|levels| levels.iter())
            .any(|level| !level.files.is_empty())
    );
    assert!(
        crate::snapshot::manifest::list_snapshot_manifest_ids(&db.file_manager)
            .unwrap()
            .is_empty()
    );
    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn dedicated_snapshot_mode_publishes_on_flush() {
    let root = "/tmp/db_runtime_manifest_dedicated_snapshot";
    cleanup_test_root(root);
    let mut config = config_with_small_memtable(root);
    config.governance_mode = GovernanceMode::Noop;
    config.compaction_mode = CompactionMode::Dedicated;
    config.runtime_manifest_mode = RuntimeManifestMode::Disabled;
    let db = open_db(config);

    db.put(0, b"snapshot-flush", 0, vec![b'x'; 96]).unwrap();
    db.memtable_manager.flush_active().unwrap();
    db.memtable_manager.wait_for_flushes();
    for _ in 0..100 {
        if !crate::snapshot::manifest::list_snapshot_manifest_ids(&db.file_manager)
            .unwrap()
            .is_empty()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !crate::snapshot::manifest::list_snapshot_manifest_ids(&db.file_manager)
            .unwrap()
            .is_empty()
    );
    assert!(
        runtime_manifest_store(&db)
            .load_current()
            .unwrap()
            .is_none()
    );
    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn runtime_manifest_generation_continues_on_reopen() {
    let root = "/tmp/db_runtime_manifest_reopen";
    cleanup_test_root(root);
    let mut config = config_with_small_memtable(root);
    config.runtime_manifest_mode = RuntimeManifestMode::Enabled;
    config.governance_mode = GovernanceMode::Noop;
    let ranges = vec![full_bucket_range(config.total_buckets)];

    let db = DbBuilder::new(config.clone())
        .bucket_ranges(ranges.clone())
        .db_id("runtime-manifest-reopen")
        .open()
        .unwrap();
    let first_generation = runtime_manifest_store(&db)
        .load_current()
        .unwrap()
        .expect("initial manifest")
        .generation;
    db.close().unwrap();

    let reopened = DbBuilder::new(config)
        .bucket_ranges(ranges)
        .db_id("runtime-manifest-reopen")
        .open()
        .unwrap();
    let second_generation = runtime_manifest_store(&reopened)
        .load_current()
        .unwrap()
        .expect("reopened manifest")
        .generation;
    assert!(second_generation > first_generation);
    reopened.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn runtime_manifest_enabled_open_rejects_corrupt_current_without_overwriting_it() {
    let root = "/tmp/db_runtime_manifest_corrupt_current";
    cleanup_test_root(root);
    let mut config = config_with_small_memtable(root);
    config.runtime_manifest_mode = RuntimeManifestMode::Enabled;
    config.governance_mode = GovernanceMode::Noop;
    let ranges = vec![full_bucket_range(config.total_buckets)];
    let db_id = "runtime-manifest-corrupt-current";

    let db = DbBuilder::new(config.clone())
        .bucket_ranges(ranges.clone())
        .db_id(db_id)
        .open()
        .unwrap();
    let file_manager = Arc::clone(&db.file_manager);
    db.close().unwrap();
    file_manager
        .replace_metadata_file("runtime/CURRENT", b"not-a-generation\n")
        .unwrap();

    let error = match DbBuilder::new(config)
        .bucket_ranges(ranges)
        .db_id(db_id)
        .open()
    {
        Ok(_) => panic!("corrupt runtime CURRENT unexpectedly opened the DB"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("Runtime CURRENT"));
    assert!(
        crate::runtime_manifest::RuntimeManifestStore::new(file_manager)
            .load_current()
            .is_err()
    );
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_write_batch_put_coalesces_with_flush() {
    let root = "/tmp/db_write_batch_put";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config);
    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"old");
    batch.put(0, b"k1", 0, b"new");
    batch.put(0, b"k2", 0, vec![b'x'; 64]);
    db.write_batch(batch).unwrap();

    let _ = db.memtable_manager.wait_for_flushes();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    let col = value[0].as_ref().unwrap();
    assert_eq!(col.as_ref(), b"new");

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_column_batch_releases_frozen_memtable_before_oversized_retry() {
    let root = tempfile::tempdir().unwrap();
    let db = open_db(Config {
        memtable_buffer_count: 3,
        ..config_with_small_memtable(root.path().to_str().unwrap())
    });
    // The large row plus its key and header needs more than two 128-byte buffers.
    // The first row must be flushed and its frozen memtable reclaimed for the retry.
    const LARGE: &[u8] = &[b'x'; 256];
    let (tx, rx) = mpsc::channel();
    let writer = std::thread::spawn(move || {
        let entries: [(&[u8], &[u8]); 3] = [(b"a", b"first"), (b"b", LARGE), (b"c", b"last")];
        db.put_column_batch_with_options(0, 0, entries, &WriteOptions::default())
            .unwrap();
        tx.send(db).unwrap();
    });
    let db = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("batch stalled while retrying the oversized row");
    writer.join().unwrap();
    for (key, expected) in [(b"a", b"first".as_slice()), (b"b", LARGE), (b"c", b"last")] {
        assert_eq!(
            db.get(0, key).unwrap().unwrap()[0].as_deref(),
            Some(expected)
        );
    }
    db.close().unwrap();
}

#[test]
#[serial(file)]
fn test_db_column_batch_rotates_memtables_without_losing_entries() {
    let root = "/tmp/db_column_batch_rotation";
    cleanup_test_root(root);
    let db = open_db(config_with_small_memtable(root));
    let entries = (0..20)
        .map(|index| {
            (
                format!("key-{index}").into_bytes(),
                vec![b'a' + (index % 20) as u8; 48],
            )
        })
        .collect::<Vec<_>>();

    db.put_column_batch_with_options(
        0,
        0,
        entries
            .iter()
            .map(|(key, value)| (key.as_slice(), value.as_slice())),
        &WriteOptions::default(),
    )
    .unwrap();

    for (key, expected) in &entries {
        let value = db.get(0, key).unwrap().expect("batch value present");
        assert_eq!(value[0].as_ref().unwrap().as_ref(), expected.as_slice());
    }
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_write_routes_non_default_column_family_to_separate_tree() {
    let root = "/tmp/db_write_cf_routing";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config);
    let mut schema = db.update_schema();
    schema
        .add_column(0, None, None, Some("metrics".to_string()))
        .unwrap();
    let latest_schema = schema.commit();
    let metrics_cf = latest_schema
        .resolve_column_family_id(Some("metrics"))
        .unwrap();

    db.put_with_options(
        0,
        b"k_cf",
        0,
        b"v_cf",
        &WriteOptions::with_column_family("metrics"),
    )
    .unwrap();

    let mut batch = WriteBatch::new();
    batch.put(0, b"k_default", 0, b"v_default");
    batch.put_with_options(
        0,
        b"k_metrics",
        0,
        b"v_metrics",
        &WriteOptions::with_column_family("metrics"),
    );
    batch.delete_with_options(0, b"k_cf", 0, &WriteOptions::with_column_family("metrics"));
    db.write_batch(batch).unwrap();

    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let snapshot = db.db_state.load();
    let default_tree_idx = snapshot
        .multi_lsm_version
        .tree_index_for_bucket_and_column_family(0, DEFAULT_COLUMN_FAMILY_ID)
        .unwrap();
    let metrics_tree_idx = snapshot
        .multi_lsm_version
        .tree_index_for_bucket_and_column_family(0, metrics_cf)
        .unwrap();
    assert_ne!(default_tree_idx, metrics_tree_idx);
    assert!(
        !db.lsm_tree
            .level_files_in_tree(default_tree_idx, 0)
            .is_empty()
    );
    assert!(
        !db.lsm_tree
            .level_files_in_tree(metrics_tree_idx, 0)
            .is_empty()
    );

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_non_default_single_column_family_round_trip_and_scan() {
    let root = "/tmp/db_cf_single_column_roundtrip";
    cleanup_test_root(root);
    let config = Config {
        num_columns: 2,
        ..config_with_small_memtable(root)
    };
    let db = open_db(config);
    let mut schema = db.update_schema();
    schema
        .add_column(0, None, None, Some("metrics".to_string()))
        .unwrap();
    schema.commit();

    db.put_with_options(
        0,
        b"k1",
        0,
        b"v1",
        &WriteOptions::with_column_family("metrics"),
    )
    .unwrap();
    db.put_with_options(
        0,
        b"k2",
        0,
        b"v2",
        &WriteOptions::with_column_family("metrics"),
    )
    .unwrap();

    let value = db
        .get_with_options(0, b"k1", &ReadOptions::for_column_in_family("metrics", 0))
        .unwrap()
        .expect("value present");
    assert_eq!(value.len(), 1);
    assert_eq!(value[0].as_ref().unwrap().as_ref(), b"v1");

    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let mut iter = db
        .scan_with_options(
            0,
            b"k1".as_slice()..b"k3".as_slice(),
            &ScanOptions::for_column(0).with_column_family("metrics"),
        )
        .unwrap();

    let (k1, cols1) = iter.next().unwrap().unwrap();
    assert_eq!(k1.as_ref(), b"k1");
    assert_eq!(cols1.len(), 1);
    assert_eq!(cols1[0].as_ref().unwrap().as_ref(), b"v1");

    let (k2, cols2) = iter.next().unwrap().unwrap();
    assert_eq!(k2.as_ref(), b"k2");
    assert_eq!(cols2.len(), 1);
    assert_eq!(cols2[0].as_ref().unwrap().as_ref(), b"v2");

    assert!(iter.next().is_none());

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_custom_merge_operator_per_column() {
    let root = "/tmp/db_custom_merge_operator";
    cleanup_test_root(root);
    let config = Config {
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 2,
        sst_bloom_filter_enabled: true,
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        ..Config::default()
    };
    let db = open_db(config);
    let mut schema = db.update_schema();
    schema
        .set_column_operator(None, 0, Arc::new(PipeMergeOperator))
        .unwrap();
    let _ = schema.commit();

    db.put(0, b"k1", 0, b"base0").unwrap();
    db.merge(0, b"k1", 0, b"a").unwrap();
    db.merge(0, b"k1", 0, b"b").unwrap();
    db.put(0, b"k1", 1, b"base1").unwrap();
    db.merge(0, b"k1", 1, b"a").unwrap();
    db.merge(0, b"k1", 1, b"b").unwrap();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    assert_eq!(value[0].as_ref().unwrap().as_ref(), b"base0|a|b");
    assert_eq!(value[1].as_ref().unwrap().as_ref(), b"base1ab");

    let mut batch = WriteBatch::new();
    let key = Bytes::from(Vec::from(&b"k2"[..]));
    batch.put_bytes(0, key.clone(), 0, Bytes::from_static(b"old"));
    batch.delete_bytes(0, key.clone(), 0);
    batch.merge_bytes(0, key, 0, Bytes::from_static(b"a"));
    batch.merge(0, b"k2", 0, b"b");
    db.write_batch(batch).unwrap();

    let value = db.get(0, b"k2").unwrap().expect("value present");
    assert_eq!(value[0].as_ref().unwrap().as_ref(), b"a|b");

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_get_batches_contiguous_merge_operands() {
    let root = "/tmp/db_get_batches_merges";
    cleanup_test_root(root);
    let mut config = config_with_small_memtable(root);
    config.memtable_capacity = Size::from_const(1024 * 1024);
    let db = open_db(config);
    let operator = Arc::new(BatchCountingMergeOperator::default());
    let mut schema = db.update_schema();
    schema
        .set_column_operator(None, 0, Arc::clone(&operator) as Arc<dyn MergeOperator>)
        .unwrap();
    schema.commit();

    db.put(0, b"k1", 0, b"base").unwrap();
    for operand in [b"-a".as_slice(), b"-b".as_slice(), b"-c".as_slice()] {
        db.merge(0, b"k1", 0, operand).unwrap();
    }

    let value = db.get(0, b"k1").unwrap().expect("value present");
    assert_eq!(value[0].as_deref(), Some(b"base-a-b-c".as_slice()));
    assert_eq!(operator.merge_batch_calls.load(AtomicOrdering::Relaxed), 1);
    assert_eq!(operator.merge_calls.load(AtomicOrdering::Relaxed), 0);
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_merge_column_batch_preserves_duplicate_order_and_wal_replay() {
    let root = tempfile::tempdir().unwrap();
    let config = Config {
        num_columns: 2,
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 3,
        snapshot_on_flush: false,
        wal_enabled: true,
        wal_flush_interval_ms: 1,
        volumes: vec![VolumeDescriptor::new(
            format!("file://{}", root.path().display()),
            vec![
                VolumeUsageKind::Meta,
                VolumeUsageKind::PrimaryDataPriorityHigh,
                VolumeUsageKind::Wal,
            ],
        )],
        ..Config::default()
    };
    let builder = || DbBuilder::new(config.clone()).db_id("merge-column-batch");
    let db = builder().bucket_ranges(vec![0..=0]).open().unwrap();
    db.put(0, b"key", 0, b"keep").unwrap();
    db.put(0, b"key", 1, b"base").unwrap();
    db.create_snapshot_and_wait("before batch").unwrap();

    let options = WriteOptions::default();
    const OVERSIZED_OPERAND: &[u8] = &[b'x'; 256];
    let entries: [(&[u8], &[u8]); 4] = [
        (b"key", b"-first"),
        (b"other", b"only"),
        (b"key", OVERSIZED_OPERAND),
        (b"key", b"-last"),
    ];
    assert!(
        db.merge_column_batch_with_options(0, 2, entries, &options)
            .is_err()
    );
    let (completed, result) = mpsc::channel();
    let writer = std::thread::spawn(move || {
        let applied = db.merge_column_batch_with_options(0, 1, entries, &options);
        let _ = completed.send((db, applied));
    });
    let (db, applied) = result
        .recv_timeout(Duration::from_secs(10))
        .expect("batch did not release the previous memtable during retry");
    writer.join().unwrap();
    applied.unwrap();

    let expected = [b"base-first".as_slice(), OVERSIZED_OPERAND, b"-last"].concat();
    let assert_rows = |db: &Db| {
        let row = db.get(0, b"key").unwrap().unwrap();
        assert_eq!(row[0].as_deref(), Some(b"keep".as_slice()));
        assert_eq!(row[1].as_deref(), Some(expected.as_slice()));
        let other = db.get(0, b"other").unwrap().unwrap();
        assert_eq!(other[0], None);
        assert_eq!(other[1].as_deref(), Some(b"only".as_slice()));
    };
    assert_rows(&db);
    db.force_close();
    drop(db);
    let reopened = builder().resume().unwrap();
    assert_rows(&reopened);
    reopened.close().unwrap();
}

#[test]
fn test_resolve_separated_array_batches_merges_and_resets_on_put() {
    let operator = Arc::new(BatchCountingMergeOperator::default());
    let first_pointer = VlogPointer::new(1, 10).to_bytes();
    let second_pointer = VlogPointer::new(1, 20).to_bytes();
    let items = [
        Column::new(ValueType::Merge, b"-discarded".to_vec()),
        Column::new(ValueType::MergeSeparated, first_pointer.to_vec()),
        Column::new(ValueType::Put, b"reset".to_vec()),
        Column::new(ValueType::MergeSeparated, second_pointer.to_vec()),
        Column::new(ValueType::Merge, b"-last".to_vec()),
    ];
    let refs: Vec<_> = items
        .iter()
        .map(|item| RefColumn::new(item.value_type, item.data()))
        .collect();
    let encoded = encode_merge_separated_array(&refs).unwrap();
    let column = Column::new(ValueType::PutSeparatedArray, encoded);

    let resolved = resolve_column_with_vlog(
        column,
        &mut |pointer| {
            if pointer.offset() == 10 {
                Ok(Bytes::from_static(b"-first"))
            } else {
                assert_eq!(pointer.offset(), 20);
                Ok(Bytes::from_static(b"-second"))
            }
        },
        operator.as_ref(),
        None,
    )
    .unwrap()
    .unwrap();

    assert_eq!(resolved.as_ref(), b"reset-second-last");
    assert_eq!(operator.merge_batch_calls.load(AtomicOrdering::Relaxed), 1);
    assert_eq!(operator.merge_calls.load(AtomicOrdering::Relaxed), 0);
}

#[test]
#[serial(file)]
fn test_db_counter_merge_operators_code_path() {
    let root = "/tmp/db_counter_merge_operator";
    cleanup_test_root(root);
    let config = Config {
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 2,
        sst_bloom_filter_enabled: true,
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        ..Config::default()
    };
    let db = open_db(config);
    let mut schema = db.update_schema();
    schema
        .set_column_operator(None, 0, Arc::new(U32CounterMergeOperator))
        .unwrap();
    schema
        .set_column_operator(None, 1, Arc::new(U64CounterMergeOperator))
        .unwrap();
    let _ = schema.commit();

    db.put(0, b"k1", 0, 10u32.to_le_bytes()).unwrap();
    db.merge(0, b"k1", 0, 2u32.to_le_bytes()).unwrap();
    db.merge(0, b"k1", 0, 3u32.to_le_bytes()).unwrap();
    db.put(0, b"k1", 1, 100u64.to_le_bytes()).unwrap();
    db.merge(0, b"k1", 1, 11u64.to_le_bytes()).unwrap();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    assert_eq!(
        decode_u32_counter(value[0].as_ref().unwrap().as_ref()),
        15u32
    );
    assert_eq!(
        decode_u64_counter(value[1].as_ref().unwrap().as_ref()),
        111u64
    );

    let mut batch = WriteBatch::new();
    batch.merge(0, b"k2", 0, 4u32.to_le_bytes());
    batch.merge(0, b"k2", 0, 5u32.to_le_bytes());
    batch.merge(0, b"k2", 1, 7u64.to_le_bytes());
    batch.merge(0, b"k2", 1, 8u64.to_le_bytes());
    db.write_batch(batch).unwrap();

    let value = db.get(0, b"k2").unwrap().expect("value present");
    assert_eq!(
        decode_u32_counter(value[0].as_ref().unwrap().as_ref()),
        9u32
    );
    assert_eq!(
        decode_u64_counter(value[1].as_ref().unwrap().as_ref()),
        15u64
    );

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_get_evolves_older_schema_values() {
    let root = "/tmp/db_schema_evolution_get";
    cleanup_test_root(root);
    let config = Config {
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        sst_bloom_filter_enabled: true,
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        ..Config::default()
    };
    let db = open_db(config);

    db.put(0, b"k1", 0, b"v1").unwrap();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let mut schema = db.update_schema();
    schema.add_column(1, None, None, None).unwrap();
    let _ = schema.commit();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    assert_eq!(value.len(), 2);
    assert_eq!(value[0].as_ref().unwrap().as_ref(), b"v1");
    assert!(value[1].is_none());

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_scan_merges_schema_barriers_before_projection() {
    use crate::BytesMergeOperator;
    use crate::data_file::DataFileType;

    let source = |index, transform: Option<&str>| ColumnEvolution::Source {
        source_index: index,
        transform: transform.map(|transform_type| TransformSpec {
            transform_type: transform_type.to_owned(),
            spec: Bytes::new(),
        }),
    };
    for memtable_type in [
        MemtableType::Hash,
        MemtableType::Skiplist,
        MemtableType::Vec,
    ] {
        for data_file_type in [DataFileType::SSTable, DataFileType::Parquet] {
            let temp = tempfile::tempdir().unwrap();
            let db = open_db(Config {
                memtable_type,
                data_file_type,
                memtable_capacity: Size::from_const(1 << 20),
                parquet_row_group_size_bytes: Size::from_const(1024),
                value_separation_threshold: Some(Size::from_const(1)),
                l0_file_limit: 1000,
                snapshot_on_flush: false,
                ttl_enabled: true,
                time_provider: TimeProviderKind::Manual,
                volumes: VolumeDescriptor::single_volume(format!(
                    "file://{}",
                    temp.path().display()
                )),
                ..Config::default()
            });
            let flush = || {
                db.memtable_manager.flush_active().unwrap();
                for result in db.memtable_manager.wait_for_flushes() {
                    result.unwrap();
                }
            };
            let family = Some("metrics".to_string());
            db.set_time(100);
            let write = WriteOptions::with_column_family("metrics");
            let read = ReadOptions::default().with_column_family("metrics");
            let mut schema = db.update_schema();
            schema.add_column(1, None, None, None).unwrap();
            schema.commit();
            let mut schema = db.update_schema();
            for column in 0..3 {
                schema
                    .add_column(column, None, None, family.clone())
                    .unwrap();
            }
            schema
                .set_column_operator(family.clone(), 0, Arc::new(PipeMergeOperator))
                .unwrap();
            schema.commit();
            assert!(
                db.scan_with_options_bounds(
                    0,
                    None,
                    None,
                    &ScanOptions::default().with_column_family("metrics")
                )
                .unwrap()
                .next()
                .is_none()
            );
            assert_eq!(db.db_state.load().min_source_schema_id(1), None);
            let before_adoption = db.db_state.load();
            let before_adoption_schema = before_adoption.active_schema.as_ref().unwrap().version();
            for (id, left, right) in [("angle", "<", ">"), ("brace", "{", "}")] {
                db.register_schema_transform(id, move |_spec| {
                    Ok(move |value: Option<Bytes>| {
                        Ok(value.map(|value| {
                            [left.as_bytes(), value.as_ref(), right.as_bytes()]
                                .concat()
                                .into()
                        }))
                    })
                })
                .unwrap();
            }
            let keys: Vec<_> = (0..256).map(|i| format!("k{i:03}").into_bytes()).collect();
            // Two old-schema runs, then an intermediate-schema run and a new
            // active memtable. The old pipe merge must precede each transform.
            for (i, key) in keys.iter().enumerate() {
                db.put_with_options(0, key, 0, format!("base-{i}"), &write)
                    .unwrap();
                db.merge_with_options(0, key, 0, b"a", &write).unwrap();
                db.put_with_options(0, key, 1, b"payload", &write).unwrap();
                db.put_with_options(0, key, 2, b"discarded", &write)
                    .unwrap();
            }
            assert_eq!(
                db.db_state.load().min_source_schema_id(1),
                Some(db.current_schema().version())
            );
            assert!(
                !db.db_state
                    .load()
                    .scan_requires_schema_aware(&db.current_schema(), 1)
            );
            // Publishing metadata must not let an old state observe new-family
            // data through a shared, retagged active-memtable wrapper.
            assert!(!Arc::ptr_eq(
                before_adoption.active.as_ref().unwrap(),
                db.db_state.load().active.as_ref().unwrap()
            ));
            assert_eq!(
                before_adoption.active_schema.as_ref().unwrap().version(),
                before_adoption_schema
            );
            assert_eq!(before_adoption.min_source_schema_id(1), None);
            drop(before_adoption);
            flush();
            assert!(
                !db.db_state
                    .load()
                    .vlog_version
                    .files_with_entries()
                    .is_empty(),
                "fixture must exercise VLOG reads"
            );
            for key in &keys {
                db.merge_with_options(0, key, 0, b"b", &write).unwrap();
            }
            flush();
            let mut schema = db.update_schema();
            schema
                .remap_columns(
                    family.clone(),
                    vec![
                        source(1, None),
                        source(0, Some("angle")),
                        ColumnEvolution::Default {
                            value: Bytes::from_static(b"D"),
                        },
                        ColumnEvolution::Null,
                    ],
                )
                .unwrap();
            schema
                .replace_column(family.clone(), 1, Arc::new(BytesMergeOperator))
                .unwrap();
            schema.commit();
            assert!(
                db.db_state
                    .load()
                    .scan_requires_schema_aware(&db.current_schema(), 1)
            );
            for key in &keys {
                db.merge_with_options(0, key, 1, b"c", &write).unwrap();
            }
            flush();
            let mut schema = db.update_schema();
            schema
                .remap_columns(
                    family.clone(),
                    vec![
                        source(1, Some("brace")),
                        source(0, None),
                        source(2, None),
                        source(3, None),
                    ],
                )
                .unwrap();
            schema
                .replace_column(family.clone(), 0, Arc::new(PipeMergeOperator))
                .unwrap();
            schema.commit();
            for key in &keys {
                db.merge_with_options(0, key, 0, b"d", &write).unwrap();
            }
            db.delete_row_with_options(0, &keys[20], &write).unwrap();
            db.delete_with_options(0, &keys[21], 0, &write).unwrap();
            db.put_with_options(0, &keys[22], 0, b"reset", &write)
                .unwrap();
            db.put_columns_with_options(
                0,
                &keys[23],
                &[b"expired".as_slice(); 4],
                &WriteOptions::with_ttl(1).bound_to_column_family("metrics"),
            )
            .unwrap();
            db.set_time(200);
            db.advance_truncation_cursor(0, "metrics", &keys[5])
                .unwrap();

            let expected: Vec<_> = keys
                .iter()
                .enumerate()
                .skip(6)
                .filter(|(i, _)| ![20, 23].contains(i))
                .map(|(i, key)| {
                    let value = match i {
                        21 => None,
                        22 => Some(Bytes::from_static(b"reset")),
                        _ => Some(Bytes::from(format!("{{<base-{i}|a|b>c}}|d"))),
                    };
                    let columns = vec![
                        value,
                        Some(Bytes::from_static(b"payload")),
                        Some(Bytes::from_static(b"D")),
                        None,
                    ];
                    assert_eq!(
                        db.get_with_options(0, key, &read).unwrap(),
                        Some(columns.clone())
                    );
                    (Bytes::copy_from_slice(key), columns)
                })
                .collect();
            assert!(db.get_with_options(0, &keys[23], &read).unwrap().is_none());
            let batch = db
                .multi_get_with_options(
                    &expected.iter().map(|(key, _)| (0, key)).collect::<Vec<_>>(),
                    &read,
                )
                .unwrap();
            assert_eq!(
                batch,
                expected
                    .iter()
                    .map(|(_, columns)| Some(columns.clone()))
                    .collect::<Vec<_>>()
            );

            // Projection and row limits apply to completed logical rows, not
            // physical operands. Resume every physical stop, including stops
            // in the middle of a key shared by several files.
            for selected in [vec![0, 1, 2, 3], vec![1, 0, 2], vec![0], vec![3]] {
                let projected: Vec<_> = expected
                    .iter()
                    .filter_map(|(key, columns)| {
                        let columns: Vec<_> =
                            selected.iter().map(|&i| columns[i].clone()).collect();
                        columns
                            .iter()
                            .any(Option::is_some)
                            .then(|| (key.clone(), columns))
                    })
                    .collect();
                for stop in [false, true] {
                    let options = ScanOptions::for_columns(selected.clone())
                        .with_column_family("metrics")
                        .with_stop_at_block_boundary(stop)
                        .with_preload_scan_cursor_block(stop);
                    let mut scan = db
                        .scan_with_options_bounds(0, None, None, &options)
                        .unwrap();
                    let mut actual = Vec::new();
                    let mut pauses = 0;
                    loop {
                        actual.extend(scan.by_ref().map(|row| row.unwrap()));
                        if !scan.stopped_at_block_boundary() {
                            break;
                        }
                        pauses += 1;
                        assert!(pauses < 1024, "scan must make progress");
                        scan.clear_stop_at_block_boundary();
                    }
                    assert_eq!(
                        actual, projected,
                        "{memtable_type:?}/{data_file_type:?}, {selected:?}, stop={stop}"
                    );
                    if stop {
                        assert!(pauses > 0, "exercise physical block stops");
                    }
                    let mut limited = db
                        .scan_with_options_bounds(
                            0,
                            None,
                            None,
                            &options.with_stop_at_block_boundary(false).with_max_rows(7),
                        )
                        .unwrap();
                    assert_eq!(
                        limited.by_ref().collect::<Result<Vec<_>>>().unwrap(),
                        projected.iter().take(7).cloned().collect::<Vec<_>>()
                    );
                }
            }
            for stop in [false, true] {
                let mut scan = db
                    .scan_with_options_bounds(
                        0,
                        Some(&keys[10]),
                        Some(&keys[30]),
                        &ScanOptions::default()
                            .with_column_family("metrics")
                            .with_stop_at_block_boundary(stop),
                    )
                    .unwrap();
                let mut bounded = Vec::new();
                let mut pauses = 0;
                loop {
                    bounded.extend(scan.by_ref().collect::<Result<Vec<_>>>().unwrap());
                    if !scan.stopped_at_block_boundary() {
                        break;
                    }
                    pauses += 1;
                    assert!(pauses < 1024, "bounded scan must make progress");
                    scan.clear_stop_at_block_boundary();
                }
                assert_eq!(
                    bounded,
                    expected
                        .iter()
                        .filter(|(key, _)| key.as_ref() >= keys[10].as_slice()
                            && key.as_ref() < keys[30].as_slice())
                        .cloned()
                        .collect::<Vec<_>>()
                );
                scan.clear_stop_at_block_boundary();
                assert!(scan.next().is_none(), "upper bound must remain exhausted");
                assert!(!scan.stopped_at_block_boundary());
            }
            // No write/rotation follows this update: the active memtable is
            // now also an old-schema source. An already-created cursor must
            // retain its target even if another schema is published.
            let mut schema = db.update_schema();
            schema
                .remap_columns(
                    family.clone(),
                    vec![
                        source(0, Some("angle")),
                        source(1, None),
                        source(2, None),
                        source(3, None),
                    ],
                )
                .unwrap();
            schema.commit();
            let options = ScanOptions::default().with_column_family("metrics");
            let frozen = db
                .scan_with_options_bounds(0, None, None, &options)
                .unwrap();
            db.register_schema_transform("reject", |_spec| {
                Ok(|_| Err(Error::InvalidState("transform rejected".to_string())))
            })
            .unwrap();
            let mut schema = db.update_schema();
            schema
                .remap_columns(
                    family,
                    vec![
                        source(0, Some("reject")),
                        source(1, None),
                        source(2, None),
                        source(3, None),
                    ],
                )
                .unwrap();
            schema.commit();
            let frozen_expected: Vec<_> = expected
                .into_iter()
                .map(|(key, mut columns)| {
                    columns[0] = columns[0]
                        .take()
                        .map(|value| [b"<".as_slice(), value.as_ref(), b">"].concat().into());
                    (key, columns)
                })
                .collect();
            assert_eq!(frozen.collect::<Result<Vec<_>>>().unwrap(), frozen_expected);
            let error = match db.scan_with_options_bounds(0, None, None, &options) {
                Err(error) => error,
                Ok(mut scan) => scan.next().unwrap().unwrap_err(),
            };
            assert!(error.to_string().contains("transform rejected"));
            db.force_close();
        }
    }
}

#[test]
#[serial(file)]
fn test_db_registered_schema_transform_remaps_old_values() {
    let root = "/tmp/db_schema_transform_registry";
    cleanup_test_root(root);
    let config = Config {
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 2,
        sst_bloom_filter_enabled: true,
        volumes: VolumeDescriptor::single_volume(format!("file://{root}")),
        ..Config::default()
    };
    let db = DbBuilder::new(config)
        .bucket_ranges(vec![0..=0])
        .open()
        .unwrap();

    db.put(0, b"old-row", 0, b"discarded").unwrap();
    db.put(0, b"old-row", 1, b"value").unwrap();

    db.register_schema_transform("append-suffix", |_spec| {
        Ok(|value: Option<Bytes>| {
            Ok(value.map(|value| [value.as_ref(), b"-evolved"].concat().into()))
        })
    })
    .unwrap();
    let duplicate = db
        .register_schema_transform("append-suffix", |_spec| {
            Ok(|value: Option<Bytes>| Ok(value))
        })
        .unwrap_err();
    assert!(duplicate.to_string().contains("already registered"));

    let mut schema = db.update_schema();
    let missing = schema
        .remap_columns(
            None,
            vec![ColumnEvolution::Source {
                source_index: 0,
                transform: Some(TransformSpec {
                    transform_type: "missing-transform".to_string(),
                    spec: Bytes::new(),
                }),
            }],
        )
        .unwrap_err();
    assert!(
        missing
            .to_string()
            .contains("missing-transform' is not registered")
    );
    schema
        .remap_columns(
            None,
            vec![
                ColumnEvolution::Source {
                    source_index: 1,
                    transform: Some(TransformSpec {
                        transform_type: "append-suffix".to_string(),
                        spec: Bytes::new(),
                    }),
                },
                ColumnEvolution::Default {
                    value: Bytes::from_static(b"default"),
                },
                ColumnEvolution::Null,
            ],
        )
        .unwrap();
    schema.commit();

    let value = db.get(0, b"old-row").unwrap().expect("evolved value");
    assert_eq!(value.len(), 3);
    assert_eq!(value[0].as_deref(), Some(&b"value-evolved"[..]));
    assert_eq!(value[1].as_deref(), Some(&b"default"[..]));
    assert!(value[2].is_none());

    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_transform_specs_available_during_restore_and_snapshot_switch() {
    let temp = tempfile::tempdir().unwrap();
    let config = Config {
        num_columns: 1,
        memtable_capacity: Size::from_const(4096),
        active_memtable_incremental_snapshot_ratio: 1.0,
        snapshot_on_flush: false,
        l0_file_limit: 1,
        wal_enabled: true,
        wal_flush_interval_ms: 1,
        volumes: vec![VolumeDescriptor::new(
            format!("file://{}", temp.path().display()),
            vec![
                VolumeUsageKind::Meta,
                VolumeUsageKind::PrimaryDataPriorityHigh,
                VolumeUsageKind::Wal,
            ],
        )],
        ..Config::default()
    };
    let db_id = "transform-restore";
    let builder = || DbBuilder::new(config.clone()).db_id(db_id);
    let db = builder()
        .bucket_ranges(vec![0..=0])
        .register_schema_transform("evolve", |spec| {
            if spec != b"restore-v1" {
                return Err(Error::InvalidState("unexpected restore plugin spec".into()));
            }
            Ok(|value: Option<Bytes>| {
                Ok(value.map(|value| [value.as_ref(), b"-evolved"].concat().into()))
            })
        })
        .unwrap()
        .open()
        .unwrap();
    db.put(0, b"middle", 0, b"old").unwrap();
    db.memtable_manager.flush_active().unwrap();
    for result in db.memtable_manager.wait_for_flushes() {
        result.unwrap();
    }
    let mut schema = db.update_schema();
    schema
        .remap_columns(
            None,
            vec![ColumnEvolution::Source {
                source_index: 0,
                transform: Some(TransformSpec {
                    transform_type: "evolve".into(),
                    spec: Bytes::from_static(b"restore-v1"),
                }),
            }],
        )
        .unwrap();
    schema.commit();
    // The restored active memtable spans the old SST, forcing an overlapping
    // cross-schema compaction when recovery installs it as the second L0 file.
    db.put(0, b"a", 0, b"new-a").unwrap();
    db.put(0, b"z", 0, b"new-z").unwrap();
    let snapshot_id = db.create_snapshot_and_wait("transform restore").unwrap();
    let manifest = load_manifest_for_snapshot(&db.file_manager, snapshot_id).unwrap();
    assert!(!manifest.active_memtable_data.is_empty());
    db.put(0, b"wal-tail", 0, b"tail").unwrap();
    db.force_close();
    drop(db);

    let error = builder()
        .resume()
        .err()
        .expect("missing transform must reject startup");
    assert!(error.to_string().contains("evolve"));
    let (tx, rx) = mpsc::channel();
    let mut db = builder()
        .register_schema_transform("evolve", move |spec| {
            if spec != b"restore-v1" {
                return Err(Error::InvalidState("unexpected restore plugin spec".into()));
            }
            let tx = tx.clone();
            Ok(move |value: Option<Bytes>| {
                let output = value.map(|value| [value.as_ref(), b"-evolved"].concat().into());
                tx.send(()).unwrap();
                Ok(output)
            })
        })
        .unwrap()
        .resume()
        .unwrap();
    // No user read/write has run on this handle: only recovery/background work
    // can have invoked the registered transform.
    rx.recv_timeout(Duration::from_secs(10))
        .expect("startup compaction used transform");
    assert_eq!(
        db.get(0, b"middle").unwrap().unwrap()[0].as_deref(),
        Some(&b"old-evolved"[..])
    );
    assert!(db.get(0, b"wal-tail").unwrap().is_some());
    db.switch_to_snapshot(snapshot_id).unwrap();
    assert_eq!(
        db.get(0, b"middle").unwrap().unwrap()[0].as_deref(),
        Some(&b"old-evolved"[..])
    );
    assert!(db.get(0, b"wal-tail").unwrap().is_none());
    db.force_close();
    drop(db);

    for resume_chain in [true, false] {
        let builder = builder()
            .register_schema_transform("evolve", |spec| {
                if spec != b"restore-v1" {
                    return Err(Error::InvalidState("unexpected restore plugin spec".into()));
                }
                Ok(|value: Option<Bytes>| {
                    Ok(value.map(|value| [value.as_ref(), b"-evolved"].concat().into()))
                })
            })
            .unwrap();
        let db = if resume_chain {
            builder.resume_from_snapshot(snapshot_id)
        } else {
            builder.open_new_with_snapshot(
                db_id,
                snapshot_id,
                None,
                crate::ImportStorageMode::ReferencePersistent,
            )
        }
        .unwrap();
        assert_eq!(
            db.get(0, b"middle").unwrap().unwrap()[0].as_deref(),
            Some(&b"old-evolved"[..])
        );
        assert!(db.get(0, b"wal-tail").unwrap().is_none());
        db.close().unwrap();
    }
}

#[test]
#[serial(file)]
fn restore_v1_noop_schema_and_persist_v2_without_changing_source() {
    use crate::file::metadata_io::{
        encode_metadata_payload_for_test, read_metadata_payload_from_path_for_test,
    };

    let root = tempfile::tempdir().unwrap();
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root.path().display())),
        snapshot_on_flush: false,
        ..Config::default()
    };
    let source_id = "v1-noop-source";
    let source = DbBuilder::new(config.clone())
        .db_id(source_id)
        .bucket_ranges(std::iter::once(0..=0).collect())
        .open()
        .unwrap();
    source.put(0, b"old", 0, b"old-value").unwrap();
    let snapshot = source.create_snapshot_and_wait("v1 fixture").unwrap();
    source.close().unwrap();
    drop(source);

    // Keep real snapshot/SST data, but encode its schema exactly as 0.4 did.
    // No version-1 evolution is being translated or silently discarded.
    let schema_path = root.path().join(source_id).join("schema/schema-0");
    let mut v1: serde_json::Value =
        serde_json::from_slice(&read_metadata_payload_from_path_for_test(&schema_path).unwrap())
            .unwrap();
    v1["format_version"] = serde_json::json!(1);
    for family in v1["column_families"].as_array_mut().unwrap() {
        let family = family.as_object_mut().unwrap();
        assert!(family.remove("transition").unwrap().is_null());
        family.insert("evolution_id".into(), serde_json::json!("noop"));
        family.insert("evolution_indexes".into(), serde_json::Value::Null);
        family.insert("evolution_default_values".into(), serde_json::Value::Null);
    }
    let original = encode_metadata_payload_for_test(&serde_json::to_vec(&v1).unwrap());
    std::fs::write(&schema_path, &original).unwrap();
    let manifest_path = format!(
        "file://{}/{}/{}",
        root.path().display(),
        source_id,
        crate::paths::snapshot_manifest_relative_path(snapshot)
    );
    let metadata = crate::load_shard_snapshot_metadata(&config, source_id, &manifest_path).unwrap();
    assert_eq!(metadata.snapshot_id, snapshot);

    let source = DbBuilder::new(config.clone())
        .db_id(source_id)
        .resume_from_snapshot(snapshot)
        .unwrap();
    assert_eq!(
        source.get(0, b"old").unwrap().unwrap()[0].as_deref(),
        Some(b"old-value".as_slice())
    );
    source.close().unwrap();
    drop(source);
    assert_eq!(std::fs::read(&schema_path).unwrap(), original);

    // Restoring into a new DB persists the loaded schema as v2 at a new path.
    let restored = DbBuilder::new(config.clone())
        .open_new_with_snapshot(
            source_id,
            snapshot,
            None,
            crate::ImportStorageMode::ReferencePersistent,
        )
        .unwrap();
    let restored_id = restored.id().to_string();
    let restored_schema = root.path().join(&restored_id).join("schema/schema-0");
    let v2: serde_json::Value = serde_json::from_slice(
        &read_metadata_payload_from_path_for_test(&restored_schema).unwrap(),
    )
    .unwrap();
    assert_eq!(v2["format_version"], 2);
    assert!(v2["column_families"][0].get("evolution_id").is_none());
    restored.put(0, b"new", 0, b"new-value").unwrap();
    let next = restored
        .create_snapshot_and_wait("v2 restored snapshot")
        .unwrap();
    restored.close().unwrap();
    drop(restored);
    let reopened = DbBuilder::new(config)
        .db_id(restored_id)
        .resume_from_snapshot(next)
        .unwrap();
    for (key, value) in [(b"old", b"old-value"), (b"new", b"new-value")] {
        assert_eq!(
            reopened.get(0, key).unwrap().unwrap()[0].as_deref(),
            Some(value.as_slice())
        );
    }
    reopened.close().unwrap();
    assert_eq!(std::fs::read(schema_path).unwrap(), original);
}

#[test]
#[serial(file)]
fn test_db_memtable_read_evolves_older_schema_values() {
    let root = "/tmp/db_schema_evolution_memtable_read";
    cleanup_test_root(root);
    let config = Config {
        memtable_capacity: Size::from_const(128),
        memtable_buffer_count: 2,
        num_columns: 1,
        sst_bloom_filter_enabled: true,
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root)),
        ..Config::default()
    };
    let db = open_db(config);

    db.put(0, b"k1", 0, b"v1").unwrap();

    let mut schema = db.update_schema();
    schema.add_column(1, None, None, None).unwrap();
    let _ = schema.commit();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    assert_eq!(value.len(), 2);
    assert_eq!(value[0].as_ref().unwrap().as_ref(), b"v1");
    assert!(value[1].is_none());

    let mut iter = db.scan(0, b"k1".as_slice()..b"k2".as_slice()).unwrap();
    let (scan_key, columns) = iter.next().unwrap().unwrap();
    assert_eq!(scan_key.as_ref(), b"k1");
    assert_eq!(columns.len(), 2);
    assert_eq!(columns[0].as_ref().unwrap().as_ref(), b"v1");
    assert!(columns[1].is_none());
    assert!(iter.next().is_none());

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_rejects_separated_value_type_input() {
    let root = "/tmp/db_reject_separated_input";
    cleanup_test_root(root);
    let db = open_db(config_with_small_memtable(root));

    for value_type in [
        ValueType::PutSeparated,
        ValueType::MergeSeparated,
        ValueType::MergeSeparatedArray,
        ValueType::PutSeparatedArray,
    ] {
        let err = db
            .write_ref(0, b"k1", 0, value_type, b"value", &WriteOptions::default())
            .unwrap_err();
        assert!(matches!(err, Error::InputError(_)));
    }

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_value_separation_get_from_memtable_before_flush() {
    let root = "/tmp/db_value_separation_memtable";
    cleanup_test_root(root);
    let config = Config {
        value_separation_threshold: Some(Size::from_const(8)),
        ..config_with_small_memtable(root)
    };
    let db = open_db(config);
    let large = b"value-larger-than-threshold";
    db.put(0, b"k1", 0, large).unwrap();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    assert_eq!(value[0].as_ref().unwrap().as_ref(), large);

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_value_separation_flush_and_get() {
    use crate::sst::{SSTIterator, SSTIteratorOptions};

    let root = "/tmp/db_value_separation";
    cleanup_test_root(root);
    let config = Config {
        value_separation_threshold: Some(Size::from_const(8)),
        ..config_with_small_memtable(root)
    };
    let db = open_db(config);
    let large = b"value-larger-than-threshold";
    db.put(0, b"k1", 0, large).unwrap();

    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let level0 = db.lsm_tree.level_files(0);
    assert_eq!(level0.len(), 1);
    let data_file = Arc::clone(&level0[0]);
    let reader = db
        .file_manager
        .open_data_file_reader(data_file.file_id)
        .unwrap();
    let mut iter = SSTIterator::with_cache_and_file(
        Box::new(reader),
        data_file.as_ref(),
        SSTIteratorOptions {
            bloom_filter_enabled: true,
            ..SSTIteratorOptions::default()
        },
        None,
    )
    .unwrap();
    iter.seek_to_first().unwrap();
    let (_, raw_value) = iter.current().unwrap().unwrap();
    let decoded = raw_value.decode(1).unwrap();
    let column = decoded
        .columns()
        .first()
        .and_then(|col| col.as_ref())
        .expect("column present");
    assert_eq!(column.value_type, ValueType::PutSeparated);
    assert_eq!(column.data().len(), 8);

    let value = db.get(0, b"k1").unwrap().expect("value present");
    assert_eq!(value[0].as_ref().unwrap().as_ref(), large);

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_get_resolves_merge_separated_array() {
    let root = "/tmp/db_get_merge_separated_array";
    cleanup_test_root(root);
    let config = Config {
        value_separation_threshold: Some(Size::from_const(4)),
        ..config_with_small_memtable(root)
    };
    let db = open_db(config);

    db.put(0, b"k1", 0, b"base-separated").unwrap();
    db.merge(0, b"k1", 0, b"-suffix-separated").unwrap();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    assert_eq!(
        value[0].as_ref().unwrap().as_ref(),
        b"base-separated-suffix-separated"
    );

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_get_prefers_newer_l0_file() {
    let root = "/tmp/db_get_newer_l0";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"old");
    batch.put(0, b"k2", 0, vec![b'a'; 64]);
    db.write_batch(batch).unwrap();
    let _ = db.memtable_manager.wait_for_flushes();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"new");
    batch.put(0, b"k3", 0, vec![b'b'; 64]);
    db.write_batch(batch).unwrap();
    let _ = db.memtable_manager.wait_for_flushes();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    let col = value[0].as_ref().unwrap();
    assert_eq!(col.as_ref(), b"new");

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_multi_get_preserves_order_duplicates_and_memtable_l0_merges() {
    let root = "/tmp/db_multi_get";
    cleanup_test_root(root);
    let db = open_db(config_with_small_memtable(root));

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"base");
    batch.put(0, b"k2", 0, b"old");
    batch.put(0, b"pad", 0, vec![b'x'; 64]);
    db.write_batch(batch).unwrap();
    db.memtable_manager.flush_active().unwrap();
    db.memtable_manager.wait_for_flushes();

    db.merge(0, b"k1", 0, b"-memtable").unwrap();
    db.put(0, b"k3", 0, b"fresh").unwrap();
    let values = db
        .multi_get(&[
            (0, b"k2".as_slice()),
            (0, b"k1"),
            (0, b"k2"),
            (0, b"missing"),
            (0, b"k3"),
        ])
        .unwrap();

    assert_eq!(values.len(), 5);
    assert_eq!(
        values[0].as_ref().unwrap()[0].as_deref(),
        Some(b"old".as_slice())
    );
    assert_eq!(
        values[1].as_ref().unwrap()[0].as_deref(),
        Some(b"base-memtable".as_slice())
    );
    assert_eq!(values[2], values[0]);
    assert!(values[3].is_none());
    assert_eq!(
        values[4].as_ref().unwrap()[0].as_deref(),
        Some(b"fresh".as_slice())
    );

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_multi_get_matches_get_for_generic_keys_buckets_and_projection() {
    let root = "/tmp/db_multi_get_options";
    cleanup_test_root(root);
    let db = DbBuilder::new(Config {
        total_buckets: 2,
        num_columns: 2,
        ..config_with_small_memtable(root)
    })
    .bucket_ranges(vec![0..=0, 1..=1])
    .open()
    .unwrap();
    db.put(0, b"left", 0, b"left-0").unwrap();
    db.put(0, b"left", 1, b"left-1").unwrap();
    db.put(1, b"right", 0, b"right-0").unwrap();
    db.put(1, b"right", 1, b"right-1").unwrap();
    let options = ReadOptions::for_columns(vec![1]);
    let keys = vec![
        (1, b"right".to_vec()),
        (0, b"left".to_vec()),
        (1, b"right".to_vec()),
        (0, b"missing".to_vec()),
    ];

    let expected = keys
        .iter()
        .map(|(bucket, key)| db.get_with_options(*bucket, key, &options))
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        db.multi_get_with_options(&keys, &options).unwrap(),
        expected
    );
    let empty: Vec<(u16, Vec<u8>)> = Vec::new();
    assert!(db.multi_get(&empty).unwrap().is_empty());

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_read_only_db_multi_get_matches_snapshot_get() {
    let root = "/tmp/read_only_db_multi_get";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config.clone());
    db.put(0, b"k1", 0, b"snapshot-1").unwrap();
    db.put(0, b"k2", 0, b"snapshot-2").unwrap();
    let (tx, rx) = mpsc::channel();
    let snapshot_id = db
        .snapshot_with_callback(move |result| {
            tx.send(result).expect("send snapshot result");
        })
        .unwrap();
    rx.recv_timeout(Duration::from_secs(10))
        .expect("receive snapshot result")
        .unwrap();
    let read_only = Db::open_read_only(config, snapshot_id, db.id().to_string()).unwrap();
    let keys = vec![
        (0, b"k2".to_vec()),
        (0, b"k1".to_vec()),
        (0, b"k2".to_vec()),
        (0, b"missing".to_vec()),
    ];

    let expected = keys
        .iter()
        .map(|(bucket, key)| read_only.get(*bucket, key))
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(read_only.multi_get(&keys).unwrap(), expected);

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_get_merges_across_l0_files() {
    let root = "/tmp/db_get_merge_l0";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"base");
    batch.put(0, b"k2", 0, vec![b'a'; 64]);
    db.write_batch(batch).unwrap();
    let _ = db.memtable_manager.wait_for_flushes();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let mut batch = WriteBatch::new();
    batch.merge(0, b"k1", 0, b"_x");
    batch.put(0, b"k3", 0, vec![b'b'; 64]);
    db.write_batch(batch).unwrap();
    let _ = db.memtable_manager.wait_for_flushes();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    let col = value[0].as_ref().unwrap();
    assert_eq!(col.as_ref(), b"base_x");

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_get_memtable_overlaps_l0_value() {
    let root = "/tmp/db_get_memtable_overlaps_l0";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"old");
    batch.put(0, b"k2", 0, vec![b'a'; 64]);
    db.write_batch(batch).unwrap();
    let _ = db.memtable_manager.wait_for_flushes();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"new");
    db.write_batch(batch).unwrap();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    let col = value[0].as_ref().unwrap();
    assert_eq!(col.as_ref(), b"new");

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_get_active_merge_collects_terminal_base() {
    let root = "/tmp/db_get_active_merge_terminal";
    cleanup_test_root(root);
    let db = open_db(config_with_small_memtable(root));

    db.put(0, b"k1", 0, b"base").unwrap();
    db.merge(0, b"k1", 0, b"_merge").unwrap();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    assert_eq!(value[0].as_deref(), Some(b"base_merge".as_slice()));
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_get_active_delete_hides_l0_value() {
    let root = "/tmp/db_get_active_delete_terminal";
    cleanup_test_root(root);
    let db = open_db(config_with_small_memtable(root));

    db.put(0, b"k1", 0, b"old").unwrap();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();
    db.delete(0, b"k1", 0).unwrap();

    assert_eq!(db.get(0, b"k1").unwrap(), None);
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_multi_column_expired_terminal_keeps_l0_column_masked() {
    let root = "/tmp/db_multi_column_expired_terminal_mask";
    cleanup_test_root(root);
    let mut config = Config {
        num_columns: 2,
        ..config_with_small_memtable(root)
    };
    config.ttl_enabled = true;
    let db = open_db(config);

    db.put(0, b"k1", 0, b"c0-old").unwrap();
    db.put(0, b"k1", 1, b"c1-old").unwrap();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    db.put_with_options(0, b"k1", 0, b"c0-expired", &WriteOptions::with_ttl(1))
        .unwrap();
    std::thread::sleep(Duration::from_millis(1_100));

    let value = db.get(0, b"k1").unwrap().expect("remaining column present");
    assert_eq!(value[0], None);
    assert_eq!(value[1].as_deref(), Some(b"c1-old".as_slice()));
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_get_memtable_merges_with_l0_value() {
    let root = "/tmp/db_get_memtable_merge_l0";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"base");
    batch.put(0, b"k2", 0, vec![b'a'; 64]);
    db.write_batch(batch).unwrap();
    let _ = db.memtable_manager.wait_for_flushes();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let mut batch = WriteBatch::new();
    batch.merge(0, b"k1", 0, b"_x");
    db.write_batch(batch).unwrap();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    let col = value[0].as_ref().unwrap();
    assert_eq!(col.as_ref(), b"base_x");

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_multi_column_overrides_column_only() {
    let root = "/tmp/db_multi_column_override";
    cleanup_test_root(root);
    let config = Config {
        num_columns: 2,
        ..config_with_small_memtable(root)
    };
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"c0-old");
    batch.put(0, b"k1", 1, b"c1-old");
    batch.put(0, b"k2", 0, vec![b'a'; 64]);
    db.write_batch(batch).unwrap();
    let _ = db.memtable_manager.wait_for_flushes();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 1, b"c1-new");
    db.write_batch(batch).unwrap();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    let col0 = value[0].as_ref().unwrap();
    let col1 = value[1].as_ref().unwrap();
    assert_eq!(col0.as_ref(), b"c0-old");
    assert_eq!(col1.as_ref(), b"c1-new");

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_multi_column_merge_across_l0() {
    let root = "/tmp/db_multi_column_merge_l0";
    cleanup_test_root(root);
    let config = Config {
        num_columns: 2,
        ..config_with_small_memtable(root)
    };
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"c0");
    batch.put(0, b"k1", 1, b"c1");
    batch.put(0, b"k2", 0, vec![b'a'; 64]);
    db.write_batch(batch).unwrap();
    let _ = db.memtable_manager.wait_for_flushes();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let mut batch = WriteBatch::new();
    batch.merge(0, b"k1", 1, b"_x");
    batch.put(0, b"k3", 0, vec![b'b'; 64]);
    db.write_batch(batch).unwrap();
    let _ = db.memtable_manager.wait_for_flushes();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let value = db.get(0, b"k1").unwrap().expect("value present");
    let col0 = value[0].as_ref().unwrap();
    let col1 = value[1].as_ref().unwrap();
    assert_eq!(col0.as_ref(), b"c0");
    assert_eq!(col1.as_ref(), b"c1_x");

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_get_with_column_index() {
    let root = "/tmp/db_get_column_index";
    cleanup_test_root(root);
    let config = Config {
        num_columns: 2,
        ..config_with_small_memtable(root)
    };
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"c0");
    batch.put(0, b"k1", 1, b"c1");
    db.write_batch(batch).unwrap();

    let value = db
        .get_with_options(0, b"k1", &ReadOptions::for_columns(vec![1, 0]))
        .unwrap()
        .expect("value present");
    assert_eq!(value.len(), 2);
    assert_eq!(value[0].as_ref().unwrap().as_ref(), b"c1");
    assert_eq!(value[1].as_ref().unwrap().as_ref(), b"c0");

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_scan_range_merges_memtable_and_l0() {
    let root = "/tmp/db_scan_range";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"old");
    batch.put(0, b"z1", 0, vec![b'a'; 64]);
    db.write_batch(batch).unwrap();
    let _ = db.memtable_manager.wait_for_flushes();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    db.put(0, b"k1", 0, b"new").unwrap();
    db.put(0, b"k2", 0, b"v2").unwrap();

    let iter = db.scan(0, b"k1".as_slice()..b"k3".as_slice()).unwrap();
    let mut rows = Vec::new();
    for row in iter {
        let (key, columns) = row.unwrap();
        rows.push((key, columns[0].clone()));
    }
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0.as_ref(), b"k1");
    assert_eq!(rows[0].1.as_ref().unwrap().as_ref(), b"new");
    assert_eq!(rows[1].0.as_ref(), b"k2");
    assert_eq!(rows[1].1.as_ref().unwrap().as_ref(), b"v2");

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_get_with_projected_merge_operator_column() {
    let root = "/tmp/db_get_projected_merge_operator_column";
    cleanup_test_root(root);
    let config = Config {
        num_columns: 2,
        ..config_with_small_memtable(root)
    };
    let db = open_db(config);

    let mut schema = db.update_schema();
    schema
        .set_column_operator(None, 1, Arc::new(U64CounterMergeOperator))
        .unwrap();
    let _ = schema.commit();

    db.put(0, b"k1", 0, b"base").unwrap();
    db.put(0, b"k1", 1, 1u64.to_le_bytes()).unwrap();
    db.merge(0, b"k1", 1, 10u64.to_le_bytes()).unwrap();

    let value = db
        .get_with_options(0, b"k1", &ReadOptions::for_column(1))
        .unwrap()
        .expect("value present");
    assert_eq!(value.len(), 1);
    assert_eq!(
        decode_u64_counter(value[0].as_ref().unwrap().as_ref()),
        11u64
    );

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_scan_cursor_outlives_temporary_db_borrow() {
    fn scan_from_borrowed_db(db: &Db) -> crate::DbIterator {
        db.scan(0, b"".as_slice()..b"\xff".as_slice())
            .expect("create scan cursor")
    }

    let root = "/tmp/db_scan_cursor_owns_access";
    cleanup_test_root(root);
    let db = open_db(config_with_small_memtable(root));
    db.put(0, b"k1", 0, b"v1").unwrap();

    let mut iter = {
        let temporary_borrow = &db;
        scan_from_borrowed_db(temporary_borrow)
    };

    let (key, columns) = iter.next().unwrap().unwrap();
    assert_eq!(key.as_ref(), b"k1");
    assert_eq!(columns[0].as_deref(), Some(b"v1".as_slice()));
    assert!(iter.next().is_none());

    drop(iter);
    db.close().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_scan_holds_snapshot_until_drop() {
    let root = "/tmp/db_scan_snapshot";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config);

    db.put(0, b"k1", 0, b"old").unwrap();
    let mut iter = db.scan(0, b"".as_slice()..b"\xff".as_slice()).unwrap();
    db.put(0, b"k1", 0, b"new").unwrap();

    let (key, columns) = iter.next().unwrap().unwrap();
    assert_eq!(key.as_ref(), b"k1");
    assert_eq!(columns[0].as_ref().unwrap().as_ref(), b"old");
    assert!(iter.next().is_none());

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn bound_write_options_revalidate_under_active_memtable_lock() {
    struct EvolveBeforeEncode {
        db: Arc<Db>,
        fired: AtomicBool,
    }

    impl AsRef<[u8]> for EvolveBeforeEncode {
        fn as_ref(&self) -> &[u8] {
            if !self.fired.swap(true, AtomicOrdering::SeqCst) {
                let mut schema = self.db.update_schema();
                schema
                    .set_column_family_options(
                        Some("bound".into()),
                        ColumnFamilyOptions {
                            metadata: Some(serde_json::json!({"layout": "new"})),
                            ..ColumnFamilyOptions::default()
                        },
                    )
                    .unwrap();
                schema.commit();
            }
            b"value"
        }
    }

    for wal_enabled in [false, true] {
        let root = format!("/tmp/db_bound_write_options_active_schema_{wal_enabled}");
        cleanup_test_root(&root);
        let mut config = config_with_small_memtable(&root);
        if wal_enabled {
            config.wal_enabled = true;
            config.wal_flush_interval_ms = 1;
            config.volumes[0].set_usage(VolumeUsageKind::Wal);
        }
        let db = Arc::new(open_db(config));
        let expected_options = ColumnFamilyOptions {
            metadata: Some(serde_json::json!({"layout": "old"})),
            ..ColumnFamilyOptions::default()
        };
        let mut schema = db.update_schema();
        schema.ensure_column_family_exists("bound").unwrap();
        schema
            .add_column(0, None, None, Some("bound".into()))
            .unwrap();
        schema
            .set_column_family_options(Some("bound".into()), expected_options.clone())
            .unwrap();
        schema.commit();

        let options = WriteOptions::with_column_family("bound")
            .bound_to_column_family_schema(expected_options, 1);
        let values = [EvolveBeforeEncode {
            db: Arc::clone(&db),
            fired: AtomicBool::new(false),
        }];
        let error = db
            .put_columns_with_options(0, b"key", &values, &options)
            .unwrap_err();
        assert!(error.to_string().contains("stale"));
        assert!(
            db.get_with_options(
                0,
                b"key",
                &ReadOptions::default().with_column_family("bound"),
            )
            .unwrap()
            .is_none()
        );

        drop(values);
        db.close().unwrap();
        cleanup_test_root(&root);
    }
}

#[test]
#[serial(file)]
fn test_db_close_waits_for_scan_iterator_drop() {
    let root = "/tmp/db_close_waits_for_scan_iterator";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = Arc::new(open_db(config));

    db.put(0, b"k1", 0, b"v1").unwrap();
    let iter = db.scan(0, b"".as_slice()..b"\xff".as_slice()).unwrap();

    let close_db = Arc::clone(&db);
    let (started_tx, started_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        started_tx.send(()).unwrap();
        close_db.close().unwrap();
        done_tx.send(()).unwrap();
    });

    started_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(done_rx.recv_timeout(Duration::from_millis(100)).is_err());

    drop(iter);

    done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    handle.join().unwrap();

    let err = db.get(0, b"k1").unwrap_err();
    assert!(matches!(err, Error::InvalidState(_)));

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_close_waits_for_schema_builder_drop() {
    let root = "/tmp/db_close_waits_for_schema_builder";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = Arc::new(open_db(config));

    let schema_builder = db.update_schema();

    let close_db = Arc::clone(&db);
    let (started_tx, started_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        started_tx.send(()).unwrap();
        close_db.close().unwrap();
        done_tx.send(()).unwrap();
    });

    started_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(done_rx.recv_timeout(Duration::from_millis(100)).is_err());

    drop(schema_builder);

    done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    handle.join().unwrap();
    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_db_scan_with_column_indices() {
    let root = "/tmp/db_scan_column_indices";
    cleanup_test_root(root);
    let config = Config {
        num_columns: 2,
        ..config_with_small_memtable(root)
    };
    let db = open_db(config);

    let mut batch = WriteBatch::new();
    batch.put(0, b"k1", 0, b"c0-1");
    batch.put(0, b"k1", 1, b"c1-1");
    batch.put(0, b"k2", 0, b"c0-2");
    batch.put(0, b"k2", 1, b"c1-2");
    db.write_batch(batch).unwrap();

    let mut iter = db
        .scan_with_options(
            0,
            b"k1".as_slice()..b"k3".as_slice(),
            &ScanOptions::for_columns(vec![1, 0]),
        )
        .unwrap();

    let (k1, cols1) = iter.next().unwrap().unwrap();
    assert_eq!(k1.as_ref(), b"k1");
    assert_eq!(cols1.len(), 2);
    assert_eq!(cols1[0].as_ref().unwrap().as_ref(), b"c1-1");
    assert_eq!(cols1[1].as_ref().unwrap().as_ref(), b"c0-1");

    let (k2, cols2) = iter.next().unwrap().unwrap();
    assert_eq!(k2.as_ref(), b"k2");
    assert_eq!(cols2.len(), 2);
    assert_eq!(cols2[0].as_ref().unwrap().as_ref(), b"c1-2");
    assert_eq!(cols2[1].as_ref().unwrap().as_ref(), b"c0-2");

    assert!(iter.next().is_none());

    cleanup_test_root(root);
}

#[test]
#[serial(file)]
fn test_full_projection_preserves_merge_delete_ttl_and_vlog_rows() {
    for memtable_type in [
        MemtableType::Hash,
        MemtableType::Skiplist,
        MemtableType::Vec,
    ] {
        for separated in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let db = open_db(Config {
                volumes: VolumeDescriptor::single_volume(format!(
                    "file://{}",
                    root.path().display()
                )),
                num_columns: 2,
                memtable_type,
                memtable_capacity: Size::from_mib(1),
                snapshot_on_flush: false,
                l0_file_limit: 1000,
                ttl_enabled: true,
                time_provider: TimeProviderKind::Manual,
                value_separation_threshold: separated.then(|| Size::from_const(1)),
                ..Config::default()
            });
            let mut schema = db.update_schema();
            schema
                .set_column_operator(None, 0, Arc::new(PipeMergeOperator))
                .unwrap();
            schema.commit();
            db.set_time(100);
            for key in [b"a".as_slice(), b"dead", b"expired", b"merge", b"partial"] {
                db.put_columns_with_options(
                    0,
                    key,
                    &[b"base".as_slice(), b"payload"],
                    &WriteOptions::default(),
                )
                .unwrap();
            }
            db.memtable_manager.flush_active().unwrap();
            for result in db.memtable_manager.wait_for_flushes() {
                result.unwrap();
            }
            db.merge(0, b"merge", 0, b"a").unwrap();
            db.merge(0, b"merge", 0, b"b").unwrap();
            db.delete(0, b"dead", 0).unwrap();
            db.delete(0, b"dead", 1).unwrap();
            db.delete(0, b"partial", 0).unwrap();
            db.put_columns_with_options(
                0,
                b"expired",
                &[b"new".as_slice(); 2],
                &WriteOptions::with_ttl(1),
            )
            .unwrap();
            db.put_columns_with_options(
                0,
                b"ttl-only",
                &[b"new".as_slice(); 2],
                &WriteOptions::with_ttl(1),
            )
            .unwrap();
            db.set_time(102);

            let expected = [
                (
                    Bytes::from_static(b"a"),
                    vec![
                        Some(Bytes::from_static(b"base")),
                        Some(Bytes::from_static(b"payload")),
                    ],
                ),
                (
                    // Compatible scans discard expired inputs before merging older values.
                    Bytes::from_static(b"expired"),
                    vec![
                        Some(Bytes::from_static(b"base")),
                        Some(Bytes::from_static(b"payload")),
                    ],
                ),
                (
                    Bytes::from_static(b"merge"),
                    vec![
                        Some(Bytes::from_static(b"base|a|b")),
                        Some(Bytes::from_static(b"payload")),
                    ],
                ),
                (
                    Bytes::from_static(b"partial"),
                    vec![None, Some(Bytes::from_static(b"payload"))],
                ),
            ];
            for flushed in [false, true] {
                if flushed {
                    db.memtable_manager.flush_active().unwrap();
                    for result in db.memtable_manager.wait_for_flushes() {
                        result.unwrap();
                    }
                }
                for selection in [vec![0, 1], vec![1, 0], vec![0], vec![1], vec![0, 0]] {
                    let projected: Vec<_> = expected
                        .iter()
                        .filter_map(|(key, columns)| {
                            let mut columns = columns.clone();
                            let columns: Vec<_> =
                                selection.iter().map(|&i| columns[i].take()).collect();
                            columns
                                .iter()
                                .any(Option::is_some)
                                .then(|| (key.clone(), columns))
                        })
                        .collect();
                    let actual: Vec<_> = db
                        .scan_with_options(
                            0,
                            b""..b"z",
                            &ScanOptions::for_columns(selection.clone()),
                        )
                        .unwrap()
                        .map(Result::unwrap)
                        .collect();
                    assert_eq!(
                        actual, projected,
                        "{memtable_type:?}, separated={separated}, flushed={flushed}, {selection:?}"
                    );
                }
            }
        }
    }
}

#[test]
#[serial(file)]
fn test_no_ttl_sst_point_batch_projection_and_mixed_layout_merge() {
    let directory = tempfile::tempdir().unwrap();
    let db = open_db(Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", directory.path().display())),
        num_columns: 2,
        memtable_capacity: Size::from_mib(1),
        l0_file_limit: 1000,
        snapshot_on_flush: false,
        ttl_enabled: true,
        time_provider: TimeProviderKind::Manual,
        ..Config::default()
    });
    let mut schema = db.update_schema();
    schema.set_column_family_value_has_ttl(None, false).unwrap();
    schema
        .set_column_operator(None, 0, Arc::new(PipeMergeOperator))
        .unwrap();
    schema.commit();
    db.set_time(100);
    db.put_columns_with_options(
        0,
        b"merge",
        &[b"base".as_slice(), b"right"],
        &WriteOptions::with_ttl(1),
    )
    .unwrap();
    db.put_columns_with_options(
        0,
        b"empty",
        &[b"".as_slice(), b""],
        &WriteOptions::default(),
    )
    .unwrap();
    db.put_columns_with_options(
        0,
        b"dead",
        &[b"gone".as_slice(); 2],
        &WriteOptions::default(),
    )
    .unwrap();
    db.memtable_manager.flush_active().unwrap();
    for result in db.memtable_manager.wait_for_flushes() {
        result.unwrap();
    }
    let keys = [
        (0, b"merge".as_slice()),
        (0, b"empty"),
        (0, b"missing"),
        (0, b"merge"),
    ];
    for options in [
        ReadOptions::default(),
        ReadOptions::for_columns(vec![1, 0]),
        ReadOptions::for_columns(vec![1]),
    ] {
        let expected = keys
            .iter()
            .map(|(bucket, key)| db.get_with_options(*bucket, key, &options))
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            db.multi_get_with_options(&keys, &options).unwrap(),
            expected
        );
        assert!(expected[0].is_some());
        assert!(expected[1].is_some());
    }

    let mut schema = db.update_schema();
    schema.set_column_family_value_has_ttl(None, true).unwrap();
    schema.commit();
    db.merge(0, b"merge", 0, b"new").unwrap();
    db.delete(0, b"dead", 0).unwrap();
    db.delete(0, b"dead", 1).unwrap();
    db.put_columns_with_options(
        0,
        b"expire",
        &[b"temporary".as_slice(); 2],
        &WriteOptions::with_ttl(1),
    )
    .unwrap();
    db.memtable_manager.flush_active().unwrap();
    for result in db.memtable_manager.wait_for_flushes() {
        result.unwrap();
    }
    db.set_time(102);
    let expected = vec![
        Some(Bytes::from_static(b"base|new")),
        Some(Bytes::from_static(b"right")),
    ];
    assert_eq!(db.get(0, b"merge").unwrap(), Some(expected.clone()));
    assert!(db.get(0, b"dead").unwrap().is_none());
    assert!(db.get(0, b"expire").unwrap().is_none());
    assert_eq!(
        db.multi_get(&keys).unwrap(),
        vec![
            Some(expected.clone()),
            Some(vec![Some(Bytes::new()); 2]),
            None,
            Some(expected.clone())
        ]
    );
    let scanned = db
        .scan_with_options(0, b""..b"z", &ScanOptions::for_columns(vec![1, 0]))
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        scanned,
        vec![
            (Bytes::from_static(b"empty"), vec![Some(Bytes::new()); 2]),
            (
                Bytes::from_static(b"merge"),
                vec![expected[1].clone(), expected[0].clone()]
            ),
        ]
    );
}

#[test]
#[serial(file)]
fn test_db_scan_with_read_ahead_option() {
    let root = "/tmp/db_scan_read_ahead";
    cleanup_test_root(root);
    let config = config_with_small_memtable(root);
    let db = open_db(config);

    db.put(0, b"k1", 0, b"v1").unwrap();
    db.put(0, b"k2", 0, b"v2").unwrap();
    db.memtable_manager.flush_active().unwrap();
    let _ = db.memtable_manager.wait_for_flushes();

    let mut options = ScanOptions::default();
    options.read_ahead_bytes = Size::from_const(128);
    let iter = db
        .scan_with_options_bounds(0, None, None, &options)
        .unwrap();
    let mut keys = Vec::new();
    for row in iter {
        let (key, _) = row.unwrap();
        keys.push(key);
    }
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[0].as_ref(), b"k1");
    assert_eq!(keys[1].as_ref(), b"k2");

    cleanup_test_root(root);
}
