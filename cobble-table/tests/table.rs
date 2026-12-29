use cobble::{
    Config, CoordinatorConfig, DbBuilder, DbCoordinator, FileSystemRegistry, Reader, ReaderConfig,
    ScanSplit, VolumeDescriptor, VolumeUsageKind, WriteBatch, WriteBatchOperationRef, WriteOptions,
};
use cobble_table::snapshot::TableSnapshotCommitter;
use cobble_table::{
    DataField, KeyCodec, LogicalType, ReadOnlyTable, ReadOnlyTableBuilder, Table, TableKey,
    TableKeyBuilder, TableReader, TableReaderBuilder, TableScanPlan, TableSchema,
    TableWriterBuilder, Value,
};
use std::sync::{Arc, mpsc};

#[test]
fn table_runtime_create_open_and_typed_rows() {
    let root = tempfile::tempdir().unwrap();
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root.path().display())),
        total_buckets: 8,
        ..Config::default()
    };
    let schema = TableSchema::new(
        vec![
            DataField::new(1, "tenant", LogicalType::string()).unwrap(),
            DataField::new(2, "id", LogicalType::int64()).unwrap(),
            DataField::new(3, "name", LogicalType::string().nullable()).unwrap(),
            DataField::new(4, "tags", LogicalType::list(LogicalType::string())).unwrap(),
            DataField::new(
                5,
                "attributes",
                LogicalType::map(LogicalType::string(), LogicalType::binary().nullable()),
            )
            .unwrap(),
        ],
        vec![1.into(), 2.into()],
        vec![1.into()],
    )
    .unwrap();
    let row1 = vec![
        Value::String("tenant-a".to_string()),
        Value::Int64(1),
        Value::Null,
        Value::List(vec![Value::String("blue".to_string())]),
        Value::Map(vec![(
            Value::String("tier".to_string()),
            Value::Binary(vec![1, 2].into()),
        )]),
    ];
    let row2 = vec![
        Value::String("tenant-a".to_string()),
        Value::Int64(2),
        Value::String("second".to_string()),
        Value::List(vec![Value::String("green".to_string())]),
        Value::Map(vec![]),
    ];
    let key1 = vec![row1[0].clone(), row1[1].clone()];
    let key2 = vec![row2[0].clone(), row2[1].clone()];
    let missing = vec![Value::String("tenant-a".to_string()), Value::Int64(9)];

    let db = Arc::new(
        DbBuilder::new(config.clone())
            .bucket_ranges(vec![0..=7])
            .db_id("table-runtime")
            .open()
            .unwrap(),
    );
    {
        let table = Table::create(Arc::clone(&db), "events", schema.clone()).unwrap();
        let metrics = table.metrics();
        assert!(!metrics.is_empty());
        assert!(metrics.iter().all(|sample| {
            sample
                .labels
                .iter()
                .any(|(key, value)| key == "db_id" && value == db.id())
        }));
        assert_eq!(
            Table::create(Arc::clone(&db), "events", schema.clone())
                .unwrap()
                .schema(),
            &schema
        );
        let mut incomplete = table.key_builder();
        incomplete.push(key1[0].clone());
        assert!(incomplete.build().is_err());
        let key1 = build_key(&table, &key1);
        let key2 = build_key(&table, &key2);
        let missing = build_key(&table, &missing);
        let encoded = table.encode_key(key1.values()).unwrap();
        assert_eq!(encoded.encoded(), key1.encoded());
        assert_eq!(encoded.values(), key1.values());
        assert_eq!(encoded.bucket(), key1.bucket());
        assert!(table.encode_key(&[]).is_err());
        assert!(table.encode_key(&row1[..1]).is_err());
        assert!(table.encode_key(&row1[..3]).is_err());
        assert!(
            table
                .encode_key(&[Value::Int64(1), Value::Int64(2)])
                .is_err()
        );
        assert!(table.encode_key(&[Value::Null, Value::Int64(2)]).is_err());
        table.put(&row1).unwrap();
        table
            .put_values(&key2, &row2[2..], &WriteOptions::default())
            .unwrap();
        assert!(
            table
                .put_values(&key2, &row2[2..3], &WriteOptions::default())
                .is_err()
        );
        assert!(
            table
                .put_values(
                    &key2,
                    &[Value::Int64(1), Value::Null, Value::Null],
                    &WriteOptions::default()
                )
                .is_err()
        );
        assert_eq!(table.get_values(&key2).unwrap(), Some(row2[2..].to_vec()));
        assert_eq!(table.get_values(&missing).unwrap(), None);
        assert_eq!(
            table
                .multi_get_values(&[key2.clone(), missing.clone(), key1.clone(), key2.clone()])
                .unwrap(),
            vec![
                Some(row2[2..].to_vec()),
                None,
                Some(row1[2..].to_vec()),
                Some(row2[2..].to_vec())
            ]
        );
        assert!(table.multi_get_values(&[]).unwrap().is_empty());
        let decoded = table.key_from_encoded(key2.encoded()).unwrap();
        assert_eq!(decoded.values(), key2.values());
        assert_eq!(decoded.encoded(), key2.encoded());
        assert_eq!(decoded.bucket(), key2.bucket());
        assert!(
            table
                .key_from_encoded(&key2.encoded()[..key2.encoded().len() - 1])
                .is_err()
        );
        assert_eq!(
            table
                .scan_key_prefix(&row1[..1])
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![row1.clone(), row2.clone()]
        );
        assert_eq!(
            table
                .scan_key_prefix(key2.values())
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![row2.clone()]
        );
        assert!(table.scan_key_prefix(&[]).is_err());
        assert!(table.scan_key_prefix(&row1[..3]).is_err());
        assert_eq!(table.get(&key1).unwrap(), Some(row1.clone()));
        assert_eq!(table.get(&missing).unwrap(), None);
        assert!(table.scan_key_prefix(&[Value::Int64(1)]).is_err());
        let multi_keys = vec![key2.clone(), key1.clone(), key2.clone(), missing.clone()];
        assert_eq!(
            table.multi_get(&multi_keys).unwrap(),
            vec![
                Some(row2.clone()),
                Some(row1.clone()),
                Some(row2.clone()),
                None
            ]
        );
        let bucket = key1.bucket();
        assert!(
            table
                .scan_bounds((bucket + 1) % 8, Some(&key1), None)
                .is_err()
        );
        let rows = table
            .scan_bounds(bucket, Some(&key1), Some(&missing))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows, vec![row1.clone(), row2.clone()]);
        assert_eq!(
            table
                .scan_encoded_bounds(bucket, Some(key1.encoded()), Some(key2.encoded()))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![row1.clone()]
        );
        assert!(
            table
                .scan_encoded_bounds(bucket, Some(key1.encoded()), Some(key1.encoded()))
                .unwrap()
                .next()
                .is_none()
        );
        let partial = &key1.encoded()[..key1.encoded().len() - 1];
        assert_eq!(
            table
                .scan_encoded_bounds(bucket, Some(partial), None)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![row1.clone(), row2.clone()]
        );
        assert_eq!(
            table
                .scan_encoded_bounds(bucket, None, None)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![row1.clone(), row2.clone()]
        );

        let projection = table
            .project_by_names(&["attributes", "tenant", "name"])
            .unwrap();
        let projected1 = vec![row1[4].clone(), row1[0].clone(), row1[2].clone()];
        let projected2 = vec![row2[4].clone(), row2[0].clone(), row2[2].clone()];
        assert_eq!(projection.get(&key1).unwrap(), Some(projected1.clone()));
        assert_eq!(
            projection
                .multi_get(&[key2.clone(), key1.clone(), key2.clone(), missing.clone()])
                .unwrap(),
            vec![
                Some(projected2.clone()),
                Some(projected1.clone()),
                Some(projected2.clone()),
                None
            ]
        );
        assert_eq!(
            projection
                .scan_bounds(bucket, Some(&key1), Some(&missing))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![projected1, projected2]
        );
        let key_projection = table.project_by_names(&["id"]).unwrap();
        assert_eq!(
            key_projection.get(&key1).unwrap(),
            Some(vec![row1[1].clone()])
        );
        assert_eq!(key_projection.get(&missing).unwrap(), None);
        let value_projection = table.project_by_names(&["tags"]).unwrap();
        assert_eq!(
            value_projection.get(&key2).unwrap(),
            Some(vec![row2[3].clone()])
        );
        assert_eq!(
            value_projection
                .scan_bounds(bucket, Some(&key1), Some(&missing))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![vec![row1[3].clone()], vec![row2[3].clone()]]
        );
        assert_eq!(
            table
                .project_by_names::<&str>(&[])
                .unwrap()
                .get(&key1)
                .unwrap(),
            Some(vec![])
        );
        assert!(table.project_by_names(&["tenant", "tenant"]).is_err());
        assert!(table.project_by_names(&["missing"]).is_err());

        table.delete(&key1).unwrap();
        assert_eq!(table.get(&key1).unwrap(), None);

        let keys = Table::create(
            Arc::clone(&db),
            "keys",
            TableSchema::new(
                vec![DataField::new(1, "id", LogicalType::int64()).unwrap()],
                vec![1.into()],
                vec![1.into()],
            )
            .unwrap(),
        )
        .unwrap();
        let key_only = vec![Value::Int64(42)];
        let key_only_key = build_key(&keys, &key_only);
        let (other_key_only, other_key_only_key) = (43..100)
            .map(|value| {
                let row = vec![Value::Int64(value)];
                let key = build_key(&keys, &row);
                (row, key)
            })
            .find(|(_, key)| key.bucket() != key_only_key.bucket())
            .unwrap();
        keys.put_values(&key_only_key, &[], &WriteOptions::default())
            .unwrap();
        assert_eq!(keys.get_values(&key_only_key).unwrap(), Some(vec![]));
        let empty_projection = keys.project_by_names::<&str>(&[]).unwrap();
        assert_eq!(empty_projection.get(&key_only_key).unwrap(), Some(vec![]));
        assert_eq!(
            empty_projection
                .scan(key_only_key.bucket())
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![vec![]]
        );
        // An all-0xff encoded prefix has no finite exclusive upper bound.
        let max_key = build_key(&keys, &[Value::Int64(i64::MAX)]);
        keys.put_values(&max_key, &[], &WriteOptions::default())
            .unwrap();
        assert_eq!(
            keys.scan_key_prefix(max_key.values())
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![vec![Value::Int64(i64::MAX)]]
        );
        keys.delete(&max_key).unwrap();
        assert_eq!(
            keys.scan_key_prefix(key_only_key.values())
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![key_only.clone()]
        );
        keys.put(&other_key_only).unwrap();
        assert_eq!(keys.get(&key_only_key).unwrap(), Some(key_only));
        let key_only_projection = keys.project_by_names(&["id"]).unwrap();
        assert_eq!(
            key_only_projection.get(&key_only_key).unwrap(),
            Some(vec![Value::Int64(42)])
        );
        keys.delete_batch(&[
            key_only_key.clone(),
            other_key_only_key.clone(),
            key_only_key.clone(),
        ])
        .unwrap();
        assert_eq!(keys.get(&key_only_key).unwrap(), None);
        assert_eq!(keys.get(&other_key_only_key).unwrap(), None);
        assert_eq!(key_only_projection.get(&key_only_key).unwrap(), None);
        keys.put(&[Value::Int64(42)]).unwrap();
        // Keep the unbounded all-0xff prefix available to the fixed snapshot reader too.
        keys.put(&[Value::Int64(i64::MAX)]).unwrap();
    }
    let (sender, receiver) = mpsc::sync_channel(1);
    let snapshot_id = db
        .snapshot_with_callback(move |result| sender.send(result).unwrap())
        .unwrap();
    receiver.recv().unwrap().unwrap();
    db.close().unwrap();

    let read_only = Arc::new(
        cobble::ReadOnlyDb::open_with_db_id_and_resolver(
            config.clone(),
            snapshot_id,
            "table-runtime",
            cobble_table::table_merge_operator_resolver(None),
        )
        .unwrap(),
    );
    {
        let table = ReadOnlyTable::open(Arc::clone(&read_only), "events").unwrap();
        assert_eq!(table.schema(), &schema);
        let key2 = build_read_only_key(
            &table,
            &[Value::String("tenant-a".to_string()), Value::Int64(2)],
        );
        let decoded = table.key_from_encoded(key2.encoded()).unwrap();
        assert_eq!(decoded.values(), key2.values());
        assert_eq!(decoded.bucket(), key2.bucket());
        let encoded = table.encode_key(key2.values()).unwrap();
        assert_eq!(encoded.encoded(), key2.encoded());
        assert_eq!(encoded.values(), key2.values());
        assert_eq!(encoded.bucket(), key2.bucket());
        assert_eq!(table.get(&encoded).unwrap(), Some(row2.clone()));
        assert!(table.encode_key(&[]).is_err());
        assert!(table.encode_key(&row2[..1]).is_err());
        assert!(table.encode_key(&row2[..3]).is_err());
        assert!(
            table
                .encode_key(&[Value::String("tenant-a".into()), Value::String("2".into())])
                .is_err()
        );
        let missing = build_read_only_key(
            &table,
            &[Value::String("tenant-a".to_string()), Value::Int64(9)],
        );
        assert_eq!(table.get(&key2).unwrap(), Some(row2.clone()));
        assert_eq!(table.get(&missing).unwrap(), None);
        let deleted = build_read_only_key(&table, &row1[..2]);
        assert_eq!(table.get_values(&key2).unwrap(), Some(row2[2..].to_vec()));
        assert_eq!(table.get_values(&missing).unwrap(), None);
        assert_eq!(table.get_values(&deleted).unwrap(), None);
        assert_eq!(
            table
                .multi_get_values(&[key2.clone(), missing.clone(), deleted.clone(), key2.clone()])
                .unwrap(),
            vec![
                Some(row2[2..].to_vec()),
                None,
                None,
                Some(row2[2..].to_vec())
            ]
        );
        assert!(table.multi_get_values(&[]).unwrap().is_empty());
        for prefix in [&row2[..1], key2.values()] {
            assert_eq!(
                table
                    .scan_key_prefix(prefix)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap(),
                vec![row2.clone()]
            );
        }
        assert!(
            table
                .scan_key_prefix(missing.values())
                .unwrap()
                .next()
                .is_none()
        );
        assert!(table.scan_key_prefix(&[]).is_err());
        assert!(table.scan_key_prefix(&row2[..3]).is_err());
        assert!(table.scan_key_prefix(&[Value::Int64(1)]).is_err());
        assert_eq!(
            table
                .multi_get(&[key2.clone(), missing.clone(), key2.clone()])
                .unwrap(),
            vec![Some(row2.clone()), None, Some(row2.clone())]
        );
        let projection = table.project_by_names(&["tenant", "attributes"]).unwrap();
        assert_eq!(
            projection.get(&key2).unwrap(),
            Some(vec![row2[0].clone(), row2[4].clone()])
        );
        assert_eq!(
            table.project_by_names(&["id"]).unwrap().get(&key2).unwrap(),
            Some(vec![row2[1].clone()])
        );
        assert_eq!(
            table
                .scan_bounds(key2.bucket(), Some(&key2), Some(&missing))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![row2.clone()]
        );
        assert_eq!(
            table
                .project_by_names(&["name"])
                .unwrap()
                .scan_bounds(key2.bucket(), Some(&key2), Some(&missing))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![vec![row2[2].clone()]]
        );

        let detached_projection = {
            let handle = ReadOnlyTable::open(Arc::clone(&read_only), "events").unwrap();
            handle.project_by_names(&["id"]).unwrap()
        };
        assert_eq!(
            detached_projection.get(&key2).unwrap(),
            Some(vec![row2[1].clone()])
        );
        let detached_scan = {
            let handle = ReadOnlyTable::open(Arc::clone(&read_only), "events").unwrap();
            handle
                .scan_bounds(key2.bucket(), Some(&key2), Some(&missing))
                .unwrap()
        };
        assert_eq!(
            detached_scan.collect::<Result<Vec<_>, _>>().unwrap(),
            vec![row2.clone()]
        );

        let keys = ReadOnlyTable::open(Arc::clone(&read_only), "keys").unwrap();
        let key = build_read_only_key(&keys, &[Value::Int64(42)]);
        assert_eq!(keys.get(&key).unwrap(), Some(vec![Value::Int64(42)]));
        let max_key = build_read_only_key(&keys, &[Value::Int64(i64::MAX)]);
        let missing = build_read_only_key(&keys, &[Value::Int64(100)]);
        assert_eq!(keys.get_values(&key).unwrap(), Some(vec![]));
        assert_eq!(keys.get_values(&max_key).unwrap(), Some(vec![]));
        assert_eq!(keys.get_values(&missing).unwrap(), None);
        assert_eq!(
            keys.multi_get_values(&[key.clone(), missing, max_key.clone(), key.clone()])
                .unwrap(),
            vec![Some(vec![]), None, Some(vec![]), Some(vec![])]
        );
        assert!(keys.multi_get_values(&[]).unwrap().is_empty());
        assert_eq!(
            keys.scan_key_prefix(key.values())
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![vec![Value::Int64(42)]]
        );
        assert_eq!(
            keys.scan_key_prefix(max_key.values())
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![vec![Value::Int64(i64::MAX)]]
        );
        assert_eq!(
            keys.project_by_names(&["id"]).unwrap().get(&key).unwrap(),
            Some(vec![Value::Int64(42)])
        );
    }
    drop(read_only);

    let reopened = Arc::new(
        DbBuilder::new(config)
            .db_id("table-runtime")
            .merge_operator_resolver(cobble_table::table_merge_operator_resolver(None))
            .resume_from_snapshot(snapshot_id)
            .unwrap(),
    );
    {
        let table = Table::open(Arc::clone(&reopened), "events").unwrap();
        let key2 = build_key(
            &table,
            &[Value::String("tenant-a".to_string()), Value::Int64(2)],
        );
        assert_eq!(table.get(&key2).unwrap(), Some(row2));
        let keys = Table::open(Arc::clone(&reopened), "keys").unwrap();
        let key = build_key(&keys, &[Value::Int64(42)]);
        assert_eq!(keys.get(&key).unwrap(), Some(vec![Value::Int64(42)]));
    }
    reopened.close().unwrap();
}

#[test]
fn schema_only_snapshot_preserves_empty_table() {
    let root = tempfile::tempdir().unwrap();
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root.path().display())),
        total_buckets: 8,
        ..Config::default()
    };
    let schema = TableSchema::new(
        vec![
            DataField::new(0, "id", LogicalType::int64()).unwrap(),
            DataField::new(1, "name", LogicalType::string().nullable()).unwrap(),
        ],
        vec![0.into()],
        vec![0.into()],
    )
    .unwrap();
    let db = Arc::new(
        DbBuilder::new(config.clone())
            .bucket_ranges(vec![0..=7])
            .db_id("empty-table")
            .open()
            .unwrap(),
    );
    Table::create(Arc::clone(&db), "events", schema.clone()).unwrap();
    let (sender, receiver) = mpsc::sync_channel(1);
    let snapshot_id = db
        .snapshot_with_callback(move |result| sender.send(result).unwrap())
        .unwrap();
    receiver.recv().unwrap().unwrap();
    db.close().unwrap();

    let read_only =
        Arc::new(cobble::ReadOnlyDb::open_with_db_id(config, snapshot_id, "empty-table").unwrap());
    let table = ReadOnlyTable::open(Arc::clone(&read_only), "events").unwrap();
    assert_eq!(table.schema(), &schema);
}

#[test]
fn standalone_table_shard_owns_storage_snapshots_and_cursors() {
    let root = tempfile::tempdir().unwrap();
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root.path().display())),
        total_buckets: 1,
        ..Config::default()
    };
    let db_builder = || {
        DbBuilder::new(config.clone())
            .db_id("owned-shard")
            .bucket_ranges(vec![0..=0])
    };
    let schema = runtime_schema(LogicalType::string().nullable());
    let writer_db = Arc::new(db_builder().open().unwrap());
    let writer = Table::create(Arc::clone(&writer_db), "events", schema.clone()).unwrap();
    let empty = writer.snapshot_and_wait().unwrap();
    let empty_reader = ReadOnlyTableBuilder::new(config.clone())
        .table_name("events")
        .shard_snapshot(&empty.db_id, empty.snapshot_id)
        .open()
        .unwrap();
    assert_eq!(empty_reader.schema(), &schema);
    assert!(empty_reader.scan(0).unwrap().next().is_none());
    drop(empty_reader);

    let row = vec![Value::Int64(1), Value::String("first".into())];
    let other = vec![Value::Int64(2), Value::Null];
    let key = build_runtime_key(writer.key_builder(), &row[..1]);
    let other_key = build_runtime_key(writer.key_builder(), &other[..1]);
    let missing = build_runtime_key(writer.key_builder(), &[Value::Int64(3)]);
    writer.put(&row).unwrap();
    writer.put(&other).unwrap();
    writer
        .delete_batch(&[other_key.clone(), other_key.clone()])
        .unwrap();
    writer.put(&other).unwrap();
    writer.delete(&other_key).unwrap();
    assert_eq!(writer.get(&other_key).unwrap(), None);
    assert_eq!(
        writer
            .multi_get(&[key.clone(), missing.clone(), key.clone()])
            .unwrap(),
        vec![Some(row.clone()), None, Some(row.clone())]
    );
    let snapshot = writer.snapshot_and_wait().unwrap();
    let reader = ReadOnlyTableBuilder::new(config.clone())
        .table_name("events")
        .shard_snapshot(&snapshot.db_id, snapshot.snapshot_id)
        .open()
        .unwrap();
    let reader_key = build_runtime_key(reader.key_builder(), &row[..1]);
    assert_eq!(
        reader.multi_get(&[missing, reader_key.clone()]).unwrap(),
        vec![None, Some(row.clone())]
    );

    let updated = vec![Value::Int64(1), Value::String("second".into())];
    writer.put(&updated).unwrap();
    let latest = writer.snapshot_and_wait().unwrap();
    assert_eq!(reader.get(&reader_key).unwrap(), Some(row.clone()));

    // Both kinds of writer cursor must outlive the owning handle without
    // triggering Db::drop while an iterator still holds its access guard.
    let scan = writer.scan_bounds(0, Some(&key), None).unwrap();
    let projection = writer.project_by_names(&["name", "id"]).unwrap();
    assert_eq!(
        projection.get(&key).unwrap(),
        Some(vec![updated[1].clone(), updated[0].clone()])
    );
    let projected_scan = projection.scan(0).unwrap();
    drop(projection);
    drop(writer);
    assert_eq!(
        scan.collect::<Result<Vec<_>, _>>().unwrap(),
        vec![updated.clone()]
    );
    assert_eq!(
        projected_scan.collect::<Result<Vec<_>, _>>().unwrap(),
        vec![vec![updated[1].clone(), updated[0].clone()]]
    );

    let resumed_db = Arc::new(db_builder().resume().unwrap());
    let resumed = Table::open(resumed_db, "events").unwrap();
    assert_eq!(resumed.schema(), &schema);
    assert_eq!(resumed.get(&key).unwrap(), Some(updated));
    assert!(resumed.shard_snapshot_metadata(latest.snapshot_id).is_ok());
    drop(resumed);

    let projection = reader.project_by_names(&["name"]).unwrap();
    let scan = reader.scan(0).unwrap();
    drop(reader);
    assert_eq!(
        projection.get(&reader_key).unwrap(),
        Some(vec![row[1].clone()])
    );
    assert_eq!(scan.collect::<Result<Vec<_>, _>>().unwrap(), vec![row]);
}

#[test]
fn single_bucket_writer_uses_stable_identity_and_empty_baseline() {
    let root = tempfile::tempdir().unwrap();
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root.path().display())),
        total_buckets: 2,
        ..Config::default()
    };
    let schema = runtime_schema(LogicalType::string().nullable());
    let writer = TableWriterBuilder::new(config.clone())
        .table_name("events")
        .bucket(0)
        .create(schema.clone())
        .unwrap();
    let row = (0_i64..)
        .map(|id| vec![Value::Int64(id), Value::String("source".into())])
        .find(|row| build_key(&writer, &row[..1]).bucket() == 0)
        .unwrap();
    let key = build_key(&writer, &row[..1]);
    writer.put(&row).unwrap();
    let source = writer.snapshot_and_wait().unwrap();
    assert_eq!(source.db_id, "bucket-0");
    assert!(source.manifest_path.contains("bucket-0"));
    drop(writer);

    let resumed = TableWriterBuilder::new(config.clone())
        .table_name("events")
        .bucket(0)
        .resume_from_snapshot(source.snapshot_id)
        .unwrap();
    assert_eq!(resumed.get(&key).unwrap(), Some(row));
    drop(resumed);

    // Reopening through create selects retained empty snapshot 0 for overwrite.
    let overwrite = TableWriterBuilder::new(config.clone())
        .table_name("events")
        .bucket(0)
        .create(schema.clone())
        .unwrap();
    assert_eq!(overwrite.get(&key).unwrap(), None);
    drop(overwrite);

    assert!(
        TableWriterBuilder::new(config)
            .table_name("events")
            .create(schema)
            .is_err()
    );
}

#[test]
fn single_bucket_writer_supports_non_file_meta_and_validates_baseline() {
    let meta_root = tempfile::tempdir().unwrap();
    let data_root = tempfile::tempdir().unwrap();
    let meta_volume = VolumeDescriptor::new(
        format!("fs://{}", meta_root.path().display()),
        vec![VolumeUsageKind::Meta, VolumeUsageKind::Snapshot],
    );
    let config = Config {
        volumes: vec![
            meta_volume.clone(),
            VolumeDescriptor::new(
                format!("file://{}", data_root.path().display()),
                vec![VolumeUsageKind::PrimaryDataPriorityHigh],
            ),
        ],
        total_buckets: 1,
        ..Config::default()
    };
    let schema = runtime_schema(LogicalType::string().nullable());
    let writer = TableWriterBuilder::new(config.clone())
        .table_name("events")
        .bucket(0)
        .create(schema.clone())
        .unwrap();
    let row = vec![Value::Int64(1), Value::String("first".into())];
    writer.put(&row).unwrap();
    let snapshot = writer.snapshot_and_wait().unwrap();
    drop(writer);

    let resumed = TableWriterBuilder::new(config.clone())
        .table_name("events")
        .bucket(0)
        .resume_from_snapshot(snapshot.snapshot_id)
        .unwrap();
    assert_eq!(
        resumed.get(&build_key(&resumed, &row[..1])).unwrap(),
        Some(row)
    );
    drop(resumed);

    let wrong_schema = runtime_schema(LogicalType::int64().nullable());
    let error = TableWriterBuilder::new(config.clone())
        .table_name("events")
        .bucket(0)
        .create(wrong_schema)
        .err()
        .unwrap();
    assert!(error.to_string().contains("not this standalone table"));

    let error = TableWriterBuilder::new(config.clone())
        .table_name("events")
        .bucket(0)
        .resume_from_snapshot(999)
        .err()
        .unwrap();
    assert!(error.to_string().contains("missing snapshot 999"));

    let fs = FileSystemRegistry::new()
        .get_or_register_volume(&meta_volume)
        .unwrap();
    fs.delete("bucket-0/snapshot/SNAPSHOT-0").unwrap();
    let error = TableWriterBuilder::new(config)
        .table_name("events")
        .bucket(0)
        .create(schema)
        .err()
        .unwrap();
    assert!(error.to_string().contains("no empty baseline snapshot 0"));
}

#[test]
fn single_bucket_writer_accepts_relative_local_meta_path() {
    let root = tempfile::tempdir_in(".").unwrap();
    let relative_root = root
        .path()
        .file_name()
        .unwrap()
        .to_string_lossy()
        .to_string();
    let config = Config {
        volumes: VolumeDescriptor::single_volume(relative_root),
        total_buckets: 1,
        ..Config::default()
    };
    let schema = runtime_schema(LogicalType::string().nullable());
    let writer = TableWriterBuilder::new(config.clone())
        .table_name("events")
        .bucket(0)
        .create(schema.clone())
        .unwrap();
    drop(writer);
    let resumed = TableWriterBuilder::new(config)
        .table_name("events")
        .bucket(0)
        .create(schema)
        .unwrap();
    drop(resumed);
}

#[test]
fn table_writer_builder_requires_bucket_before_storage_io() {
    let root = tempfile::tempdir().unwrap();
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root.path().display())),
        total_buckets: 1,
        ..Config::default()
    };
    assert!(
        TableWriterBuilder::new(config)
            .table_name("events")
            .create(runtime_schema(LogicalType::string().nullable()))
            .is_err()
    );
    assert!(std::fs::read_dir(root.path()).unwrap().next().is_none());
}

#[test]
fn standalone_table_global_reader_routes_pins_and_validates_schema() {
    let root = tempfile::tempdir().unwrap();
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root.path().display())),
        total_buckets: 4,
        ..Config::default()
    };
    let schema = runtime_schema(LogicalType::string().nullable());
    let left_db = Arc::new(
        DbBuilder::new(config.clone())
            .db_id("left")
            .bucket_ranges(vec![0..=1])
            .open()
            .unwrap(),
    );
    let left = Table::create(Arc::clone(&left_db), "events", schema.clone()).unwrap();
    let right_db = Arc::new(
        DbBuilder::new(config.clone())
            .db_id("right")
            .bucket_ranges(vec![2..=3])
            .open()
            .unwrap(),
    );
    let right = Table::create(Arc::clone(&right_db), "events", schema.clone()).unwrap();
    let rows = (0..16)
        .map(|id| vec![Value::Int64(id), Value::String(format!("row-{id}"))])
        .collect::<Vec<_>>();
    let keys = rows
        .iter()
        .map(|row| build_runtime_key(left.key_builder(), &row[..1]))
        .collect::<Vec<_>>();
    for (row, key) in rows.iter().zip(&keys) {
        if key.bucket() < 2 {
            left.put(row).unwrap();
        } else {
            right.put(row).unwrap();
        }
    }
    let coordinator = DbCoordinator::open(CoordinatorConfig::from_config(&config)).unwrap();
    let first = coordinator
        .take_global_snapshot(
            4,
            vec![
                left.snapshot_and_wait().unwrap(),
                right.snapshot_and_wait().unwrap(),
            ],
        )
        .unwrap();
    coordinator.materialize_global_snapshot(&first).unwrap();

    // The global manifest, not the caller's default config, determines key hashing.
    let mut reader_config = config.clone();
    reader_config.total_buckets = 64;
    reader_config.reader.pin_partition_in_memory_count = 1;
    reader_config.reader.reload_tolerance_seconds = 3600;
    let open_reader = || TableReaderBuilder::new(reader_config.clone()).table_name("events");
    let reader = open_reader().current_global_snapshot().open().unwrap();
    assert_eq!(reader.schema().as_ref(), &schema);
    let reader_keys = rows
        .iter()
        .map(|row| build_runtime_key(reader.key_builder(), &row[..1]))
        .collect::<Vec<_>>();
    let decoded = reader.key_from_encoded(reader_keys[0].encoded()).unwrap();
    assert_eq!(decoded.values(), reader_keys[0].values());
    assert_eq!(decoded.bucket(), reader_keys[0].bucket());
    let bucket = reader_keys[0].bucket();
    let bucket_rows = reader
        .scan(bucket)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let start = reader_keys[0].encoded();
    let mut end = start.to_vec();
    // Appending a byte creates an exclusive bound immediately after this full key.
    end.push(0);
    assert_eq!(
        reader
            .scan_encoded_bounds(bucket, Some(start), Some(&end))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
        vec![rows[0].clone()]
    );
    assert_eq!(
        reader
            .scan_encoded_bounds(bucket, None, None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
        bucket_rows
    );
    assert_eq!(
        reader_keys.iter().map(TableKey::bucket).collect::<Vec<_>>(),
        keys.iter().map(TableKey::bucket).collect::<Vec<_>>()
    );
    let missing = build_runtime_key(reader.key_builder(), &[Value::Int64(100)]);
    let mut requests = reader_keys.clone();
    requests.extend([reader_keys[0].clone(), missing]);
    let mut expected = rows.iter().cloned().map(Some).collect::<Vec<_>>();
    expected.extend([Some(rows[0].clone()), None]);
    assert_eq!(reader.multi_get(&requests).unwrap(), expected);
    let direct_reader = TableReader::open(
        Reader::open_current(ReaderConfig::from_config(&reader_config)).unwrap(),
        "events",
    )
    .unwrap();
    assert_eq!(
        direct_reader.get(&reader_keys[0]).unwrap(),
        Some(rows[0].clone())
    );
    // Alternate routed shards with a one-entry cache, including projected batches.
    for _ in 0..2 {
        for (key, row) in reader_keys.iter().zip(&rows) {
            assert_eq!(reader.get(key).unwrap(), Some(row.clone()));
        }
    }
    let projection = reader.project_by_names(&["name"]).unwrap();
    assert_eq!(
        projection.multi_get(&reader_keys).unwrap(),
        rows.iter()
            .map(|row| Some(vec![row[1].clone()]))
            .collect::<Vec<_>>()
    );
    for bucket in 0..4 {
        let bucket_rows = rows
            .iter()
            .zip(&keys)
            .filter(|(_, key)| key.bucket() == bucket)
            .map(|(row, _)| row.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            reader
                .scan(bucket)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            bucket_rows
        );
    }
    let scan_plan = reader.scan_plan().unwrap();
    assert_eq!(scan_plan.snapshot_id(), first.id);
    assert_eq!(scan_plan.schema(), &schema);
    let scan_plan_json = serde_json::to_string(&scan_plan).unwrap();
    let worker_plan = serde_json::from_str::<TableScanPlan>(&scan_plan_json).unwrap();
    let mut worker_runtime = reader_config.clone();
    worker_runtime.total_buckets = 1;

    let boundary_bucket = keys[0].bucket();
    let boundary_key = KeyCodec::encode_row(&[LogicalType::int64()], &[Value::Int64(0)]).unwrap();
    let assigned =
        worker_plan
            .splits()
            .unwrap()
            .into_iter()
            .find(|split| {
                let json = serde_json::to_value(split).unwrap();
                let physical: ScanSplit = serde_json::from_value(json["split"].clone()).unwrap();
                physical.shard.ranges.iter().any(|range| {
                    boundary_bucket >= *range.start() && boundary_bucket <= *range.end()
                })
            })
            .unwrap();
    let original_rows = assigned
        .create_scanner(worker_runtime.clone())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let mut assignment = serde_json::to_value(&assigned).unwrap();
    let physical: ScanSplit = serde_json::from_value(assignment["split"].clone()).unwrap();
    let partition = physical.split_after(boundary_bucket, boundary_key).unwrap();
    assignment["split"] = serde_json::to_value(partition.before).unwrap();
    let before = serde_json::from_value::<cobble_table::TableScanSplit>(assignment.clone())
        .unwrap()
        .create_scanner(worker_runtime.clone())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assignment["split"] = serde_json::to_value(partition.after).unwrap();
    let after = serde_json::from_value::<cobble_table::TableScanSplit>(assignment)
        .unwrap()
        .create_scanner(worker_runtime.clone())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        before.iter().chain(&after).cloned().collect::<Vec<_>>(),
        original_rows
    );
    assert!(before.contains(&rows[0]));
    assert!(!after.contains(&rows[0]));
    let mut invalid = serde_json::to_value(&assigned).unwrap();
    invalid["split"]["start_bucket"] = serde_json::json!(boundary_bucket);
    assert!(
        serde_json::from_value::<cobble_table::TableScanSplit>(invalid)
            .unwrap()
            .create_scanner(worker_runtime.clone())
            .is_err()
    );
    let mut invalid = serde_json::to_value(&assigned).unwrap();
    invalid["split"]["end_bucket"] = serde_json::json!(4);
    invalid["split"]["end_key_inclusive"] = serde_json::json!([1]);
    assert!(
        serde_json::from_value::<cobble_table::TableScanSplit>(invalid)
            .unwrap()
            .create_scanner(worker_runtime.clone())
            .is_err()
    );

    let updated = vec![rows[0][0].clone(), Value::String("updated".into())];
    if keys[0].bucket() < 2 {
        left.put(&updated).unwrap();
    } else {
        right.put(&updated).unwrap();
    }
    let second = coordinator
        .take_global_snapshot(
            4,
            vec![
                left.snapshot_and_wait().unwrap(),
                right.snapshot_and_wait().unwrap(),
            ],
        )
        .unwrap();
    coordinator.materialize_global_snapshot(&second).unwrap();
    assert_eq!(reader.get(&reader_keys[0]).unwrap(), Some(rows[0].clone()));
    assert_eq!(
        direct_reader.get(&reader_keys[0]).unwrap(),
        Some(rows[0].clone())
    );
    drop(direct_reader);
    assert_eq!(
        open_reader()
            .global_snapshot(first.id)
            .open()
            .unwrap()
            .get(&reader_keys[0])
            .unwrap(),
        Some(rows[0].clone())
    );
    assert_eq!(
        open_reader()
            .current_global_snapshot()
            .open()
            .unwrap()
            .get(&reader_keys[0])
            .unwrap(),
        Some(updated)
    );
    let mut scanned_rows = worker_plan
        .splits()
        .unwrap()
        .into_iter()
        .flat_map(|split| split.create_scanner(worker_runtime.clone()).unwrap())
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    scanned_rows.sort_by_key(|row| match row.first() {
        Some(Value::Int64(id)) => *id,
        _ => panic!("runtime schema always starts with an int64 id"),
    });
    assert_eq!(scanned_rows, rows);

    let cursor = projection.scan(reader_keys[0].bucket()).unwrap();
    drop(projection);
    drop(reader);
    assert_eq!(
        cursor.collect::<Result<Vec<_>, _>>().unwrap(),
        rows.iter()
            .zip(&keys)
            .filter(|(_, key)| key.bucket() == keys[0].bucket())
            .map(|(row, _)| vec![row[1].clone()])
            .collect::<Vec<_>>()
    );

    // Commit preparation rejects incompatible shard metadata before publishing a mixed snapshot.
    drop(right);
    drop(right_db);
    let incompatible_db = Arc::new(
        DbBuilder::new(config.clone())
            .db_id("incompatible")
            .bucket_ranges(vec![2..=3])
            .open()
            .unwrap(),
    );
    let incompatible = Table::create(
        incompatible_db,
        "events",
        runtime_schema(LogicalType::int64().nullable()),
    )
    .unwrap();
    let committer = TableSnapshotCommitter::new(
        Arc::new(DbCoordinator::open(CoordinatorConfig::from_config(&config)).unwrap()),
        4,
        2,
    )
    .unwrap();
    let current = coordinator.load_current_global_snapshot().unwrap();
    assert!(
        committer
            .commit_batch(
                99,
                vec![
                    left.snapshot_and_wait().unwrap(),
                    incompatible.snapshot_and_wait().unwrap(),
                ],
            )
            .is_err()
    );
    assert_eq!(coordinator.load_current_global_snapshot().unwrap(), current);
    drop(incompatible);
    drop(left);
}

#[test]
fn table_batch_appends_rows_values_and_deletes_across_tables() {
    let root = tempfile::tempdir().unwrap();
    let config = Config {
        volumes: VolumeDescriptor::single_volume(format!("file://{}", root.path().display())),
        total_buckets: 1,
        ..Config::default()
    };
    let db = Arc::new(
        DbBuilder::new(config)
            .bucket_ranges(std::iter::once(0..=0).collect())
            .open()
            .unwrap(),
    );
    // Interleaved key/value fields exercise both complete-row and value-only mapping.
    let schema = TableSchema::builder()
        .field("count", LogicalType::int64())
        .field("id", LogicalType::int64())
        .field("note", LogicalType::string().nullable())
        .primary_key(["id"])
        .bucket_key(["id"])
        .build()
        .unwrap();
    let left = Table::create(db.clone(), "left", schema.clone()).unwrap();
    let right = Table::create(db.clone(), "right", schema).unwrap();
    let keys = Table::create(
        db.clone(),
        "keys",
        TableSchema::builder()
            .field("id", LogicalType::int64())
            .primary_key(["id"])
            .bucket_key(["id"])
            .build()
            .unwrap(),
    )
    .unwrap();
    let key = build_key(&left, &[Value::Int64(7)]);
    let row = vec![
        Value::Int64(1),
        Value::Int64(7),
        Value::String("initial".into()),
    ];
    let mut batch = WriteBatch::new();
    left.append_put(&mut batch, &row).unwrap();
    let ops = batch.operations().collect::<Vec<_>>();
    let [
        WriteBatchOperationRef::Put { key: first, .. },
        WriteBatchOperationRef::Put { key: second, .. },
    ] = ops.as_slice()
    else {
        panic!("expected one put per value column");
    };
    assert!(std::ptr::eq(*first, *second));
    right.append_put(&mut batch, &row).unwrap();
    left.append_delete(&mut batch, &key);

    let mut options = WriteOptions::with_column_family("wrong-family");
    options.ttl_seconds = Some(600);
    left.append_put_values(&mut batch, &key, &[Value::Int64(2), Value::Null], &options)
        .unwrap();
    let updated = vec![
        Value::Int64(3),
        Value::Int64(7),
        Value::String("updated".into()),
    ];
    right
        .append_put_with_options(&mut batch, &updated, &options)
        .unwrap();

    let marker = build_key(&keys, &[Value::Int64(9)]);
    keys.append_put(&mut batch, &[Value::Int64(9)]).unwrap();
    keys.append_delete(&mut batch, &marker);
    let kept_marker = build_key(&keys, &[Value::Int64(10)]);
    keys.append_put_values(&mut batch, &kept_marker, &[], &WriteOptions::default())
        .unwrap();

    let before = batch.operations().count();
    assert!(left.append_put(&mut batch, &[Value::Int64(4)]).is_err());
    // Failure in a later value column must not append an earlier column.
    assert!(
        left.append_put_with_options(
            &mut batch,
            &[Value::Int64(4), Value::Int64(7), Value::Int64(5)],
            &options
        )
        .is_err()
    );
    assert!(
        left.append_put_values(
            &mut batch,
            &key,
            &[Value::Int64(4), Value::Int64(5)],
            &options
        )
        .is_err()
    );
    assert!(
        left.append_put_values(&mut batch, &key, &[], &options)
            .is_err()
    );
    assert_eq!(batch.operations().count(), before);
    let mut ttl_columns = 0;
    for operation in batch.operations() {
        match operation {
            WriteBatchOperationRef::Put {
                column_family,
                ttl_seconds,
                ..
            } => {
                assert!(matches!(column_family, Some("left" | "right" | "keys")));
                ttl_columns += usize::from(ttl_seconds == Some(600));
            }
            WriteBatchOperationRef::Delete { column_family, .. } => {
                assert!(matches!(column_family, Some("left" | "keys")));
            }
            WriteBatchOperationRef::Merge { .. } => panic!("unexpected merge"),
        }
    }
    assert_eq!(ttl_columns, 4);
    assert_eq!(left.get(&key).unwrap(), None);
    assert_eq!(right.get(&key).unwrap(), None);
    assert_eq!(keys.get(&kept_marker).unwrap(), None);
    db.write_batch(batch).unwrap();
    assert_eq!(
        left.get_values(&key).unwrap(),
        Some(vec![Value::Int64(2), Value::Null])
    );
    assert_eq!(right.get(&key).unwrap(), Some(updated));
    assert_eq!(keys.get(&marker).unwrap(), None);
    assert_eq!(keys.get_values(&kept_marker).unwrap(), Some(vec![]));

    let mut deletes = WriteBatch::new();
    left.append_delete(&mut deletes, &key);
    right.append_delete(&mut deletes, &key);
    keys.append_delete(&mut deletes, &kept_marker);
    db.write_batch(deletes).unwrap();
    assert_eq!(left.get(&key).unwrap(), None);
    assert_eq!(right.get(&key).unwrap(), None);
    assert_eq!(keys.get(&kept_marker).unwrap(), None);
}

fn runtime_schema(value_type: LogicalType) -> TableSchema {
    TableSchema::builder()
        .field("id", LogicalType::int64())
        .field("name", value_type)
        .primary_key(["id"])
        .bucket_key(["id"])
        .build()
        .unwrap()
}

fn build_key(table: &Table, values: &[Value]) -> TableKey {
    build_runtime_key(table.key_builder(), values)
}

fn build_runtime_key(mut builder: TableKeyBuilder, values: &[Value]) -> TableKey {
    for value in values {
        builder.push(value.clone());
    }
    builder.build().unwrap()
}

fn build_read_only_key(table: &ReadOnlyTable, values: &[Value]) -> TableKey {
    build_runtime_key(table.key_builder(), values)
}
