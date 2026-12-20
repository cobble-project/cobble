from __future__ import annotations

import gc
import json
import shutil
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pycobble
import pytest


def config(root: Path) -> str:
    return json.dumps(
        {
            "volumes": [
                {
                    "base_dir": root.as_uri(),
                    "kinds": ["meta", "primary_data_priority_high", "snapshot"],
                }
            ],
            "num_columns": 1,
            "total_buckets": 4,
            "block_cache_size": 0,
            "wal_enabled": False,
            "reader": {
                "block_cache_size": 0,
                "pin_partition_in_memory_count": 2,
                "reload_tolerance_seconds": 60,
            },
        }
    )


def collect(cursor: pycobble.ScanCursor) -> list[tuple[int, bytes, bytes]]:
    rows: list[tuple[int, bytes, bytes]] = []
    while True:
        batch = cursor.next_batch(2)
        for index in range(len(batch)):
            row = batch.row(index)
            rows.append((row.bucket, bytes(row.key), bytes(row.column(0))))
        if batch.end:
            break
    cursor.close()
    return rows


def reconstruct_snapshot(value: pycobble.ShardSnapshot) -> pycobble.ShardSnapshot:
    assert value.schema_id is not None
    assert value.schema_column_families is not None
    return pycobble.ShardSnapshot(
        value.ranges,
        value.column_families,
        value.db_id,
        value.snapshot_id,
        value.manifest_path,
        value.timestamp_seconds,
        value.data_size_bytes,
        value.incremental_data_size_bytes,
        value.schema_id,
        [
            pycobble.SnapshotColumnFamily(
                family.name,
                family.id,
                family.num_columns,
                family.value_has_ttl,
                family.metadata_json,
            )
            for family in value.schema_column_families
        ],
    )


@pytest.mark.parametrize("capture_current", [False, True])
def test_exported_global_snapshot_survives_source_deletion(
    tmp_path: Path, capture_current: bool
) -> None:
    source = tmp_path / "source"
    destination = tmp_path / "export"
    settings = json.loads(config(source))
    settings.update(
        snapshot_retention=1,
        snapshot_on_flush=False,
        memtable_capacity="8KB",
        value_separation_threshold=32,
    )
    cfg = json.dumps(settings)
    target = json.dumps({"base_dir": destination.as_uri(), "kinds": ["snapshot"]})
    shard_target = json.dumps(
        {"base_dir": (destination / "shards").as_uri(), "kinds": ["snapshot"]}
    )
    left = pycobble.Db.open(cfg, [pycobble.BucketRange(0, 1)])
    right = pycobble.Db.open(cfg, [pycobble.BucketRange(2, 3)])
    for bucket, db in ((0, left), (1, left), (2, right), (3, right)):
        for index in range(64):
            db.put(bucket, f"key-{index:03}".encode(), 0, bytes([bucket + 10]) * 256)
    originals = [left.take_snapshot(), right.take_snapshot()]
    coordinator = pycobble.DbCoordinator.open(cfg)
    coordinator.materialize_global_snapshot(4, 7, originals)
    assert coordinator.retain_snapshot(7)
    coordinator.materialize_global_snapshot(4, 8, originals)
    pointer = (source / "snapshot/CURRENT").read_bytes()
    with pytest.raises(pycobble.InputError):
        left.export_snapshot(originals[0].snapshot_id, "{")
    with pytest.raises(pycobble.InputError):
        left.snapshot_to("{")
    if capture_current:
        for bucket in range(4):
            (left if bucket < 2 else right).put(
                bucket, b"key-064", 0, bytes([bucket + 10]) * 256
            )
    handles = [
        db.snapshot_to(shard_target)
        if capture_current
        else db.export_snapshot(shard.snapshot_id, shard_target)
        for db, shard in zip((left, right), originals)
    ]
    assert isinstance(handles[0], pycobble.ExportSnapshotHandle)
    # A close may wait for export I/O, but must release the GIL and must not
    # depend on releasing the export handle itself.
    with ThreadPoolExecutor(max_workers=4) as pool:
        closing = pool.submit(left.close)
        first = pool.submit(handles[0].wait)
        repeated = pool.submit(handles[0].wait)
        second = pool.submit(handles[1].wait)
        exports = [first.result(timeout=30), second.result(timeout=30)]
        assert repeated.result(timeout=30).db_id == exports[0].db_id
        closing.result(timeout=30)
    right.close()
    for handle, shard in zip(handles, exports):
        assert handle.wait().db_id == shard.db_id
        assert handle.is_finished()
        assert not handle.cancel()
    with pytest.raises(pycobble.InternalStateError):
        left.export_snapshot(originals[0].snapshot_id, shard_target)
    with pytest.raises(pycobble.InternalStateError):
        left.snapshot_to(shard_target)
    global_snapshot = coordinator.take_exported_global_snapshot(4, exports)
    assert global_snapshot.id == 0
    assert not (destination / "snapshot/SNAPSHOT-0").exists()
    coordinator.materialize_exported_global_snapshot(global_snapshot, target)
    coordinator.materialize_exported_global_snapshot(global_snapshot, target)
    assert (destination / "snapshot/SNAPSHOT-0").exists()
    with pytest.raises(pycobble.CoordinationError):
        conflict = coordinator.take_exported_global_snapshot(4, exports[::-1])
        coordinator.materialize_exported_global_snapshot(conflict, target)
    with pytest.raises(pycobble.CoordinationError):
        coordinator.take_exported_global_snapshot(5, exports)
    with pytest.raises(pycobble.ConfigurationError):
        coordinator.materialize_exported_global_snapshot(
            global_snapshot, json.dumps({"base_dir": source.as_uri(), "kinds": ["snapshot"]})
        )
    assert (source / "snapshot/CURRENT").read_bytes() == pointer
    assert coordinator.load_current_global_snapshot().id == 8
    assert [s.id for s in coordinator.list_global_snapshots()] == [7, 8]
    coordinator.materialize_global_snapshot(4, 9, originals)
    assert [s.id for s in coordinator.list_global_snapshots()] == [7, 9]
    shutil.rmtree(source)
    reader_config = config(destination)
    for shard in global_snapshot.shards:
        by_path = pycobble.ReadOnlyDb.open_from_manifest(reader_config, shard.manifest_path)
        by_ref = pycobble.ReadOnlyDb.open_from_shard_snapshot(reader_config, shard)
        assert by_path.id == by_ref.id == shard.db_id
        bucket = shard.ranges[0].start_inclusive
        assert collect(by_path.scan(bucket)) == collect(by_ref.scan(bucket))
    for reader in (
        pycobble.Reader.open_current(reader_config),
        pycobble.Reader.open(reader_config, 0),
    ):
        for bucket in range(4):
            value = bytes([bucket + 10]) * 256
            for index in range(65 if capture_current else 64):
                row = reader.get(bucket, f"key-{index:03}".encode())
                assert bytes(row.column(0)) == value
            assert collect(reader.scan(bucket, b"", b"z")) == [
                (bucket, f"key-{index:03}".encode(), value)
                for index in range(65 if capture_current else 64)
            ]


def test_snapshot_to_preserves_online_incremental_chain(tmp_path: Path) -> None:
    source, destination = tmp_path / "source", tmp_path / "standalone"
    settings = json.loads(config(source))
    settings.update(
        memtable_capacity="1MB",
        l0_file_limit=100,
        snapshot_on_flush=False,
        snapshot_retention=1,
        value_separation_threshold=16,
    )
    cfg = json.dumps(settings)
    target = json.dumps({"base_dir": destination.as_uri(), "kinds": ["snapshot"]})

    def manifest(root: Path, shard: pycobble.ShardSnapshot) -> dict:
        path = root / shard.db_id / f"snapshot/SNAPSHOT-{shard.snapshot_id}"
        payload = path.read_bytes()
        assert payload[-4:] == b"mcs1"
        return json.loads(payload[:-8])

    db = pycobble.Db.open(cfg)
    value = b"v" * 128
    db.put(0, b"a", 0, value)
    a = db.take_snapshot()
    db.put(0, b"b", 0, value)
    b = db.take_snapshot()
    assert "base_snapshot_id" not in manifest(source, a)
    assert manifest(source, b)["base_snapshot_id"] == a.snapshot_id
    db.put(0, b"c", 0, value)
    handle = db.snapshot_to(target)
    exported = handle.wait()
    assert handle.wait().manifest_path == exported.manifest_path
    assert handle.is_finished() and not handle.cancel()
    assert exported.snapshot_id == b.snapshot_id + 1
    full = manifest(destination, exported)
    assert "base_snapshot_id" not in full
    assert not full["active_memtable_data"] and full["vlog_files"]
    assert not (source / b.db_id / f"snapshot/SNAPSHOT-{exported.snapshot_id}").exists()
    c = db.take_snapshot()  # E added only one L0 file since B; no new flush.
    assert c.snapshot_id == exported.snapshot_id + 1
    assert manifest(source, c)["base_snapshot_id"] == b.snapshot_id
    # Retention preserves the online base chain.
    assert manifest(source, a) and manifest(source, b)
    db.put(0, b"d", 0, value)
    db.close()
    shutil.rmtree(source)
    restored = pycobble.Db.restore_new_from_manifest(config(destination), exported.manifest_path, storage_mode=pycobble.ImportStorageMode.REFERENCE_PERSISTENT)
    for key in (b"a", b"b", b"c"):
        assert bytes(restored.get(0, key).column(0)) == value
    assert not restored.get(0, b"d").found
    assert collect(restored.scan(0)) == [(0, key, value) for key in (b"a", b"b", b"c")]
    restored.close()


def test_coordinator_reader_read_only_and_distributed_scan(tmp_path: Path) -> None:
    root = tmp_path / "distributed"
    cfg = config(root)
    config_path = tmp_path / "distributed.json"
    config_path.write_text(cfg)
    left = pycobble.Db.open(cfg, [pycobble.BucketRange(0, 1)])
    right = pycobble.Db.open(cfg, [pycobble.BucketRange(2, 3)])
    for bucket, owner in ((0, left), (1, left), (2, right), (3, right)):
        owner.put(bucket, b"alpha", 0, f"old-{bucket}-a".encode())
        owner.put(bucket, b"beta", 0, f"old-{bucket}-b".encode())
    left_snapshot = left.take_snapshot()
    right_snapshot = right.take_snapshot()
    loaded_left = pycobble.load_shard_snapshot_metadata(
        cfg, left_snapshot.db_id, left_snapshot.manifest_path
    )
    loaded_right = pycobble.load_shard_snapshot_metadata_file(
        config_path, right_snapshot.db_id, right_snapshot.manifest_path
    )
    assert loaded_left.schema_id == left_snapshot.schema_id
    assert loaded_left.schema_column_families is not None
    assert loaded_right.column_families[0].name == "default"
    assert left.retain_snapshot(left_snapshot.snapshot_id)
    assert right.retain_snapshot(right_snapshot.snapshot_id)

    assert not pycobble.has_current_global_snapshot(cfg)
    with pytest.raises(pycobble.InputError):
        pycobble.build_global_snapshot(4, 99, [loaded_left])
    with pytest.raises(pycobble.InputError):
        pycobble.build_global_snapshot(4, 99, [loaded_left, loaded_left])
    offline = pycobble.build_global_snapshot(4, 99, [loaded_left, loaded_right])
    reader = pycobble.Reader.open_from_global_snapshot(cfg, offline)
    assert reader.configured_snapshot_id == 99
    fixed = pycobble.ReadOnlyDb.open_from_shard_snapshot(cfg, offline.shards[0])
    keys = [(0, b"beta"), (1, b"missing")]
    routed, local = bytearray(256), bytearray(256)
    assert reader.multi_get_into(keys, routed).row_count == 2
    assert fixed.multi_get_into(keys, local).row_count == 2
    assert routed == local and b"old-0-b" in local
    assert not pycobble.has_current_global_snapshot(cfg)
    assert not (root / "snapshot" / "SNAPSHOT-99").exists()
    assert collect(reader.scan(2, end=b"beta")) == [(2, b"alpha", b"old-2-a")]
    assert not collect(reader.scan(2, end=b""))
    with pytest.raises(pycobble.InputError):
        reader.scan(0, b"z", b"a")
    start = bytearray(b"beta")
    cursor = reader.scan(0, start=memoryview(start))
    start.clear()
    del reader, offline
    gc.collect()
    assert collect(cursor) == [(0, b"beta", b"old-0-b")]

    coordinator = pycobble.DbCoordinator.open(cfg)
    with pytest.raises(pycobble.InputError):
        coordinator.materialize_global_snapshot(4, 99, [left_snapshot])
    first = coordinator.materialize_global_snapshot(
        4, 100, [reconstruct_snapshot(loaded_left), loaded_right]
    )
    assert all(shard.schema_id is None for shard in first.shards)
    with pytest.raises(pycobble.InputError, match="schema metadata is required"):
        coordinator.materialize_global_snapshot(4, 99, first.shards)
    assert pycobble.has_current_global_snapshot(cfg)
    assert coordinator.get_global_snapshot(100).id == 100
    assert coordinator.load_current_global_snapshot().id == 100
    global_manifest_path = root / "snapshot" / "SNAPSHOT-100"
    loaded_global = pycobble.load_global_snapshot_metadata(
        cfg, global_manifest_path.as_uri()
    )
    loaded_global_file = pycobble.load_global_snapshot_metadata_file(
        config_path, str(global_manifest_path)
    )
    assert loaded_global.id == loaded_global_file.id == first.id
    assert all(shard.schema_id is None for shard in loaded_global.shards)
    with pytest.raises(pycobble.ConfigurationError):
        pycobble.load_global_snapshot_metadata(cfg, str(tmp_path / "outside"))
    with pytest.raises(pycobble.CobbleError):
        pycobble.load_global_snapshot_metadata(cfg, str(root / "snapshot" / "missing"))

    hidden_manifest_path = global_manifest_path.with_name("SNAPSHOT-100.hidden")
    global_manifest_path.rename(hidden_manifest_path)
    try:
        pinned_from_metadata = pycobble.Reader.open_from_global_snapshot(
            cfg, snapshot=loaded_global
        )
        pinned_from_file = pycobble.Reader.open_from_global_snapshot_file(
            config_path, snapshot=loaded_global_file
        )
        assert pinned_from_metadata.mode == pycobble.ReaderMode.SNAPSHOT
        assert pinned_from_metadata.configured_snapshot_id == first.id
        assert bytes(pinned_from_metadata.get(2, b"alpha").column(0)) == b"old-2-a"
        assert bytes(pinned_from_file.get(0, b"alpha").column(0)) == b"old-0-a"
        with pytest.raises(pycobble.CobbleError):
            pycobble.Reader.open(cfg, first.id)
    finally:
        hidden_manifest_path.rename(global_manifest_path)

    read_only = pycobble.ReadOnlyDb.open(
        cfg, left_snapshot.snapshot_id, left_snapshot.db_id
    )
    assert bytes(read_only.get(0, b"alpha").column(0)) == b"old-0-a"
    rows = read_only.multi_get([(1, b"beta"), (0, b"missing")])
    assert bytes(rows.row(0).column(0)) == b"old-1-b"
    assert not rows.row(1)
    assert read_only.current_schema().column_families
    assert read_only.metrics()
    orphan_cursor = read_only.scan(0)
    del read_only
    gc.collect()
    assert collect(orphan_cursor)[0][1] == b"alpha"

    pinned = pycobble.Reader.open(cfg, first.id)
    current = pycobble.Reader.open_current(cfg)
    assert pinned.mode == pycobble.ReaderMode.SNAPSHOT
    assert pinned.configured_snapshot_id == first.id
    assert len(collect(pinned.scan(0))) == 2
    assert current.mode == pycobble.ReaderMode.CURRENT
    assert current.configured_snapshot_id is None
    assert bytes(pinned.get(2, b"alpha").column(0)) == b"old-2-a"
    routed = pinned.multi_get([(0, b"alpha"), (3, b"beta"), (1, b"missing")])
    assert bytes(routed.row(0).column(0)) == b"old-0-a"
    assert bytes(routed.row(1).column(0)) == b"old-3-b"
    assert not routed.row(2)
    with pytest.raises(pycobble.InternalStateError):
        pinned.refresh()

    plan = pycobble.ScanPlan.from_global_snapshot(first)
    assert plan.with_start(b"beta").with_end(b"z") is plan
    assert all(split.start_inclusive == b"beta" for split in plan.splits())
    assert plan.without_start().without_end() is plan
    assert all(
        split.start_inclusive is None and split.end_exclusive is None
        for split in plan.splits()
    )
    assert plan.with_start(b"alpha").with_end(b"z") is plan
    splits = plan.splits()
    assert len(splits) == 2
    assert pycobble.ScanSplit.from_json(splits[0].to_json()).shard.db_id == splits[0].shard.db_id
    with pytest.raises(pycobble.InputError):
        splits[0].open_scanner(
            cfg, pycobble.ScanOptions(stop_at_block_boundary=True)
        )
    all_rows = [row for split in splits for row in collect(split.open_scanner(cfg))]
    assert [(bucket, key) for bucket, key, _ in all_rows] == [
        (bucket, key)
        for bucket in range(4)
        for key in (b"alpha", b"beta")
    ]

    partition = splits[0].split_after(0, b"alpha")
    before = collect(partition.before.open_scanner(cfg))
    after = collect(partition.after.open_scanner(cfg))
    assert before + after == all_rows[:4]
    assert partition.before.end_at_inclusive.bucket == 0
    assert partition.after.start_after_exclusive.key == b"alpha"

    # Publish a new global snapshot and verify current vs pinned behavior.
    left.put(0, b"alpha", 0, b"new-0-a")
    right.put(2, b"alpha", 0, b"new-2-a")
    left_next = left.take_snapshot()
    right_next = right.take_snapshot()
    second = coordinator.materialize_global_snapshot(4, 101, [left_next, right_next])
    assert second.id == 101
    assert bytes(pinned.get(0, b"alpha").column(0)) == b"old-0-a"
    current.refresh()
    assert current.current_global_snapshot.id == 101
    assert bytes(current.get(0, b"alpha").column(0)) == b"new-0-a"
    assert [snapshot.id for snapshot in current.list_global_snapshots()] == [100, 101]

    assert coordinator.retain_snapshot(100)
    assert coordinator.expire_snapshot(100)
    del pinned
    del current
    gc.collect()
    left.close()
    right.close()


def test_shard_snapshot_metadata_needs_no_data_files(tmp_path: Path) -> None:
    source_root = tmp_path / "source"
    db = pycobble.Db.open(config(source_root), [pycobble.BucketRange(0, 3)])
    db.put(0, b"key", 0, b"value")
    captured = db.take_snapshot()
    db.close()
    assert captured.schema_id is not None

    metadata_root = tmp_path / "metadata-only"
    manifest_path = (
        metadata_root / captured.db_id / "snapshot" / f"SNAPSHOT-{captured.snapshot_id}"
    )
    schema_path = metadata_root / captured.db_id / "schema" / f"schema-{captured.schema_id}"
    manifest_path.parent.mkdir(parents=True)
    schema_path.parent.mkdir(parents=True)
    shutil.copy2(
        source_root / captured.db_id / "snapshot" / f"SNAPSHOT-{captured.snapshot_id}",
        manifest_path,
    )
    shutil.copy2(
        source_root / captured.db_id / "schema" / f"schema-{captured.schema_id}",
        schema_path,
    )
    missing_data_root = tmp_path / "no-data-files"
    metadata_config = json.dumps(
        {
            "volumes": [
                {"base_dir": metadata_root.as_uri(), "kinds": ["meta"]},
                {
                    "base_dir": missing_data_root.as_uri(),
                    "kinds": ["primary_data_priority_high"],
                },
            ],
            "num_columns": 1,
            "total_buckets": 4,
        }
    )
    metadata_config_path = tmp_path / "metadata-only.json"
    metadata_config_path.write_text(metadata_config)
    hidden_source_root = tmp_path / "source-hidden"
    source_root.rename(hidden_source_root)
    try:
        loaded = pycobble.load_shard_snapshot_metadata(
            metadata_config, captured.db_id, manifest_path.as_uri()
        )
        loaded_file = pycobble.load_shard_snapshot_metadata_file(
            metadata_config_path, captured.db_id, str(manifest_path)
        )
    finally:
        hidden_source_root.rename(source_root)
    assert loaded.snapshot_id == loaded_file.snapshot_id == captured.snapshot_id
    assert loaded.schema_id == captured.schema_id
    assert loaded.schema_column_families is not None
    assert captured.schema_column_families is not None
    assert [
        (family.name, family.id, family.num_columns, family.value_has_ttl, family.metadata_json)
        for family in loaded.schema_column_families
    ] == [
        (family.name, family.id, family.num_columns, family.value_has_ttl, family.metadata_json)
        for family in captured.schema_column_families
    ]
    assert not missing_data_root.exists()
    with pytest.raises(pycobble.ConfigurationError):
        pycobble.load_shard_snapshot_metadata(
            metadata_config, captured.db_id, captured.manifest_path
        )
    with pytest.raises(pycobble.CobbleError):
        pycobble.load_shard_snapshot_metadata(
            metadata_config, captured.db_id, str(manifest_path.with_name("missing"))
        )
