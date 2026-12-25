from __future__ import annotations

import gc
import json
import struct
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
            "num_columns": 2,
            "total_buckets": 4,
            "block_cache_size": 0,
        }
    )


def test_raw_crud_owned_views_and_close(tmp_path: Path) -> None:
    with pycobble.SingleDb.open(config(tmp_path / "db")) as db:
        db.put(0, b"key", 0, b"value-0")
        db.put(0, bytearray(b"key"), 1, bytearray(b"value-1"))
        db.put(0, memoryview(b"view-key"), 0, memoryview(b"view-value"))
        assert bytes(db.get(0, memoryview(b"view-key")).column(0)) == b"view-value"

        row = db.get(0, b"key")
        assert row.found
        assert row.column_count == 2
        value = row.column(0)
        assert value is not None
        view = value.view()
        assert view.readonly
        assert view.tobytes() == b"value-0"
        assert bytes(row.column(1)) == b"value-1"

        del row
        del value
        gc.collect()
        assert view.tobytes() == b"value-0"

        db.delete(0, b"key", 0)
        assert not db.get(0, b"missing")

    db.close()


def test_errors_have_stable_codes() -> None:
    try:
        pycobble.SingleDb.open("not-json")
    except pycobble.ConfigurationError as error:
        assert error.code == "CB_CONFIGURATION"
        assert "Configuration error" in str(error)
    else:
        raise AssertionError("invalid JSON unexpectedly opened")


@pytest.mark.parametrize(
    "db_type", [pycobble.SingleDb, pycobble.Db, pycobble.StructuredSingleDb, pycobble.StructuredDb]
)
def test_memory_reconfiguration(tmp_path: Path, db_type) -> None:
    options = json.loads(config(tmp_path / "memory"))
    options.update(memtable_capacity=4096, memtable_buffer_count=2)
    with db_type.open(json.dumps(options)) as db:
        initial = db.memory_usage()
        assert isinstance(initial, pycobble.MemoryUsage)
        assert initial.block_cache_size_bytes == 0
        assert initial.memtable_buffer_count == 2
        assert initial.memtable_budget_bytes == 8192
        assert initial.memtable_used_bytes == 4096

        builder = db.update_schema()
        with pytest.raises(pycobble.InternalStateError):
            db.reconfigure_memory(1048576, 3)
        del builder

        db.reconfigure_memory(block_cache_size_bytes=1048576, memtable_buffer_count=3)
        grown = db.memory_usage()
        assert grown.block_cache_size_bytes == 1048576
        assert grown.block_cache_used_bytes == 0
        assert grown.memtable_buffer_count == 3
        assert grown.memtable_budget_bytes == 12288
        assert grown.memtable_used_bytes == 4096

        with pytest.raises(pycobble.InputError):
            db.reconfigure_memory(0, 0)
        with pytest.raises(pycobble.InputError):
            db.reconfigure_memory(1 << 63, 1)
        with pytest.raises(OverflowError):
            db.reconfigure_memory(-1, 1)
        assert db.memory_usage().block_cache_size_bytes == 1048576

        db.reconfigure_memory(0, 1)
        assert db.memory_usage().memtable_budget_bytes == 4096

    with pytest.raises(pycobble.InternalStateError):
        db.reconfigure_memory(0, 1)


def test_scan_cursor_owns_database_access_and_preserves_order(tmp_path: Path) -> None:
    db = pycobble.SingleDb.open(config(tmp_path / "scan"))
    for index in range(19):
        key = f"key-{index:03d}".encode()
        db.put(0, key, 0, b"value-" + key)

    cursor = db.scan(0, b"key-003", b"key-015")
    with pytest.raises(pycobble.InternalStateError):
        db.close()

    first_batch = cursor.next_batch(1)
    retained_row = first_batch.row(0)
    del first_batch
    gc.collect()
    assert bytes(retained_row.key) == b"key-003"

    keys: list[bytes] = [bytes(retained_row.key)]
    while True:
        batch = cursor.next_batch(4)
        keys.extend(bytes(batch.row(index).key) for index in range(len(batch)))
        if batch.end:
            break
    assert keys == [f"key-{index:03d}".encode() for index in range(3, 15)]

    cursor.close()
    db.close()


def test_write_batch_is_reusable_after_success(tmp_path: Path) -> None:
    with pycobble.SingleDb.open(config(tmp_path / "batch")) as db:
        batch = pycobble.WriteBatch()
        for index in range(32):
            batch.put(index % 4, f"key-{index}".encode(), 0, f"value-{index}".encode())
        assert len(batch) == 32
        db.write(batch)
        assert not batch

        batch.put(0, b"reused", 0, b"value")
        db.write(batch, await_durable=False)
        assert bytes(db.get(0, b"reused").column(0)) == b"value"


@pytest.mark.parametrize("db_type", [pycobble.SingleDb, pycobble.Db])
def test_multi_get_preserves_order_duplicates_and_missing(tmp_path: Path, db_type) -> None:
    with db_type.open(config(tmp_path / "multi")) as db:
        source = bytearray(b"ze")
        db.put_column_batch(0, 0, [(b"same", memoryview(source).toreadonly()), (b"gone", b"x")])
        source.clear()
        db.merge_column_batch(0, 0, [(b"same", b"r"), (b"same", b"o")])
        db.put_column_batch(0, 1, [(b"same", b"")])
        db.delete_column_batch(0, 0, [bytearray(b"gone")])
        assert not db.get(0, b"gone")
        with pytest.raises(pycobble.InputError):
            db.put_column_batch(0, 0, [(b"untouched", b"x"), (b"bad", memoryview(b"abc")[::2])])
        assert not db.get(0, b"untouched")
        db.put(1, b"same", 0, b"one")
        db.put(0, b"", 0, b"empty")

        rows = db.multi_get(
            [
                (0, b"same"),
                (0, memoryview(b"same")),
                (1, bytearray(b"same")),
                (0, b""),
                (3, b"missing"),
            ]
        )
        assert len(rows) == 5
        assert bytes(rows.row(0).column(0)) == b"zero"
        assert bytes(rows.row(1).column(0)) == b"zero"
        assert bytes(rows.row(2).column(0)) == b"one"
        assert bytes(rows.row(3).column(0)) == b"empty"
        assert not rows.row(4)

        # CBRB keeps one row per key. A miss, a null column and empty bytes differ.
        keys = [(0, b"same"), (3, b"x"), (1, b"same"), (0, b"same")]
        projection = pycobble.ReadOptions(columns=[1, 0])
        short = bytearray(b"short")
        result = db.multi_get_into(keys, short, projection)
        assert result.status == pycobble.BufferStatus.BUFFER_TOO_SMALL
        assert short == b"short" and result.bytes_written == 0
        out = bytearray(result.bytes_required)
        result = db.multi_get_into(keys, memoryview(out), projection)
        assert result.row_count == len(keys) and result.bytes_written == len(out)
        hit = struct.pack("<HHII4sQQ4s", 0, 0, 4, 2, b"same", 0, 4, b"zero")
        miss = struct.pack("<HHII1s", 3, 1, 1, 0, b"x")
        null = struct.pack("<HHII4sQQ3s", 1, 0, 4, 2, b"same", 2**64 - 1, 3, b"one")
        assert out == struct.pack("<4sHHIIQ", b"CBRB", 1, 24, 0, 4, len(out)) + hit + miss + null + hit
        assert db.multi_get_into([], bytearray(24)).bytes_written == 24
        with pytest.raises(BufferError):
            db.multi_get_into(keys, memoryview(b"readonly"))

    for read, args in ((db.multi_get, ()), (db.multi_get_into, (memoryview(b"readonly"),))):
        pending = iter([(0, b"same")])
        with pytest.raises(pycobble.InternalStateError):
            read(pending, *args)
        assert next(pending) == (0, b"same")


def test_caller_buffers_retry_without_mutation_or_advancement(tmp_path: Path) -> None:
    with pycobble.SingleDb.open(config(tmp_path / "into")) as db:
        db.put(0, b"key", 0, b"caller-owned")
        options = pycobble.ReadOptions(columns=[0])
        too_small = bytearray(b"unchanged")
        result = db.get_column_into(0, b"key", too_small, options)
        assert result.status == pycobble.BufferStatus.BUFFER_TOO_SMALL
        assert result.bytes_required == len(b"caller-owned")
        assert too_small == b"unchanged"
        output = bytearray(result.bytes_required)
        result = db.get_column_into(0, b"key", output, options)
        assert result.status == pycobble.BufferStatus.OK
        assert output == b"caller-owned"

        cursor = db.scan(0)
        tiny = bytearray(b"sentinel")
        result = cursor.next_batch_into(8, tiny)
        assert result.status == pycobble.BufferStatus.BUFFER_TOO_SMALL
        assert tiny == b"sentinel"
        encoded = bytearray(result.bytes_required)
        result = cursor.next_batch_into(8, encoded)
        assert result.status == pycobble.BufferStatus.OK
        assert result.row_count == 1
        assert encoded[:4] == b"CBRB"
        cursor.close()
