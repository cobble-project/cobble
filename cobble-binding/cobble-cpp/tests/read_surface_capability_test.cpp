#include "test_support.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <fstream>
#include <initializer_list>
#include <iostream>
#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace {

using cobble_test::Bytes;
using cobble_test::FileUrl;
using cobble_test::String;

std::string Config(const std::filesystem::path& root, int num_columns = 1) {
  return R"({"volumes":[{"base_dir":")" + FileUrl(root) +
         R"(","kinds":["meta","primary_data_priority_high","snapshot"]}],"num_columns":)" +
         std::to_string(num_columns) +
         R"(,"total_buckets":4,"memtable_capacity":"8KB","base_file_size":"16KB","block_cache_size":0,"snapshot_retention":20,"wal_enabled":false})";
}

void WriteFile(const std::filesystem::path& path, std::string_view contents) {
  std::ofstream output(path, std::ios::binary | std::ios::trunc);
  COBBLE_CHECK(output.is_open());
  output.write(contents.data(), static_cast<std::streamsize>(contents.size()));
  output.close();
  COBBLE_CHECK(output.good());
}

void ExpectError(cobble::ErrorCode code, const auto& action) {
  bool rejected = false;
  try {
    action();
  } catch (const cobble::Error& error) {
    rejected = error.Code() == code;
  }
  COBBLE_CHECK(rejected);
}

constexpr std::string_view kBatchKey{"k\0y", 3};

void WriteColumnBatches(const auto& db) {
  cobble::WriteOptions options;
  options.column_family = "default";
  options.await_durable = false;
  db.Put(0, Bytes("keep"), 1, Bytes("retained"));
  db.Put(1, Bytes(kBatchKey), 0, Bytes("in bucket 1"));
  {
    std::string key(kBatchKey);
    std::string value = "winner";
    const std::array puts = {
        cobble::ColumnEntry{Bytes(key), Bytes("base")},
        cobble::ColumnEntry{Bytes(key), Bytes(value)},
        cobble::ColumnEntry{Bytes("remove"), Bytes("to delete")},
        cobble::ColumnEntry{Bytes("keep"), Bytes("also delete")},
        cobble::ColumnEntry{Bytes("empty"), cobble::BytesView{}},
    };
    db.PutColumnBatch(0, 0, puts, options);
    const std::array merges = {
        cobble::ColumnEntry{Bytes(key), Bytes("-first")},
        cobble::ColumnEntry{Bytes(key), Bytes("-second")},
    };
    db.MergeColumnBatch(0, 0, merges, options);
  }
  const std::array deletes = {Bytes("remove"), Bytes("keep")};
  db.DeleteColumnBatch(0, 0, deletes, options);
  db.PutColumnBatch(0, 0, {});
  db.MergeColumnBatch(0, 0, {});
  db.DeleteColumnBatch(0, 0, {});

  const auto found = db.Get(0, Bytes(kBatchKey));
  COBBLE_CHECK(String(found.Column(0)) == "winner-first-second");
  const auto keep = db.Get(0, Bytes("keep"));
  COBBLE_CHECK(!keep.HasColumn(0));
  COBBLE_CHECK(String(keep.Column(1)) == "retained");
  COBBLE_CHECK(!db.Get(0, Bytes("remove")).Found());
}

std::vector<cobble::Byte> ReadRawBatch(auto& db) {
  std::string key(kBatchKey);
  const std::array keys = {
      cobble::MultiGetKey{0, Bytes(key)},
      cobble::MultiGetKey{0, Bytes("remove")},
      cobble::MultiGetKey{1, Bytes(key)},
      cobble::MultiGetKey{0, Bytes("keep")},
      cobble::MultiGetKey{0, Bytes("empty")},
      cobble::MultiGetKey{0, Bytes(key)},
  };
  cobble::ReadOptions options;
  options.columns = {1, 0};
  std::array<cobble::Byte, 4> tiny{0xa5, 0xa5, 0xa5, 0xa5};
  const auto needed = db.MultiGetInto(keys, tiny, options);
  COBBLE_CHECK(needed.status == cobble::BufferStatus::kBufferTooSmall);
  COBBLE_CHECK(needed.bytes_written == 0 && needed.row_count == keys.size());
  COBBLE_CHECK((tiny == std::array<cobble::Byte, 4>{0xa5, 0xa5, 0xa5, 0xa5}));
  std::vector<cobble::Byte> output(needed.bytes_required + 1, 0xa5);
  const auto result = db.MultiGetInto(keys, output, options);
  COBBLE_CHECK(result.status == cobble::BufferStatus::kOk);
  COBBLE_CHECK(result.row_count == keys.size());
  COBBLE_CHECK(result.bytes_written == needed.bytes_required);
  COBBLE_CHECK(result.bytes_required == result.bytes_written);
  COBBLE_CHECK(output.back() == 0xa5);
  output.pop_back();
  return output;
}

void CheckRawBatch(cobble::BytesView output) {
  std::size_t offset = 0;
  const auto bytes = [&](std::string_view expected) {
    COBBLE_CHECK(offset + expected.size() <= output.size());
    COBBLE_CHECK(String(output.subspan(offset, expected.size())) == expected);
    offset += expected.size();
  };
  const auto le = [&](std::uint64_t expected, std::size_t size) {
    COBBLE_CHECK(offset + size <= output.size());
    for (std::size_t index = 0; index < size; ++index) {
      COBBLE_CHECK(output[offset++] == (expected & 0xff));
      expected >>= 8;
    }
    COBBLE_CHECK(expected == 0);
  };
  const auto row =
      [&](cobble::BucketId bucket, std::string_view key,
          std::initializer_list<std::optional<std::string_view>> columns) {
        le(bucket, 2);
        le(columns.size() == 0 ? 1 : 0, 2);
        le(key.size(), 4);
        le(columns.size(), 4);
        bytes(key);
        for (const auto& column : columns) {
          le(column ? column->size()
                    : std::numeric_limits<std::uint64_t>::max(),
             8);
          if (column) {
            bytes(*column);
          }
        }
      };
  bytes("CBRB");
  le(1, 2);
  le(24, 2);
  le(0, 4);  // No scan flags.
  le(6, 4);
  le(output.size(), 8);
  row(0, kBatchKey, {std::nullopt, "winner-first-second"});
  row(0, "remove", {});
  row(1, kBatchKey, {std::nullopt, "in bucket 1"});
  row(0, "keep", {"retained", std::nullopt});
  row(0, "empty", {std::nullopt, ""});
  row(0, kBatchKey, {std::nullopt, "winner-first-second"});
  COBBLE_CHECK(offset == output.size());
}

void VerifyRawBatchApis(const std::filesystem::path& root) {
  {
    auto single = cobble::Database::Open(Config(root / "single", 2));
    WriteColumnBatches(single);
    CheckRawBatch(ReadRawBatch(single));

    std::array<cobble::Byte, 24> output{};
    const auto result = single.MultiGetInto({}, output);
    COBBLE_CHECK(result.status == cobble::BufferStatus::kOk);
    COBBLE_CHECK(result.bytes_written == 24 && result.row_count == 0);
    COBBLE_CHECK(String(cobble::BytesView(output).first(4)) == "CBRB");
    COBBLE_CHECK(output[12] == 0 && output[16] == 24);

    const auto original = output;
    auto buffer = cobble::MutableBytesView(output);
    const std::array aliased = {cobble::MultiGetKey{0, buffer.subspan(1, 2)}};
    ExpectError(cobble::ErrorCode::kInput,
                [&] { (void)single.MultiGetInto(aliased, buffer.first(2)); });
    ExpectError(cobble::ErrorCode::kInput, [&] {
      (void)single.MultiGetInto(aliased, buffer.subspan(2, 2));
    });
    COBBLE_CHECK(output == original);
    single.Close();
  }
  const auto config = Config(root / "sharded", 2);
  auto db = cobble::Db::Open(config);
  WriteColumnBatches(db);
  CheckRawBatch(ReadRawBatch(db));
  const std::array shards = {db.TakeSnapshot()};
  const auto snapshot = cobble::BuildGlobalSnapshot(4, 1, shards);
  const auto from_reader = [&] {
    auto reader = cobble::Reader::Open(config, snapshot);
    return ReadRawBatch(reader);
  }();
  CheckRawBatch(from_reader);
  const auto read_only = cobble::ReadOnlyDb::Open(config, shards.front());
  CheckRawBatch(ReadRawBatch(read_only));
  db.Close();
}

std::vector<std::pair<cobble::BucketId, std::string>> Collect(
    cobble::ScanCursor cursor) {
  std::vector<std::pair<cobble::BucketId, std::string>> rows;
  while (true) {
    auto batch = cursor.Next(2);
    for (std::size_t row = 0; row < batch.RowCount(); ++row) {
      rows.emplace_back(batch.Bucket(row), String(batch.Key(row)));
    }
    if (batch.End()) {
      return rows;
    }
  }
}

struct SnapshotSet {
  cobble::ShardSnapshot left;
  cobble::ShardSnapshot right;
};

SnapshotSet TakeSnapshots(cobble::Db& left, cobble::Db& right) {
  return {left.TakeSnapshot(), right.TakeSnapshot()};
}

cobble::GlobalSnapshot VerifyLightweightMetadata(
    const std::string& config, const std::filesystem::path& config_path,
    const std::filesystem::path& db_root, const cobble::Db& left,
    const cobble::ShardSnapshot& shard, const cobble::GlobalSnapshot& global) {
  const auto global_path =
      db_root / "snapshot" / ("SNAPSHOT-" + std::to_string(global.id));
  const auto data_dir = db_root / left.Id() / "data";
  COBBLE_CHECK(std::filesystem::is_directory(data_dir));
  cobble_test::ScopedRename unavailable(data_dir,
                                        data_dir.string() + ".hidden");
  const auto loaded_shard =
      cobble::LoadShardSnapshotMetadata(config, left.Id(), shard.manifest_path);
  const auto loaded_shard_file = cobble::LoadShardSnapshotMetadataFile(
      config_path.string(), left.Id(), shard.manifest_path);
  COBBLE_CHECK(loaded_shard.has_schema_metadata);
  COBBLE_CHECK(loaded_shard.schema_id == shard.schema_id);
  COBBLE_CHECK(loaded_shard.schema_column_families.size() ==
               shard.schema_column_families.size());
  COBBLE_CHECK(loaded_shard_file.snapshot_id == shard.snapshot_id);
  const auto rebound_shard =
      cobble::ShardSnapshot::FromJson(loaded_shard.ToJson());
  ExpectError(cobble::ErrorCode::kInput,
              [] { (void)cobble::ShardSnapshot::FromJson("{"); });
  COBBLE_CHECK(rebound_shard.has_schema_metadata);
  COBBLE_CHECK(rebound_shard.schema_id == loaded_shard.schema_id);
  COBBLE_CHECK(rebound_shard.schema_column_families.size() ==
               loaded_shard.schema_column_families.size());
  auto metadata_cases = loaded_shard;
  COBBLE_CHECK(!metadata_cases.schema_column_families.empty());
  metadata_cases.data_size_bytes = std::numeric_limits<std::uint64_t>::max();
  for (const auto metadata : {std::string{}, std::string("null"),
                              std::string(R"({"nested":[null,{"key":7}]})")}) {
    metadata_cases.schema_column_families[0].metadata_json = metadata;
    const auto rebound =
        cobble::ShardSnapshot::FromJson(metadata_cases.ToJson());
    COBBLE_CHECK(rebound.data_size_bytes == metadata_cases.data_size_bytes);
    COBBLE_CHECK(rebound.schema_column_families[0].metadata_json == metadata);
  }
  const auto loaded =
      cobble::LoadGlobalSnapshotMetadata(config, FileUrl(global_path));
  const auto loaded_file = cobble::LoadGlobalSnapshotMetadataFile(
      config_path.string(), FileUrl(global_path));
  COBBLE_CHECK(loaded.id == global.id && loaded_file.id == global.id);
  COBBLE_CHECK(loaded.shards.size() == 2);
  COBBLE_CHECK(!loaded.shards.front().has_schema_metadata);
  const auto rebound_reference =
      cobble::ShardSnapshot::FromJson(loaded.shards.front().ToJson());
  COBBLE_CHECK(!rebound_reference.has_schema_metadata);
  COBBLE_CHECK(rebound_reference.schema_column_families.empty());
  auto exact_ids = loaded;
  exact_ids.id = std::numeric_limits<std::uint64_t>::max();
  ExpectError(cobble::ErrorCode::kInput,
              [] { (void)cobble::GlobalSnapshot::FromJson("{"); });
  COBBLE_CHECK(cobble::GlobalSnapshot::FromJson(exact_ids.ToJson()).id ==
               exact_ids.id);
  unavailable.Restore();
  return cobble::GlobalSnapshot::FromJson(loaded.ToJson());
}

void VerifyCoverageValidation(const cobble::DbCoordinator& coordinator,
                              const SnapshotSet& snapshots) {
  const std::array valid = {snapshots.left, snapshots.right};
  ExpectError(cobble::ErrorCode::kInput, [&] {
    (void)coordinator.MaterializeGlobalSnapshot(0, 1, valid);
  });
  const std::vector<cobble::ShardSnapshot> empty;
  ExpectError(cobble::ErrorCode::kInput, [&] {
    (void)coordinator.MaterializeGlobalSnapshot(4, 1, empty);
  });

  auto gap = valid;
  gap[1].ranges = {{3, 3}};
  ExpectError(cobble::ErrorCode::kInput,
              [&] { (void)coordinator.MaterializeGlobalSnapshot(4, 1, gap); });

  auto overlap = valid;
  overlap[1].ranges = {{1, 3}};
  ExpectError(cobble::ErrorCode::kInput, [&] {
    (void)coordinator.MaterializeGlobalSnapshot(4, 1, overlap);
  });

  auto outside = valid;
  outside[1].ranges = {{2, 4}};
  ExpectError(cobble::ErrorCode::kInput, [&] {
    (void)coordinator.MaterializeGlobalSnapshot(4, 1, outside);
  });
}

void VerifyReadOnly(const std::string& config,
                    const std::filesystem::path& config_path,
                    const cobble::Db& source,
                    const cobble::ShardSnapshot& snapshot) {
  const auto direct =
      cobble::ReadOnlyDb::OpenFromManifest(config, snapshot.manifest_path);
  const auto explicit_id = cobble::ReadOnlyDb::OpenFromManifest(
      config, snapshot.manifest_path, source.Id());
  COBBLE_CHECK(direct.Id() == source.Id());
  COBBLE_CHECK(String(direct.Get(0, Bytes("version")).Column(0)) == "old-left");
  COBBLE_CHECK(Collect(direct.Scan(0)).size() == 3);
  COBBLE_CHECK(String(explicit_id.Get(0, Bytes("version")).Column(0)) ==
               "old-left");

  auto mismatched = snapshot;
  ++mismatched.snapshot_id;
  ExpectError(cobble::ErrorCode::kInvalidState,
              [&] { (void)cobble::ReadOnlyDb::Open(config, mismatched); });

  auto db = cobble::ReadOnlyDb::OpenFile(config_path.string(),
                                         snapshot.snapshot_id, source.Id());
  COBBLE_CHECK(db.Id() == source.Id());
  COBBLE_CHECK(String(db.Get(0, Bytes("version")).Column(0)) == "old-left");

  cobble::ReadOptions one;
  one.columns = {0};
  std::array<cobble::Byte, 2> small{};
  const auto needed = db.GetColumnInto(0, Bytes("version"), small, one);
  COBBLE_CHECK(needed.status == cobble::BufferStatus::kBufferTooSmall);
  std::vector<cobble::Byte> output(needed.bytes_required);
  const auto copied = db.GetColumnInto(0, Bytes("version"), output, one);
  COBBLE_CHECK(copied.status == cobble::BufferStatus::kOk);
  COBBLE_CHECK(String(output) == "old-left");

  const std::array keys = {
      cobble::MultiGetKey{0, Bytes("version")},
      cobble::MultiGetKey{1, Bytes("b")},
      cobble::MultiGetKey{0, Bytes("version")},
      cobble::MultiGetKey{1, Bytes("missing")},
  };
  const auto rows = db.MultiGet(keys);
  COBBLE_CHECK(rows.RowCount() == keys.size());
  COBBLE_CHECK(String(rows.Column(0, 0)) == "old-left");
  COBBLE_CHECK(String(rows.Column(1, 0)) == "left-1-b");
  COBBLE_CHECK(String(rows.Column(2, 0)) == "old-left");
  COBBLE_CHECK(!rows.Found(3));

  auto scan = db.Scan(1, std::nullopt, std::nullopt);
  std::array<cobble::Byte, 1> tiny{};
  const auto pending = scan.NextBatchInto(8, tiny);
  COBBLE_CHECK(pending.status == cobble::BufferStatus::kBufferTooSmall);
  std::vector<cobble::Byte> encoded(pending.bytes_required);
  const auto encoded_result = scan.NextBatchInto(8, encoded);
  COBBLE_CHECK(encoded_result.status == cobble::BufferStatus::kOk);
  COBBLE_CHECK(encoded_result.row_count == 2);

  COBBLE_CHECK(db.CurrentSchema().column_families.size() == 1);
  const auto metrics = db.Metrics();
  COBBLE_CHECK(std::any_of(
      metrics.begin(), metrics.end(),
      [](const cobble::MetricSample& sample) { return !sample.name.empty(); }));

  auto surviving = [&] {
    auto temporary = [&] {
      auto reference = snapshot;
      return cobble::ReadOnlyDb::Open(config, reference);
    }();
    COBBLE_CHECK(temporary.Id() == source.Id());
    std::string start = "b";
    return temporary.Scan(0, Bytes(start), std::nullopt);
  }();
  COBBLE_CHECK((Collect(std::move(surviving)) ==
                std::vector<std::pair<cobble::BucketId, std::string>>{
                    {0, "b"}, {0, "version"}}));
}

void VerifyPlanAndSplit(const std::string& config,
                        const std::filesystem::path& config_path,
                        const cobble::GlobalSnapshot& global) {
  const std::array<cobble::Byte, 2> binary_start = {0x80, 0x00};
  const std::array<cobble::Byte, 2> binary_end = {0xFF, 0x7F};
  auto binary_plan = cobble::ScanPlan::FromGlobalSnapshot(global);
  binary_plan.WithStart(binary_start).WithEnd(binary_end);
  ExpectError(cobble::ErrorCode::kInput,
              [] { (void)cobble::ScanPlan::FromJson("{"); });
  const auto binary_splits =
      cobble::ScanPlan::FromJson(binary_plan.ToJson()).Splits();
  COBBLE_CHECK(binary_splits.size() == 2);
  COBBLE_CHECK(
      *binary_splits[0].start_inclusive ==
      std::vector<cobble::Byte>(binary_start.begin(), binary_start.end()));
  COBBLE_CHECK(*binary_splits[0].end_exclusive ==
               std::vector<cobble::Byte>(binary_end.begin(), binary_end.end()));
  const auto unbounded = cobble::ScanPlan::FromJson(
      cobble::ScanPlan::FromGlobalSnapshot(global).ToJson());
  COBBLE_CHECK(!unbounded.Splits()[0].start_inclusive);
  COBBLE_CHECK(!unbounded.Splits()[0].end_exclusive);
  auto empty_start = cobble::ScanPlan::FromGlobalSnapshot(global);
  empty_start.WithStart(Bytes(""));
  COBBLE_CHECK(cobble::ScanPlan::FromJson(empty_start.ToJson())
                   .Splits()[0]
                   .start_inclusive == std::vector<cobble::Byte>{});

  auto plan = cobble::ScanPlan::FromGlobalSnapshot(global);
  plan.WithStart(Bytes("a")).WithEnd(Bytes("z"));
  auto splits = plan.Splits();
  COBBLE_CHECK(splits.size() == 2);

  auto encoded = splits[0];
  encoded.start_inclusive = std::vector<cobble::Byte>{0xFC, 0x01};
  encoded.end_exclusive = std::vector<cobble::Byte>{0xFE, 0x02};
  encoded.start_after_exclusive = cobble::ScanSplitBoundary{0, {0xFF, 0x05}};
  encoded.end_at_inclusive = cobble::ScanSplitBoundary{1, {0xF8, 0x07}};
  const auto encoded_json = encoded.ToJson();
  const auto rebound = cobble::ScanSplit::FromJson(encoded_json);
  COBBLE_CHECK(rebound.start_inclusive == encoded.start_inclusive);
  COBBLE_CHECK(rebound.end_exclusive == encoded.end_exclusive);
  COBBLE_CHECK(rebound.start_after_exclusive->key ==
               encoded.start_after_exclusive->key);
  COBBLE_CHECK(rebound.end_at_inclusive->key == encoded.end_at_inclusive->key);

  auto malformed_json = encoded_json;
  const auto start_bucket = malformed_json.find("\"start_bucket\":0");
  COBBLE_CHECK(start_bucket != std::string::npos);
  malformed_json.replace(start_bucket,
                         std::string_view("\"start_bucket\":0").size(),
                         "\"start_bucket\":null");
  ExpectError(cobble::ErrorCode::kInput,
              [&] { (void)cobble::ScanSplit::FromJson(malformed_json); });

  const auto all = Collect(splits[0].OpenScanner(config));
  COBBLE_CHECK(
      (all == std::vector<std::pair<cobble::BucketId, std::string>>{
                  {0, "a"}, {0, "b"}, {0, "version"}, {1, "a"}, {1, "b"}}));

  const auto partition = splits[0].SplitAfter(0, Bytes("a"));
  auto before = Collect(partition.before.OpenScannerFile(config_path.string()));
  auto after = Collect(partition.after.OpenScannerFile(config_path.string()));
  before.insert(before.end(), after.begin(), after.end());
  COBBLE_CHECK(before == all);

  auto multi_range = splits[0];
  multi_range.shard.ranges = {{0, 0}, {1, 1}};
  ExpectError(cobble::ErrorCode::kInput,
              [&] { (void)multi_range.SplitAfter(0, Bytes("a")); });

  cobble::ScanOptions unsupported;
  unsupported.stop_at_block_boundary = true;
  ExpectError(cobble::ErrorCode::kInput,
              [&] { (void)splits[0].OpenScanner(config, unsupported); });

  auto caller_buffer = splits[1].OpenScanner(config);
  std::array<cobble::Byte, 1> tiny{};
  const auto pending = caller_buffer.NextBatchInto(10, tiny);
  COBBLE_CHECK(pending.status == cobble::BufferStatus::kBufferTooSmall);
  std::vector<cobble::Byte> output(pending.bytes_required);
  const auto copied = caller_buffer.NextBatchInto(10, output);
  COBBLE_CHECK(copied.status == cobble::BufferStatus::kOk);
  COBBLE_CHECK(copied.row_count == 5);
}

void VerifyReaders(const std::string& config,
                   const std::filesystem::path& config_path,
                   cobble::DbCoordinator& coordinator, cobble::Db& left,
                   cobble::Db& right, const cobble::GlobalSnapshot& first,
                   const cobble::GlobalSnapshot& loaded) {
  auto pinned = cobble::Reader::OpenFile(config_path.string(), first.id);
  auto current = cobble::Reader::OpenCurrent(config);
  const auto global_path = config_path.parent_path() / "database" / "snapshot" /
                           ("SNAPSHOT-" + std::to_string(first.id));
  auto wrong_size_config = config;
  const auto bucket_count = wrong_size_config.find("\"total_buckets\":4");
  COBBLE_CHECK(bucket_count != std::string::npos);
  wrong_size_config.replace(bucket_count, sizeof("\"total_buckets\":4") - 1,
                            "\"total_buckets\":1");
  cobble_test::ScopedRename unavailable(global_path,
                                        global_path.string() + ".hidden");
  auto from_object = cobble::Reader::Open(wrong_size_config, loaded);
  auto from_object_file =
      cobble::Reader::OpenFile(config_path.string(), loaded);
  COBBLE_CHECK(from_object.CurrentGlobalSnapshot().id == first.id);
  COBBLE_CHECK(from_object.ConfiguredSnapshotId() == first.id);
  COBBLE_CHECK(String(from_object.Get(2, Bytes("version")).Column(0)) ==
               "old-right");
  COBBLE_CHECK(String(from_object_file.Get(0, Bytes("version")).Column(0)) ==
               "old-left");
  unavailable.Restore();
  COBBLE_CHECK(pinned.Mode() == cobble::ReaderMode::kSnapshot);
  COBBLE_CHECK(pinned.ConfiguredSnapshotId() == first.id);
  COBBLE_CHECK(current.Mode() == cobble::ReaderMode::kCurrent);
  COBBLE_CHECK(!current.ConfiguredSnapshotId().has_value());
  COBBLE_CHECK(current.CurrentGlobalSnapshot().id == first.id);
  COBBLE_CHECK(!current.ListGlobalSnapshots().empty());

  const std::array keys = {
      cobble::MultiGetKey{0, Bytes("version")},
      cobble::MultiGetKey{2, Bytes("version")},
      cobble::MultiGetKey{0, Bytes("version")},
      cobble::MultiGetKey{3, Bytes("missing")},
  };
  const auto rows = current.MultiGet(keys);
  COBBLE_CHECK(String(rows.Column(0, 0)) == "old-left");
  COBBLE_CHECK(String(rows.Column(1, 0)) == "old-right");
  COBBLE_CHECK(String(rows.Column(2, 0)) == "old-left");
  COBBLE_CHECK(!rows.Found(3));

  cobble::ReadOptions one;
  one.columns = {0};
  std::array<cobble::Byte, 2> small{};
  const auto needed = current.GetColumnInto(2, Bytes("version"), small, one);
  COBBLE_CHECK(needed.status == cobble::BufferStatus::kBufferTooSmall);
  std::vector<cobble::Byte> output(needed.bytes_required);
  COBBLE_CHECK(current.GetColumnInto(2, Bytes("version"), output, one).status ==
               cobble::BufferStatus::kOk);
  COBBLE_CHECK(String(output) == "old-right");

  auto surviving = [&] {
    auto temporary = cobble::Reader::Open(config, first.id);
    std::string end = "b";
    return temporary.Scan(0, std::nullopt, Bytes(end));
  }();
  using ScannedKeys = std::vector<std::pair<cobble::BucketId, std::string>>;
  COBBLE_CHECK((Collect(std::move(surviving)) == ScannedKeys{{0, "a"}}));
  COBBLE_CHECK((Collect(pinned.Scan(0)) ==
                ScannedKeys{{0, "a"}, {0, "b"}, {0, "version"}}));
  COBBLE_CHECK((Collect(pinned.Scan(0, Bytes("b"))) ==
                ScannedKeys{{0, "b"}, {0, "version"}}));
  COBBLE_CHECK(Collect(pinned.Scan(0, std::nullopt, Bytes(""))).empty());
  ExpectError(cobble::ErrorCode::kInput,
              [&] { (void)pinned.Scan(0, Bytes("b"), Bytes("a")); });

  left.Put(0, Bytes("version"), 0, Bytes("new-left"));
  right.Put(2, Bytes("version"), 0, Bytes("new-right"));
  const auto snapshots = TakeSnapshots(left, right);
  const std::array shards = {snapshots.left, snapshots.right};
  const auto second =
      coordinator.MaterializeGlobalSnapshot(4, first.id + 1, shards);

  ExpectError(cobble::ErrorCode::kInvalidState, [&] { pinned.Refresh(); });
  COBBLE_CHECK(String(pinned.Get(0, Bytes("version")).Column(0)) == "old-left");
  COBBLE_CHECK(String(from_object.Get(0, Bytes("version")).Column(0)) ==
               "old-left");
  current.Refresh();
  COBBLE_CHECK(current.CurrentGlobalSnapshot().id == second.id);
  COBBLE_CHECK(String(current.Get(0, Bytes("version")).Column(0)) ==
               "new-left");
  COBBLE_CHECK(String(current.Get(2, Bytes("version")).Column(0)) ==
               "new-right");
}

}  // namespace

int main() {
  try {
    cobble_test::TempDirectory directory("cobble-cpp-read-surface");
    VerifyRawBatchApis(directory.path());
    const auto db_root = directory.path() / "database";
    const auto config = Config(db_root);
    COBBLE_CHECK(!cobble::HasCurrentGlobalSnapshot(config));
    COBBLE_CHECK(!std::filesystem::exists(db_root));
    const auto config_path = directory.path() / "config.json";
    WriteFile(config_path, config);

    const std::array left_range = {cobble::BucketRange{0, 1}};
    const std::array right_range = {cobble::BucketRange{2, 3}};
    auto left = cobble::Db::Open(config, left_range);
    auto right = cobble::Db::Open(config, right_range);
    left.Put(0, Bytes("a"), 0, Bytes("left-0-a"));
    left.Put(0, Bytes("b"), 0, Bytes("left-0-b"));
    left.Put(0, Bytes("version"), 0, Bytes("old-left"));
    left.Put(1, Bytes("a"), 0, Bytes("left-1-a"));
    left.Put(1, Bytes("b"), 0, Bytes("left-1-b"));
    right.Put(2, Bytes("a"), 0, Bytes("right-2-a"));
    right.Put(2, Bytes("b"), 0, Bytes("right-2-b"));
    right.Put(2, Bytes("version"), 0, Bytes("old-right"));
    right.Put(3, Bytes("a"), 0, Bytes("right-3-a"));
    right.Put(3, Bytes("b"), 0, Bytes("right-3-b"));

    const auto snapshots = TakeSnapshots(left, right);
    const std::array shards = {snapshots.left, snapshots.right};
    auto incomplete = shards;
    incomplete[1].ranges = {{3, 3}};
    ExpectError(cobble::ErrorCode::kInput,
                [&] { (void)cobble::BuildGlobalSnapshot(4, 12, incomplete); });
    ExpectError(cobble::ErrorCode::kInput,
                [&] { (void)cobble::BuildGlobalSnapshot(4, 12, {}); });
    auto independent = [&] {
      const auto manifest = cobble::BuildGlobalSnapshot(4, 12, shards);
      COBBLE_CHECK(manifest.id == 12);
      return cobble::Reader::Open(config, manifest);
    }();
    COBBLE_CHECK(!cobble::HasCurrentGlobalSnapshot(config));
    COBBLE_CHECK(String(independent.Get(2, Bytes("version")).Column(0)) ==
                 "old-right");

    auto coordinator = cobble::DbCoordinator::OpenFile(config_path.string());
    VerifyCoverageValidation(coordinator, snapshots);
    const auto first = coordinator.MaterializeGlobalSnapshot(4, 100, shards);
    COBBLE_CHECK(cobble::HasCurrentGlobalSnapshot(config));
    COBBLE_CHECK(coordinator.GetGlobalSnapshot(first.id).id == first.id);
    COBBLE_CHECK(coordinator.LoadCurrentGlobalSnapshot()->id == first.id);
    COBBLE_CHECK(coordinator.RetainSnapshot(first.id));

    const auto loaded = VerifyLightweightMetadata(config, config_path,
                                                  directory.path() / "database",
                                                  left, snapshots.left, first);

    VerifyReadOnly(config, config_path, left, snapshots.left);
    VerifyPlanAndSplit(config, config_path, loaded);
    VerifyReaders(config, config_path, coordinator, left, right, first, loaded);

    COBBLE_CHECK(coordinator.ExpireSnapshot(first.id));
    COBBLE_CHECK(coordinator.ListGlobalSnapshots().size() == 1);
    left.Close();
    right.Close();
    std::cout
        << "verified C++ Reader, ReadOnlyDb, coordinator, and scan splits\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "read surface capability test failed: " << error.what()
              << '\n';
    return 1;
  }
}
