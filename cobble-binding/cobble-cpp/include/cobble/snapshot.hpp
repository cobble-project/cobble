#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <cobble/types.hpp>

namespace cobble {

namespace structured {
class Db;
}

struct BucketRange {
  BucketId start_inclusive;
  BucketId end_inclusive;
};

struct ColumnFamilyId {
  std::string name;
  std::uint8_t id;
};

struct SnapshotColumnFamily {
  std::string name;
  std::uint8_t id;
  std::size_t num_columns;
  bool value_has_ttl;
  std::string metadata_json;
};

struct COBBLE_CPP_API ShardSnapshot {
  std::vector<BucketRange> ranges;
  std::vector<ColumnFamilyId> column_families;
  std::string db_id;
  SnapshotId snapshot_id;
  std::string manifest_path;
  std::uint32_t timestamp_seconds;
  std::uint64_t data_size_bytes;
  std::uint64_t incremental_data_size_bytes;
  // Full DB reports include schema metadata; global-manifest references do not.
  bool has_schema_metadata = false;
  std::uint64_t schema_id = 0;
  std::vector<SnapshotColumnFamily> schema_column_families;

  [[nodiscard]] std::string ToJson() const;
  [[nodiscard]] static ShardSnapshot FromJson(std::string_view json);
};

struct COBBLE_CPP_API GlobalSnapshot {
  std::uint32_t version;
  SnapshotId id;
  std::uint32_t total_buckets;
  std::vector<ColumnFamilyId> column_families;
  std::vector<ShardSnapshot> shards;
  std::uint32_t watermark_seconds;

  [[nodiscard]] std::string ToJson() const;
  [[nodiscard]] static GlobalSnapshot FromJson(std::string_view json);
};

struct SnapshotCleanupOptions {
  // Select IDs at or below the requested ID (global IDs for global cleanup).
  bool include_older_snapshots = false;
};

struct PreservedSnapshot {
  // Empty optional denotes a global snapshot.
  std::optional<std::string> db_id;
  SnapshotId snapshot_id;
  std::string manifest_path;
  std::vector<std::string> reasons;
};

struct SnapshotCleanupResult {
  // Data, schema, and active-memtable files, excluding manifests and CURRENT.
  std::size_t deleted_files;
  std::size_t deleted_shard_snapshots;
  std::size_t deleted_global_snapshots;
  std::vector<PreservedSnapshot> preserved_snapshots;
};

// Offline maintenance: no readers, writers, compactors, or snapshot publication
// may overlap. Descriptors use the same JSON format as ExportSnapshot; other
// volumes is a JSON array supplying routes and credentials ("[]" is allowed).
// The shard metadata base is the parent of db_id/snapshot, or an export's
// shards directory. Only this shard's snapshots are roots: account for global
// refs or use CleanupGlobalSnapshot instead. Export leases and incremental
// dependencies are always protected.
[[nodiscard]] COBBLE_CPP_API SnapshotCleanupResult CleanupShardSnapshot(
    std::string_view metadata_volume_json, std::string_view other_volumes_json,
    std::string_view db_id, SnapshotId snapshot_id,
    SnapshotCleanupOptions options = {});
// Global metadata base contains snapshot/SNAPSHOT-<global-id> (the export root,
// not its shards directory). The same offline restrictions apply. Older-ID
// selection compares global IDs, never shard IDs.
[[nodiscard]] COBBLE_CPP_API SnapshotCleanupResult CleanupGlobalSnapshot(
    std::string_view metadata_volume_json, std::string_view other_volumes_json,
    SnapshotId snapshot_id, SnapshotCleanupOptions options = {});

// Metadata-only reads: no DB, SST files, or coordinator are opened. Paths must
// be absolute and inside a configured metadata volume.
[[nodiscard]] COBBLE_CPP_API ShardSnapshot
LoadShardSnapshotMetadata(std::string_view config_json, std::string_view db_id,
                          std::string_view manifest_path);
[[nodiscard]] COBBLE_CPP_API ShardSnapshot LoadShardSnapshotMetadataFile(
    std::string_view config_path, std::string_view db_id,
    std::string_view manifest_path);
[[nodiscard]] COBBLE_CPP_API GlobalSnapshot LoadGlobalSnapshotMetadata(
    std::string_view config_json, std::string_view manifest_path);
[[nodiscard]] COBBLE_CPP_API GlobalSnapshot LoadGlobalSnapshotMetadataFile(
    std::string_view config_path, std::string_view manifest_path);

// Tests for the CURRENT pointer without opening a coordinator or reading it.
[[nodiscard]] COBBLE_CPP_API bool HasCurrentGlobalSnapshot(
    std::string_view config_json);
// Builds a fixed manifest without publishing it. The shard ranges must cover
// [0, total_buckets) exactly once, and each shard must include schema metadata.
[[nodiscard]] COBBLE_CPP_API GlobalSnapshot
BuildGlobalSnapshot(std::uint32_t total_buckets, SnapshotId snapshot,
                    std::span<const ShardSnapshot> shards);

class COBBLE_CPP_API PendingSnapshot final {
 public:
  PendingSnapshot(PendingSnapshot&&) noexcept;
  PendingSnapshot& operator=(PendingSnapshot&&) noexcept;
  ~PendingSnapshot();
  PendingSnapshot(const PendingSnapshot&) = delete;
  PendingSnapshot& operator=(const PendingSnapshot&) = delete;
  [[nodiscard]] SnapshotId Id() const noexcept;
  // Single-consumer blocking wait. Destruction does not cancel the snapshot.
  [[nodiscard]] GlobalSnapshot Wait();

 private:
  struct Impl;
  explicit PendingSnapshot(std::unique_ptr<Impl>) noexcept;
  std::unique_ptr<Impl> impl_;
  friend class Database;
};

class COBBLE_CPP_API ExportSnapshotHandle final {
 public:
  ExportSnapshotHandle(ExportSnapshotHandle&&) noexcept;
  ExportSnapshotHandle& operator=(ExportSnapshotHandle&&) noexcept;
  ~ExportSnapshotHandle();
  ExportSnapshotHandle(const ExportSnapshotHandle&) = delete;
  ExportSnapshotHandle& operator=(const ExportSnapshotHandle&) = delete;

  // Cached result; repeated and concurrent waits are supported. Destruction
  // does not cancel.
  [[nodiscard]] ShardSnapshot Wait() const;
  [[nodiscard]] bool Cancel() const;
  [[nodiscard]] bool IsFinished() const;

 private:
  struct Impl;
  explicit ExportSnapshotHandle(std::unique_ptr<Impl>) noexcept;
  std::unique_ptr<Impl> impl_;
  friend class Db;
  friend class structured::Db;
};

class COBBLE_CPP_API PendingShardSnapshot final {
 public:
  PendingShardSnapshot(PendingShardSnapshot&&) noexcept;
  PendingShardSnapshot& operator=(PendingShardSnapshot&&) noexcept;
  ~PendingShardSnapshot();

  PendingShardSnapshot(const PendingShardSnapshot&) = delete;
  PendingShardSnapshot& operator=(const PendingShardSnapshot&) = delete;

  [[nodiscard]] SnapshotId Id() const noexcept;
  // Single-consumer blocking wait. Destruction does not cancel the snapshot.
  [[nodiscard]] ShardSnapshot Wait();

 private:
  struct Impl;
  explicit PendingShardSnapshot(std::unique_ptr<Impl>) noexcept;
  std::unique_ptr<Impl> impl_;

  friend class Db;
};

}  // namespace cobble
