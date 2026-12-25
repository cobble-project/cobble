#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <cobble/database.hpp>
#include <cobble/rescale.hpp>

namespace cobble {

// Sharded raw bucket/key/column database. Unlike Database/SingleDb, callers may
// open explicit bucket ranges and change topology at runtime.
class COBBLE_CPP_API Db final {
 public:
  [[nodiscard]] static Db Open(std::string_view config_json);
  [[nodiscard]] static Db Open(std::string_view config_json,
                               std::span<const BucketRange> ranges);
  [[nodiscard]] static Db OpenFile(std::string_view config_path);
  [[nodiscard]] static Db OpenFile(std::string_view config_path,
                                   std::span<const BucketRange> ranges);

  [[nodiscard]] static Db RestoreNew(
      std::string_view config_json, SnapshotId source_snapshot,
      std::string_view source_db_id,
      std::optional<std::span<const BucketRange>> ranges,
      ImportStorageMode storage_mode);
  [[nodiscard]] static Db RestoreNewFile(
      std::string_view config_path, SnapshotId source_snapshot,
      std::string_view source_db_id,
      std::optional<std::span<const BucketRange>> ranges,
      ImportStorageMode storage_mode);
  [[nodiscard]] static Db RestoreNewFromManifest(
      std::string_view config_json, std::string_view manifest_path,
      std::optional<std::span<const BucketRange>> ranges,
      ImportStorageMode storage_mode);
  [[nodiscard]] static Db RestoreNewFromManifestFile(
      std::string_view config_path, std::string_view manifest_path,
      std::optional<std::span<const BucketRange>> ranges,
      ImportStorageMode storage_mode);
  // Resume selects the latest snapshot and replays its durable WAL tail by
  // default.
  [[nodiscard]] static Db Resume(
      std::string_view config_json, std::string_view existing_db_id,
      RecoveryMode mode = RecoveryMode::kLatestWithWal);
  [[nodiscard]] static Db ResumeFile(
      std::string_view config_path, std::string_view existing_db_id,
      RecoveryMode mode = RecoveryMode::kLatestWithWal);
  // ResumeFromSnapshot selects the exact snapshot boundary by default.
  [[nodiscard]] static Db ResumeFromSnapshot(
      std::string_view config_json, SnapshotId snapshot,
      std::string_view existing_db_id,
      RecoveryMode mode = RecoveryMode::kSnapshotOnly);
  [[nodiscard]] static Db ResumeFromSnapshotFile(
      std::string_view config_path, SnapshotId snapshot,
      std::string_view existing_db_id,
      RecoveryMode mode = RecoveryMode::kSnapshotOnly);

  Db(Db&&) noexcept;
  Db& operator=(Db&&) noexcept;
  ~Db();

  Db(const Db&) = delete;
  Db& operator=(const Db&) = delete;

  [[nodiscard]] std::string Id() const;

  void Put(BucketId bucket, BytesView key, ColumnIndex column, BytesView value,
           const WriteOptions& options = {}) const;
  void Delete(BucketId bucket, BytesView key, ColumnIndex column,
              const WriteOptions& options = {}) const;
  void Merge(BucketId bucket, BytesView key, ColumnIndex column,
             BytesView value, const WriteOptions& options = {}) const;
  // Entries are borrowed for the call and applied in order, not atomically.
  // If an operation fails, an applied prefix may remain.
  void PutColumnBatch(BucketId bucket, ColumnIndex column,
                      std::span<const ColumnEntry> entries,
                      const WriteOptions& options = {}) const;
  void MergeColumnBatch(BucketId bucket, ColumnIndex column,
                        std::span<const ColumnEntry> entries,
                        const WriteOptions& options = {}) const;
  void DeleteColumnBatch(BucketId bucket, ColumnIndex column,
                         std::span<const BytesView> keys,
                         const WriteOptions& options = {}) const;
  void Write(WriteBatch batch, bool await_durable = true) const;

  [[nodiscard]] OwnedRow Get(BucketId bucket, BytesView key,
                             const ReadOptions& options = {}) const;
  [[nodiscard]] BufferResult GetColumnInto(BucketId bucket, BytesView key,
                                           MutableBytesView output,
                                           const ReadOptions& options) const;
  [[nodiscard]] OwnedMultiGetResult MultiGet(
      std::span<const MultiGetKey> keys, const ReadOptions& options = {}) const;
  // Writes a CBRB batch. Output must not overlap the supplied key bytes.
  [[nodiscard]] BufferResult MultiGetInto(
      std::span<const MultiGetKey> keys, MutableBytesView output,
      const ReadOptions& options = {}) const;
  [[nodiscard]] ScanCursor Scan(BucketId bucket,
                                std::optional<BytesView> start_inclusive,
                                std::optional<BytesView> end_exclusive,
                                const ScanOptions& options = {}) const;

  [[nodiscard]] Schema CurrentSchema() const;
  [[nodiscard]] SchemaBuilder UpdateSchema() const;
  [[nodiscard]] std::vector<MetricSample> Metrics() const;
  void SetTime(std::uint32_t unix_seconds) const;
  [[nodiscard]] std::uint32_t NowSeconds() const;
  void SwitchMemtableType(MemtableType type, bool flush_current) const;
  // Pause reads and writes and release scans and schema builders first.
  // Shrinking the memtable budget reclaims buffers asynchronously.
  void ReconfigureMemory(std::uint64_t block_cache_size_bytes,
                         std::size_t memtable_buffer_count) const;
  [[nodiscard]] MemoryUsage GetMemoryUsage() const;
  [[nodiscard]] std::size_t LoadReadonlyFilesToPrimary() const;

  [[nodiscard]] SnapshotId Snapshot() const;
  [[nodiscard]] PendingShardSnapshot StartSnapshot() const;
  [[nodiscard]] ShardSnapshot TakeSnapshot() const;
  // One VolumeDescriptor, not Config; e.g.
  // {"base_dir":"file:///export","kinds":["snapshot"]}.
  [[nodiscard]] ExportSnapshotHandle ExportSnapshot(
      SnapshotId snapshot, std::string_view destination_json) const;
  // Capture current state as a new standalone full snapshot. Same destination
  // VolumeDescriptor JSON as ExportSnapshot.
  [[nodiscard]] ExportSnapshotHandle SnapshotTo(
      std::string_view destination_json) const;
  [[nodiscard]] bool CancelSnapshot(SnapshotId snapshot) const;
  [[nodiscard]] ShardSnapshot GetShardSnapshot(SnapshotId snapshot) const;
  [[nodiscard]] bool RetainSnapshot(SnapshotId snapshot) const;
  [[nodiscard]] bool ExpireSnapshot(SnapshotId snapshot) const;

  // Controlled restart on this handle. This requires exclusive native owner
  // access: release all scan cursors and schema builders first. Cross-process
  // snapshot metadata mutation must also be externally serialized.
  void SwitchToSnapshot(SnapshotId snapshot);

  [[nodiscard]] SnapshotId ExpandBucket(
      std::string_view source_db_id,
      std::optional<SnapshotId> source_snapshot = std::nullopt,
      std::optional<std::span<const BucketRange>> ranges = std::nullopt,
      ImportStorageMode storage_mode = ImportStorageMode::kAdoptAsync,
      RescaleOptions options = {}) const;
  // Imports the exact source manifest, including from a different metadata
  // root. The source root must be configured (READONLY is allowed).
  [[nodiscard]] SnapshotId ExpandBucketFromManifest(
      std::string_view source_db_id, std::string_view source_manifest_path,
      std::optional<std::span<const BucketRange>> ranges = std::nullopt,
      ImportStorageMode storage_mode = ImportStorageMode::kAdoptAsync,
      RescaleOptions options = {}) const;
  void WaitForImportAdoption(std::chrono::milliseconds timeout) const;
  [[nodiscard]] SnapshotId ShrinkBucket(
      std::span<const BucketRange> ranges) const;
  // Returns the pre-shrink snapshot ID, or nullopt if snapshot_before is false.
  [[nodiscard]] std::optional<SnapshotId> ShrinkBucket(
      std::span<const BucketRange> ranges, RescaleOptions options) const;

  void Close() const;

 private:
  struct Impl;
  explicit Db(std::unique_ptr<Impl>) noexcept;
  std::unique_ptr<Impl> impl_;
};

}  // namespace cobble
