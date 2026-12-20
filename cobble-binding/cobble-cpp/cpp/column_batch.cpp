#include <cobble/db.hpp>

#include <vector>

#include "detail/convert.hpp"
#include "detail/error.hpp"
#include "detail/impl.hpp"
#include "detail/options.hpp"

namespace cobble {
namespace {

ffi::NativeColumnEntry ToNativeEntry(const ColumnEntry& entry) {
  return {detail::RustBytes(entry.key), detail::RustBytes(entry.value)};
}

ffi::NativeColumnEntry ToNativeEntry(BytesView key) {
  return {detail::RustBytes(key), detail::RustBytes(BytesView{})};
}

template <typename NativeDb, typename Entry, typename Call>
void CallColumnBatch(const NativeDb& db, BucketId bucket, ColumnIndex column,
                     std::span<const Entry> entries,
                     ffi::NativeColumnBatchOperation operation,
                     const WriteOptions& options, Call call) {
  std::vector<ffi::NativeColumnEntry> native_entries;
  native_entries.reserve(entries.size());
  for (const auto& entry : entries) {
    native_entries.push_back(ToNativeEntry(entry));
  }
  const auto native_options = detail::ToNative(options);
  detail::Translate([&] {
    call(db, bucket, column,
         rust::Slice<const ffi::NativeColumnEntry>(native_entries.data(),
                                                   native_entries.size()),
         operation, native_options);
  });
}

}  // namespace

void Database::PutColumnBatch(BucketId bucket, ColumnIndex column,
                              std::span<const ColumnEntry> entries,
                              const WriteOptions& options) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "Database has been moved from");
  }
  CallColumnBatch(*impl_->native, bucket, column, entries,
                  ffi::NativeColumnBatchOperation::Put, options,
                  ffi::native_database_column_batch);
}

void Database::MergeColumnBatch(BucketId bucket, ColumnIndex column,
                                std::span<const ColumnEntry> entries,
                                const WriteOptions& options) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "Database has been moved from");
  }
  CallColumnBatch(*impl_->native, bucket, column, entries,
                  ffi::NativeColumnBatchOperation::Merge, options,
                  ffi::native_database_column_batch);
}

void Database::DeleteColumnBatch(BucketId bucket, ColumnIndex column,
                                 std::span<const BytesView> keys,
                                 const WriteOptions& options) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "Database has been moved from");
  }
  CallColumnBatch(*impl_->native, bucket, column, keys,
                  ffi::NativeColumnBatchOperation::Delete, options,
                  ffi::native_database_column_batch);
}

void Db::PutColumnBatch(BucketId bucket, ColumnIndex column,
                        std::span<const ColumnEntry> entries,
                        const WriteOptions& options) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "Db has been moved from");
  }
  CallColumnBatch(*impl_->native, bucket, column, entries,
                  ffi::NativeColumnBatchOperation::Put, options,
                  ffi::native_sharded_database_column_batch);
}

void Db::MergeColumnBatch(BucketId bucket, ColumnIndex column,
                          std::span<const ColumnEntry> entries,
                          const WriteOptions& options) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "Db has been moved from");
  }
  CallColumnBatch(*impl_->native, bucket, column, entries,
                  ffi::NativeColumnBatchOperation::Merge, options,
                  ffi::native_sharded_database_column_batch);
}

void Db::DeleteColumnBatch(BucketId bucket, ColumnIndex column,
                           std::span<const BytesView> keys,
                           const WriteOptions& options) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "Db has been moved from");
  }
  CallColumnBatch(*impl_->native, bucket, column, keys,
                  ffi::NativeColumnBatchOperation::Delete, options,
                  ffi::native_sharded_database_column_batch);
}

}  // namespace cobble
