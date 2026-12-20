#include <cobble/database.hpp>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>
#include <vector>

#include "detail/convert.hpp"
#include "detail/error.hpp"
#include "detail/impl.hpp"
#include "detail/options.hpp"

namespace cobble {
namespace {

bool Overlaps(BytesView key, MutableBytesView output) noexcept {
  if (key.empty() || output.empty()) {
    return false;
  }
  const auto first = reinterpret_cast<std::uintptr_t>(key.data());
  const auto second = reinterpret_cast<std::uintptr_t>(output.data());
  return first <= second ? second - first < key.size()
                         : first - second < output.size();
}

template <typename Call>
auto CallMultiGet(std::span<const MultiGetKey> keys, const ReadOptions& options,
                  Call call, MutableBytesView output = {}) {
  std::vector<ffi::NativeMultiGetKey> descriptors;
  descriptors.reserve(keys.size());
  for (const auto& key : keys) {
    // Do not let the bridge form shared key references and an overlapping
    // exclusive output reference in Rust.
    if (Overlaps(key.key, output)) {
      throw Error(ErrorCode::kInput, "multi-get output overlaps a key");
    }
    descriptors.push_back({key.bucket, detail::RustBytes(key.key)});
  }
  const auto native_options = detail::ToNative(options);
  return detail::Translate([&] {
    return call(rust::Slice<const ffi::NativeMultiGetKey>(descriptors.data(),
                                                          descriptors.size()),
                native_options);
  });
}

template <typename NativeDb, typename Call>
BufferResult CallMultiGetInto(NativeDb& db, std::span<const MultiGetKey> keys,
                              MutableBytesView output,
                              const ReadOptions& options, Call call) {
  return detail::ToBufferResult(CallMultiGet(
      keys, options,
      [&](auto descriptors, const auto& native_options) {
        return call(db, descriptors, detail::RustBytes(output), native_options);
      },
      output));
}

}  // namespace

struct OwnedMultiGetResult::Impl {
  explicit Impl(rust::Box<ffi::NativeMultiGetResult> native_result)
      : native(std::move(native_result)) {}

  rust::Box<ffi::NativeMultiGetResult> native;
};

OwnedMultiGetResult::OwnedMultiGetResult(std::unique_ptr<Impl> impl) noexcept
    : impl_(std::move(impl)) {}
OwnedMultiGetResult::OwnedMultiGetResult(OwnedMultiGetResult&&) noexcept =
    default;
OwnedMultiGetResult& OwnedMultiGetResult::operator=(
    OwnedMultiGetResult&&) noexcept = default;
OwnedMultiGetResult::~OwnedMultiGetResult() = default;

std::size_t OwnedMultiGetResult::RowCount() const noexcept {
  if (!impl_) {
    return 0;
  }
  const auto count = ffi::native_multi_get_row_count(*impl_->native);
  return count > std::numeric_limits<std::size_t>::max()
             ? std::numeric_limits<std::size_t>::max()
             : static_cast<std::size_t>(count);
}

bool OwnedMultiGetResult::Found(std::size_t row) const {
  return impl_ && ffi::native_multi_get_found(*impl_->native, row);
}

std::size_t OwnedMultiGetResult::ColumnCount(std::size_t row) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState,
                "OwnedMultiGetResult has been moved from");
  }
  return detail::ToSize(detail::Translate([&] {
                          return ffi::native_multi_get_column_count(
                              *impl_->native, row);
                        }),
                        "multi-get column count");
}

bool OwnedMultiGetResult::HasColumn(std::size_t row, std::size_t column) const {
  return impl_ && ffi::native_multi_get_has_column(*impl_->native, row, column);
}

BytesView OwnedMultiGetResult::Column(std::size_t row,
                                      std::size_t column) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState,
                "OwnedMultiGetResult has been moved from");
  }
  return detail::Translate([&] {
    return detail::ToView(
        ffi::native_multi_get_column(*impl_->native, row, column));
  });
}

OwnedMultiGetResult Database::MultiGet(std::span<const MultiGetKey> keys,
                                       const ReadOptions& options) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "Database has been moved from");
  }
  auto native = CallMultiGet(keys, options,
                             [&](auto descriptors, const auto& native_options) {
                               return ffi::native_database_multi_get(
                                   *impl_->native, descriptors, native_options);
                             });
  return OwnedMultiGetResult(
      std::make_unique<OwnedMultiGetResult::Impl>(std::move(native)));
}

BufferResult Database::MultiGetInto(std::span<const MultiGetKey> keys,
                                    MutableBytesView output,
                                    const ReadOptions& options) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "Database has been moved from");
  }
  return CallMultiGetInto(*impl_->native, keys, output, options,
                          ffi::native_database_multi_get_into);
}

OwnedMultiGetResult Db::MultiGet(std::span<const MultiGetKey> keys,
                                 const ReadOptions& options) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "Db has been moved from");
  }
  auto native = CallMultiGet(keys, options,
                             [&](auto descriptors, const auto& native_options) {
                               return ffi::native_sharded_database_multi_get(
                                   *impl_->native, descriptors, native_options);
                             });
  return OwnedMultiGetResult(
      std::make_unique<OwnedMultiGetResult::Impl>(std::move(native)));
}

BufferResult Db::MultiGetInto(std::span<const MultiGetKey> keys,
                              MutableBytesView output,
                              const ReadOptions& options) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "Db has been moved from");
  }
  return CallMultiGetInto(*impl_->native, keys, output, options,
                          ffi::native_sharded_database_multi_get_into);
}

OwnedMultiGetResult ReadOnlyDb::MultiGet(std::span<const MultiGetKey> keys,
                                         const ReadOptions& options) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "ReadOnlyDb has been moved from");
  }
  auto native = CallMultiGet(keys, options,
                             [&](auto descriptors, const auto& native_options) {
                               return ffi::native_read_only_database_multi_get(
                                   *impl_->native, descriptors, native_options);
                             });
  return OwnedMultiGetResult(
      std::make_unique<OwnedMultiGetResult::Impl>(std::move(native)));
}

BufferResult ReadOnlyDb::MultiGetInto(std::span<const MultiGetKey> keys,
                                      MutableBytesView output,
                                      const ReadOptions& options) const {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "ReadOnlyDb has been moved from");
  }
  return CallMultiGetInto(*impl_->native, keys, output, options,
                          ffi::native_read_only_database_multi_get_into);
}

OwnedMultiGetResult Reader::MultiGet(std::span<const MultiGetKey> keys,
                                     const ReadOptions& options) {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "Reader has been moved from");
  }
  auto native = CallMultiGet(keys, options,
                             [&](auto descriptors, const auto& native_options) {
                               return ffi::native_reader_multi_get(
                                   *impl_->native, descriptors, native_options);
                             });
  return OwnedMultiGetResult(
      std::make_unique<OwnedMultiGetResult::Impl>(std::move(native)));
}

BufferResult Reader::MultiGetInto(std::span<const MultiGetKey> keys,
                                  MutableBytesView output,
                                  const ReadOptions& options) {
  if (!impl_) {
    throw Error(ErrorCode::kInvalidState, "Reader has been moved from");
  }
  return CallMultiGetInto(*impl_->native, keys, output, options,
                          ffi::native_reader_multi_get_into);
}

}  // namespace cobble
