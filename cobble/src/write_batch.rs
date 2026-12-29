use bytes::Bytes;
use std::collections::BTreeMap;

use crate::WriteOptions;

#[derive(PartialEq, Clone)]
pub(crate) enum WriteOp {
    Put(Bytes, Option<u32>),
    Delete,
    Merge(Bytes, Option<u32>),
}

/// A borrowed operation from a write batch. Operations for the same key and
/// column retain their insertion order; order across different keys is unspecified.
pub enum WriteBatchOperationRef<'a> {
    Put {
        bucket: u16,
        key: &'a [u8],
        column_family: Option<&'a str>,
        column: u16,
        value: &'a [u8],
        ttl_seconds: Option<u32>,
    },
    Delete {
        bucket: u16,
        key: &'a [u8],
        column_family: Option<&'a str>,
        column: u16,
    },
    Merge {
        bucket: u16,
        key: &'a [u8],
        column_family: Option<&'a str>,
        column: u16,
        value: &'a [u8],
        ttl_seconds: Option<u32>,
    },
}

#[derive(PartialEq, Eq, PartialOrd, Ord, Clone)]
pub(crate) struct KeyAndSeq {
    pub bucket: u16,
    pub key: Bytes,
    pub column_family: Option<String>,
    pub column: u16,
    pub seq: u64,
}

/// A batch owns its keys and values until it is submitted or dropped.
///
/// The ordinary methods copy borrowed inputs. The `*_bytes` lifetime helpers
/// take ownership of [`Bytes`] instead, so callers can share a key across
/// columns with [`Bytes::clone`] without copying the underlying buffer.
#[derive(Clone)]
pub struct WriteBatch {
    pub(crate) ops: BTreeMap<KeyAndSeq, WriteOp>,
    pub(crate) current_seq: u64,
}

impl WriteBatch {
    /// Iterates over the batch without copying operation data.
    ///
    /// Operations for the same key and column retain insertion order; order
    /// across different keys is unspecified.
    pub fn operations(&self) -> impl Iterator<Item = WriteBatchOperationRef<'_>> {
        self.ops.iter().map(|(key, op)| match op {
            WriteOp::Put(value, ttl_seconds) => WriteBatchOperationRef::Put {
                bucket: key.bucket,
                key: &key.key,
                column_family: key.column_family.as_deref(),
                column: key.column,
                value,
                ttl_seconds: *ttl_seconds,
            },
            WriteOp::Delete => WriteBatchOperationRef::Delete {
                bucket: key.bucket,
                key: &key.key,
                column_family: key.column_family.as_deref(),
                column: key.column,
            },
            WriteOp::Merge(value, ttl_seconds) => WriteBatchOperationRef::Merge {
                bucket: key.bucket,
                key: &key.key,
                column_family: key.column_family.as_deref(),
                column: key.column,
                value,
                ttl_seconds: *ttl_seconds,
            },
        })
    }

    /// Creates a new empty `WriteBatch`.
    pub fn new() -> Self {
        Self {
            ops: BTreeMap::new(),
            current_seq: 0,
        }
    }

    fn insert_op(
        &mut self,
        bucket: u16,
        key: Bytes,
        column_family: Option<String>,
        column: u16,
        op: WriteOp,
    ) {
        let key_and_seq = KeyAndSeq {
            bucket,
            key,
            column_family,
            column,
            seq: self.current_seq,
        };
        self.ops.insert(key_and_seq, op);
        self.current_seq += 1;
    }

    pub fn put<K, V>(&mut self, bucket: u16, key: K, column: u16, value: V)
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        self.put_with_options(bucket, key, column, value, &WriteOptions::default());
    }

    pub fn put_with_options<K, V>(
        &mut self,
        bucket: u16,
        key: K,
        column: u16,
        value: V,
        options: &WriteOptions,
    ) where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        self.put_bytes_with_options(
            bucket,
            Bytes::copy_from_slice(key.as_ref()),
            column,
            Bytes::copy_from_slice(value.as_ref()),
            options,
        );
    }

    /// Lifetime helper for [`Self::put`]: move the key and value into the batch.
    pub fn put_bytes(&mut self, bucket: u16, key: Bytes, column: u16, value: Bytes) {
        self.put_bytes_with_options(bucket, key, column, value, &WriteOptions::default());
    }

    /// Lifetime helper for [`Self::put_with_options`]: retain both buffers without copying.
    pub fn put_bytes_with_options(
        &mut self,
        bucket: u16,
        key: Bytes,
        column: u16,
        value: Bytes,
        options: &WriteOptions,
    ) {
        self.insert_op(
            bucket,
            key,
            options.column_family.clone(),
            column,
            WriteOp::Put(value, options.ttl_seconds),
        );
    }

    pub fn delete<K>(&mut self, bucket: u16, key: K, column: u16)
    where
        K: AsRef<[u8]>,
    {
        self.delete_with_options(bucket, key, column, &WriteOptions::default());
    }

    pub fn delete_with_options<K>(
        &mut self,
        bucket: u16,
        key: K,
        column: u16,
        options: &WriteOptions,
    ) where
        K: AsRef<[u8]>,
    {
        self.delete_bytes_with_options(
            bucket,
            Bytes::copy_from_slice(key.as_ref()),
            column,
            options,
        );
    }

    /// Lifetime helper for [`Self::delete`]: move the key into the batch.
    pub fn delete_bytes(&mut self, bucket: u16, key: Bytes, column: u16) {
        self.delete_bytes_with_options(bucket, key, column, &WriteOptions::default());
    }

    /// Lifetime helper for [`Self::delete_with_options`]: retain the key without copying.
    pub fn delete_bytes_with_options(
        &mut self,
        bucket: u16,
        key: Bytes,
        column: u16,
        options: &WriteOptions,
    ) {
        self.insert_op(
            bucket,
            key,
            options.column_family.clone(),
            column,
            WriteOp::Delete,
        );
    }

    pub fn merge<K, V>(&mut self, bucket: u16, key: K, column: u16, value: V)
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        self.merge_with_options(bucket, key, column, value, &WriteOptions::default());
    }

    pub fn merge_with_options<K, V>(
        &mut self,
        bucket: u16,
        key: K,
        column: u16,
        value: V,
        options: &WriteOptions,
    ) where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        self.merge_bytes_with_options(
            bucket,
            Bytes::copy_from_slice(key.as_ref()),
            column,
            Bytes::copy_from_slice(value.as_ref()),
            options,
        );
    }

    /// Lifetime helper for [`Self::merge`]: move the key and operand into the batch.
    pub fn merge_bytes(&mut self, bucket: u16, key: Bytes, column: u16, value: Bytes) {
        self.merge_bytes_with_options(bucket, key, column, value, &WriteOptions::default());
    }

    /// Lifetime helper for [`Self::merge_with_options`]: retain both buffers without copying.
    pub fn merge_bytes_with_options(
        &mut self,
        bucket: u16,
        key: Bytes,
        column: u16,
        value: Bytes,
        options: &WriteOptions,
    ) {
        self.insert_op(
            bucket,
            key,
            options.column_family.clone(),
            column,
            WriteOp::Merge(value, options.ttl_seconds),
        );
    }
}

impl Default for WriteBatch {
    fn default() -> Self {
        Self::new()
    }
}
