//! Appending typed table operations to a shared core write batch.
//!
//! The batch owns the encoded values and shares one key buffer across columns.
//! Callers can drop the row and table key before submitting the batch.

use super::{Table, TableKey, encode_table_row};
use crate::{Result, Value};
use bytes::Bytes;
use cobble::{WriteBatch, WriteOptions};

impl Table {
    /// Append one full row in schema field order without writing it yet.
    /// Tables sharing the same `Db` may append to one batch before submitting it
    /// with `Db::write_batch`. Encoding errors leave the batch unchanged.
    /// As with a raw `WriteBatch`, table schemas must remain unchanged between
    /// encoding the operations and submitting the batch.
    pub fn append_put(&self, batch: &mut WriteBatch, row: &[Value]) -> Result<()> {
        self.append_put_with_options(batch, row, &self.write_options)
    }

    /// Append a full row with per-row TTL and this table's column family.
    /// Durability waiting is selected when submitting the batch through
    /// `Db::write_batch_with_options`, not by this operation's `await_durable`.
    pub fn append_put_with_options(
        &self,
        batch: &mut WriteBatch,
        row: &[Value],
        options: &WriteOptions,
    ) -> Result<()> {
        let (bucket, key, columns) = encode_table_row(&self.typed.compiled, row)?;
        Self::append_columns(
            batch,
            bucket,
            key.into(),
            columns,
            &self.rebound_write_options(options),
        );
        Ok(())
    }

    /// Append all non-key fields in schema order, reusing an encoded table key.
    /// Encoding errors leave the batch unchanged. As with `append_put_with_options`,
    /// durability waiting is configured when submitting the batch.
    pub fn append_put_values(
        &self,
        batch: &mut WriteBatch,
        key: &TableKey,
        values: &[Value],
        options: &WriteOptions,
    ) -> Result<()> {
        let columns = self.encode_values(values)?;
        Self::append_columns(
            batch,
            key.bucket(),
            Bytes::copy_from_slice(key.encoded()),
            columns,
            &self.rebound_write_options(options),
        );
        Ok(())
    }

    /// Append deletion of every physical column, including the key-only row marker.
    /// The batch must be submitted to this table's `Db`.
    pub fn append_delete(&self, batch: &mut WriteBatch, key: &TableKey) {
        let encoded = Bytes::copy_from_slice(key.encoded());
        for column in 0..self.typed.compiled.physical_columns {
            batch.delete_bytes_with_options(
                key.bucket(),
                encoded.clone(),
                column as u16,
                &self.write_options,
            );
        }
    }

    fn append_columns(
        batch: &mut WriteBatch,
        bucket: u16,
        key: Bytes,
        columns: Vec<Vec<u8>>,
        options: &WriteOptions,
    ) {
        for (column, value) in columns.into_iter().enumerate() {
            batch.put_bytes_with_options(bucket, key.clone(), column as u16, value.into(), options);
        }
    }
}
