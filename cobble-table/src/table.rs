use crate::codec::KeyCodec;
use crate::metadata::TableMetadata;
use crate::{
    BucketHash, FieldId, LogicalType, Result, TableError, TableReadSchema, TableSchema, Value,
    ValueCodec, ValueProjection,
};
use bytes::Bytes;
use cobble::{
    ColumnFamilyOptions, Config, Db, DbIterator, ReadOnlyDb, ReadOptions, ScanOptions, Schema,
    ShardSnapshotMetadata, ShardSnapshotRef, WriteOptions,
};
use std::collections::HashMap;
use std::sync::Arc;

#[path = "batch.rs"]
mod batch;

pub(crate) struct CompiledTable {
    schema: Arc<TableSchema>,
    column_family_options: ColumnFamilyOptions,
    key_positions: Vec<usize>,
    key_types: Vec<LogicalType>,
    bucket_key_fields: usize,
    value_positions: Vec<usize>,
    value_types: Vec<LogicalType>,
    physical_columns: usize,
    bucket_hash: BucketHash,
    list_columns: HashMap<String, (u16, usize)>,
}

struct TableKeyData {
    values: Vec<Value>,
    bucket: u16,
    encoded: Vec<u8>,
}

/// A validated and encoded primary key for a table.
///
/// Cloning a key is cheap and shares its encoded bytes and typed values.
#[derive(Clone)]
pub struct TableKey {
    inner: Arc<TableKeyData>,
}

impl TableKey {
    /// Storage key encoded by the table codec, suitable for cursor boundaries.
    pub fn encoded(&self) -> &[u8] {
        &self.inner.encoded
    }

    /// Primary-key values in schema primary-key order.
    pub fn values(&self) -> &[Value] {
        &self.inner.values
    }

    /// Return the bucket selected for this key.
    #[must_use]
    pub fn bucket(&self) -> u16 {
        self.inner.bucket
    }
}

/// Incrementally builds one table primary key in schema order.
pub struct TableKeyBuilder {
    compiled: Arc<CompiledTable>,
    values: Vec<Value>,
}

enum ProjectedFieldSource {
    Key(usize),
    Value {
        /// Position in the compact column list returned by the projection read options.
        projected_column: usize,
        decoder: ValueProjection,
    },
}

pub(crate) struct ProjectionPlan {
    sources: Vec<ProjectedFieldSource>,
    has_key_fields: bool,
    read_schema: TableReadSchema,
}

impl ProjectionPlan {
    pub(crate) fn read_schema(&self) -> &TableReadSchema {
        &self.read_schema
    }
}

#[derive(Clone)]
pub(crate) enum ReadBackend {
    Writable(Arc<Db>),
    Shard(Arc<ReadOnlyDb>),
    Global(Arc<crate::runtime::GlobalReaderState>),
}

impl ReadBackend {
    pub(crate) fn get_with_options(
        &self,
        bucket: u16,
        key: &[u8],
        options: &ReadOptions,
    ) -> Result<Option<Vec<Option<Bytes>>>> {
        match self {
            Self::Writable(db) => Ok(db.get_with_options(bucket, key, options)?),
            Self::Shard(db) => Ok(db.get_with_options(bucket, key, options)?),
            Self::Global(state) => state.get(bucket, key, options),
        }
    }

    pub(crate) fn multi_get_with_options(
        &self,
        keys: &[(u16, &[u8])],
        options: &ReadOptions,
    ) -> Result<Vec<Option<Vec<Option<Bytes>>>>> {
        match self {
            Self::Writable(db) => Ok(db.multi_get_with_options(keys, options)?),
            Self::Shard(db) => Ok(db.multi_get_with_options(keys, options)?),
            Self::Global(state) => state.multi_get(keys, options),
        }
    }

    pub(crate) fn scan_with_options_bounds(
        &self,
        bucket: u16,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        options: &ScanOptions,
    ) -> Result<DbIterator> {
        match self {
            Self::Writable(db) => Ok(db.scan_with_options_bounds(bucket, start, end, options)?),
            Self::Shard(db) => Ok(db.scan_with_options_bounds(bucket, start, end, options)?),
            Self::Global(state) => state.scan(bucket, start, end, options),
        }
    }
}

/// A reusable typed projection over one table or fixed snapshot table.
pub struct TableProjection {
    backend: ReadBackend,
    compiled: Arc<CompiledTable>,
    plan: Arc<ProjectionPlan>,
    read_options: ReadOptions,
    scan_options: ScanOptions,
}

impl TableKeyBuilder {
    /// Append the next primary-key field.
    pub fn push(&mut self, value: Value) -> &mut Self {
        self.values.push(value);
        self
    }

    /// Validate and encode the complete primary key.
    pub fn build(self) -> Result<TableKey> {
        encode_table_key(&self.compiled, self.values)
    }
}

/// Typed access to one table-backed Cobble column family.
pub struct Table {
    db: Arc<Db>,
    read_backend: ReadBackend,
    name: String,
    compiled: Arc<CompiledTable>,
    read_options: ReadOptions,
    scan_options: ScanOptions,
    write_options: WriteOptions,
}

/// Typed read-only access to one table in a fixed shard snapshot.
pub struct ReadOnlyTable {
    typed: TypedRead,
}

pub(crate) struct TypedRead {
    name: String,
    compiled: Arc<CompiledTable>,
    read_backend: ReadBackend,
    read_options: ReadOptions,
    scan_options: ScanOptions,
}

impl Table {
    /// Create a table or reopen it when its persisted schema is identical.
    pub fn create(db: Arc<Db>, name: impl Into<String>, schema: TableSchema) -> Result<Self> {
        let name = validate_name(name.into())?;
        let metadata = ensure_table_schema(db.as_ref(), &name, schema)?;
        Self::from_metadata(db, name, metadata)
    }

    /// Open a table from metadata stored in its column-family options.
    pub fn open(db: Arc<Db>, name: impl Into<String>) -> Result<Self> {
        let name = validate_name(name.into())?;
        let current = db.current_schema();
        let metadata = load_table_metadata(&current, &name)?;
        Self::from_metadata(db, name, metadata)
    }

    /// Return the persisted semantic schema of this table.
    pub fn schema(&self) -> &TableSchema {
        &self.compiled.schema
    }

    /// Return metrics for this table's backing database shard.
    ///
    /// Metrics are collected at database scope and include all column families; they are not
    /// filtered to this table's physical column family.
    pub fn metrics(&self) -> Vec<cobble::MetricSample> {
        self.db.metrics()
    }

    /// Adjust limits for the entire backing DB, including other tables sharing it.
    /// Finish reads, writes and scans first; see [Db::reconfigure_memory].
    pub fn reconfigure_memory(&self, budget: cobble::MemoryBudget) -> Result<()> {
        Ok(self.db.reconfigure_memory(budget)?)
    }

    /// Current memory targets and usage for the entire backing DB.
    pub fn memory_usage(&self) -> cobble::MemoryUsage {
        self.db.memory_usage()
    }

    /// Start building one primary key in schema order.
    pub fn key_builder(&self) -> TableKeyBuilder {
        TableKeyBuilder {
            compiled: Arc::clone(&self.compiled),
            values: Vec::with_capacity(self.compiled.key_positions.len()),
        }
    }

    /// Validate and encode a complete primary key in schema primary-key order.
    /// The returned key includes its bucket and can be reused for reads, writes or scan bounds.
    pub fn encode_key(&self, values: &[Value]) -> Result<TableKey> {
        encode_table_key(&self.compiled, values.to_vec())
    }

    /// Compile a reusable read projection from top-level field names.
    pub fn project_by_names<S: AsRef<str>>(&self, field_names: &[S]) -> Result<TableProjection> {
        build_projection(
            self.read_backend.clone(),
            &self.name,
            Arc::clone(&self.compiled),
            field_names,
        )
    }

    /// Compile a reusable read projection, selecting nested struct fields by stable ids.
    pub fn project(&self, read_schema: &TableReadSchema) -> Result<TableProjection> {
        build_schema_projection(
            self.read_backend.clone(),
            &self.name,
            Arc::clone(&self.compiled),
            read_schema,
        )
    }

    /// Write one full row in schema field order.
    pub fn put(&self, row: &[Value]) -> Result<()> {
        self.put_bound(row, &self.write_options)
    }

    /// Write one full row with caller options safely rebound to this table.
    pub fn put_with_options(&self, row: &[Value], options: &WriteOptions) -> Result<()> {
        let bound = self.rebound_write_options(options);
        self.put_bound(row, &bound)
    }

    /// Append new elements to a top-level List with one merge and no read-before-write.
    /// Initialize rows with other required value fields first; a single-List value row can be
    /// created by append. TTL renewal follows the core's best-effort merge behavior.
    pub fn append(&self, key: &TableKey, field: &str, elements: &[Value]) -> Result<()> {
        self.append_with_options(key, field, elements, &WriteOptions::default())
    }

    /// Append with the ordinary row TTL and durability options. TTL renewal is best effort,
    /// not guaranteed across SST/compaction boundaries; no retained TTL metadata is added.
    /// An empty append is a no-op and does not renew TTL.
    pub fn append_with_options(
        &self,
        key: &TableKey,
        field: &str,
        elements: &[Value],
        options: &WriteOptions,
    ) -> Result<()> {
        let (column, ty) = self.list_column(field)?;
        if elements.is_empty() {
            return Ok(());
        }
        let crate::LogicalTypeKind::List { element_type } = &ty.kind else {
            unreachable!()
        };
        let encoded = ValueCodec::encode_list_elements(element_type, ty.nullable, elements)?;
        self.db.merge_with_options(
            key.bucket(),
            key.encoded(),
            column,
            encoded,
            &self.rebound_write_options(options),
        )?;
        Ok(())
    }

    /// Replace only this List with an empty terminal Put, preventing older elements from
    /// resurfacing on subsequent appends. Other value fields are untouched.
    pub fn clear_list(&self, key: &TableKey, field: &str) -> Result<()> {
        let (column, ty) = self.list_column(field)?;
        let encoded = ValueCodec::encode_validated(ty, &Value::List(vec![]))?;
        self.db.put_with_options(
            key.bucket(),
            key.encoded(),
            column,
            encoded,
            &self.write_options,
        )?;
        Ok(())
    }

    fn list_column(&self, name: &str) -> Result<(u16, &LogicalType)> {
        let (column, position) = self.compiled.list_columns.get(name).ok_or_else(|| {
            TableError::InvalidSchema(format!("field '{name}' is not a top-level List value"))
        })?;
        Ok((
            *column,
            &self.compiled.schema.fields[*position].logical_type,
        ))
    }

    /// Write all non-key fields in schema order, reusing an encoded table key.
    pub fn put_values(
        &self,
        key: &TableKey,
        values: &[Value],
        options: &WriteOptions,
    ) -> Result<()> {
        let columns = self.encode_values(values)?;
        self.db.put_columns_with_options(
            key.bucket(),
            key.encoded(),
            &columns,
            &self.rebound_write_options(options),
        )?;
        Ok(())
    }

    fn encode_values(&self, values: &[Value]) -> Result<Vec<Vec<u8>>> {
        if values.len() != self.compiled.value_types.len() {
            return Err(TableError::codec("value field count does not match schema"));
        }
        let mut columns = self
            .compiled
            .value_types
            .iter()
            .zip(values)
            .map(|(ty, value)| ValueCodec::encode_validated(ty, value))
            .collect::<Result<Vec<_>>>()?;
        // Key-only tables still need a physical column to represent row existence.
        if columns.is_empty() {
            columns.push(vec![1]);
        }
        Ok(columns)
    }

    /// Read all non-key fields in schema order, without assembling the key fields.
    pub fn get_values(&self, key: &TableKey) -> Result<Option<Vec<Value>>> {
        get_table_values(&self.read_backend, &self.compiled, &self.read_options, key)
    }

    /// Read non-key fields, preserving input order, duplicate keys and misses.
    pub fn multi_get_values(&self, keys: &[TableKey]) -> Result<Vec<Option<Vec<Value>>>> {
        multi_get_table_values(&self.read_backend, &self.compiled, &self.read_options, keys)
    }

    /// Decode a complete storage key using this table's schema.
    pub fn key_from_encoded(&self, encoded: &[u8]) -> Result<TableKey> {
        decode_table_key(&self.compiled, encoded)
    }

    /// Delete one complete row.
    pub fn delete(&self, key: &TableKey) -> Result<()> {
        self.db.delete_row_with_options(
            key.inner.bucket,
            key.inner.encoded.as_slice(),
            &self.write_options,
        )?;
        Ok(())
    }

    /// Delete complete rows in one batch without cloning encoded keys.
    pub fn delete_batch(&self, keys: &[TableKey]) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let requests = keys
            .iter()
            .map(|key| (key.inner.bucket, key.inner.encoded.as_slice()))
            .collect::<Vec<_>>();
        self.db
            .delete_rows_with_options(&requests, &self.write_options)?;
        Ok(())
    }

    fn put_bound(&self, row: &[Value], options: &WriteOptions) -> Result<()> {
        let (bucket, key, values) = encode_table_row(&self.compiled, row)?;
        self.db
            .put_columns_with_options(bucket, key, &values, options)?;
        Ok(())
    }

    pub(crate) fn rebound_write_options(&self, options: &WriteOptions) -> WriteOptions {
        let mut bound = self.write_options.clone();
        bound.ttl_seconds = options.ttl_seconds;
        bound.await_durable = options.await_durable;
        bound
    }

    /// Read one row by primary key.
    pub fn get(&self, key: &TableKey) -> Result<Option<Vec<Value>>> {
        self.db
            .get_with_options(key.inner.bucket, &key.inner.encoded, &self.read_options)?
            .map(|columns| {
                assemble_row_from_key_values(&self.compiled, &key.inner.values, &columns)
            })
            .transpose()
    }

    /// Read many primary keys with one core multi-get, preserving order and duplicates.
    pub fn multi_get(&self, keys: &[TableKey]) -> Result<Vec<Option<Vec<Value>>>> {
        let mut requests = Vec::with_capacity(keys.len());
        for key in keys {
            requests.push((key.inner.bucket, key.inner.encoded.as_slice()));
        }
        self.db
            .multi_get_with_options(&requests, &self.read_options)?
            .into_iter()
            .zip(keys)
            .map(|(columns, key)| {
                columns
                    .map(|columns| {
                        assemble_row_from_key_values(&self.compiled, &key.inner.values, &columns)
                    })
                    .transpose()
            })
            .collect()
    }

    /// Scan all rows in one bucket.
    pub fn scan(&self, bucket: u16) -> Result<TableScan> {
        self.scan_bounds(bucket, None, None)
    }

    /// Scan complete leading primary-key fields, including the entire bucket key.
    /// Returns full rows from the single bucket selected by that prefix.
    pub fn scan_key_prefix(&self, values: &[Value]) -> Result<TableScan> {
        scan_table_key_prefix(
            &self.read_backend,
            &self.compiled,
            &self.scan_options,
            values,
        )
    }

    /// Scan one bucket from an inclusive primary-key bound to an exclusive bound.
    pub fn scan_bounds(
        &self,
        bucket: u16,
        start_key_inclusive: Option<&TableKey>,
        end_key_exclusive: Option<&TableKey>,
    ) -> Result<TableScan> {
        validate_bound(bucket, start_key_inclusive)?;
        validate_bound(bucket, end_key_exclusive)?;
        self.scan_encoded_bounds(
            bucket,
            start_key_inclusive.map(TableKey::encoded),
            end_key_exclusive.map(TableKey::encoded),
        )
    }

    /// Scan one bucket using inclusive/exclusive storage-key bounds.
    /// `start` is inclusive, `end` is exclusive, and `None` leaves that side unbounded.
    /// Bounds may be complete encoded keys or partial encoded prefixes.
    pub fn scan_encoded_bounds(
        &self,
        bucket: u16,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Result<TableScan> {
        scan_table_encoded_bounds(
            &self.read_backend,
            &self.compiled,
            &self.scan_options,
            bucket,
            start,
            end,
        )
    }

    /// Start an asynchronous shard snapshot, returning its id immediately.
    pub fn snapshot(&self) -> Result<u64> {
        Ok(self.db.snapshot()?)
    }

    /// Receive either the completed shard input or its publication error.
    pub fn snapshot_with_callback<F>(&self, callback: F) -> Result<u64>
    where
        F: Fn(cobble::Result<ShardSnapshotMetadata>) + Send + Sync + 'static,
    {
        Ok(self.db.snapshot_with_callback(callback)?)
    }

    /// Create a snapshot and wait for its callback, without polling.
    pub fn snapshot_and_wait(&self) -> Result<ShardSnapshotMetadata> {
        crate::snapshot::snapshot_and_wait(&self.db)
    }

    /// Return complete metadata for a completed shard snapshot.
    pub fn shard_snapshot_metadata(&self, snapshot_id: u64) -> Result<ShardSnapshotMetadata> {
        Ok(self.db.shard_snapshot_metadata(snapshot_id)?)
    }

    /// Refresh this writable handle from the local database schema.
    ///
    /// This does not consult a catalog or track a moving catalog version. Existing projections
    /// remain bound to the layout they were compiled with and must be rebuilt after a change.
    pub fn refresh_schema(&mut self) -> Result<bool> {
        let metadata = load_table_metadata(&self.db.current_schema(), &self.name)?;
        if self.compiled.column_family_options.metadata.as_ref() == Some(&metadata.to_value()?) {
            return Ok(false);
        }
        crate::append::prepare_list_columns(&self.db, &self.name, &metadata.schema)?;
        self.compiled = compile_table(metadata, self.db.total_buckets())?;
        (self.read_options, self.scan_options, self.write_options) =
            build_bound_options(&self.name, &self.compiled);
        Ok(true)
    }

    pub(crate) fn db(&self) -> &Arc<Db> {
        &self.db
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn from_metadata(
        db: Arc<Db>,
        name: String,
        metadata: TableMetadata,
    ) -> Result<Self> {
        let compiled = compile_table(metadata, db.total_buckets())?;
        crate::append::prepare_list_columns(&db, &name, &compiled.schema)?;
        let (read_options, scan_options, write_options) = build_bound_options(&name, &compiled);
        Ok(Self {
            read_backend: ReadBackend::Writable(Arc::clone(&db)),
            db,
            name,
            compiled,
            read_options,
            scan_options,
            write_options,
        })
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn ffi_schema_binding(&self) -> crate::ffi::TableSchemaBinding {
        crate::ffi::TableSchemaBinding {
            options: self.compiled.column_family_options.clone(),
            physical_columns: self.compiled.physical_columns,
        }
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn ffi_raw_access(&self) -> crate::ffi::RawTableAccess {
        crate::ffi::RawTableAccess::new(
            self.read_backend.clone(),
            self.read_options.clone(),
            self.scan_options.clone(),
        )
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn ffi_write_options(&self) -> &WriteOptions {
        &self.write_options
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn ffi_raw_projection(
        &self,
        field_names: &[String],
    ) -> Result<crate::ffi::RawTableAccess> {
        Ok(self.project_by_names(field_names)?.ffi_into_raw_access())
    }
}

fn build_bound_options(
    name: &str,
    compiled: &CompiledTable,
) -> (ReadOptions, ScanOptions, WriteOptions) {
    (
        ReadOptions::default()
            .with_column_family(name)
            .bound_to_column_family_schema(
                compiled.column_family_options.clone(),
                compiled.physical_columns,
            ),
        ScanOptions::default()
            .with_column_family(name)
            .bound_to_column_family_schema(
                compiled.column_family_options.clone(),
                compiled.physical_columns,
            ),
        WriteOptions::with_column_family(name).bound_to_column_family_schema(
            compiled.column_family_options.clone(),
            compiled.physical_columns,
        ),
    )
}

fn ensure_table_schema(db: &Db, name: &str, schema: TableSchema) -> Result<TableMetadata> {
    let metadata = TableMetadata::compile(schema)?;
    let expected_columns = metadata.layout.value_columns.len().max(1);
    let current = db.current_schema();
    if let Some(id) = current.column_family_ids().get(name).copied() {
        let existing = load_metadata(&current.column_family_options_in_family(id))?;
        if existing != metadata || current.num_columns_in_family(id) != Some(expected_columns) {
            return Err(TableError::InvalidSchema(format!(
                "column family '{name}' is not this table"
            )));
        }
    } else {
        let mut builder = db.update_schema();
        builder.ensure_column_family_exists(name.to_string())?;
        for column in 0..expected_columns {
            let operator = metadata
                .layout
                .value_columns
                .get(column)
                .and_then(|column| {
                    metadata
                        .schema
                        .fields
                        .iter()
                        .find(|field| field.id == column.field_id)
                })
                .and_then(|field| crate::append::list_operator(&field.logical_type));
            builder.add_column(column, operator, None, Some(name.to_string()))?;
        }
        builder.set_column_family_options(
            Some(name.to_string()),
            ColumnFamilyOptions {
                metadata: Some(metadata.to_value()?),
                ..ColumnFamilyOptions::default()
            },
        )?;
        builder.commit();
    }
    Ok(metadata)
}

impl ReadOnlyTable {
    /// Open a table from metadata stored in this snapshot's schema.
    pub fn open(db: Arc<ReadOnlyDb>, name: impl Into<String>) -> Result<Self> {
        let name = validate_name(name.into())?;
        let current = db.current_schema();
        let metadata = load_table_metadata(&current, &name)?;
        Self::from_shard_metadata(db, name, metadata)
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn ffi_schema_binding(&self) -> crate::ffi::TableSchemaBinding {
        crate::ffi::TableSchemaBinding {
            options: self.typed.compiled.column_family_options.clone(),
            physical_columns: self.typed.compiled.physical_columns,
        }
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn ffi_shard_db(&self) -> Arc<ReadOnlyDb> {
        match &self.typed.read_backend {
            ReadBackend::Shard(db) => Arc::clone(db),
            ReadBackend::Writable(_) | ReadBackend::Global(_) => {
                unreachable!("read-only table must use a shard database")
            }
        }
    }

    pub(crate) fn from_shard_metadata(
        db: Arc<ReadOnlyDb>,
        name: String,
        metadata: TableMetadata,
    ) -> Result<Self> {
        Ok(Self {
            typed: TypedRead::from_shard_metadata(db, name, metadata)?,
        })
    }

    /// Return the persisted semantic schema of this table.
    pub fn schema(&self) -> &TableSchema {
        self.typed.schema()
    }

    /// Start building one primary key in schema order.
    pub fn key_builder(&self) -> TableKeyBuilder {
        self.typed.key_builder()
    }

    /// Validate and encode a complete primary key in this snapshot's primary-key order.
    /// The returned key includes its bucket and can be reused for reads or scan bounds.
    pub fn encode_key(&self, values: &[Value]) -> Result<TableKey> {
        self.typed.encode_key(values)
    }

    /// Decode a complete storage key using this snapshot's table schema.
    pub fn key_from_encoded(&self, encoded: &[u8]) -> Result<TableKey> {
        self.typed.key_from_encoded(encoded)
    }

    /// Compile a reusable read projection from top-level field names.
    pub fn project_by_names<S: AsRef<str>>(&self, field_names: &[S]) -> Result<TableProjection> {
        self.typed.project_by_names(field_names)
    }

    /// Compile a reusable nested read projection over this fixed view.
    pub fn project(&self, read_schema: &TableReadSchema) -> Result<TableProjection> {
        self.typed.project(read_schema)
    }

    /// Read one row by primary key.
    pub fn get(&self, key: &TableKey) -> Result<Option<Vec<Value>>> {
        self.typed.get(key)
    }

    /// Read all non-key fields in schema order, without assembling the key fields.
    pub fn get_values(&self, key: &TableKey) -> Result<Option<Vec<Value>>> {
        self.typed.get_values(key)
    }

    /// Read non-key fields, preserving input order, duplicate keys and misses.
    pub fn multi_get_values(&self, keys: &[TableKey]) -> Result<Vec<Option<Vec<Value>>>> {
        self.typed.multi_get_values(keys)
    }

    /// Read many primary keys while preserving order and duplicates.
    pub fn multi_get(&self, keys: &[TableKey]) -> Result<Vec<Option<Vec<Value>>>> {
        self.typed.multi_get(keys)
    }

    /// Scan all rows in one bucket.
    pub fn scan(&self, bucket: u16) -> Result<TableScan> {
        self.typed.scan(bucket)
    }

    /// Scan complete leading primary-key fields, including the entire bucket key.
    /// Returns full rows from the single bucket selected by that prefix.
    pub fn scan_key_prefix(&self, values: &[Value]) -> Result<TableScan> {
        self.typed.scan_key_prefix(values)
    }

    /// Scan one bucket from an inclusive primary-key bound to an exclusive bound.
    pub fn scan_bounds(
        &self,
        bucket: u16,
        start_key_inclusive: Option<&TableKey>,
        end_key_exclusive: Option<&TableKey>,
    ) -> Result<TableScan> {
        self.typed
            .scan_bounds(bucket, start_key_inclusive, end_key_exclusive)
    }

    /// Scan one bucket using inclusive/exclusive storage-key bounds.
    /// `start` is inclusive, `end` is exclusive, and `None` leaves that side unbounded.
    /// Bounds may be complete encoded keys or partial encoded prefixes.
    pub fn scan_encoded_bounds(
        &self,
        bucket: u16,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Result<TableScan> {
        self.typed.scan_encoded_bounds(bucket, start, end)
    }
}

impl TypedRead {
    fn get_values(&self, key: &TableKey) -> Result<Option<Vec<Value>>> {
        get_table_values(&self.read_backend, &self.compiled, &self.read_options, key)
    }

    fn multi_get_values(&self, keys: &[TableKey]) -> Result<Vec<Option<Vec<Value>>>> {
        multi_get_table_values(&self.read_backend, &self.compiled, &self.read_options, keys)
    }

    fn scan_key_prefix(&self, values: &[Value]) -> Result<TableScan> {
        scan_table_key_prefix(
            &self.read_backend,
            &self.compiled,
            &self.scan_options,
            values,
        )
    }

    /// Compile a reusable nested read projection over this fixed view.
    pub fn project(&self, read_schema: &TableReadSchema) -> Result<TableProjection> {
        build_schema_projection(
            self.read_backend.clone(),
            &self.name,
            Arc::clone(&self.compiled),
            read_schema,
        )
    }
    pub(crate) fn scan_encoded_bounds(
        &self,
        bucket: u16,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Result<TableScan> {
        scan_table_encoded_bounds(
            &self.read_backend,
            &self.compiled,
            &self.scan_options,
            bucket,
            start,
            end,
        )
    }

    pub(crate) fn encode_key(&self, values: &[Value]) -> Result<TableKey> {
        encode_table_key(&self.compiled, values.to_vec())
    }

    pub(crate) fn key_from_encoded(&self, encoded: &[u8]) -> Result<TableKey> {
        decode_table_key(&self.compiled, encoded)
    }

    pub(crate) fn from_shard_metadata(
        db: Arc<ReadOnlyDb>,
        name: String,
        metadata: TableMetadata,
    ) -> Result<Self> {
        let compiled = compile_table(metadata, db.total_buckets())?;
        Ok(Self::new(name, compiled, ReadBackend::Shard(db)))
    }

    pub(crate) fn from_global_metadata(
        state: Arc<crate::runtime::GlobalReaderState>,
        name: String,
        metadata: TableMetadata,
    ) -> Result<Self> {
        let total_buckets = state.total_buckets();
        let compiled = compile_table(metadata, total_buckets)?;
        Ok(Self::new(name, compiled, ReadBackend::Global(state)))
    }

    fn new(name: String, compiled: Arc<CompiledTable>, read_backend: ReadBackend) -> Self {
        Self {
            name: name.clone(),
            compiled,
            read_backend,
            read_options: ReadOptions::default().with_column_family(name.clone()),
            scan_options: ScanOptions::default().with_column_family(name),
        }
    }

    pub(crate) fn global_state(&self) -> Option<&Arc<crate::runtime::GlobalReaderState>> {
        match &self.read_backend {
            ReadBackend::Global(state) => Some(state),
            ReadBackend::Writable(_) | ReadBackend::Shard(_) => None,
        }
    }

    /// Return the persisted semantic schema of this table.
    pub fn schema(&self) -> &TableSchema {
        &self.compiled.schema
    }

    pub(crate) fn schema_arc(&self) -> Arc<TableSchema> {
        Arc::clone(&self.compiled.schema)
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn ffi_schema_binding(&self) -> crate::ffi::TableSchemaBinding {
        crate::ffi::TableSchemaBinding {
            options: self.compiled.column_family_options.clone(),
            physical_columns: self.compiled.physical_columns,
        }
    }

    /// Start building one primary key in schema order.
    pub fn key_builder(&self) -> TableKeyBuilder {
        TableKeyBuilder {
            compiled: Arc::clone(&self.compiled),
            values: Vec::with_capacity(self.compiled.key_positions.len()),
        }
    }

    /// Compile a reusable read projection from top-level field names.
    pub fn project_by_names<S: AsRef<str>>(&self, field_names: &[S]) -> Result<TableProjection> {
        build_projection(
            self.read_backend.clone(),
            &self.name,
            Arc::clone(&self.compiled),
            field_names,
        )
    }

    /// Read one row by primary key.
    pub fn get(&self, key: &TableKey) -> Result<Option<Vec<Value>>> {
        self.read_backend
            .get_with_options(key.inner.bucket, &key.inner.encoded, &self.read_options)?
            .map(|columns| {
                assemble_row_from_key_values(&self.compiled, &key.inner.values, &columns)
            })
            .transpose()
    }

    /// Read many primary keys while preserving order and duplicates.
    pub fn multi_get(&self, keys: &[TableKey]) -> Result<Vec<Option<Vec<Value>>>> {
        let requests = keys
            .iter()
            .map(|key| (key.inner.bucket, key.inner.encoded.as_slice()))
            .collect::<Vec<_>>();
        self.read_backend
            .multi_get_with_options(&requests, &self.read_options)?
            .into_iter()
            .zip(keys)
            .map(|(columns, key)| {
                columns
                    .map(|columns| {
                        assemble_row_from_key_values(&self.compiled, &key.inner.values, &columns)
                    })
                    .transpose()
            })
            .collect()
    }

    /// Scan all rows in one bucket.
    pub fn scan(&self, bucket: u16) -> Result<TableScan> {
        self.scan_bounds(bucket, None, None)
    }

    /// Scan one bucket from an inclusive primary-key bound to an exclusive bound.
    pub fn scan_bounds(
        &self,
        bucket: u16,
        start_key_inclusive: Option<&TableKey>,
        end_key_exclusive: Option<&TableKey>,
    ) -> Result<TableScan> {
        validate_bound(bucket, start_key_inclusive)?;
        validate_bound(bucket, end_key_exclusive)?;
        self.scan_encoded_bounds(
            bucket,
            start_key_inclusive.map(TableKey::encoded),
            end_key_exclusive.map(TableKey::encoded),
        )
    }
}

impl TableProjection {
    /// Selected fields in output order.
    pub fn read_schema(&self) -> &TableReadSchema {
        self.plan.read_schema()
    }
    #[cfg(feature = "ffi")]
    pub(crate) fn ffi_into_raw_access(self) -> crate::ffi::RawTableAccess {
        crate::ffi::RawTableAccess::new(self.backend, self.read_options, self.scan_options)
    }
    /// Read one projected row.
    pub fn get(&self, key: &TableKey) -> Result<Option<Vec<Value>>> {
        self.backend
            .get_with_options(key.inner.bucket, &key.inner.encoded, &self.read_options)?
            .map(|columns| assemble_projected_row(&self.plan, Some(&key.inner.values), &columns))
            .transpose()
    }

    /// Read projected rows in input order, preserving duplicates and misses.
    pub fn multi_get(&self, keys: &[TableKey]) -> Result<Vec<Option<Vec<Value>>>> {
        let requests = keys
            .iter()
            .map(|key| (key.inner.bucket, key.inner.encoded.as_slice()))
            .collect::<Vec<_>>();
        self.backend
            .multi_get_with_options(&requests, &self.read_options)?
            .into_iter()
            .zip(keys)
            .map(|(columns, key)| {
                columns
                    .map(|columns| {
                        assemble_projected_row(&self.plan, Some(&key.inner.values), &columns)
                    })
                    .transpose()
            })
            .collect()
    }

    /// Scan projected rows in one bucket.
    pub fn scan(&self, bucket: u16) -> Result<ProjectedTableScan> {
        self.scan_bounds(bucket, None, None)
    }

    /// Scan projected rows over cached primary-key bounds.
    pub fn scan_bounds(
        &self,
        bucket: u16,
        start_key_inclusive: Option<&TableKey>,
        end_key_exclusive: Option<&TableKey>,
    ) -> Result<ProjectedTableScan> {
        validate_bound(bucket, start_key_inclusive)?;
        validate_bound(bucket, end_key_exclusive)?;
        Ok(ProjectedTableScan {
            inner: self.backend.scan_with_options_bounds(
                bucket,
                start_key_inclusive.map(|key| key.inner.encoded.as_slice()),
                end_key_exclusive.map(|key| key.inner.encoded.as_slice()),
                &self.scan_options,
            )?,
            _read_backend: self.backend.clone(),
            compiled: Arc::clone(&self.compiled),
            plan: Arc::clone(&self.plan),
        })
    }
}

/// Iterator over typed rows from a bucket-scoped table scan.
pub struct TableScan {
    inner: DbIterator,
    // `inner` drops first, releasing its owned access guard before this can
    // release the backend that owns the underlying read route.
    _read_backend: ReadBackend,
    compiled: Arc<CompiledTable>,
}

/// Iterator over projected typed rows from a bucket-scoped scan.
pub struct ProjectedTableScan {
    inner: DbIterator,
    _read_backend: ReadBackend,
    compiled: Arc<CompiledTable>,
    plan: Arc<ProjectionPlan>,
}

impl Iterator for ProjectedTableScan {
    type Item = Result<Vec<Value>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|row| {
            let (key, columns) = row?;
            decode_projected_scan_row(&self.compiled, &self.plan, &key, &columns)
        })
    }
}

pub(crate) fn decode_projected_scan_row(
    compiled: &CompiledTable,
    plan: &ProjectionPlan,
    key: &[u8],
    columns: &[Option<Bytes>],
) -> Result<Vec<Value>> {
    let key_values = plan
        .has_key_fields
        .then(|| KeyCodec::decode_row_validated(&compiled.key_types, key))
        .transpose()?;
    assemble_projected_row(plan, key_values.as_deref(), columns)
}

impl Iterator for TableScan {
    type Item = Result<Vec<Value>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|row| {
            let (key, columns) = row?;
            decode_table_scan_row(&self.compiled, &key, &columns)
        })
    }
}

pub(crate) fn decode_table_scan_row(
    compiled: &CompiledTable,
    key: &[u8],
    columns: &[Option<Bytes>],
) -> Result<Vec<Value>> {
    let mut row = vec![Value::Null; compiled.schema.fields.len()];
    KeyCodec::decode_row_into_positions_validated(
        &compiled.key_types,
        key,
        &compiled.key_positions,
        &mut row,
    )?;
    decode_value_columns(compiled, &mut row, columns)?;
    Ok(row)
}

fn encode_table_key(compiled: &CompiledTable, values: Vec<Value>) -> Result<TableKey> {
    let mut encoded = Vec::new();
    let prefix_end = KeyCodec::encode_row_with_prefix_validated(
        &compiled.key_types,
        &values,
        compiled.bucket_key_fields,
        &mut encoded,
    )?;
    let bucket = compiled.bucket_hash.bucket(&encoded[..prefix_end]);
    Ok(TableKey {
        inner: Arc::new(TableKeyData {
            values,
            bucket,
            encoded,
        }),
    })
}

fn decode_table_key(compiled: &Arc<CompiledTable>, encoded: &[u8]) -> Result<TableKey> {
    TableKeyBuilder {
        compiled: Arc::clone(compiled),
        values: KeyCodec::decode_row_validated(&compiled.key_types, encoded)?,
    }
    .build()
}

fn get_table_values(
    backend: &ReadBackend,
    compiled: &CompiledTable,
    options: &ReadOptions,
    key: &TableKey,
) -> Result<Option<Vec<Value>>> {
    backend
        .get_with_options(key.bucket(), key.encoded(), options)?
        .map(|columns| decode_values(compiled, &columns))
        .transpose()
}

fn multi_get_table_values(
    backend: &ReadBackend,
    compiled: &CompiledTable,
    options: &ReadOptions,
    keys: &[TableKey],
) -> Result<Vec<Option<Vec<Value>>>> {
    let requests = keys
        .iter()
        .map(|key| (key.bucket(), key.encoded()))
        .collect::<Vec<_>>();
    backend
        .multi_get_with_options(&requests, options)?
        .into_iter()
        .map(|columns| {
            columns
                .map(|columns| decode_values(compiled, &columns))
                .transpose()
        })
        .collect()
}

fn scan_table_encoded_bounds(
    backend: &ReadBackend,
    compiled: &Arc<CompiledTable>,
    options: &ScanOptions,
    bucket: u16,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
) -> Result<TableScan> {
    Ok(TableScan {
        inner: backend.scan_with_options_bounds(bucket, start, end, options)?,
        _read_backend: backend.clone(),
        compiled: Arc::clone(compiled),
    })
}

fn scan_table_key_prefix(
    backend: &ReadBackend,
    compiled: &Arc<CompiledTable>,
    options: &ScanOptions,
    values: &[Value],
) -> Result<TableScan> {
    if values.len() < compiled.bucket_key_fields || values.len() > compiled.key_types.len() {
        return Err(TableError::codec(
            "prefix must contain the bucket key and at most the full primary key",
        ));
    }
    let mut prefix = Vec::new();
    let bucket_end = KeyCodec::encode_row_with_prefix_validated(
        &compiled.key_types[..values.len()],
        values,
        compiled.bucket_key_fields,
        &mut prefix,
    )?;
    let bucket = compiled.bucket_hash.bucket(&prefix[..bucket_end]);
    let mut end = prefix.clone();
    while end.last() == Some(&255) {
        end.pop();
    }
    if let Some(last) = end.last_mut() {
        *last += 1;
    }
    scan_table_encoded_bounds(
        backend,
        compiled,
        options,
        bucket,
        Some(&prefix),
        if end.is_empty() { None } else { Some(&end) },
    )
}

fn decode_values(compiled: &CompiledTable, columns: &[Option<Bytes>]) -> Result<Vec<Value>> {
    compiled
        .value_types
        .iter()
        .enumerate()
        .map(|(index, ty)| {
            let value = columns
                .get(index)
                .and_then(Option::as_ref)
                .ok_or_else(|| TableError::codec("table row is missing a value column"))?;
            ValueCodec::decode_bytes_validated(ty, value.clone())
        })
        .collect()
}

fn assemble_row_from_key_values(
    compiled: &CompiledTable,
    key_values: &[Value],
    columns: &[Option<Bytes>],
) -> Result<Vec<Value>> {
    debug_assert_eq!(key_values.len(), compiled.key_positions.len());
    let mut row = vec![Value::Null; compiled.schema.fields.len()];
    for (position, value) in compiled.key_positions.iter().zip(key_values) {
        row[*position] = value.clone();
    }
    decode_value_columns(compiled, &mut row, columns)?;
    Ok(row)
}

fn encode_table_row(
    compiled: &CompiledTable,
    row: &[Value],
) -> Result<(u16, Vec<u8>, Vec<Vec<u8>>)> {
    if row.len() != compiled.schema.fields.len() {
        return Err(TableError::codec("row field count does not match schema"));
    }
    let (encoded, prefix_end) = KeyCodec::encode_row_from_positions_validated(
        &compiled.key_types,
        row,
        &compiled.key_positions,
        compiled.bucket_key_fields,
    )?;
    let mut values = Vec::with_capacity(compiled.physical_columns);
    for (position, logical_type) in compiled.value_positions.iter().zip(&compiled.value_types) {
        values.push(ValueCodec::encode_validated(logical_type, &row[*position])?);
    }
    if values.is_empty() {
        values.push(vec![1]);
    }
    Ok((
        compiled.bucket_hash.bucket(&encoded[..prefix_end]),
        encoded,
        values,
    ))
}

fn assemble_projected_row(
    plan: &ProjectionPlan,
    key_values: Option<&[Value]>,
    columns: &[Option<Bytes>],
) -> Result<Vec<Value>> {
    let mut row = Vec::with_capacity(plan.sources.len());
    for source in &plan.sources {
        match source {
            ProjectedFieldSource::Key(key_index) => {
                row.push(key_values.expect("projection decoded key fields")[*key_index].clone());
            }
            ProjectedFieldSource::Value {
                projected_column,
                decoder,
            } => {
                let value = columns
                    .get(*projected_column)
                    .and_then(|value| value.as_ref())
                    .ok_or_else(|| TableError::codec("table row is missing a value column"))?;
                row.push(decoder.decode_bytes(value.clone())?);
            }
        }
    }
    Ok(row)
}

fn decode_value_columns(
    compiled: &CompiledTable,
    row: &mut [Value],
    columns: &[Option<Bytes>],
) -> Result<()> {
    for (column, (logical_type, position)) in compiled
        .value_types
        .iter()
        .zip(&compiled.value_positions)
        .enumerate()
    {
        let value = columns
            .get(column)
            .and_then(|value| value.as_ref())
            .ok_or_else(|| TableError::codec("table row is missing a value column"))?;
        row[*position] = ValueCodec::decode_bytes_validated(logical_type, value.clone())?;
    }
    Ok(())
}

fn build_projection<S: AsRef<str>>(
    backend: ReadBackend,
    name: &str,
    compiled: Arc<CompiledTable>,
    field_names: &[S],
) -> Result<TableProjection> {
    let (plan, read_options, scan_options) =
        build_projection_parts(name, Arc::clone(&compiled), field_names)?;
    Ok(TableProjection {
        backend,
        compiled,
        plan,
        read_options,
        scan_options,
    })
}

fn build_projection_parts<S: AsRef<str>>(
    name: &str,
    compiled: Arc<CompiledTable>,
    field_names: &[S],
) -> Result<(Arc<ProjectionPlan>, ReadOptions, ScanOptions)> {
    let fields = field_names
        .iter()
        .map(|name| {
            compiled
                .schema
                .fields
                .iter()
                .find(|field| field.name == name.as_ref())
                .cloned()
                .ok_or_else(|| {
                    TableError::InvalidSchema(format!(
                        "projection field '{}' does not exist",
                        name.as_ref()
                    ))
                })
        })
        .collect::<Result<Vec<_>>>()?;
    build_schema_projection_parts(name, compiled, &TableReadSchema::new(fields)?)
}

fn build_schema_projection(
    backend: ReadBackend,
    name: &str,
    compiled: Arc<CompiledTable>,
    read_schema: &TableReadSchema,
) -> Result<TableProjection> {
    let (plan, read_options, scan_options) =
        build_schema_projection_parts(name, Arc::clone(&compiled), read_schema)?;
    Ok(TableProjection {
        backend,
        compiled,
        plan,
        read_options,
        scan_options,
    })
}

pub(crate) fn build_schema_projection_parts(
    name: &str,
    compiled: Arc<CompiledTable>,
    read_schema: &TableReadSchema,
) -> Result<(Arc<ProjectionPlan>, ReadOptions, ScanOptions)> {
    read_schema.validate()?;
    let mut sources = Vec::with_capacity(read_schema.fields.len());
    let mut physical_columns = Vec::new();
    let mut has_key_fields = false;
    for selected in &read_schema.fields {
        let schema_position = compiled
            .schema
            .fields
            .iter()
            .position(|field| field.id == selected.id)
            .ok_or_else(|| {
                TableError::InvalidSchema(format!(
                    "projection field {} does not exist",
                    selected.id.0
                ))
            })?;
        let decoder = ValueProjection::compile_validated(
            &compiled.schema.fields[schema_position].logical_type,
            &selected.logical_type,
        )?;
        if let Some(key_index) = compiled
            .key_positions
            .iter()
            .position(|position| *position == schema_position)
        {
            sources.push(ProjectedFieldSource::Key(key_index));
            has_key_fields = true;
        } else {
            let physical_column = compiled
                .value_positions
                .iter()
                .position(|position| *position == schema_position)
                .expect("compiled table maps every non-key field");
            let projected_column = physical_columns.len();
            physical_columns.push(physical_column);
            sources.push(ProjectedFieldSource::Value {
                projected_column,
                decoder,
            });
        }
    }
    if physical_columns.is_empty() {
        physical_columns.push(0);
    }
    Ok((
        Arc::new(ProjectionPlan {
            sources,
            has_key_fields,
            read_schema: read_schema.clone(),
        }),
        ReadOptions::for_columns_in_family(name.to_string(), physical_columns.clone())
            .bound_to_column_family_schema(
                compiled.column_family_options.clone(),
                compiled.physical_columns,
            ),
        ScanOptions::for_columns(physical_columns)
            .with_column_family(name.to_string())
            .bound_to_column_family_schema(
                compiled.column_family_options.clone(),
                compiled.physical_columns,
            ),
    ))
}

#[cfg(feature = "ffi")]
pub(crate) fn build_scan_options_for_fields<S: AsRef<str>>(
    name: &str,
    compiled: Arc<CompiledTable>,
    field_names: &[S],
) -> Result<ScanOptions> {
    let (_, _, scan_options) = build_projection_parts(name, compiled, field_names)?;
    Ok(scan_options)
}

pub(crate) fn compile_table(
    metadata: TableMetadata,
    total_buckets: u32,
) -> Result<Arc<CompiledTable>> {
    metadata.validate()?;
    let column_family_options = ColumnFamilyOptions {
        metadata: Some(metadata.to_value()?),
        ..ColumnFamilyOptions::default()
    };
    let positions = metadata
        .schema
        .fields
        .iter()
        .enumerate()
        .map(|(position, field)| (field.id, position))
        .collect::<HashMap<FieldId, usize>>();
    let key_positions = metadata
        .layout
        .key_fields
        .iter()
        .map(|id| positions[id])
        .collect::<Vec<_>>();
    let key_types = key_positions
        .iter()
        .map(|position| metadata.schema.fields[*position].logical_type.clone())
        .collect::<Vec<_>>();
    let value_positions = metadata
        .layout
        .value_columns
        .iter()
        .map(|column| positions[&column.field_id])
        .collect::<Vec<_>>();
    let value_types = value_positions
        .iter()
        .map(|position| metadata.schema.fields[*position].logical_type.clone())
        .collect::<Vec<_>>();
    let list_columns = value_positions
        .iter()
        .enumerate()
        .filter_map(|(column, position)| {
            let field = &metadata.schema.fields[*position];
            matches!(field.logical_type.kind, crate::LogicalTypeKind::List { .. })
                .then(|| (field.name.clone(), (column as u16, *position)))
        })
        .collect();
    Ok(Arc::new(CompiledTable {
        schema: Arc::new(metadata.schema),
        column_family_options,
        key_positions,
        key_types,
        bucket_key_fields: metadata.layout.bucket_fields.len(),
        value_positions,
        value_types,
        physical_columns: metadata.layout.value_columns.len().max(1),
        bucket_hash: BucketHash::new(total_buckets)?,
        list_columns,
    }))
}

pub(crate) fn load_table_metadata(schema: &Schema, name: &str) -> Result<TableMetadata> {
    let id = schema
        .column_family_ids()
        .get(name)
        .copied()
        .ok_or_else(|| TableError::InvalidSchema(format!("unknown table '{name}'")))?;
    load_table_metadata_from_options(
        &schema.column_family_options_in_family(id),
        schema.num_columns_in_family(id),
        name,
    )
}

pub(crate) fn load_table_metadata_from_snapshot(
    snapshot: &ShardSnapshotMetadata,
    name: &str,
) -> Result<TableMetadata> {
    let family = snapshot
        .column_families
        .get(name)
        .ok_or_else(|| TableError::InvalidSchema(format!("unknown table '{name}'")))?;
    load_table_metadata_from_options(&family.options, Some(family.num_columns), name)
}

pub(crate) fn load_table_metadata_for_shard(
    config: &Config,
    shard: &ShardSnapshotRef,
    name: &str,
) -> Result<TableMetadata> {
    let snapshot =
        cobble::load_shard_snapshot_metadata(config, &shard.db_id, &shard.manifest_path)?;
    if snapshot.snapshot_id != shard.snapshot_id {
        return Err(TableError::InvalidSchema(format!(
            "shard manifest snapshot {} does not match assigned snapshot {}",
            snapshot.snapshot_id, shard.snapshot_id
        )));
    }
    load_table_metadata_from_snapshot(&snapshot, name)
}

pub(crate) fn table_metadata_from_shard_snapshot(
    snapshot: &ShardSnapshotMetadata,
) -> Result<std::collections::BTreeMap<String, TableMetadata>> {
    let mut tables = std::collections::BTreeMap::new();
    for (name, family) in &snapshot.column_families {
        let is_table = family
            .options
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.get("format"))
            .and_then(serde_json::Value::as_str)
            == Some(crate::metadata::TABLE_METADATA_FORMAT);
        if !is_table {
            continue;
        }
        tables.insert(
            name.clone(),
            load_table_metadata_from_options(&family.options, Some(family.num_columns), name)?,
        );
    }
    if tables.is_empty() {
        return Err(TableError::InvalidSchema(
            "table shard snapshot contains no table metadata".into(),
        ));
    }
    Ok(tables)
}

fn load_table_metadata_from_options(
    options: &ColumnFamilyOptions,
    num_columns: Option<usize>,
    name: &str,
) -> Result<TableMetadata> {
    let metadata = load_metadata(options)?;
    if num_columns != Some(metadata.layout.value_columns.len().max(1)) {
        return Err(TableError::InvalidSchema(format!(
            "table '{name}' has an incompatible physical column count"
        )));
    }
    Ok(metadata)
}

fn validate_bound(bucket: u16, key: Option<&TableKey>) -> Result<()> {
    if key.is_some_and(|key| key.inner.bucket != bucket) {
        return Err(TableError::codec(
            "table scan bound belongs to a different bucket",
        ));
    }
    Ok(())
}

fn load_metadata(options: &ColumnFamilyOptions) -> Result<TableMetadata> {
    let metadata = options
        .metadata
        .as_ref()
        .ok_or_else(|| TableError::InvalidSchema("column family is not a table".to_string()))?;
    TableMetadata::from_value(metadata)
}

pub(crate) fn validate_name(name: String) -> Result<String> {
    if name.is_empty() || name != name.trim() {
        return Err(TableError::InvalidSchema(
            "table name must be non-empty without surrounding whitespace".to_string(),
        ));
    }
    Ok(name)
}
