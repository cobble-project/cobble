#[cfg(feature = "ffi")]
use crate::list::encode_borrowed_list_for_write;
use crate::list::{
    LIST_OPERATOR_ID, ListConfig, decode_list_for_read, encode_list_for_write, list_operator,
    list_operator_from_metadata, transform_list_elements,
};
use crate::priority_queue::{
    PriorityQueue, priority_queue_column_family_name, priority_queue_column_family_options,
    validate_priority_queue_column_family,
};
use arc_swap::ArcSwapOption;
use bytes::Bytes;
use cobble::{
    BytesMergeOperator, ColumnEvolution, Config, Db, DbBuilder, DbIterator, Error,
    ExportSnapshotHandle, MemtableType, MergeOperatorResolver, ReadOptions, RecoveryMode, Result,
    ScanOptions, Schema, SchemaBuilder, ShardSnapshotMetadata, TransformSpec, VolumeDescriptor,
    WriteBatch, WriteOptions,
};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::ops::{Range, RangeInclusive};
use std::sync::Arc;

const DEFAULT_COLUMN_FAMILY_ID: u8 = 0;
const DEFAULT_COLUMN_FAMILY_NAME: &str = "default";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StructuredSchema {
    pub column_family_ids: BTreeMap<String, u8>,
    pub column_families: BTreeMap<u8, StructuredColumnFamilySchema>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StructuredColumnFamilySchema {
    pub columns: BTreeMap<u16, StructuredColumnType>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StructuredColumnType {
    #[default]
    Bytes,
    List(ListConfig),
}

impl StructuredColumnType {
    /// Adapt an element transform into a raw List-column schema transform.
    ///
    /// The returned callback can be registered on writers, readers, or standalone
    /// compactors. It preserves null/empty lists, element order/count, and original
    /// expiration timestamps, without filtering expired elements or applying caps.
    /// `config.preserve_element_ttl` must match the source and target List encoding;
    /// the other config fields do not affect this adapter.
    pub fn list_element_transform<F>(
        config: ListConfig,
        transform: F,
    ) -> impl Fn(Option<Bytes>) -> Result<Option<Bytes>> + Send + Sync + 'static
    where
        F: Fn(Bytes) -> Result<Bytes> + Send + Sync + 'static,
    {
        move |value| {
            value
                .map(|payload| {
                    transform_list_elements(payload, config.preserve_element_ttl, &transform)
                })
                .transpose()
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StructuredColumnValue {
    Bytes(Bytes),
    List(Vec<Bytes>),
}

impl StructuredColumnFamilySchema {
    fn structured_column_type(&self, column: u16) -> &StructuredColumnType {
        self.columns
            .get(&column)
            .unwrap_or(&StructuredColumnType::Bytes)
    }

    fn insert_column(&mut self, column: u16, column_type: StructuredColumnType) {
        let mut shifted = BTreeMap::new();
        for (existing_column, existing_type) in std::mem::take(&mut self.columns) {
            let shifted_column = if existing_column >= column {
                existing_column + 1
            } else {
                existing_column
            };
            shifted.insert(shifted_column, existing_type);
        }
        if !matches!(column_type, StructuredColumnType::Bytes) {
            shifted.insert(column, column_type);
        }
        self.columns = shifted;
    }

    fn delete_column(&mut self, column: u16) {
        let mut shifted = BTreeMap::new();
        for (existing_column, existing_type) in std::mem::take(&mut self.columns) {
            if existing_column == column {
                continue;
            }
            let shifted_column = if existing_column > column {
                existing_column - 1
            } else {
                existing_column
            };
            shifted.insert(shifted_column, existing_type);
        }
        self.columns = shifted;
    }

    fn set_column_type(&mut self, column: u16, column_type: StructuredColumnType) {
        if matches!(column_type, StructuredColumnType::Bytes) {
            self.columns.remove(&column);
        } else {
            self.columns.insert(column, column_type);
        }
    }
}

impl StructuredSchema {
    /// Returns structured column families keyed by public column-family name.
    ///
    /// The returned view always includes the default family, even when that family
    /// only relies on implicit `Bytes` columns and therefore has no explicit
    /// structured-column entries recorded internally.
    pub fn column_families(&self) -> BTreeMap<String, StructuredColumnFamilySchema> {
        let mut families = BTreeMap::new();
        families.insert(
            DEFAULT_COLUMN_FAMILY_NAME.to_string(),
            self.column_families
                .get(&DEFAULT_COLUMN_FAMILY_ID)
                .cloned()
                .unwrap_or_default(),
        );
        for (name, &id) in &self.column_family_ids {
            if name == DEFAULT_COLUMN_FAMILY_NAME {
                continue;
            }
            families.insert(
                name.clone(),
                self.column_families.get(&id).cloned().unwrap_or_default(),
            );
        }
        families
    }

    pub(crate) fn resolve_column_family_id(&self, column_family: Option<&str>) -> Result<u8> {
        match column_family {
            None => Ok(DEFAULT_COLUMN_FAMILY_ID),
            Some(column_family) if column_family == DEFAULT_COLUMN_FAMILY_NAME => {
                Ok(DEFAULT_COLUMN_FAMILY_ID)
            }
            Some(column_family) => self
                .column_family_ids
                .get(column_family)
                .copied()
                .ok_or_else(|| {
                    Error::IoError(format!("Unknown column family '{}'", column_family))
                }),
        }
    }

    pub(crate) fn projected(
        &self,
        column_family_id: u8,
        column_indices: Option<&[usize]>,
    ) -> StructuredColumnFamilySchema {
        let columns = self
            .column_families
            .get(&column_family_id)
            .map(|family| &family.columns);
        let Some(indices) = column_indices else {
            return columns
                .cloned()
                .map(|columns| StructuredColumnFamilySchema { columns })
                .unwrap_or_default();
        };
        let mut projected = BTreeMap::new();
        for (projected_idx, original_idx) in indices.iter().enumerate() {
            if let Some(column_type) =
                columns.and_then(|columns| columns.get(&(*original_idx as u16)))
            {
                projected.insert(projected_idx as u16, column_type.clone());
            }
        }
        StructuredColumnFamilySchema { columns: projected }
    }

    fn insert_structured_column(
        &mut self,
        column_family_id: u8,
        column: u16,
        column_type: StructuredColumnType,
    ) {
        self.column_families
            .entry(column_family_id)
            .or_default()
            .insert_column(column, column_type);
    }

    fn delete_structured_column(&mut self, column_family_id: u8, column: u16) {
        self.column_families
            .entry(column_family_id)
            .or_default()
            .delete_column(column);
    }

    pub(crate) fn project_structured_family(
        &self,
        column_family: Option<&str>,
        column_indices: Option<&[usize]>,
    ) -> Result<Arc<StructuredColumnFamilySchema>> {
        let column_family_id = self.resolve_column_family_id(column_family)?;
        Ok(Arc::new(self.projected(column_family_id, column_indices)))
    }
}

impl Default for StructuredSchema {
    fn default() -> Self {
        Self {
            column_family_ids: BTreeMap::from([(
                DEFAULT_COLUMN_FAMILY_NAME.to_string(),
                DEFAULT_COLUMN_FAMILY_ID,
            )]),
            column_families: BTreeMap::new(),
        }
    }
}

pub(crate) fn encode_for_write(
    schema: &StructuredSchema,
    column_family: Option<&str>,
    now_seconds: u32,
    column: u16,
    value: StructuredColumnValue,
    ttl_seconds: Option<u32>,
) -> Result<Bytes> {
    let column_family_id = schema.resolve_column_family_id(column_family)?;
    match (
        schema
            .column_families
            .get(&column_family_id)
            .map(|family| family.structured_column_type(column))
            .unwrap_or(&StructuredColumnType::Bytes),
        value,
    ) {
        (StructuredColumnType::Bytes, StructuredColumnValue::Bytes(value)) => Ok(value),
        (StructuredColumnType::List(config), StructuredColumnValue::List(elements)) => {
            encode_list_for_write(elements, config, ttl_seconds, now_seconds)
        }
        (_, _) => Err(Error::InputError(format!(
            "column {} expects a different type of value",
            column,
        ))),
    }
}

#[cfg(feature = "ffi")]
fn ensure_list_column(
    schema: &StructuredSchema,
    column_family: Option<&str>,
    column: u16,
) -> Result<()> {
    let column_family_id = schema.resolve_column_family_id(column_family)?;
    match schema
        .column_families
        .get(&column_family_id)
        .map(|family| family.structured_column_type(column))
        .unwrap_or(&StructuredColumnType::Bytes)
    {
        StructuredColumnType::List(_) => Ok(()),
        StructuredColumnType::Bytes => Err(Error::InputError(format!(
            "column {} is not a LIST column",
            column,
        ))),
    }
}

pub(crate) fn ensure_bytes_column(
    schema: &StructuredSchema,
    column_family: Option<&str>,
    column: u16,
) -> Result<()> {
    let column_family_id = schema.resolve_column_family_id(column_family)?;
    match schema
        .column_families
        .get(&column_family_id)
        .map(|family| family.structured_column_type(column))
        .unwrap_or(&StructuredColumnType::Bytes)
    {
        StructuredColumnType::Bytes => Ok(()),
        StructuredColumnType::List(_) => Err(Error::InputError(format!(
            "column {} is not a BYTES column",
            column,
        ))),
    }
}

#[cfg(feature = "ffi")]
pub(crate) fn list_column_config(
    schema: &StructuredSchema,
    column_family: Option<&str>,
    column: u16,
) -> Result<ListConfig> {
    let column_family_id = schema.resolve_column_family_id(column_family)?;
    match schema
        .column_families
        .get(&column_family_id)
        .map(|family| family.structured_column_type(column))
        .unwrap_or(&StructuredColumnType::Bytes)
    {
        StructuredColumnType::List(config) => Ok(config.clone()),
        StructuredColumnType::Bytes => Err(Error::InputError(format!(
            "column {} is not a LIST column",
            column,
        ))),
    }
}

pub(crate) fn decode_row(
    schema: &StructuredColumnFamilySchema,
    now_seconds: u32,
    columns: Vec<Option<Bytes>>,
) -> Result<Vec<Option<StructuredColumnValue>>> {
    columns
        .into_iter()
        .enumerate()
        .map(|(idx, column)| {
            let Some(raw) = column else {
                return Ok(None);
            };
            match schema.structured_column_type(idx as u16) {
                StructuredColumnType::Bytes => Ok(Some(StructuredColumnValue::Bytes(raw))),
                StructuredColumnType::List(config) => Ok(Some(StructuredColumnValue::List(
                    decode_list_for_read(&raw, config, now_seconds)?,
                ))),
            }
        })
        .collect()
}

pub(crate) fn load_structured_schema_from_cobble_schema(
    schema: &Schema,
) -> Result<StructuredSchema> {
    let mut structured_schema = StructuredSchema {
        column_family_ids: schema.column_family_ids(),
        ..StructuredSchema::default()
    };
    let column_family_ids = structured_schema.column_family_ids.clone();
    for (column_family, num_columns) in schema.column_families() {
        let column_family_id = column_family_ids
            .get(&column_family)
            .copied()
            .ok_or_else(|| {
                Error::FileFormatError(format!("missing column family id for {}", column_family))
            })?;
        let operator_ids = if column_family == DEFAULT_COLUMN_FAMILY_NAME {
            schema.all_operator_ids()
        } else {
            schema.operator_ids_in_family(&column_family)?
        };
        let mut columns = BTreeMap::new();
        for column_idx in 0..num_columns {
            let operator_id = operator_ids
                .get(column_idx)
                .map(|s| s.as_str())
                .unwrap_or("");
            if operator_id == LIST_OPERATOR_ID {
                let metadata_value = schema
                    .column_metadata_at(Some(column_family.as_str()), column_idx)?
                    .ok_or_else(|| {
                        Error::FileFormatError(format!(
                            "list column {} in column family {} missing metadata",
                            column_idx, column_family
                        ))
                    })?;
                let config = serde_json::from_value::<ListConfig>(metadata_value.clone()).map_err(
                    |err| {
                        Error::FileFormatError(format!(
                            "failed to decode list config at column {} in column family {}: {}",
                            column_idx, column_family, err
                        ))
                    },
                )?;
                columns.insert(column_idx as u16, StructuredColumnType::List(config));
            }
        }
        structured_schema
            .column_families
            .insert(column_family_id, StructuredColumnFamilySchema { columns });
    }
    Ok(structured_schema)
}

pub(crate) fn combined_resolver(
    custom: Option<Arc<dyn MergeOperatorResolver>>,
) -> Arc<dyn MergeOperatorResolver> {
    Arc::new(move |id: &str, metadata: Option<&JsonValue>| {
        if let Some(operator) = list_operator_from_metadata(id, metadata) {
            return Some(operator);
        }
        custom
            .as_ref()
            .and_then(|resolver| resolver.resolve(id, metadata))
    })
}

/// Returns a `MergeOperatorResolver` that can resolve all structured data type
/// merge operators (e.g. list) from their metadata.
pub fn structured_merge_operator_resolver() -> Arc<dyn MergeOperatorResolver> {
    combined_resolver(None)
}

/// Returns the merge operator IDs that `structured_merge_operator_resolver` can resolve.
pub fn structured_resolvable_operator_ids() -> Vec<String> {
    vec![LIST_OPERATOR_ID.to_string()]
}

// ── StructuredWriteBatch ────────────────────────────────────────────────────

/// Structured write batch wrapper.
///
/// Each operation is encoded and written into the inner `cobble::WriteBatch` immediately, so we
/// avoid a second typed-op staging buffer and an extra conversion pass at flush time.
/// The `*_bytes` lifetime helpers take an owned [`Bytes`] key. Byte values are
/// retained directly; list values are encoded once according to the schema.
pub struct StructuredWriteBatch {
    structured_schema: Arc<StructuredSchema>,
    now_seconds: u32,
    inner: WriteBatch,
}

impl StructuredWriteBatch {
    pub(crate) fn new(structured_schema: Arc<StructuredSchema>, now_seconds: u32) -> Self {
        Self {
            structured_schema,
            now_seconds,
            inner: WriteBatch::new(),
        }
    }

    fn encode(
        &self,
        column: u16,
        value: StructuredColumnValue,
        options: &StructuredWriteOptions,
    ) -> Result<Bytes> {
        encode_for_write(
            &self.structured_schema,
            options.column_family(),
            self.now_seconds,
            column,
            value,
            options.ttl_seconds(),
        )
    }

    pub fn put<K, V>(&mut self, bucket: u16, key: K, column: u16, value: V) -> Result<()>
    where
        K: AsRef<[u8]>,
        V: Into<StructuredColumnValue>,
    {
        self.put_with_options(
            bucket,
            key,
            column,
            value,
            &StructuredWriteOptions::default(),
        )
    }

    pub fn put_with_options<K, V>(
        &mut self,
        bucket: u16,
        key: K,
        column: u16,
        value: V,
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
        V: Into<StructuredColumnValue>,
    {
        self.put_bytes_with_options(
            bucket,
            Bytes::copy_from_slice(key.as_ref()),
            column,
            value,
            options,
        )
    }

    /// Lifetime helper for [`Self::put`]: transfer the key and structured value to the batch.
    pub fn put_bytes(
        &mut self,
        bucket: u16,
        key: Bytes,
        column: u16,
        value: impl Into<StructuredColumnValue>,
    ) -> Result<()> {
        self.put_bytes_with_options(
            bucket,
            key,
            column,
            value,
            &StructuredWriteOptions::default(),
        )
    }

    /// Lifetime helper for [`Self::put_with_options`]: reuse owned buffers while preserving list encoding.
    pub fn put_bytes_with_options(
        &mut self,
        bucket: u16,
        key: Bytes,
        column: u16,
        value: impl Into<StructuredColumnValue>,
        options: &StructuredWriteOptions,
    ) -> Result<()> {
        let encoded = self.encode(column, value.into(), options)?;
        self.inner
            .put_bytes_with_options(bucket, key, column, encoded, options.as_cobble());
        Ok(())
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn put_borrowed_bytes_with_options<K>(
        &mut self,
        bucket: u16,
        key: K,
        column: u16,
        value: &[u8],
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
    {
        ensure_bytes_column(&self.structured_schema, options.column_family(), column)?;
        self.inner
            .put_with_options(bucket, key, column, value, options.as_cobble());
        Ok(())
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn put_borrowed_list_with_options<K>(
        &mut self,
        bucket: u16,
        key: K,
        column: u16,
        elements: &[&[u8]],
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
    {
        let config = list_column_config(&self.structured_schema, options.column_family(), column)?;
        let encoded = encode_borrowed_list_for_write(
            elements,
            &config,
            options.ttl_seconds(),
            self.now_seconds,
        )?;
        self.inner.put_bytes_with_options(
            bucket,
            Bytes::copy_from_slice(key.as_ref()),
            column,
            encoded,
            options.as_cobble(),
        );
        Ok(())
    }

    pub fn delete<K>(&mut self, bucket: u16, key: K, column: u16)
    where
        K: AsRef<[u8]>,
    {
        self.delete_with_options(bucket, key, column, &StructuredWriteOptions::default());
    }

    pub fn delete_with_options<K>(
        &mut self,
        bucket: u16,
        key: K,
        column: u16,
        options: &StructuredWriteOptions,
    ) where
        K: AsRef<[u8]>,
    {
        self.inner
            .delete_with_options(bucket, key, column, options.as_cobble());
    }

    /// Lifetime helper for [`Self::delete`]: move the key into the batch.
    pub fn delete_bytes(&mut self, bucket: u16, key: Bytes, column: u16) {
        self.delete_bytes_with_options(bucket, key, column, &StructuredWriteOptions::default());
    }

    /// Lifetime helper for [`Self::delete_with_options`]: retain the key without copying.
    pub fn delete_bytes_with_options(
        &mut self,
        bucket: u16,
        key: Bytes,
        column: u16,
        options: &StructuredWriteOptions,
    ) {
        self.inner
            .delete_bytes_with_options(bucket, key, column, options.as_cobble());
    }

    pub fn merge<K, V>(&mut self, bucket: u16, key: K, column: u16, value: V) -> Result<()>
    where
        K: AsRef<[u8]>,
        V: Into<StructuredColumnValue>,
    {
        self.merge_with_options(
            bucket,
            key,
            column,
            value,
            &StructuredWriteOptions::default(),
        )
    }

    pub fn merge_with_options<K, V>(
        &mut self,
        bucket: u16,
        key: K,
        column: u16,
        value: V,
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
        V: Into<StructuredColumnValue>,
    {
        self.merge_bytes_with_options(
            bucket,
            Bytes::copy_from_slice(key.as_ref()),
            column,
            value,
            options,
        )
    }

    /// Lifetime helper for [`Self::merge`]: transfer the key and structured value to the batch.
    pub fn merge_bytes(
        &mut self,
        bucket: u16,
        key: Bytes,
        column: u16,
        value: impl Into<StructuredColumnValue>,
    ) -> Result<()> {
        self.merge_bytes_with_options(
            bucket,
            key,
            column,
            value,
            &StructuredWriteOptions::default(),
        )
    }

    /// Lifetime helper for [`Self::merge_with_options`]: reuse owned buffers while preserving list encoding.
    pub fn merge_bytes_with_options(
        &mut self,
        bucket: u16,
        key: Bytes,
        column: u16,
        value: impl Into<StructuredColumnValue>,
        options: &StructuredWriteOptions,
    ) -> Result<()> {
        let encoded = self.encode(column, value.into(), options)?;
        self.inner
            .merge_bytes_with_options(bucket, key, column, encoded, options.as_cobble());
        Ok(())
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn merge_borrowed_bytes_with_options<K>(
        &mut self,
        bucket: u16,
        key: K,
        column: u16,
        value: &[u8],
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
    {
        ensure_bytes_column(&self.structured_schema, options.column_family(), column)?;
        self.inner
            .merge_with_options(bucket, key, column, value, options.as_cobble());
        Ok(())
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn merge_borrowed_list_with_options<K>(
        &mut self,
        bucket: u16,
        key: K,
        column: u16,
        elements: &[&[u8]],
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
    {
        let config = list_column_config(&self.structured_schema, options.column_family(), column)?;
        let encoded = encode_borrowed_list_for_write(
            elements,
            &config,
            options.ttl_seconds(),
            self.now_seconds,
        )?;
        self.inner.merge_bytes_with_options(
            bucket,
            Bytes::copy_from_slice(key.as_ref()),
            column,
            encoded,
            options.as_cobble(),
        );
        Ok(())
    }

    pub(crate) fn into_inner(self) -> WriteBatch {
        self.inner
    }
}

// ── StructuredColumnValue conversions ───────────────────────────────────────

impl From<Bytes> for StructuredColumnValue {
    fn from(value: Bytes) -> Self {
        Self::Bytes(value)
    }
}

impl From<Vec<u8>> for StructuredColumnValue {
    fn from(value: Vec<u8>) -> Self {
        Self::Bytes(Bytes::from(value))
    }
}

impl From<Vec<Bytes>> for StructuredColumnValue {
    fn from(value: Vec<Bytes>) -> Self {
        Self::List(value)
    }
}

impl From<Vec<Vec<u8>>> for StructuredColumnValue {
    fn from(value: Vec<Vec<u8>>) -> Self {
        Self::List(value.into_iter().map(Bytes::from).collect())
    }
}

// ── StructuredDb (formerly DataStructureDb) ─────────────────────────────────

pub struct StructuredDb {
    db: Db,
    structured_schema: Arc<StructuredSchema>,
    default_write_options: StructuredWriteOptions,
    default_read_options: StructuredReadOptions,
    default_scan_options: StructuredScanOptions,
}

/// Builder for opening a structured database with runtime schema wiring.
pub struct StructuredDbBuilder {
    inner: DbBuilder,
}

impl StructuredDbBuilder {
    pub fn new(config: Config) -> Self {
        Self {
            inner: DbBuilder::new(config).merge_operator_resolver(combined_resolver(None)),
        }
    }

    pub fn bucket_ranges(mut self, bucket_ranges: Vec<RangeInclusive<u16>>) -> Self {
        self.inner = self.inner.bucket_ranges(bucket_ranges);
        self
    }

    pub fn db_id(mut self, db_id: impl Into<String>) -> Self {
        self.inner = self.inner.db_id(db_id);
        self
    }

    pub fn merge_operator_resolver(mut self, resolver: Arc<dyn MergeOperatorResolver>) -> Self {
        self.inner = self
            .inner
            .merge_operator_resolver(combined_resolver(Some(resolver)));
        self
    }

    /// Register a factory for raw single-column transform specifications.
    pub fn register_schema_transform<F, T>(
        mut self,
        transform_type: impl Into<String>,
        factory: F,
    ) -> Result<Self>
    where
        F: Fn(&[u8]) -> Result<T> + Send + Sync + 'static,
        T: Fn(Option<Bytes>) -> Result<Option<Bytes>> + Send + Sync + 'static,
    {
        self.inner = self
            .inner
            .register_schema_transform(transform_type, factory)?;
        Ok(self)
    }

    pub fn open(self) -> Result<StructuredDb> {
        StructuredDb::from_db(self.inner.open()?)
    }

    /// Always creates a fresh identity, ignoring builder db_id and ordinary bucket_ranges.
    pub fn open_new_with_snapshot(
        self,
        source_db_id: impl AsRef<str>,
        snapshot_id: u64,
        ranges: Option<Vec<RangeInclusive<u16>>>,
        storage_mode: cobble::ImportStorageMode,
    ) -> Result<StructuredDb> {
        StructuredDb::from_db(self.inner.open_new_with_snapshot(
            source_db_id,
            snapshot_id,
            ranges,
            storage_mode,
        )?)
    }

    /// Always creates a fresh identity, ignoring builder db_id and ordinary bucket_ranges.
    pub fn open_new_with_manifest_path(
        self,
        manifest_path: impl Into<String>,
        ranges: Option<Vec<RangeInclusive<u16>>>,
        storage_mode: cobble::ImportStorageMode,
    ) -> Result<StructuredDb> {
        StructuredDb::from_db(self.inner.open_new_with_manifest_path(
            manifest_path,
            ranges,
            storage_mode,
        )?)
    }

    pub fn resume(self) -> Result<StructuredDb> {
        StructuredDb::from_db(self.inner.resume()?)
    }

    pub fn resume_with_recovery_mode(self, recovery_mode: RecoveryMode) -> Result<StructuredDb> {
        StructuredDb::from_db(self.inner.resume_with_recovery_mode(recovery_mode)?)
    }

    pub fn resume_from_snapshot(self, snapshot_id: u64) -> Result<StructuredDb> {
        StructuredDb::from_db(self.inner.resume_from_snapshot(snapshot_id)?)
    }

    pub fn resume_from_snapshot_with_recovery_mode(
        self,
        snapshot_id: u64,
        recovery_mode: RecoveryMode,
    ) -> Result<StructuredDb> {
        StructuredDb::from_db(
            self.inner
                .resume_from_snapshot_with_recovery_mode(snapshot_id, recovery_mode)?,
        )
    }
}

#[derive(Clone, Debug)]
struct StructuredProjectionCacheEntry {
    schema: Arc<StructuredSchema>,
    projected_schema: Arc<StructuredColumnFamilySchema>,
}

fn resolve_structured_projection_cached(
    cache: &Arc<ArcSwapOption<StructuredProjectionCacheEntry>>,
    structured_schema: &Arc<StructuredSchema>,
    column_family: Option<&str>,
    column_indices: Option<&[usize]>,
) -> Result<Arc<StructuredColumnFamilySchema>> {
    if let Some(entry) = cache.load_full()
        && Arc::ptr_eq(&entry.schema, structured_schema)
    {
        return Ok(Arc::clone(&entry.projected_schema));
    }
    let projected = structured_schema.project_structured_family(column_family, column_indices)?;
    cache.store(Some(Arc::new(StructuredProjectionCacheEntry {
        schema: Arc::clone(structured_schema),
        projected_schema: Arc::clone(&projected),
    })));
    Ok(projected)
}

#[derive(Clone, Debug, Default)]
pub struct StructuredWriteOptions {
    inner: WriteOptions,
}

impl StructuredWriteOptions {
    pub fn with_ttl(ttl_seconds: u32) -> Self {
        Self {
            inner: WriteOptions::with_ttl(ttl_seconds),
        }
    }

    pub fn with_column_family(column_family: impl Into<String>) -> Self {
        Self {
            inner: WriteOptions::with_column_family(column_family),
        }
    }

    pub fn with_await_durable(mut self, await_durable: bool) -> Self {
        self.inner = self.inner.with_await_durable(await_durable);
        self
    }

    pub fn as_cobble(&self) -> &WriteOptions {
        &self.inner
    }

    pub fn into_cobble(self) -> WriteOptions {
        self.inner
    }

    pub fn ttl_seconds(&self) -> Option<u32> {
        self.inner.ttl_seconds
    }

    pub fn column_family(&self) -> Option<&str> {
        self.inner.column_family.as_deref()
    }

    pub fn await_durable(&self) -> bool {
        self.inner.await_durable
    }
}

impl From<WriteOptions> for StructuredWriteOptions {
    fn from(value: WriteOptions) -> Self {
        Self { inner: value }
    }
}

impl From<StructuredWriteOptions> for WriteOptions {
    fn from(value: StructuredWriteOptions) -> Self {
        value.inner
    }
}

#[derive(Clone, Debug)]
pub struct StructuredReadOptions {
    inner: ReadOptions,
    projected_schema_cache: Arc<ArcSwapOption<StructuredProjectionCacheEntry>>,
}

impl Default for StructuredReadOptions {
    fn default() -> Self {
        Self::from(ReadOptions::default())
    }
}

impl StructuredReadOptions {
    pub fn for_column(column_index: usize) -> Self {
        Self::from(ReadOptions::for_column(column_index))
    }

    pub fn for_columns(column_indices: Vec<usize>) -> Self {
        Self::from(ReadOptions::for_columns(column_indices))
    }

    pub fn for_column_in_family(column_family: impl Into<String>, column_index: usize) -> Self {
        Self::from(ReadOptions::for_column_in_family(
            column_family,
            column_index,
        ))
    }

    pub fn for_columns_in_family(
        column_family: impl Into<String>,
        column_indices: Vec<usize>,
    ) -> Self {
        Self::from(ReadOptions::for_columns_in_family(
            column_family,
            column_indices,
        ))
    }

    pub fn with_column_family(mut self, column_family: impl Into<String>) -> Self {
        self.inner = self.inner.with_column_family(column_family);
        self.projected_schema_cache = Arc::new(ArcSwapOption::empty());
        self
    }

    pub fn as_cobble(&self) -> &ReadOptions {
        &self.inner
    }

    pub fn into_cobble(self) -> ReadOptions {
        self.inner
    }

    pub(crate) fn resolve_projected_schema_cached(
        &self,
        structured_schema: &Arc<StructuredSchema>,
    ) -> Result<Arc<StructuredColumnFamilySchema>> {
        resolve_structured_projection_cached(
            &self.projected_schema_cache,
            structured_schema,
            self.inner.column_family.as_deref(),
            self.inner.column_indices.as_deref(),
        )
    }
}

impl From<ReadOptions> for StructuredReadOptions {
    fn from(value: ReadOptions) -> Self {
        Self {
            inner: value,
            projected_schema_cache: Arc::new(ArcSwapOption::empty()),
        }
    }
}

impl From<StructuredReadOptions> for ReadOptions {
    fn from(value: StructuredReadOptions) -> Self {
        value.inner
    }
}

#[derive(Clone, Debug)]
pub struct StructuredScanOptions {
    inner: ScanOptions,
    projected_schema_cache: Arc<ArcSwapOption<StructuredProjectionCacheEntry>>,
}

impl Default for StructuredScanOptions {
    fn default() -> Self {
        Self::from(ScanOptions::default())
    }
}

impl StructuredScanOptions {
    pub fn for_column(column_index: usize) -> Self {
        Self::from(ScanOptions::for_column(column_index))
    }

    pub fn for_columns(column_indices: Vec<usize>) -> Self {
        Self::from(ScanOptions::for_columns(column_indices))
    }

    pub fn with_column_family(mut self, column_family: impl Into<String>) -> Self {
        self.inner = self.inner.with_column_family(column_family);
        self.projected_schema_cache = Arc::new(ArcSwapOption::empty());
        self
    }

    pub fn with_preload_scan_cursor_block(mut self, enabled: bool) -> Self {
        self.inner = self.inner.with_preload_scan_cursor_block(enabled);
        self
    }

    /// Structured wrapper around `ScanOptions::with_stop_at_block_boundary`.
    ///
    /// When enabled, scans pause after crossing the next physical storage
    /// boundary and expose that pause through the underlying iterator's
    /// `stopped_at_block_boundary()` signal. Callers can then return the
    /// partial batch, clear the stop, and continue scanning from the same
    /// position.
    pub fn with_stop_at_block_boundary(mut self, enabled: bool) -> Self {
        self.inner = self.inner.with_stop_at_block_boundary(enabled);
        self
    }

    pub fn as_cobble(&self) -> &ScanOptions {
        &self.inner
    }

    pub fn into_cobble(self) -> ScanOptions {
        self.inner
    }

    pub(crate) fn resolve_projected_schema_cached(
        &self,
        structured_schema: &Arc<StructuredSchema>,
    ) -> Result<Arc<StructuredColumnFamilySchema>> {
        resolve_structured_projection_cached(
            &self.projected_schema_cache,
            structured_schema,
            self.inner.column_family.as_deref(),
            self.inner.column_indices.as_deref(),
        )
    }
}

impl From<ScanOptions> for StructuredScanOptions {
    fn from(value: ScanOptions) -> Self {
        Self {
            inner: value,
            projected_schema_cache: Arc::new(ArcSwapOption::empty()),
        }
    }
}

impl From<StructuredScanOptions> for ScanOptions {
    fn from(value: StructuredScanOptions) -> Self {
        value.inner
    }
}

pub trait StructuredSchemaOwner {
    fn current_structured_schema(&self) -> StructuredSchema;
    fn begin_core_schema_update(&self) -> SchemaBuilder;
    fn install_committed_structured_schema(&mut self, schema: StructuredSchema)
    -> StructuredSchema;
}

pub struct StructuredSchemaBuilder<'a, O: StructuredSchemaOwner> {
    owner: &'a mut O,
    schema: StructuredSchema,
    inner: Option<SchemaBuilder>,
    pending_error: Option<Error>,
}

impl<'a, O: StructuredSchemaOwner> StructuredSchemaBuilder<'a, O> {
    pub fn new(owner: &'a mut O) -> Self {
        let schema = owner.current_structured_schema();
        let inner = owner.begin_core_schema_update();
        Self {
            owner,
            schema,
            inner: Some(inner),
            pending_error: None,
        }
    }

    pub fn add_bytes_column(&mut self, column_family: Option<String>, column: u16) -> &mut Self {
        let Some((column_family_name, core_column_family)) =
            self.normalize_column_family_or_record_error(column_family)
        else {
            return self;
        };
        let Some(column_family_id) = self.apply_inner(|inner| {
            let column_family_id = match core_column_family.as_ref() {
                Some(column_family) => inner.ensure_column_family_exists(column_family.clone())?,
                None => DEFAULT_COLUMN_FAMILY_ID,
            };
            inner.add_column(
                column as usize,
                Some(Arc::new(BytesMergeOperator)),
                None,
                core_column_family.clone(),
            )?;
            Ok(column_family_id)
        }) else {
            return self;
        };
        self.sync_structured_column_family_id(&column_family_name, column_family_id);
        if let Some(column_family_id) =
            self.structured_column_family_id_or_record_error(&column_family_name)
        {
            self.schema.insert_structured_column(
                column_family_id,
                column,
                StructuredColumnType::Bytes,
            );
        }
        self
    }

    pub fn add_list_column(
        &mut self,
        column_family: Option<String>,
        column: u16,
        config: ListConfig,
    ) -> &mut Self {
        let Some((column_family_name, core_column_family)) =
            self.normalize_column_family_or_record_error(column_family)
        else {
            return self;
        };
        let Some(column_family_id) = self.apply_inner(|inner| {
            let column_family_id = match core_column_family.as_ref() {
                Some(column_family) => inner.ensure_column_family_exists(column_family.clone())?,
                None => DEFAULT_COLUMN_FAMILY_ID,
            };
            inner.add_column(
                column as usize,
                Some(list_operator(config.clone())),
                None,
                core_column_family.clone(),
            )?;
            Ok(column_family_id)
        }) else {
            return self;
        };
        self.sync_structured_column_family_id(&column_family_name, column_family_id);
        if let Some(column_family_id) =
            self.structured_column_family_id_or_record_error(&column_family_name)
        {
            self.schema.insert_structured_column(
                column_family_id,
                column,
                StructuredColumnType::List(config),
            );
        }
        self
    }

    pub fn delete_column(&mut self, column_family: Option<String>, column: u16) -> &mut Self {
        let Some((column_family_name, core_column_family)) =
            self.normalize_column_family_or_record_error(column_family)
        else {
            return self;
        };
        let Some(()) = self
            .apply_inner(|inner| inner.delete_column(core_column_family.clone(), column as usize))
        else {
            return self;
        };
        if let Some(column_family_id) =
            self.structured_column_family_id_or_record_error(&column_family_name)
        {
            self.schema
                .delete_structured_column(column_family_id, column);
        }
        self
    }

    /// Transform one existing column into `target_type` during this schema transition.
    ///
    /// The factory registered for `transform_id` receives an empty specification and
    /// returns a callback for the source column's raw optional bytes. The callback must
    /// return bytes valid for `target_type`. In particular,
    /// list transforms must preserve or produce Cobble's complete encoded list
    /// payload, including any element TTL information.
    pub fn transform_column(
        &mut self,
        column_family: Option<String>,
        column: u16,
        target_type: StructuredColumnType,
        transform_id: impl Into<String>,
    ) -> &mut Self {
        let Some((column_family_name, core_column_family)) =
            self.normalize_column_family_or_record_error(column_family)
        else {
            return self;
        };
        let transform_id = transform_id.into();
        let Some(()) = self.apply_inner(|inner| {
            let column_count = inner.num_columns_in_family(core_column_family.clone())?;
            let column_index = usize::from(column);
            if column_index >= column_count {
                return Err(Error::InvalidState(format!(
                    "Cannot transform column {} in column family {} with {} columns",
                    column, column_family_name, column_count
                )));
            }
            let columns = (0..column_count)
                .map(|source_index| ColumnEvolution::Source {
                    source_index,
                    transform: (source_index == column_index).then(|| TransformSpec {
                        transform_type: transform_id.clone(),
                        spec: Bytes::new(),
                    }),
                })
                .collect();
            inner.remap_columns(core_column_family.clone(), columns)?;
            apply_structured_column_type(
                inner,
                core_column_family.clone(),
                column_index,
                &target_type,
            )
        }) else {
            return self;
        };
        let Some(column_family_id) =
            self.structured_column_family_id_or_record_error(&column_family_name)
        else {
            return self;
        };
        self.schema
            .column_families
            .entry(column_family_id)
            .or_default()
            .set_column_type(column, target_type);
        self
    }

    pub fn set_column_family_options(
        &mut self,
        column_family: Option<String>,
        options: cobble::ColumnFamilyOptions,
    ) -> &mut Self {
        let Some((column_family_name, core_column_family)) =
            self.normalize_column_family_or_record_error(column_family)
        else {
            return self;
        };
        let Some(column_family_id) = self.apply_inner(|inner| {
            let column_family_id = match core_column_family.as_ref() {
                Some(column_family) => inner.ensure_column_family_exists(column_family.clone())?,
                None => DEFAULT_COLUMN_FAMILY_ID,
            };
            inner.set_column_family_options(core_column_family.clone(), options.clone())?;
            Ok(column_family_id)
        }) else {
            return self;
        };
        self.sync_structured_column_family_id(&column_family_name, column_family_id);
        self
    }

    pub fn current_schema(&self) -> &StructuredSchema {
        &self.schema
    }

    fn ensure_structured_column_family_id(&self, column_family: &str) -> Result<u8> {
        if column_family == DEFAULT_COLUMN_FAMILY_NAME {
            return Ok(DEFAULT_COLUMN_FAMILY_ID);
        }
        self.schema
            .column_family_ids
            .get(column_family)
            .copied()
            .ok_or_else(|| {
                Error::InvalidState(format!(
                    "structured schema missing column family id for {}",
                    column_family
                ))
            })
    }

    fn sync_structured_column_family_id(&mut self, column_family: &str, column_family_id: u8) {
        if column_family == DEFAULT_COLUMN_FAMILY_NAME {
            return;
        }
        self.schema
            .column_family_ids
            .insert(column_family.to_string(), column_family_id);
        self.schema
            .column_families
            .entry(column_family_id)
            .or_default();
    }

    fn normalize_column_family_or_record_error(
        &mut self,
        column_family: Option<String>,
    ) -> Option<(String, Option<String>)> {
        match normalize_structured_column_family_name(column_family) {
            Ok(names) => Some(names),
            Err(err) => {
                self.pending_error = Some(err);
                None
            }
        }
    }

    fn structured_column_family_id_or_record_error(&mut self, column_family: &str) -> Option<u8> {
        match self.ensure_structured_column_family_id(column_family) {
            Ok(column_family_id) => Some(column_family_id),
            Err(err) => {
                self.pending_error = Some(err);
                None
            }
        }
    }

    pub fn commit(&mut self) -> Result<StructuredSchema> {
        if let Some(err) = self.pending_error.take() {
            // Drop the inner schema builder immediately so its DB access guard
            // is released even when commit fails.
            self.inner.take();
            return Err(err);
        }
        let inner = self
            .inner
            .take()
            .ok_or_else(|| Error::InvalidState("schema builder already committed".to_string()))?;
        inner.commit();
        Ok(self
            .owner
            .install_committed_structured_schema(self.schema.clone()))
    }

    fn apply_inner<T, F>(&mut self, f: F) -> Option<T>
    where
        F: FnOnce(&mut SchemaBuilder) -> Result<T>,
    {
        if self.pending_error.is_some() {
            return None;
        }
        let Some(inner) = self.inner.as_mut() else {
            self.pending_error = Some(Error::InvalidState(
                "schema builder already committed".to_string(),
            ));
            return None;
        };
        match f(inner) {
            Ok(value) => Some(value),
            Err(err) => {
                self.pending_error = Some(err);
                None
            }
        }
    }
}

fn normalize_structured_column_family_name(
    column_family: Option<String>,
) -> Result<(String, Option<String>)> {
    let normalized = match column_family {
        Some(column_family) => {
            let normalized = column_family.trim().to_string();
            if normalized.is_empty() {
                return Err(Error::InvalidState(
                    "column family name cannot be empty".to_string(),
                ));
            }
            normalized
        }
        None => DEFAULT_COLUMN_FAMILY_NAME.to_string(),
    };
    let core_column_family = if normalized == DEFAULT_COLUMN_FAMILY_NAME {
        None
    } else {
        Some(normalized.clone())
    };
    Ok((normalized, core_column_family))
}

impl StructuredDb {
    fn from_db(db: Db) -> Result<Self> {
        let structured_schema = Arc::new(load_structured_schema_from_cobble_schema(
            &db.current_schema(),
        )?);
        Ok(Self {
            db,
            structured_schema,
            default_write_options: StructuredWriteOptions::default(),
            default_read_options: StructuredReadOptions::default(),
            default_scan_options: StructuredScanOptions::default(),
        })
    }

    fn reset_default_options(&mut self) {
        self.default_write_options = StructuredWriteOptions::default();
        self.default_read_options = StructuredReadOptions::default();
        self.default_scan_options = StructuredScanOptions::default();
    }

    pub fn open(config: Config, bucket_ranges: Vec<RangeInclusive<u16>>) -> Result<Self> {
        Self::from_db(Db::open(config, bucket_ranges)?)
    }

    /// Import into a fresh DB identity; ranges do not come from ordinary bucket_ranges.
    pub fn open_new_with_snapshot(
        config: Config,
        source_db_id: impl AsRef<str>,
        snapshot_id: u64,
        ranges: Option<Vec<RangeInclusive<u16>>>,
        storage_mode: cobble::ImportStorageMode,
    ) -> Result<Self> {
        Self::open_new_with_snapshot_with_resolver(
            config,
            source_db_id,
            snapshot_id,
            ranges,
            storage_mode,
            None,
        )
    }

    pub fn open_new_with_snapshot_with_resolver(
        config: Config,
        source_db_id: impl AsRef<str>,
        snapshot_id: u64,
        ranges: Option<Vec<RangeInclusive<u16>>>,
        storage_mode: cobble::ImportStorageMode,
        resolver: Option<Arc<dyn MergeOperatorResolver>>,
    ) -> Result<Self> {
        Self::from_db(Db::open_new_with_snapshot_with_resolver(
            config,
            source_db_id,
            snapshot_id,
            ranges,
            storage_mode,
            Some(combined_resolver(resolver)),
        )?)
    }

    pub fn open_new_with_manifest_path(
        config: Config,
        manifest_path: impl Into<String>,
        ranges: Option<Vec<RangeInclusive<u16>>>,
        storage_mode: cobble::ImportStorageMode,
    ) -> Result<Self> {
        Self::open_new_with_manifest_path_with_resolver(
            config,
            manifest_path,
            ranges,
            storage_mode,
            None,
        )
    }

    pub fn open_new_with_manifest_path_with_resolver(
        config: Config,
        manifest_path: impl Into<String>,
        ranges: Option<Vec<RangeInclusive<u16>>>,
        storage_mode: cobble::ImportStorageMode,
        resolver: Option<Arc<dyn MergeOperatorResolver>>,
    ) -> Result<Self> {
        Self::from_db(Db::open_new_with_manifest_path_with_resolver(
            config,
            manifest_path,
            ranges,
            storage_mode,
            Some(combined_resolver(resolver)),
        )?)
    }

    pub fn resume(config: Config, db_id: impl Into<String>) -> Result<Self> {
        Self::resume_with_resolver(config, db_id, None)
    }

    pub fn resume_with_resolver(
        config: Config,
        db_id: impl Into<String>,
        resolver: Option<Arc<dyn MergeOperatorResolver>>,
    ) -> Result<Self> {
        Self::from_db(Db::resume_with_resolver(
            config,
            db_id,
            Some(combined_resolver(resolver)),
        )?)
    }

    /// Resume the latest snapshot using the requested WAL recovery behavior.
    pub fn resume_with_recovery_mode(
        config: Config,
        db_id: impl Into<String>,
        recovery_mode: RecoveryMode,
    ) -> Result<Self> {
        Self::from_db(Db::resume_with_recovery_mode_and_resolver(
            config,
            db_id,
            recovery_mode,
            Some(combined_resolver(None)),
        )?)
    }

    /// Resume an exact historical snapshot without replaying WAL.
    pub fn resume_from_snapshot(
        config: Config,
        snapshot_id: u64,
        db_id: impl Into<String>,
    ) -> Result<Self> {
        Self::resume_from_snapshot_with_resolver(config, snapshot_id, db_id, None)
    }

    /// Resume an exact historical snapshot with a custom merge-operator resolver.
    pub fn resume_from_snapshot_with_resolver(
        config: Config,
        snapshot_id: u64,
        db_id: impl Into<String>,
        resolver: Option<Arc<dyn MergeOperatorResolver>>,
    ) -> Result<Self> {
        Self::from_db(Db::resume_from_snapshot_with_resolver(
            config,
            snapshot_id,
            db_id,
            Some(combined_resolver(resolver)),
        )?)
    }

    /// Resume a selected snapshot using the requested WAL recovery behavior.
    pub fn resume_from_snapshot_with_recovery_mode(
        config: Config,
        snapshot_id: u64,
        db_id: impl Into<String>,
        recovery_mode: RecoveryMode,
    ) -> Result<Self> {
        Self::from_db(Db::resume_from_snapshot_with_recovery_mode_and_resolver(
            config,
            snapshot_id,
            db_id,
            recovery_mode,
            Some(combined_resolver(None)),
        )?)
    }

    pub fn expand_bucket(
        &self,
        source_db_id: impl Into<String>,
        snapshot_id: Option<u64>,
        ranges: Option<Vec<RangeInclusive<u16>>>,
    ) -> Result<u64> {
        self.db.expand_bucket(source_db_id, snapshot_id, ranges)
    }

    pub fn expand_bucket_with_storage_mode(
        &self,
        source_db_id: impl Into<String>,
        snapshot_id: Option<u64>,
        ranges: Option<Vec<RangeInclusive<u16>>>,
        storage_mode: cobble::ImportStorageMode,
    ) -> Result<u64> {
        self.db
            .expand_bucket_with_storage_mode(source_db_id, snapshot_id, ranges, storage_mode)
    }

    /// Expands buckets with explicit storage and immediate snapshot policies.
    pub fn expand_bucket_with_options(
        &self,
        source_db_id: impl Into<String>,
        snapshot_id: Option<u64>,
        ranges: Option<Vec<RangeInclusive<u16>>>,
        storage_mode: cobble::ImportStorageMode,
        options: cobble::RescaleOptions,
    ) -> Result<u64> {
        self.db
            .expand_bucket_with_options(source_db_id, snapshot_id, ranges, storage_mode, options)
    }

    pub fn expand_bucket_from_manifest(
        &self,
        source_db_id: impl Into<String>,
        source_manifest_path: impl Into<String>,
        ranges: Option<Vec<RangeInclusive<u16>>>,
        storage_mode: cobble::ImportStorageMode,
    ) -> Result<u64> {
        self.db.expand_bucket_from_manifest(
            source_db_id,
            source_manifest_path,
            ranges,
            storage_mode,
        )
    }

    /// Expands from a manifest with optional immediate snapshots around cutover.
    pub fn expand_bucket_from_manifest_with_options(
        &self,
        source_db_id: impl Into<String>,
        source_manifest_path: impl Into<String>,
        ranges: Option<Vec<RangeInclusive<u16>>>,
        storage_mode: cobble::ImportStorageMode,
        options: cobble::RescaleOptions,
    ) -> Result<u64> {
        self.db.expand_bucket_from_manifest_with_options(
            source_db_id,
            source_manifest_path,
            ranges,
            storage_mode,
            options,
        )
    }

    pub fn shrink_bucket(&self, ranges: Vec<RangeInclusive<u16>>) -> Result<u64> {
        self.db.shrink_bucket(ranges)
    }

    /// Returns no pre-operation snapshot when `snapshot_before` is disabled.
    pub fn shrink_bucket_with_options(
        &self,
        ranges: Vec<RangeInclusive<u16>>,
        options: cobble::RescaleOptions,
    ) -> Result<Option<u64>> {
        self.db.shrink_bucket_with_options(ranges, options)
    }

    pub fn wait_for_import_adoption(&self, timeout: std::time::Duration) -> Result<()> {
        self.db.wait_for_import_adoption(timeout)
    }

    pub fn id(&self) -> &str {
        self.db.id()
    }

    /// Returns the native Cobble metric samples for this structured database.
    pub fn metrics(&self) -> Vec<cobble::MetricSample> {
        self.db.metrics()
    }

    /// Adjust shared limits as in [Db::reconfigure_memory]. Finish reads, writes and scans first.
    pub fn reconfigure_memory(&self, budget: cobble::MemoryBudget) -> Result<()> {
        self.db.reconfigure_memory(budget)
    }

    /// Current memory targets and usage across all column families.
    pub fn memory_usage(&self) -> cobble::MemoryUsage {
        self.db.memory_usage()
    }

    pub fn current_schema(&self) -> StructuredSchema {
        self.structured_schema.as_ref().clone()
    }

    /// Register a factory for raw single-column transform specifications.
    pub fn register_schema_transform<F, T>(
        &self,
        transform_type: impl Into<String>,
        factory: F,
    ) -> Result<()>
    where
        F: Fn(&[u8]) -> Result<T> + Send + Sync + 'static,
        T: Fn(Option<Bytes>) -> Result<Option<Bytes>> + Send + Sync + 'static,
    {
        self.db.register_schema_transform(transform_type, factory)
    }

    pub fn update_schema(&mut self) -> StructuredSchemaBuilder<'_, Self> {
        StructuredSchemaBuilder::new(self)
    }

    pub fn new_priority_queue<'a>(
        &'a mut self,
        name: impl Into<String>,
    ) -> Result<PriorityQueue<'a>> {
        let normalized_name = priority_queue_column_family_name(name.into())?;
        if self
            .db
            .current_schema()
            .column_family_ids()
            .contains_key(normalized_name.as_str())
        {
            return Err(Error::InvalidState(format!(
                "priority queue '{}' already exists",
                normalized_name
            )));
        }

        let mut builder = self.update_schema();
        builder.add_bytes_column(Some(normalized_name.clone()), 0);
        builder.set_column_family_options(
            Some(normalized_name.clone()),
            priority_queue_column_family_options(),
        );
        builder.commit()?;
        let column_family_id = self
            .current_schema()
            .resolve_column_family_id(Some(normalized_name.as_str()))?;

        Ok(PriorityQueue::from_column_family(
            self,
            normalized_name,
            column_family_id,
        ))
    }

    pub fn get_priority_queue<'a>(&'a self, name: impl Into<String>) -> Result<PriorityQueue<'a>> {
        let normalized_name = priority_queue_column_family_name(name.into())?;
        let column_family_id = validate_priority_queue_column_family(
            self.db.current_schema().as_ref(),
            normalized_name.as_str(),
        )?;
        Ok(PriorityQueue::from_column_family(
            self,
            normalized_name,
            column_family_id,
        ))
    }

    pub fn get_or_new_priority_queue<'a>(
        &'a mut self,
        name: impl Into<String>,
    ) -> Result<PriorityQueue<'a>> {
        let normalized_name = priority_queue_column_family_name(name.into())?;
        if self
            .db
            .current_schema()
            .column_family_ids()
            .contains_key(normalized_name.as_str())
        {
            let column_family_id = validate_priority_queue_column_family(
                self.db.current_schema().as_ref(),
                normalized_name.as_str(),
            )?;
            return Ok(PriorityQueue::from_column_family(
                self,
                normalized_name,
                column_family_id,
            ));
        } else {
            let mut builder = self.update_schema();
            builder.add_bytes_column(Some(normalized_name.clone()), 0);
            builder.set_column_family_options(
                Some(normalized_name.clone()),
                priority_queue_column_family_options(),
            );
            builder.commit()?;
        }
        let column_family_id = self
            .current_schema()
            .resolve_column_family_id(Some(normalized_name.as_str()))?;

        Ok(PriorityQueue::from_column_family(
            self,
            normalized_name,
            column_family_id,
        ))
    }

    pub fn reload_schema(&mut self) -> Result<()> {
        let schema = load_structured_schema_from_cobble_schema(&self.db.current_schema())?;
        self.structured_schema = Arc::new(schema);
        self.reset_default_options();
        Ok(())
    }

    pub fn apply_schema(
        &mut self,
        structured_schema: StructuredSchema,
    ) -> Result<StructuredSchema> {
        persist_structured_schema_on_db(&self.db, &structured_schema)?;
        let reloaded = load_structured_schema_from_cobble_schema(&self.db.current_schema())?;
        self.structured_schema = Arc::new(reloaded.clone());
        self.reset_default_options();
        Ok(reloaded)
    }

    pub fn put<K, V>(&self, bucket: u16, key: K, column: u16, value: V) -> Result<()>
    where
        K: AsRef<[u8]>,
        V: Into<StructuredColumnValue>,
    {
        self.put_with_options(bucket, key, column, value, &self.default_write_options)
    }

    pub fn put_with_options<K, V>(
        &self,
        bucket: u16,
        key: K,
        column: u16,
        value: V,
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
        V: Into<StructuredColumnValue>,
    {
        let encoded = encode_for_write(
            &self.structured_schema,
            options.column_family(),
            self.db.now_seconds(),
            column,
            value.into(),
            options.ttl_seconds(),
        )?;
        self.db
            .put_with_options(bucket, key, column, encoded, options.as_cobble())
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn put_borrowed_bytes_with_options<K>(
        &self,
        bucket: u16,
        key: K,
        column: u16,
        value: &[u8],
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
    {
        ensure_bytes_column(&self.structured_schema, options.column_family(), column)?;
        self.db
            .put_with_options(bucket, key, column, value, options.as_cobble())
    }

    /// Writes byte-column entries through the core put-batch fast path.
    #[cfg(feature = "ffi")]
    pub(crate) fn put_bytes_batch_with_options<'a, I>(
        &self,
        bucket: u16,
        column: u16,
        entries: I,
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        I: IntoIterator<Item = (&'a [u8], &'a [u8])>,
    {
        ensure_bytes_column(&self.structured_schema, options.column_family(), column)?;
        self.db
            .put_column_batch_with_options(bucket, column, entries, options.as_cobble())
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn merge_bytes_batch_with_options<'a, I>(
        &self,
        bucket: u16,
        column: u16,
        entries: I,
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        I: IntoIterator<Item = (&'a [u8], &'a [u8])>,
    {
        ensure_bytes_column(&self.structured_schema, options.column_family(), column)?;
        self.db
            .merge_column_batch_with_options(bucket, column, entries, options.as_cobble())
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn put_encoded_list<K, B>(
        &self,
        bucket: u16,
        key: K,
        column: u16,
        encoded: B,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
        B: Into<Bytes>,
    {
        self.put_encoded_list_with_options(
            bucket,
            key,
            column,
            encoded,
            &self.default_write_options,
        )
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn put_encoded_list_with_options<K, B>(
        &self,
        bucket: u16,
        key: K,
        column: u16,
        encoded: B,
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
        B: Into<Bytes>,
    {
        ensure_list_column(&self.structured_schema, options.column_family(), column)?;
        self.db
            .put_with_options(bucket, key, column, encoded.into(), options.as_cobble())
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn put_borrowed_list_with_options<K>(
        &self,
        bucket: u16,
        key: K,
        column: u16,
        elements: &[&[u8]],
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
    {
        let config = list_column_config(&self.structured_schema, options.column_family(), column)?;
        let encoded = encode_borrowed_list_for_write(
            elements,
            &config,
            options.ttl_seconds(),
            self.db.now_seconds(),
        )?;
        self.db
            .put_with_options(bucket, key, column, encoded, options.as_cobble())
    }

    pub fn merge<K, V>(&self, bucket: u16, key: K, column: u16, value: V) -> Result<()>
    where
        K: AsRef<[u8]>,
        V: Into<StructuredColumnValue>,
    {
        self.merge_with_options(bucket, key, column, value, &self.default_write_options)
    }

    pub fn merge_with_options<K, V>(
        &self,
        bucket: u16,
        key: K,
        column: u16,
        value: V,
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
        V: Into<StructuredColumnValue>,
    {
        let encoded = encode_for_write(
            &self.structured_schema,
            options.column_family(),
            self.db.now_seconds(),
            column,
            value.into(),
            options.ttl_seconds(),
        )?;
        self.db
            .merge_with_options(bucket, key, column, encoded, options.as_cobble())
    }

    pub(crate) fn merge_borrowed_bytes_with_options<K>(
        &self,
        bucket: u16,
        key: K,
        column: u16,
        value: &[u8],
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
    {
        ensure_bytes_column(&self.structured_schema, options.column_family(), column)?;
        self.db
            .merge_with_options(bucket, key, column, value, options.as_cobble())
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn merge_encoded_list<K, B>(
        &self,
        bucket: u16,
        key: K,
        column: u16,
        encoded: B,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
        B: Into<Bytes>,
    {
        self.merge_encoded_list_with_options(
            bucket,
            key,
            column,
            encoded,
            &self.default_write_options,
        )
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn merge_encoded_list_with_options<K, B>(
        &self,
        bucket: u16,
        key: K,
        column: u16,
        encoded: B,
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
        B: Into<Bytes>,
    {
        ensure_list_column(&self.structured_schema, options.column_family(), column)?;
        self.db
            .merge_with_options(bucket, key, column, encoded.into(), options.as_cobble())
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn merge_borrowed_list_with_options<K>(
        &self,
        bucket: u16,
        key: K,
        column: u16,
        elements: &[&[u8]],
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
    {
        let config = list_column_config(&self.structured_schema, options.column_family(), column)?;
        let encoded = encode_borrowed_list_for_write(
            elements,
            &config,
            options.ttl_seconds(),
            self.db.now_seconds(),
        )?;
        self.db
            .merge_with_options(bucket, key, column, encoded, options.as_cobble())
    }

    pub fn delete<K>(&self, bucket: u16, key: K, column: u16) -> Result<()>
    where
        K: AsRef<[u8]>,
    {
        self.delete_with_options(bucket, key, column, &self.default_write_options)
    }

    pub fn delete_with_options<K>(
        &self,
        bucket: u16,
        key: K,
        column: u16,
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        K: AsRef<[u8]>,
    {
        self.db
            .delete_with_options(bucket, key, column, options.as_cobble())
    }

    /// Deletes the selected column for each key with the database's default options.
    pub fn delete_column_batch<'a, I>(&self, bucket: u16, column: u16, keys: I) -> Result<()>
    where
        I: IntoIterator<Item = &'a [u8]>,
    {
        self.delete_column_batch_with_options(bucket, column, keys, &self.default_write_options)
    }

    /// Deletes a single column for each key without encoding or materializing column values.
    pub fn delete_column_batch_with_options<'a, I>(
        &self,
        bucket: u16,
        column: u16,
        keys: I,
        options: &StructuredWriteOptions,
    ) -> Result<()>
    where
        I: IntoIterator<Item = &'a [u8]>,
    {
        self.db
            .delete_column_batch_with_options(bucket, column, keys, options.as_cobble())
    }

    pub fn new_write_batch(&self) -> StructuredWriteBatch {
        StructuredWriteBatch::new(Arc::clone(&self.structured_schema), self.db.now_seconds())
    }

    pub fn write_batch(&self, batch: StructuredWriteBatch) -> Result<()> {
        self.db.write_batch(batch.into_inner())
    }

    pub fn write_batch_with_options(
        &self,
        batch: StructuredWriteBatch,
        options: &StructuredWriteOptions,
    ) -> Result<()> {
        self.db
            .write_batch_with_options(batch.into_inner(), options.as_cobble())
    }

    pub fn get<K>(&self, bucket: u16, key: K) -> Result<Option<Vec<Option<StructuredColumnValue>>>>
    where
        K: AsRef<[u8]>,
    {
        self.get_with_options(bucket, key, &self.default_read_options)
    }

    pub fn multi_get<K>(
        &self,
        keys: &[(u16, K)],
    ) -> Result<Vec<Option<Vec<Option<StructuredColumnValue>>>>>
    where
        K: AsRef<[u8]>,
    {
        self.multi_get_with_options(keys, &self.default_read_options)
    }

    pub fn multi_get_with_options<K>(
        &self,
        keys: &[(u16, K)],
        options: &StructuredReadOptions,
    ) -> Result<Vec<Option<Vec<Option<StructuredColumnValue>>>>>
    where
        K: AsRef<[u8]>,
    {
        let raw_keys = keys
            .iter()
            .map(|(bucket, key)| (*bucket, key.as_ref()))
            .collect::<Vec<_>>();
        let projected_schema = options.resolve_projected_schema_cached(&self.structured_schema)?;
        self.db
            .multi_get_with_options(&raw_keys, options.as_cobble())?
            .into_iter()
            .map(|raw| {
                raw.map(|columns| decode_row(&projected_schema, 0, columns))
                    .transpose()
            })
            .collect()
    }

    pub fn get_with_options<K>(
        &self,
        bucket: u16,
        key: K,
        options: &StructuredReadOptions,
    ) -> Result<Option<Vec<Option<StructuredColumnValue>>>>
    where
        K: AsRef<[u8]>,
    {
        let raw = self
            .db
            .get_with_options(bucket, key.as_ref(), options.as_cobble())?;
        let projected_schema = options.resolve_projected_schema_cached(&self.structured_schema)?;
        raw.map(|columns| decode_row(&projected_schema, 0, columns))
            .transpose()
    }

    pub fn scan(&self, bucket: u16, range: Range<&[u8]>) -> Result<StructuredDbIterator> {
        self.scan_with_options(bucket, range, &self.default_scan_options)
    }

    pub fn scan_with_options(
        &self,
        bucket: u16,
        range: Range<&[u8]>,
        options: &StructuredScanOptions,
    ) -> Result<StructuredDbIterator> {
        let inner = self
            .db
            .scan_with_options(bucket, range, options.as_cobble())?;
        let projected_schema = options.resolve_projected_schema_cached(&self.structured_schema)?;
        Ok(StructuredDbIterator::new(inner, projected_schema, 0))
    }

    pub fn scan_bounds(
        &self,
        bucket: u16,
        start_key_inclusive: Option<&[u8]>,
        end_key_exclusive: Option<&[u8]>,
    ) -> Result<StructuredDbIterator> {
        self.scan_with_options_bounds(
            bucket,
            start_key_inclusive,
            end_key_exclusive,
            &self.default_scan_options,
        )
    }

    pub fn scan_with_options_bounds(
        &self,
        bucket: u16,
        start_key_inclusive: Option<&[u8]>,
        end_key_exclusive: Option<&[u8]>,
        options: &StructuredScanOptions,
    ) -> Result<StructuredDbIterator> {
        let inner = self.db.scan_with_options_bounds(
            bucket,
            start_key_inclusive,
            end_key_exclusive,
            options.as_cobble(),
        )?;
        let projected_schema = options.resolve_projected_schema_cached(&self.structured_schema)?;
        Ok(StructuredDbIterator::new(inner, projected_schema, 0))
    }

    pub fn snapshot(&self) -> Result<u64> {
        self.db.snapshot()
    }

    /// Switch this running handle to an exact historical snapshot.
    pub fn switch_to_snapshot(&mut self, snapshot_id: u64) -> Result<()> {
        self.db
            .switch_to_snapshot_with_resolver(snapshot_id, Some(combined_resolver(None)))?;
        self.reload_schema()
    }

    /// Change the memtable implementation for future rotations.
    ///
    /// `flush_current = false` leaves the active memtable untouched; `true` rotates a non-empty
    /// active memtable now through the normal flush path.
    pub fn switch_memtable_type(
        &self,
        memtable_type: MemtableType,
        flush_current: bool,
    ) -> Result<()> {
        self.db.switch_memtable_type(memtable_type, flush_current)
    }

    /// Mark all currently referenced READONLY files for asynchronous loading into primary
    /// storage.
    pub fn load_readonly_files_to_primary(&self) -> Result<usize> {
        self.db.load_readonly_files_to_primary()
    }

    pub fn snapshot_with_callback<F>(&self, callback: F) -> Result<u64>
    where
        F: Fn(Result<ShardSnapshotMetadata>) + Send + Sync + 'static,
    {
        self.db.snapshot_with_callback(callback)
    }

    pub fn cancel_snapshot(&self, snapshot_id: u64) -> Result<bool> {
        self.db.cancel_snapshot(snapshot_id)
    }

    /// Export a completed snapshot independently using the kernel upload runtime.
    pub fn export_snapshot(
        &self,
        snapshot_id: u64,
        destination: VolumeDescriptor,
    ) -> Result<ExportSnapshotHandle> {
        self.db.export_snapshot(snapshot_id, destination)
    }

    /// Capture current state as a standalone full snapshot in independent destination storage.
    pub fn snapshot_to(&self, destination: VolumeDescriptor) -> Result<ExportSnapshotHandle> {
        self.db.snapshot_to(destination)
    }

    pub fn expire_snapshot(&self, snapshot_id: u64) -> Result<bool> {
        self.db.expire_snapshot(snapshot_id)
    }

    pub fn retain_snapshot(&self, snapshot_id: u64) -> bool {
        self.db.retain_snapshot(snapshot_id)
    }

    pub fn shard_snapshot_metadata(&self, snapshot_id: u64) -> Result<ShardSnapshotMetadata> {
        self.db.shard_snapshot_metadata(snapshot_id)
    }

    pub fn set_time(&self, next: u32) {
        self.db.set_time(next);
    }

    pub fn now_seconds(&self) -> u32 {
        self.db.now_seconds()
    }

    #[cfg(test)]
    pub(crate) fn get_raw_with_options(
        &self,
        bucket: u16,
        key: &[u8],
        options: &StructuredReadOptions,
    ) -> Result<Option<Vec<Option<Bytes>>>> {
        self.db.get_with_options(bucket, key, options.as_cobble())
    }

    pub(crate) fn scan_raw_bounds(
        &self,
        bucket: u16,
        start_key_inclusive: Option<&[u8]>,
        end_key_exclusive: Option<&[u8]>,
        options: &StructuredScanOptions,
    ) -> Result<DbIterator> {
        self.db.scan_with_options_bounds(
            bucket,
            start_key_inclusive,
            end_key_exclusive,
            options.as_cobble(),
        )
    }

    pub(crate) fn advance_column_family_truncation_cursor_by_id(
        &self,
        bucket: u16,
        column_family_id: u8,
        key: &[u8],
    ) -> Result<()> {
        self.db
            .advance_truncation_cursor_by_id(bucket, column_family_id, key)
    }

    pub(crate) fn column_family_truncation_cursor_by_id(
        &self,
        bucket: u16,
        column_family_id: u8,
    ) -> Result<Option<Vec<u8>>> {
        self.db.truncation_cursor_by_id(bucket, column_family_id)
    }

    pub fn close(&self) -> Result<()> {
        self.db.close()
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn jni_direct_buffer_pool_config(&self) -> Result<(usize, usize)> {
        cobble::ffi::db_direct_buffer_pool_config(&self.db)
    }
}

impl StructuredSchemaOwner for StructuredDb {
    fn current_structured_schema(&self) -> StructuredSchema {
        self.current_schema()
    }

    fn begin_core_schema_update(&self) -> SchemaBuilder {
        self.db.update_schema()
    }

    fn install_committed_structured_schema(
        &mut self,
        schema: StructuredSchema,
    ) -> StructuredSchema {
        self.structured_schema = Arc::new(schema.clone());
        self.reset_default_options();
        schema
    }
}

/// Type alias for backward compatibility.
pub type DataStructureDb = StructuredDb;

// ── StructuredDbIterator ────────────────────────────────────────────────────

pub struct StructuredDbIterator {
    inner: DbIterator,
    structured_schema: Arc<StructuredColumnFamilySchema>,
    now_seconds: u32,
}

impl StructuredDbIterator {
    pub(crate) fn new(
        inner: DbIterator,
        structured_schema: Arc<StructuredColumnFamilySchema>,
        now_seconds: u32,
    ) -> Self {
        Self {
            inner,
            structured_schema,
            now_seconds,
        }
    }

    pub fn consume_next_row<T, F>(&mut self, mut consumer: F) -> Result<Option<T>>
    where
        F: FnMut(&Bytes, &[Option<StructuredColumnValue>]) -> Result<T>,
    {
        let structured_schema = &self.structured_schema;
        let now_seconds = self.now_seconds;
        self.inner.consume_next_row_owned(|key, columns| {
            let decoded = decode_row(structured_schema, now_seconds, columns)?;
            consumer(key, &decoded)
        })
    }

    pub fn consume_next_row_with_bucket<T, F>(&mut self, mut consumer: F) -> Result<Option<T>>
    where
        F: FnMut(u16, &Bytes, &[Option<StructuredColumnValue>]) -> Result<T>,
    {
        let Some((bucket, key, columns)) = self.inner.next_row_with_bucket()? else {
            return Ok(None);
        };
        let decoded = decode_row(&self.structured_schema, self.now_seconds, columns)?;
        consumer(bucket, &key, &decoded).map(Some)
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn stopped_at_block_boundary(&self) -> bool {
        self.inner.stopped_at_block_boundary()
    }

    #[cfg(feature = "ffi")]
    pub(crate) fn clear_stop_at_block_boundary(&mut self) {
        self.inner.clear_stop_at_block_boundary();
    }
}

impl Iterator for StructuredDbIterator {
    type Item = Result<(Bytes, Vec<Option<StructuredColumnValue>>)>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|item| {
            let (key, columns) = item?;
            let decoded = decode_row(&self.structured_schema, self.now_seconds, columns)?;
            Ok((key, decoded))
        })
    }
}

// ── Internal helpers ────────────────────────────────────────────────────────

pub(crate) fn persist_structured_schema_on_db(
    db: &Db,
    structured_schema: &StructuredSchema,
) -> Result<()> {
    let mut schema = db.update_schema();
    apply_structured_schema(&mut schema, structured_schema)?;
    schema.commit();
    Ok(())
}

fn apply_structured_schema(
    schema: &mut SchemaBuilder,
    structured_schema: &StructuredSchema,
) -> Result<()> {
    let column_family_names_by_id = structured_schema
        .column_family_ids
        .iter()
        .map(|(name, &id)| (id, name.clone()))
        .collect::<BTreeMap<_, _>>();
    for (column_family_id, family_schema) in &structured_schema.column_families {
        let column_family = if *column_family_id == DEFAULT_COLUMN_FAMILY_ID {
            None
        } else {
            Some(
                column_family_names_by_id
                    .get(column_family_id)
                    .cloned()
                    .ok_or_else(|| {
                        Error::InvalidState(format!(
                            "unknown structured column family id {}",
                            column_family_id
                        ))
                    })?,
            )
        };
        apply_structured_family(schema, column_family, &family_schema.columns)?;
    }
    Ok(())
}

fn apply_structured_family(
    schema: &mut SchemaBuilder,
    column_family: Option<String>,
    columns: &BTreeMap<u16, StructuredColumnType>,
) -> Result<()> {
    if let Some(column_family) = column_family.as_ref()
        && !columns.is_empty()
    {
        schema.ensure_column_family_exists(column_family.clone())?;
    }
    for (column, column_type) in columns {
        match column_type {
            StructuredColumnType::Bytes => {
                schema.set_column_operator(
                    column_family.clone(),
                    *column as usize,
                    Arc::new(BytesMergeOperator),
                )?;
                schema.clear_column_metadata(column_family.clone(), *column as usize)?;
            }
            StructuredColumnType::List(config) => {
                schema.set_column_operator(
                    column_family.clone(),
                    *column as usize,
                    list_operator(config.clone()),
                )?;
                schema.set_column_metadata(
                    column_family.clone(),
                    *column as usize,
                    serde_json::to_value(config).map_err(|err| {
                        Error::FileFormatError(format!(
                            "failed to encode list config metadata: {}",
                            err
                        ))
                    })?,
                )?;
            }
        }
    }
    Ok(())
}

fn apply_structured_column_type(
    schema: &mut SchemaBuilder,
    column_family: Option<String>,
    column: usize,
    column_type: &StructuredColumnType,
) -> Result<()> {
    let operator = match column_type {
        StructuredColumnType::Bytes => Arc::new(BytesMergeOperator) as Arc<_>,
        StructuredColumnType::List(config) => list_operator(config.clone()),
    };
    schema.replace_column(column_family, column, operator)
}

#[cfg(test)]
#[path = "../tests/unit/structured_db.rs"]
mod tests;
