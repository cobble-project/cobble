use crate::error::input_error;
use crate::error::{invalid_state, map_error};
use crate::types::PickleReduction;
use cobble_binding::structured::{StructuredDb, StructuredSingleDb};
use cobble_binding::{
    ColumnFamilyOptions, Config, Db, GlobalSnapshotManifest, ShardSnapshotMetadata,
    ShardSnapshotRef, SingleDb, SnapshotCleanupOptions, SnapshotCleanupResult,
    SnapshotColumnFamily, VolumeDescriptor,
};
use pyo3::prelude::*;
use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, mpsc};

type PickledSnapshotColumnFamily = (String, u8, usize, bool, Option<String>);
type PickledPreservedSnapshot = (Option<String>, u64, String, Vec<String>);

#[pyclass(
    name = "PreservedSnapshot",
    module = "pycobble._native",
    frozen,
    from_py_object
)]
#[derive(Clone)]
pub(crate) struct PyPreservedSnapshot {
    #[pyo3(get)]
    db_id: Option<String>,
    #[pyo3(get)]
    snapshot_id: u64,
    #[pyo3(get)]
    manifest_path: String,
    #[pyo3(get)]
    reasons: Vec<String>,
}

#[pymethods]
impl PyPreservedSnapshot {
    #[new]
    fn new(
        db_id: Option<String>,
        snapshot_id: u64,
        manifest_path: String,
        reasons: Vec<String>,
    ) -> Self {
        Self {
            db_id,
            snapshot_id,
            manifest_path,
            reasons,
        }
    }

    fn __reduce__(&self, py: Python<'_>) -> PickleReduction<PickledPreservedSnapshot> {
        (
            py.get_type::<Self>().into_any().unbind(),
            (
                self.db_id.clone(),
                self.snapshot_id,
                self.manifest_path.clone(),
                self.reasons.clone(),
            ),
        )
    }
}

#[pyclass(
    name = "SnapshotCleanupResult",
    module = "pycobble._native",
    frozen,
    from_py_object
)]
#[derive(Clone)]
pub(crate) struct PySnapshotCleanupResult {
    #[pyo3(get)]
    deleted_files: usize,
    #[pyo3(get)]
    deleted_shard_snapshots: usize,
    #[pyo3(get)]
    deleted_global_snapshots: usize,
    preserved_snapshots: Vec<PyPreservedSnapshot>,
}

#[pymethods]
impl PySnapshotCleanupResult {
    #[new]
    fn new(
        deleted_files: usize,
        deleted_shard_snapshots: usize,
        deleted_global_snapshots: usize,
        preserved_snapshots: Vec<PyPreservedSnapshot>,
    ) -> Self {
        Self {
            deleted_files,
            deleted_shard_snapshots,
            deleted_global_snapshots,
            preserved_snapshots,
        }
    }

    #[getter]
    fn preserved_snapshots(&self) -> Vec<PyPreservedSnapshot> {
        self.preserved_snapshots.clone()
    }

    fn __reduce__(
        &self,
        py: Python<'_>,
    ) -> PickleReduction<(usize, usize, usize, Vec<PyPreservedSnapshot>)> {
        (
            py.get_type::<Self>().into_any().unbind(),
            (
                self.deleted_files,
                self.deleted_shard_snapshots,
                self.deleted_global_snapshots,
                self.preserved_snapshots.clone(),
            ),
        )
    }
}

fn cleanup_result(value: SnapshotCleanupResult) -> PySnapshotCleanupResult {
    PySnapshotCleanupResult {
        deleted_files: value.deleted_files,
        deleted_shard_snapshots: value.deleted_shard_snapshots,
        deleted_global_snapshots: value.deleted_global_snapshots,
        preserved_snapshots: value
            .preserved_snapshots
            .into_iter()
            .map(|snapshot| PyPreservedSnapshot {
                db_id: snapshot.db_id,
                snapshot_id: snapshot.snapshot_id,
                manifest_path: snapshot.manifest_path,
                reasons: snapshot
                    .reasons
                    .into_iter()
                    .map(|reason| reason.as_str().to_owned())
                    .collect(),
            })
            .collect(),
    }
}

fn cleanup_volumes(
    metadata_json: &str,
    others_json: &str,
) -> PyResult<(VolumeDescriptor, Vec<VolumeDescriptor>)> {
    let metadata = serde_json::from_str(metadata_json)
        .map_err(|error| input_error(format!("invalid metadata volume JSON: {error}")))?;
    let others = serde_json::from_str(others_json)
        .map_err(|error| input_error(format!("invalid other volumes JSON: {error}")))?;
    Ok((metadata, others))
}

/// Remove selected shard snapshots offline, without opening a database.
///
/// No readers, writers, compactors, or snapshot publication may overlap this call.
/// metadata_volume_json is a VolumeDescriptor whose base is the parent of
/// db_id/snapshot (an export's shards directory). other_volumes_json is a JSON
/// array of descriptors supplying additional routes and credentials; use "[]" if empty.
/// Only this shard's snapshots are preservation roots: account for global references
/// or use cleanup_global_snapshot. Export leases and incremental dependencies are always
/// protected. include_older_snapshots selects shard IDs <= snapshot_id.
#[pyfunction]
#[pyo3(signature = (metadata_volume_json, other_volumes_json, db_id, snapshot_id, *, include_older_snapshots=false))]
fn cleanup_shard_snapshot(
    py: Python<'_>,
    metadata_volume_json: String,
    other_volumes_json: String,
    db_id: String,
    snapshot_id: u64,
    include_older_snapshots: bool,
) -> PyResult<PySnapshotCleanupResult> {
    py.detach(move || {
        opendal::install_default();
        let (metadata, others) = cleanup_volumes(&metadata_volume_json, &other_volumes_json)?;
        cobble_binding::cleanup_shard_snapshot(
            &metadata,
            &others,
            &db_id,
            snapshot_id,
            SnapshotCleanupOptions {
                include_older_snapshots,
            },
        )
        .map(cleanup_result)
        .map_err(map_error)
    })
}

/// Remove selected global snapshots and their actual shard references offline.
///
/// No readers, writers, compactors, or snapshot publication may overlap this call.
/// metadata_volume_json is a VolumeDescriptor with snapshot/SNAPSHOT-<global-id>
/// under its base (the export root, not its shards directory). other_volumes_json
/// is a JSON array of additional descriptors with routes and credentials; "[]" is allowed.
/// Export leases and surviving snapshot dependencies are always protected.
/// include_older_snapshots selects global IDs <= snapshot_id, never shard IDs.
#[pyfunction]
#[pyo3(signature = (metadata_volume_json, other_volumes_json, snapshot_id, *, include_older_snapshots=false))]
fn cleanup_global_snapshot(
    py: Python<'_>,
    metadata_volume_json: String,
    other_volumes_json: String,
    snapshot_id: u64,
    include_older_snapshots: bool,
) -> PyResult<PySnapshotCleanupResult> {
    py.detach(move || {
        opendal::install_default();
        let (metadata, others) = cleanup_volumes(&metadata_volume_json, &other_volumes_json)?;
        cobble_binding::cleanup_global_snapshot(
            &metadata,
            &others,
            snapshot_id,
            SnapshotCleanupOptions {
                include_older_snapshots,
            },
        )
        .map(cleanup_result)
        .map_err(map_error)
    })
}

#[pyclass(
    name = "BucketRange",
    module = "pycobble._native",
    frozen,
    from_py_object
)]
#[derive(Clone)]
pub(crate) struct PyBucketRange {
    #[pyo3(get)]
    pub(crate) start_inclusive: u16,
    #[pyo3(get)]
    pub(crate) end_inclusive: u16,
}

#[pymethods]
impl PyBucketRange {
    #[new]
    fn new(start_inclusive: u16, end_inclusive: u16) -> PyResult<Self> {
        if start_inclusive > end_inclusive {
            return Err(crate::error::input_error("bucket range is reversed"));
        }
        Ok(Self {
            start_inclusive,
            end_inclusive,
        })
    }

    fn __reduce__(&self, py: Python<'_>) -> (Py<PyAny>, (u16, u16)) {
        (
            py.get_type::<Self>().into_any().unbind(),
            (self.start_inclusive, self.end_inclusive),
        )
    }
}

#[pyclass(
    name = "ColumnFamilyId",
    module = "pycobble._native",
    frozen,
    from_py_object
)]
#[derive(Clone)]
pub(crate) struct PyColumnFamilyId {
    #[pyo3(get)]
    pub(crate) name: String,
    #[pyo3(get)]
    pub(crate) id: u8,
}

#[pymethods]
impl PyColumnFamilyId {
    #[new]
    fn new(name: String, id: u8) -> PyResult<Self> {
        if name.is_empty() {
            return Err(input_error("column family name must not be empty"));
        }
        Ok(Self { name, id })
    }

    fn __reduce__(&self, py: Python<'_>) -> (Py<PyAny>, (String, u8)) {
        (
            py.get_type::<Self>().into_any().unbind(),
            (self.name.clone(), self.id),
        )
    }
}

#[pyclass(
    name = "SnapshotColumnFamily",
    module = "pycobble._native",
    frozen,
    from_py_object
)]
#[derive(Clone)]
pub(crate) struct PySnapshotColumnFamily {
    #[pyo3(get)]
    pub(crate) name: String,
    #[pyo3(get)]
    pub(crate) id: u8,
    #[pyo3(get)]
    pub(crate) num_columns: usize,
    #[pyo3(get)]
    pub(crate) value_has_ttl: bool,
    #[pyo3(get)]
    pub(crate) metadata_json: Option<String>,
}

#[pymethods]
impl PySnapshotColumnFamily {
    #[new]
    #[pyo3(signature = (name, id, num_columns, value_has_ttl, metadata_json=None))]
    fn new(
        name: String,
        id: u8,
        num_columns: usize,
        value_has_ttl: bool,
        metadata_json: Option<String>,
    ) -> PyResult<Self> {
        if name.is_empty() {
            return Err(input_error("column family name must not be empty"));
        }
        if let Some(ref value) = metadata_json {
            serde_json::from_str::<serde_json::Value>(value).map_err(|error| {
                input_error(format!("invalid column family metadata json: {error}"))
            })?;
        }
        Ok(Self {
            name,
            id,
            num_columns,
            value_has_ttl,
            metadata_json,
        })
    }

    fn __reduce__(&self, py: Python<'_>) -> PickleReduction<PickledSnapshotColumnFamily> {
        (
            py.get_type::<Self>().into_any().unbind(),
            (
                self.name.clone(),
                self.id,
                self.num_columns,
                self.value_has_ttl,
                self.metadata_json.clone(),
            ),
        )
    }
}

#[pyclass(
    name = "ShardSnapshot",
    module = "pycobble._native",
    frozen,
    from_py_object
)]
#[derive(Clone)]
pub(crate) struct PyShardSnapshot {
    ranges: Vec<PyBucketRange>,
    column_families: Vec<PyColumnFamilyId>,
    schema_column_families: Option<Vec<PySnapshotColumnFamily>>,
    #[pyo3(get)]
    schema_id: Option<u64>,
    #[pyo3(get)]
    pub(crate) db_id: String,
    #[pyo3(get)]
    pub(crate) snapshot_id: u64,
    #[pyo3(get)]
    pub(crate) manifest_path: String,
    #[pyo3(get)]
    pub(crate) timestamp_seconds: u32,
    #[pyo3(get)]
    pub(crate) data_size_bytes: u64,
    #[pyo3(get)]
    pub(crate) incremental_data_size_bytes: u64,
}

#[pymethods]
impl PyShardSnapshot {
    #[new]
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (ranges, column_families, db_id, snapshot_id, manifest_path, timestamp_seconds, data_size_bytes, incremental_data_size_bytes, schema_id=None, schema_column_families=None))]
    fn new(
        ranges: Vec<PyBucketRange>,
        column_families: Vec<PyColumnFamilyId>,
        db_id: String,
        snapshot_id: u64,
        manifest_path: String,
        timestamp_seconds: u32,
        data_size_bytes: u64,
        incremental_data_size_bytes: u64,
        schema_id: Option<u64>,
        schema_column_families: Option<Vec<PySnapshotColumnFamily>>,
    ) -> PyResult<Self> {
        let value = Self {
            ranges,
            column_families,
            schema_id,
            schema_column_families,
            db_id,
            snapshot_id,
            manifest_path,
            timestamp_seconds,
            data_size_bytes,
            incremental_data_size_bytes,
        };
        shard_snapshot_reference(value.clone())?;
        if value.schema_id.is_some() || value.schema_column_families.is_some() {
            shard_snapshot_metadata(value.clone())?;
        }
        Ok(value)
    }

    #[allow(clippy::type_complexity)]
    fn __reduce__(
        &self,
        py: Python<'_>,
    ) -> (
        Py<PyAny>,
        (
            Vec<PyBucketRange>,
            Vec<PyColumnFamilyId>,
            String,
            u64,
            String,
            u32,
            u64,
            u64,
            Option<u64>,
            Option<Vec<PySnapshotColumnFamily>>,
        ),
    ) {
        (
            py.get_type::<Self>().into_any().unbind(),
            (
                self.ranges.clone(),
                self.column_families.clone(),
                self.db_id.clone(),
                self.snapshot_id,
                self.manifest_path.clone(),
                self.timestamp_seconds,
                self.data_size_bytes,
                self.incremental_data_size_bytes,
                self.schema_id,
                self.schema_column_families.clone(),
            ),
        )
    }

    #[getter]
    fn ranges(&self) -> Vec<PyBucketRange> {
        self.ranges.clone()
    }

    #[getter]
    fn column_families(&self) -> Vec<PyColumnFamilyId> {
        self.column_families.clone()
    }

    #[getter]
    fn schema_column_families(&self) -> Option<Vec<PySnapshotColumnFamily>> {
        self.schema_column_families.clone()
    }
}

#[pyclass(
    name = "GlobalSnapshot",
    module = "pycobble._native",
    frozen,
    from_py_object
)]
#[derive(Clone)]
pub(crate) struct PyGlobalSnapshot {
    #[pyo3(get)]
    pub(crate) version: u32,
    #[pyo3(get)]
    pub(crate) id: u64,
    #[pyo3(get)]
    pub(crate) total_buckets: u32,
    column_families: Vec<PyColumnFamilyId>,
    shards: Vec<PyShardSnapshot>,
    #[pyo3(get)]
    pub(crate) watermark_seconds: u32,
}

#[pymethods]
impl PyGlobalSnapshot {
    #[staticmethod]
    fn _restore(
        version: u32,
        id: u64,
        total_buckets: u32,
        column_families: Vec<PyColumnFamilyId>,
        shards: Vec<PyShardSnapshot>,
        watermark_seconds: u32,
    ) -> PyResult<Self> {
        let value = Self {
            version,
            id,
            total_buckets,
            column_families,
            shards,
            watermark_seconds,
        };
        global_snapshot(value.clone())?;
        Ok(value)
    }

    #[allow(clippy::type_complexity)]
    fn __reduce__(
        &self,
        py: Python<'_>,
    ) -> PyResult<
        PickleReduction<(
            u32,
            u64,
            u32,
            Vec<PyColumnFamilyId>,
            Vec<PyShardSnapshot>,
            u32,
        )>,
    > {
        Ok((
            py.get_type::<Self>().getattr("_restore")?.unbind(),
            (
                self.version,
                self.id,
                self.total_buckets,
                self.column_families.clone(),
                self.shards.clone(),
                self.watermark_seconds,
            ),
        ))
    }

    #[getter]
    fn column_families(&self) -> Vec<PyColumnFamilyId> {
        self.column_families.clone()
    }

    #[getter]
    fn shards(&self) -> Vec<PyShardSnapshot> {
        self.shards.clone()
    }
}

fn family((name, id): (String, u8)) -> PyColumnFamilyId {
    PyColumnFamilyId { name, id }
}

fn schema_family((name, family): (String, SnapshotColumnFamily)) -> PySnapshotColumnFamily {
    PySnapshotColumnFamily {
        name,
        id: family.id,
        num_columns: family.num_columns,
        value_has_ttl: family.options.value_has_ttl,
        metadata_json: family.options.metadata.map(|value| value.to_string()),
    }
}

pub(crate) fn shard(value: ShardSnapshotRef) -> PyShardSnapshot {
    PyShardSnapshot {
        ranges: value
            .ranges
            .into_iter()
            .map(|range| PyBucketRange {
                start_inclusive: *range.start(),
                end_inclusive: *range.end(),
            })
            .collect(),
        column_families: value.column_family_ids.into_iter().map(family).collect(),
        schema_id: None,
        schema_column_families: None,
        db_id: value.db_id,
        snapshot_id: value.snapshot_id,
        manifest_path: value.manifest_path,
        timestamp_seconds: value.timestamp_seconds,
        data_size_bytes: value.data_size_bytes,
        incremental_data_size_bytes: value.incremental_data_size_bytes,
    }
}

pub(crate) fn shard_metadata(value: ShardSnapshotMetadata) -> PyShardSnapshot {
    let column_families = value.column_family_ids().into_iter().map(family).collect();
    let schema_column_families = value
        .column_families
        .into_iter()
        .map(schema_family)
        .collect();
    PyShardSnapshot {
        ranges: value
            .ranges
            .into_iter()
            .map(|range| PyBucketRange {
                start_inclusive: *range.start(),
                end_inclusive: *range.end(),
            })
            .collect(),
        column_families,
        schema_id: Some(value.schema_id),
        schema_column_families: Some(schema_column_families),
        db_id: value.db_id,
        snapshot_id: value.snapshot_id,
        manifest_path: value.manifest_path,
        timestamp_seconds: value.timestamp_seconds,
        data_size_bytes: value.data_size_bytes,
        incremental_data_size_bytes: value.incremental_data_size_bytes,
    }
}

pub(crate) fn snapshot(value: GlobalSnapshotManifest) -> PyGlobalSnapshot {
    PyGlobalSnapshot {
        version: value.version,
        id: value.id,
        total_buckets: value.total_buckets,
        column_families: value.column_family_ids.into_iter().map(family).collect(),
        shards: value.shard_snapshots.into_iter().map(shard).collect(),
        watermark_seconds: value.watermark_seconds,
    }
}

fn native_ranges(values: Vec<PyBucketRange>) -> PyResult<Vec<RangeInclusive<u16>>> {
    if values.is_empty() {
        return Err(input_error("shard snapshot ranges must not be empty"));
    }
    values
        .into_iter()
        .map(|value| {
            if value.start_inclusive > value.end_inclusive {
                return Err(input_error("shard snapshot range is reversed"));
            }
            Ok(value.start_inclusive..=value.end_inclusive)
        })
        .collect()
}

fn native_families(values: Vec<PyColumnFamilyId>) -> PyResult<BTreeMap<String, u8>> {
    let mut by_name = BTreeMap::new();
    let mut by_id = BTreeMap::new();
    for value in values {
        if value.name.is_empty() {
            return Err(input_error("column family name must not be empty"));
        }
        if by_name.insert(value.name.clone(), value.id).is_some() {
            return Err(input_error("duplicate column family name"));
        }
        if by_id.insert(value.id, value.name).is_some() {
            return Err(input_error("duplicate column family id"));
        }
    }
    Ok(by_name)
}

pub(crate) fn shard_snapshot_metadata(
    mut value: PyShardSnapshot,
) -> PyResult<ShardSnapshotMetadata> {
    let (schema_id, schema_families) = match (value.schema_id, value.schema_column_families.take())
    {
        (Some(schema_id), Some(families)) => (schema_id, families),
        _ => return Err(input_error("shard snapshot schema metadata is required")),
    };
    let reference = shard_snapshot_reference(value)?;
    let mut column_families = BTreeMap::new();
    for family in schema_families {
        if family.name.is_empty() {
            return Err(input_error("column family name must not be empty"));
        }
        let metadata = family
            .metadata_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|error| {
                input_error(format!("invalid column family metadata json: {error}"))
            })?;
        if column_families
            .insert(
                family.name,
                SnapshotColumnFamily {
                    id: family.id,
                    num_columns: family.num_columns,
                    options: ColumnFamilyOptions {
                        value_has_ttl: family.value_has_ttl,
                        metadata,
                    },
                },
            )
            .is_some()
        {
            return Err(input_error("duplicate schema column family name"));
        }
    }
    let schema_ids: BTreeMap<_, _> = column_families
        .iter()
        .map(|(name, family)| (name.clone(), family.id))
        .collect();
    if schema_ids != reference.column_family_ids {
        return Err(input_error(
            "shard snapshot schema column families do not match column family ids",
        ));
    }
    Ok(ShardSnapshotMetadata {
        ranges: reference.ranges,
        db_id: reference.db_id,
        snapshot_id: reference.snapshot_id,
        manifest_path: reference.manifest_path,
        timestamp_seconds: reference.timestamp_seconds,
        data_size_bytes: reference.data_size_bytes,
        incremental_data_size_bytes: reference.incremental_data_size_bytes,
        schema_id,
        column_families,
    })
}

pub(crate) fn shard_snapshot_reference(value: PyShardSnapshot) -> PyResult<ShardSnapshotRef> {
    if value.db_id.is_empty() || value.manifest_path.is_empty() {
        return Err(input_error(
            "shard snapshot db_id and manifest_path must not be empty",
        ));
    }
    Ok(ShardSnapshotRef {
        ranges: native_ranges(value.ranges)?,
        column_family_ids: native_families(value.column_families)?,
        db_id: value.db_id,
        snapshot_id: value.snapshot_id,
        manifest_path: value.manifest_path,
        timestamp_seconds: value.timestamp_seconds,
        data_size_bytes: value.data_size_bytes,
        incremental_data_size_bytes: value.incremental_data_size_bytes,
    })
}

pub(crate) fn global_snapshot(value: PyGlobalSnapshot) -> PyResult<GlobalSnapshotManifest> {
    let mut column_family_ids = BTreeMap::new();
    for family in value.column_families {
        if column_family_ids.insert(family.name, family.id).is_some() {
            return Err(input_error("duplicate global column family name"));
        }
    }
    Ok(GlobalSnapshotManifest {
        version: value.version,
        id: value.id,
        total_buckets: value.total_buckets,
        column_family_ids,
        shard_snapshots: value
            .shards
            .into_iter()
            .map(shard_snapshot_reference)
            .collect::<PyResult<_>>()?,
        watermark_seconds: value.watermark_seconds,
    })
}

fn load_shard_metadata_config(
    config: Config,
    db_id: String,
    manifest_path: String,
) -> PyResult<PyShardSnapshot> {
    opendal::install_default();
    cobble_binding::load_shard_snapshot_metadata(&config, &db_id, &manifest_path)
        .map(shard_metadata)
        .map_err(map_error)
}

fn load_global_metadata_config(
    config: Config,
    manifest_path: String,
) -> PyResult<PyGlobalSnapshot> {
    opendal::install_default();
    cobble_binding::load_global_snapshot_metadata(&config, &manifest_path)
        .map(snapshot)
        .map_err(map_error)
}

#[pyfunction]
fn load_shard_snapshot_metadata(
    py: Python<'_>,
    config_json: String,
    db_id: String,
    manifest_path: String,
) -> PyResult<PyShardSnapshot> {
    py.detach(move || {
        load_shard_metadata_config(
            Config::from_json_str(&config_json).map_err(map_error)?,
            db_id,
            manifest_path,
        )
    })
}

#[pyfunction]
fn load_shard_snapshot_metadata_file(
    py: Python<'_>,
    config_path: PathBuf,
    db_id: String,
    manifest_path: String,
) -> PyResult<PyShardSnapshot> {
    py.detach(move || {
        load_shard_metadata_config(
            Config::from_path(config_path).map_err(map_error)?,
            db_id,
            manifest_path,
        )
    })
}

#[pyfunction]
fn load_global_snapshot_metadata(
    py: Python<'_>,
    config_json: String,
    manifest_path: String,
) -> PyResult<PyGlobalSnapshot> {
    py.detach(move || {
        load_global_metadata_config(
            Config::from_json_str(&config_json).map_err(map_error)?,
            manifest_path,
        )
    })
}

#[pyfunction]
fn load_global_snapshot_metadata_file(
    py: Python<'_>,
    config_path: PathBuf,
    manifest_path: String,
) -> PyResult<PyGlobalSnapshot> {
    py.detach(move || {
        load_global_metadata_config(
            Config::from_path(config_path).map_err(map_error)?,
            manifest_path,
        )
    })
}

type SnapshotResult = cobble_binding::Result<GlobalSnapshotManifest>;

#[pyclass(name = "PendingSnapshot", module = "pycobble._native")]
pub(crate) struct PyPendingSnapshot {
    id: u64,
    receiver: Mutex<Option<mpsc::Receiver<SnapshotResult>>>,
}

type ShardSnapshotResult = cobble_binding::Result<ShardSnapshotMetadata>;

/// A protected asynchronous export. Dropping this handle does not cancel the export.
#[pyclass(name = "ExportSnapshotHandle", module = "pycobble._native")]
pub(crate) struct PyExportSnapshotHandle {
    pub(crate) handle: cobble_binding::ExportSnapshotHandle,
}

#[pymethods]
impl PyExportSnapshotHandle {
    /// Wait for the cached result, releasing the GIL. Repeated and concurrent waits are supported.
    fn wait(&self, py: Python<'_>) -> PyResult<PyShardSnapshot> {
        py.detach(|| self.handle.wait().map(shard_metadata).map_err(map_error))
    }

    fn cancel(&self) -> bool {
        self.handle.cancel()
    }

    fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }
}

#[pyclass(name = "PendingShardSnapshot", module = "pycobble._native")]
pub(crate) struct PyPendingShardSnapshot {
    id: u64,
    receiver: Mutex<Option<mpsc::Receiver<ShardSnapshotResult>>>,
}

impl PyPendingShardSnapshot {
    pub(crate) fn start(db: &Arc<Db>) -> PyResult<Self> {
        let (sender, receiver) = mpsc::channel();
        let id = db
            .snapshot_with_callback(move |result| {
                let _ = sender.send(result);
            })
            .map_err(map_error)?;
        Ok(Self {
            id,
            receiver: Mutex::new(Some(receiver)),
        })
    }

    pub(crate) fn start_structured(db: &Arc<StructuredDb>) -> PyResult<Self> {
        let (sender, receiver) = mpsc::channel();
        let id = db
            .snapshot_with_callback(move |result| {
                let _ = sender.send(result);
            })
            .map_err(map_error)?;
        Ok(Self {
            id,
            receiver: Mutex::new(Some(receiver)),
        })
    }

    pub(crate) fn wait_result(&self, py: Python<'_>) -> PyResult<PyShardSnapshot> {
        let receiver = self
            .receiver
            .lock()
            .expect("pending shard snapshot receiver mutex poisoned")
            .take()
            .ok_or_else(|| invalid_state("pending shard snapshot was already waited"))?;
        py.detach(move || {
            receiver
                .recv()
                .map_err(|_| invalid_state("shard snapshot completion channel closed"))?
                .map(shard_metadata)
                .map_err(map_error)
        })
    }
}

#[pymethods]
impl PyPendingShardSnapshot {
    #[getter]
    fn id(&self) -> u64 {
        self.id
    }

    fn wait(&self, py: Python<'_>) -> PyResult<PyShardSnapshot> {
        self.wait_result(py)
    }
}

impl PyPendingSnapshot {
    pub(crate) fn start(db: &Arc<SingleDb>) -> PyResult<Self> {
        let (sender, receiver) = mpsc::channel();
        let id = db
            .snapshot_with_callback(move |result| {
                let _ = sender.send(result);
            })
            .map_err(map_error)?;
        Ok(Self {
            id,
            receiver: Mutex::new(Some(receiver)),
        })
    }

    pub(crate) fn start_structured(db: &Arc<StructuredSingleDb>) -> PyResult<Self> {
        let (sender, receiver) = mpsc::channel();
        let id = db
            .snapshot_with_callback(move |result| {
                let _ = sender.send(result);
            })
            .map_err(map_error)?;
        Ok(Self {
            id,
            receiver: Mutex::new(Some(receiver)),
        })
    }

    pub(crate) fn wait_result(&self, py: Python<'_>) -> PyResult<PyGlobalSnapshot> {
        let receiver = self
            .receiver
            .lock()
            .expect("pending snapshot receiver mutex poisoned")
            .take()
            .ok_or_else(|| invalid_state("pending snapshot was already waited"))?;
        py.detach(move || {
            receiver
                .recv()
                .map_err(|_| invalid_state("snapshot completion channel closed"))?
                .map(snapshot)
                .map_err(map_error)
        })
    }
}

#[pymethods]
impl PyPendingSnapshot {
    #[getter]
    fn id(&self) -> u64 {
        self.id
    }

    fn wait(&self, py: Python<'_>) -> PyResult<PyGlobalSnapshot> {
        self.wait_result(py)
    }
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<PyPreservedSnapshot>()?;
    module.add_class::<PySnapshotCleanupResult>()?;
    module.add_function(wrap_pyfunction!(cleanup_shard_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(cleanup_global_snapshot, module)?)?;
    module.add_class::<PyBucketRange>()?;
    module.add_class::<PyColumnFamilyId>()?;
    module.add_class::<PySnapshotColumnFamily>()?;
    module.add_class::<PyShardSnapshot>()?;
    module.add_class::<PyGlobalSnapshot>()?;
    module.add_class::<PyPendingSnapshot>()?;
    module.add_class::<PyPendingShardSnapshot>()?;
    module.add_class::<PyExportSnapshotHandle>()?;
    module.add_function(wrap_pyfunction!(load_shard_snapshot_metadata, module)?)?;
    module.add_function(wrap_pyfunction!(load_shard_snapshot_metadata_file, module)?)?;
    module.add_function(wrap_pyfunction!(load_global_snapshot_metadata, module)?)?;
    module.add_function(wrap_pyfunction!(
        load_global_snapshot_metadata_file,
        module
    )?)
}
