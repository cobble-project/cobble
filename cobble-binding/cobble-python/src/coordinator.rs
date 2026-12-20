use crate::error::{input_error, map_error};
use crate::snapshot::{
    PyGlobalSnapshot, PyShardSnapshot, global_snapshot, shard_snapshot_metadata, snapshot,
};
use cobble_binding::{
    Config, CoordinatorConfig, DbCoordinator, GlobalSnapshotManifest, VolumeDescriptor,
};
use pyo3::prelude::*;
use std::path::PathBuf;

#[pyclass(name = "DbCoordinator", module = "pycobble._native")]
pub(crate) struct PyDbCoordinator {
    coordinator: DbCoordinator,
}

impl PyDbCoordinator {
    fn open_config(config: Config) -> PyResult<Self> {
        opendal::install_default();
        DbCoordinator::open(CoordinatorConfig::from_config(&config))
            .map(|coordinator| Self { coordinator })
            .map_err(map_error)
    }
}

/// Check for CURRENT without opening a coordinator or reading the global manifest.
#[pyfunction]
fn has_current_global_snapshot(py: Python<'_>, config_json: String) -> PyResult<bool> {
    py.detach(move || {
        opendal::install_default();
        let config = Config::from_json_str(&config_json).map_err(map_error)?;
        DbCoordinator::has_current_global_snapshot(&config).map_err(map_error)
    })
}

/// Assemble a complete global snapshot in memory without publishing it.
#[pyfunction]
fn build_global_snapshot(
    py: Python<'_>,
    total_buckets: u32,
    snapshot_id: u64,
    shards: Vec<PyShardSnapshot>,
) -> PyResult<PyGlobalSnapshot> {
    py.detach(move || build_manifest(total_buckets, snapshot_id, shards).map(snapshot))
}

fn build_manifest(
    total_buckets: u32,
    snapshot_id: u64,
    shards: Vec<PyShardSnapshot>,
) -> PyResult<GlobalSnapshotManifest> {
    let shards = shards
        .into_iter()
        .map(shard_snapshot_metadata)
        .collect::<PyResult<Vec<_>>>()?;
    cobble_binding::ffi::validate_shard_coverage(total_buckets, &shards).map_err(input_error)?;
    DbCoordinator::build_global_snapshot(total_buckets, shards, snapshot_id).map_err(map_error)
}

#[pymethods]
impl PyDbCoordinator {
    #[staticmethod]
    fn open(py: Python<'_>, config_json: String) -> PyResult<Self> {
        py.detach(move || {
            Self::open_config(Config::from_json_str(&config_json).map_err(map_error)?)
        })
    }

    #[staticmethod]
    fn open_file(py: Python<'_>, config_path: PathBuf) -> PyResult<Self> {
        py.detach(move || Self::open_config(Config::from_path(config_path).map_err(map_error)?))
    }

    fn materialize_global_snapshot(
        &self,
        py: Python<'_>,
        total_buckets: u32,
        snapshot_id: u64,
        shards: Vec<PyShardSnapshot>,
    ) -> PyResult<PyGlobalSnapshot> {
        py.detach(|| {
            let global = build_manifest(total_buckets, snapshot_id, shards)?;
            self.coordinator
                .materialize_global_snapshot(&global)
                .map_err(map_error)?;
            Ok(snapshot(global))
        })
    }

    fn get_global_snapshot(&self, py: Python<'_>, snapshot_id: u64) -> PyResult<PyGlobalSnapshot> {
        py.detach(|| {
            self.coordinator
                .load_global_snapshot(snapshot_id)
                .map(snapshot)
                .map_err(map_error)
        })
    }

    fn take_exported_global_snapshot(
        &self,
        py: Python<'_>,
        total_buckets: u32,
        shards: Vec<PyShardSnapshot>,
    ) -> PyResult<PyGlobalSnapshot> {
        let shards = shards
            .into_iter()
            .map(shard_snapshot_metadata)
            .collect::<PyResult<Vec<_>>>()?;
        py.detach(|| {
            self.coordinator
                .take_exported_global_snapshot(total_buckets, shards)
                .map(snapshot)
                .map_err(map_error)
        })
    }

    /// Publish an export. destination_json is one VolumeDescriptor, not Config:
    /// {"base_dir":"file:///export","kinds":["snapshot"]}.
    fn materialize_exported_global_snapshot(
        &self,
        py: Python<'_>,
        snapshot: PyGlobalSnapshot,
        destination_json: String,
    ) -> PyResult<()> {
        let snapshot = global_snapshot(snapshot)?;
        let destination = serde_json::from_str::<VolumeDescriptor>(&destination_json)
            .map_err(|error| input_error(error.to_string()))?;
        py.detach(|| {
            self.coordinator
                .materialize_exported_global_snapshot(&snapshot, destination)
                .map_err(map_error)
        })
    }

    fn list_global_snapshots(&self, py: Python<'_>) -> PyResult<Vec<PyGlobalSnapshot>> {
        py.detach(|| {
            self.coordinator
                .list_global_snapshots()
                .map(|values| values.into_iter().map(snapshot).collect())
                .map_err(map_error)
        })
    }

    fn load_current_global_snapshot(&self, py: Python<'_>) -> PyResult<Option<PyGlobalSnapshot>> {
        py.detach(|| {
            self.coordinator
                .load_current_global_snapshot()
                .map(|value| value.map(snapshot))
                .map_err(map_error)
        })
    }

    fn retain_snapshot(&self, snapshot_id: u64) -> bool {
        self.coordinator.retain_snapshot(snapshot_id)
    }

    fn expire_snapshot(&self, py: Python<'_>, snapshot_id: u64) -> PyResult<bool> {
        py.detach(|| {
            self.coordinator
                .expire_snapshot(snapshot_id)
                .map_err(map_error)
        })
    }
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(has_current_global_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(build_global_snapshot, module)?)?;
    module.add_class::<PyDbCoordinator>()
}
