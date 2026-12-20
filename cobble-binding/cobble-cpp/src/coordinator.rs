use cobble_binding::{Config, CoordinatorConfig, DbCoordinator, ffi::validate_shard_coverage};

use crate::{
    BridgeResult,
    error::{format_cobble_error, input_error},
    ffi,
    snapshot::{global_snapshot_manifest, shard_snapshot_metadata, snapshot},
};

pub(crate) struct NativeCoordinator {
    coordinator: DbCoordinator,
}

fn open(config: Config) -> BridgeResult<Box<NativeCoordinator>> {
    opendal::install_default();
    DbCoordinator::open(CoordinatorConfig::from_config(&config))
        .map(|coordinator| Box::new(NativeCoordinator { coordinator }))
        .map_err(format_cobble_error)
}

pub(crate) fn native_coordinator_open(config_json: &str) -> BridgeResult<Box<NativeCoordinator>> {
    open(Config::from_json_str(config_json).map_err(format_cobble_error)?)
}

pub(crate) fn native_coordinator_open_file(
    config_path: &str,
) -> BridgeResult<Box<NativeCoordinator>> {
    open(Config::from_path(config_path).map_err(format_cobble_error)?)
}

pub(crate) fn native_has_current_global_snapshot(config_json: &str) -> BridgeResult<bool> {
    opendal::install_default();
    let config = Config::from_json_str(config_json).map_err(format_cobble_error)?;
    DbCoordinator::has_current_global_snapshot(&config).map_err(format_cobble_error)
}

fn build_global_snapshot(
    total_buckets: u32,
    snapshot_id: u64,
    shards: Vec<ffi::NativeShardSnapshot>,
) -> BridgeResult<cobble_binding::GlobalSnapshotManifest> {
    let shards = shards
        .into_iter()
        .map(shard_snapshot_metadata)
        .collect::<BridgeResult<Vec<_>>>()?;
    validate_shard_coverage(total_buckets, &shards).map_err(input_error)?;
    DbCoordinator::build_global_snapshot(total_buckets, shards, snapshot_id)
        .map_err(format_cobble_error)
}

pub(crate) fn native_build_global_snapshot(
    total_buckets: u32,
    snapshot_id: u64,
    shards: Vec<ffi::NativeShardSnapshot>,
) -> BridgeResult<ffi::NativeSnapshot> {
    build_global_snapshot(total_buckets, snapshot_id, shards).map(snapshot)
}

pub(crate) fn native_coordinator_materialize_global_snapshot(
    coordinator: &NativeCoordinator,
    total_buckets: u32,
    snapshot_id: u64,
    shards: Vec<ffi::NativeShardSnapshot>,
) -> BridgeResult<ffi::NativeSnapshot> {
    let global = build_global_snapshot(total_buckets, snapshot_id, shards)?;
    coordinator
        .coordinator
        .materialize_global_snapshot(&global)
        .map_err(format_cobble_error)?;
    Ok(snapshot(global))
}

pub(crate) fn native_coordinator_get_global_snapshot(
    coordinator: &NativeCoordinator,
    snapshot_id: u64,
) -> BridgeResult<ffi::NativeSnapshot> {
    coordinator
        .coordinator
        .load_global_snapshot(snapshot_id)
        .map(snapshot)
        .map_err(format_cobble_error)
}

pub(crate) fn native_coordinator_take_exported_global_snapshot(
    coordinator: &NativeCoordinator,
    total_buckets: u32,
    shards: Vec<ffi::NativeShardSnapshot>,
) -> BridgeResult<ffi::NativeSnapshot> {
    let shards = shards
        .into_iter()
        .map(shard_snapshot_metadata)
        .collect::<BridgeResult<Vec<_>>>()?;
    coordinator
        .coordinator
        .take_exported_global_snapshot(total_buckets, shards)
        .map(snapshot)
        .map_err(format_cobble_error)
}

pub(crate) fn native_coordinator_materialize_exported_global_snapshot(
    coordinator: &NativeCoordinator,
    snapshot: ffi::NativeSnapshot,
    destination_json: &str,
) -> BridgeResult<()> {
    let snapshot = global_snapshot_manifest(snapshot)?;
    let destination = serde_json::from_str::<cobble_binding::VolumeDescriptor>(destination_json)
        .map_err(|error| input_error(&error.to_string()))?;
    coordinator
        .coordinator
        .materialize_exported_global_snapshot(&snapshot, destination)
        .map_err(format_cobble_error)
}

pub(crate) fn native_coordinator_list_global_snapshots(
    coordinator: &NativeCoordinator,
) -> BridgeResult<Vec<ffi::NativeSnapshot>> {
    coordinator
        .coordinator
        .list_global_snapshots()
        .map(|values| values.into_iter().map(snapshot).collect())
        .map_err(format_cobble_error)
}

pub(crate) fn native_coordinator_load_current_global_snapshot(
    coordinator: &NativeCoordinator,
) -> BridgeResult<Vec<ffi::NativeSnapshot>> {
    coordinator
        .coordinator
        .load_current_global_snapshot()
        .map(|value| value.into_iter().map(snapshot).collect())
        .map_err(format_cobble_error)
}

pub(crate) fn native_coordinator_retain_snapshot(
    coordinator: &NativeCoordinator,
    snapshot_id: u64,
) -> bool {
    coordinator.coordinator.retain_snapshot(snapshot_id)
}

pub(crate) fn native_coordinator_expire_snapshot(
    coordinator: &NativeCoordinator,
    snapshot_id: u64,
) -> BridgeResult<bool> {
    coordinator
        .coordinator
        .expire_snapshot(snapshot_id)
        .map_err(format_cobble_error)
}
