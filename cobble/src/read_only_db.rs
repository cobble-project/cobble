mod memtable;

use self::memtable::SnapshotMemtable;
use crate::cache::{BlockCache, new_block_cache_with_config};
use crate::db::{finish_point_read, restore_read_order, unique_read_keys};
use crate::db_iter::{DbIterator, DbIteratorOptions};
use crate::db_state::{DbStateHandle, MultiLSMTreeVersion, new_truncation_cursors_with};
use crate::db_status::DbLifecycle;
use crate::error::{Error, Result};
use crate::file::FileManager;
use crate::key_codec::{
    encode_key, encode_next_column_family_scan_key, encode_scan_key, encode_scan_key_after,
};
use crate::lsm::{BatchGetRequest, LSMTree};
use crate::metrics_manager::MetricsManager;
use crate::metrics_registry;
use crate::row_merge::SchemaMergePlan;
use crate::schema::{Schema, SchemaManager, SchemaTransformRegistry};
use crate::snapshot::{
    build_tree_scopes_from_manifest, build_tree_versions_from_manifest,
    build_truncation_cursors_from_manifest, build_vlog_version_from_manifest,
    load_manifest_chain_from_path, load_manifest_for_snapshot,
};
use crate::ttl::{TTLProvider, TtlConfig};
use crate::util::{build_commit_short_id, build_version_string};
use crate::vlog::VlogStore;
use crate::{Config, MergeOperatorResolver, ReadOptions, ScanOptions};
use bytes::Bytes;
use log::info;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

/// Read-only database that serves data from a snapshot manifest.
pub struct ReadOnlyDb {
    file_manager: Arc<FileManager>,
    memtable: Option<Arc<SnapshotMemtable>>,
    lsm_tree: Arc<LSMTree>,
    vlog_store: Arc<VlogStore>,
    schema_manager: Arc<SchemaManager>,
    default_read_options: ReadOptions,
    default_scan_options: ScanOptions,
    ttl_provider: Arc<TTLProvider>,
    metrics_manager: Arc<MetricsManager>,
}

impl crate::SchemaTransformRegistrar for ReadOnlyDb {
    fn register_schema_transform<F, T>(
        &self,
        transform_type: impl Into<String>,
        factory: F,
    ) -> Result<()>
    where
        F: Fn(&[u8]) -> Result<T> + Send + Sync + 'static,
        T: Fn(Option<Bytes>) -> Result<Option<Bytes>> + Send + Sync + 'static,
    {
        ReadOnlyDb::register_schema_transform(self, transform_type, factory)
    }
}

impl ReadOnlyDb {
    /// Open a read-only view from a snapshot manifest scoped to a database id.
    pub fn open_with_db_id(
        config: Config,
        snapshot_id: u64,
        snapshot_db_id: impl Into<String>,
    ) -> Result<Self> {
        Self::open_with_db_id_and_cache(config, snapshot_id, snapshot_db_id, None)
    }

    /// Open with a merge operator resolver for custom operator restoration.
    pub fn open_with_db_id_and_resolver(
        config: Config,
        snapshot_id: u64,
        snapshot_db_id: impl Into<String>,
        resolver: Arc<dyn MergeOperatorResolver>,
    ) -> Result<Self> {
        let snapshot_db_id = snapshot_db_id.into();
        let metrics_manager = Arc::new(MetricsManager::new(&snapshot_db_id));
        Self::open_internal(
            config,
            snapshot_id,
            snapshot_db_id,
            None,
            metrics_manager,
            Some(resolver),
            Arc::new(SchemaTransformRegistry::default()),
        )
    }

    pub fn open_with_db_id_and_cache(
        config: Config,
        snapshot_id: u64,
        snapshot_db_id: impl Into<String>,
        block_cache: Option<BlockCache>,
    ) -> Result<Self> {
        let snapshot_db_id = snapshot_db_id.into();
        let metrics_manager = Arc::new(MetricsManager::new(&snapshot_db_id));
        Self::open_internal(
            config,
            snapshot_id,
            snapshot_db_id,
            block_cache,
            metrics_manager,
            None,
            Arc::new(SchemaTransformRegistry::default()),
        )
    }

    pub fn open_with_db_id_and_cache_with_metrics(
        config: Config,
        snapshot_id: u64,
        snapshot_db_id: impl Into<String>,
        block_cache: Option<BlockCache>,
        metrics_manager: Arc<MetricsManager>,
    ) -> Result<Self> {
        let snapshot_db_id = snapshot_db_id.into();
        Self::open_internal(
            config,
            snapshot_id,
            snapshot_db_id,
            block_cache,
            metrics_manager,
            None,
            Arc::new(SchemaTransformRegistry::default()),
        )
    }

    pub fn open_with_db_id_and_cache_with_metrics_and_resolver(
        config: Config,
        snapshot_id: u64,
        snapshot_db_id: impl Into<String>,
        block_cache: Option<BlockCache>,
        metrics_manager: Arc<MetricsManager>,
        resolver: Option<Arc<dyn MergeOperatorResolver>>,
    ) -> Result<Self> {
        let snapshot_db_id = snapshot_db_id.into();
        Self::open_internal(
            config,
            snapshot_id,
            snapshot_db_id,
            block_cache,
            metrics_manager,
            resolver,
            Arc::new(SchemaTransformRegistry::default()),
        )
    }

    pub(crate) fn open_internal(
        config: Config,
        snapshot_id: u64,
        snapshot_db_id: String,
        block_cache: Option<BlockCache>,
        metrics_manager: Arc<MetricsManager>,
        resolver: Option<Arc<dyn MergeOperatorResolver>>,
        transforms: Arc<SchemaTransformRegistry>,
    ) -> Result<Self> {
        let config = config.normalize_volume_paths()?;
        info!(
            "Cobble read-only db ({}, Rev:{}) start.",
            build_version_string(),
            build_commit_short_id()
        );
        metrics_registry::init_metrics();
        let file_manager = FileManager::from_config_readonly(
            &config,
            &snapshot_db_id,
            Arc::clone(&metrics_manager),
        )?;
        let file_manager = Arc::new(file_manager);
        let manifest = load_manifest_for_snapshot(&file_manager, snapshot_id)?;
        let schema_manager = Arc::new(
            SchemaManager::from_manifest(&file_manager, &manifest, resolver)?
                .with_transform_registry(transforms)?,
        );
        Self::open_from_loaded_manifest(
            config,
            file_manager,
            snapshot_db_id,
            block_cache,
            metrics_manager,
            None,
            &manifest,
            schema_manager,
        )
    }

    // This mirrors `open_internal`'s configurable read-only initialization while selecting an
    // explicit manifest source, so keep its runtime wiring arguments separate.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_from_manifest_path_internal(
        config: Config,
        expected_snapshot_id: Option<u64>,
        snapshot_db_id: String,
        manifest_path: &str,
        block_cache: Option<BlockCache>,
        metrics_manager: Arc<MetricsManager>,
        resolver: Option<Arc<dyn MergeOperatorResolver>>,
        transforms: Arc<SchemaTransformRegistry>,
    ) -> Result<Self> {
        let config = config.normalize_volume_paths()?;
        info!(
            "Cobble read-only db ({}, Rev:{}) start.",
            build_version_string(),
            build_commit_short_id()
        );
        metrics_registry::init_metrics();
        let file_manager = FileManager::from_config_readonly(
            &config,
            &snapshot_db_id,
            Arc::clone(&metrics_manager),
        )?;
        let file_manager = Arc::new(file_manager);
        let manifest_chain = load_manifest_chain_from_path(&file_manager, manifest_path)?;
        let manifest = manifest_chain
            .last()
            .map(|entry| &entry.manifest)
            .ok_or_else(|| {
                Error::IoError(format!("Snapshot manifest not found: {}", manifest_path))
            })?;
        if let Some(snapshot_id) = expected_snapshot_id
            && manifest.id != snapshot_id
        {
            return Err(Error::InvalidState(format!(
                "Shard snapshot manifest {} has id {}, expected {}",
                manifest_path, manifest.id, snapshot_id
            )));
        }
        let schema_manager = Arc::new(
            SchemaManager::from_snapshot_source_manifests(
                &file_manager,
                manifest_path,
                manifest_chain.iter().map(|entry| &entry.manifest),
                resolver,
            )?
            .with_transform_registry(transforms)?,
        );
        Self::open_from_loaded_manifest(
            config,
            file_manager,
            snapshot_db_id,
            block_cache,
            metrics_manager,
            Some(manifest_path),
            manifest,
            schema_manager,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn open_from_loaded_manifest(
        config: Config,
        file_manager: Arc<FileManager>,
        snapshot_db_id: String,
        block_cache: Option<BlockCache>,
        metrics_manager: Arc<MetricsManager>,
        manifest_path: Option<&str>,
        manifest: &crate::snapshot::ManifestSnapshot,
        schema_manager: Arc<SchemaManager>,
    ) -> Result<Self> {
        let snapshot_id = manifest.id;
        if manifest.bucket_ranges.is_empty() {
            return Err(Error::InvalidState(format!(
                "Snapshot {} manifest missing bucket_ranges",
                snapshot_id
            )));
        }
        let block_cache_size = config.block_cache_size_bytes()?;
        let value_separation_threshold = config.value_separation_threshold_bytes()?;
        let ttl_provider = Arc::new(TTLProvider::new(
            &TtlConfig {
                enabled: config.ttl_enabled,
                default_ttl_seconds: config.default_ttl_seconds,
            },
            config.time_provider.create(),
        ));
        let memtable = SnapshotMemtable::load(&file_manager, manifest_path, manifest)?;
        let vlog_version = build_vlog_version_from_manifest(&file_manager, manifest, true)?;
        let tree_versions = build_tree_versions_from_manifest(&file_manager, manifest, true)?;
        let tree_scopes = build_tree_scopes_from_manifest(manifest);
        let truncation_cursors = build_truncation_cursors_from_manifest(manifest)?;
        let multi_lsm_version = MultiLSMTreeVersion::from_scopes_with_tree_versions(
            config.total_buckets,
            &tree_scopes,
            tree_versions.into_iter().map(Arc::new).collect(),
        )?;
        let writer_options = crate::compaction::build_writer_options(
            &config,
            0,
            config.data_file_type,
            schema_manager.current_num_columns(),
        )?;
        let vlog_store = Arc::new(VlogStore::new(
            Arc::clone(&file_manager),
            writer_options.buffer_size(),
            value_separation_threshold,
        ));

        let db_state = Arc::new(DbStateHandle::new());
        db_state.store(crate::db_state::DbState {
            seq_id: 0,
            topology_epoch: manifest.topology_epoch,
            bucket_ranges: manifest.bucket_ranges.clone(),
            multi_lsm_version,
            vlog_version,
            active: None,
            active_schema: None,
            immutables: VecDeque::new(),
            min_source_schema_by_cf: Vec::new(),
            truncation_cursors: new_truncation_cursors_with(truncation_cursors),
            suggested_base_snapshot_id: Some(snapshot_id),
        });
        let mut lsm_tree = LSMTree::with_state_and_ttl(
            Arc::clone(&db_state),
            Arc::clone(&ttl_provider),
            Arc::new(DbLifecycle::new_open()),
            Arc::clone(&metrics_manager),
        );
        lsm_tree.set_sst_read_metadata_cache_mode(config.sst_read_metadata_cache_mode);
        lsm_tree.set_sst_pinned_metadata_max_level(config.sst_pinned_metadata_max_level);
        lsm_tree.set_sst_pinned_metadata_partitions_enabled(
            config.sst_pinned_metadata_partitions_enabled,
        );
        if let Some(block_cache) = block_cache {
            lsm_tree.set_block_cache(Some(block_cache));
        } else if block_cache_size > 0 {
            lsm_tree.set_block_cache(Some(new_block_cache_with_config(
                &config,
                &snapshot_db_id,
                block_cache_size,
                None,
            )?));
        }
        let lsm_tree = Arc::new(lsm_tree);
        Ok(Self {
            file_manager,
            memtable,
            lsm_tree,
            vlog_store,
            schema_manager,
            default_read_options: ReadOptions::default(),
            default_scan_options: ScanOptions::default(),
            ttl_provider,
            metrics_manager,
        })
    }

    pub fn id(&self) -> &str {
        self.metrics_manager.db_id()
    }

    /// Return the current schema for this read-only database.
    pub fn current_schema(&self) -> Arc<Schema> {
        self.schema_manager.latest_schema()
    }

    /// Return the configured bucket count for this snapshot view.
    pub fn total_buckets(&self) -> u32 {
        self.lsm_tree
            .db_state()
            .load()
            .multi_lsm_version
            .total_buckets()
    }

    /// Return the metrics samples for this database.
    pub fn metrics(&self) -> Vec<crate::MetricSample> {
        metrics_registry::snapshot_metrics(Some(self.metrics_manager.db_id()))
    }

    /// Look up a key in the snapshot's active MemTable and LSM levels.
    pub fn get(&self, bucket: u16, key: &[u8]) -> Result<Option<Vec<Option<Bytes>>>> {
        self.get_with_options(bucket, key, &self.default_read_options)
    }

    pub fn multi_get<K: AsRef<[u8]>>(
        &self,
        keys: &[(u16, K)],
    ) -> Result<Vec<Option<Vec<Option<Bytes>>>>> {
        self.multi_get_with_options(keys, &self.default_read_options)
    }

    pub fn multi_get_with_options<K: AsRef<[u8]>>(
        &self,
        keys: &[(u16, K)],
        options: &ReadOptions,
    ) -> Result<Vec<Option<Vec<Option<Bytes>>>>> {
        let schema = self.schema_manager.latest_schema();
        let (column_family_id, num_columns) = options.resolve_columns(&schema)?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let (unique, positions) = unique_read_keys(keys);

        let snapshot = self.lsm_tree.db_state().load();
        let masks = options.masks(num_columns);
        let mut requests = Vec::with_capacity(unique.len());
        for (bucket, key) in unique {
            let encoded_key = encode_key(bucket, column_family_id, key);
            let mut stopped = snapshot.key_is_truncated(bucket, column_family_id, key);
            let mut terminal_mask = (num_columns > 1).then(|| vec![0; masks.base_mask.len()]);
            let mut values = Vec::new();
            if !stopped && let Some(memtable) = &self.memtable {
                stopped = memtable.collect_values(
                    &encoded_key,
                    num_columns,
                    &masks.base_mask,
                    terminal_mask.as_deref_mut(),
                    &mut values,
                )?;
            }
            let mut decode_mask = masks.base_mask.to_vec();
            if let Some(terminal) = &terminal_mask {
                for (decode, done) in decode_mask.iter_mut().zip(terminal) {
                    *decode &= !done;
                }
            }
            requests.push(BatchGetRequest {
                bucket,
                encoded_key,
                values,
                terminal_mask,
                decode_mask,
                stopped,
            });
        }

        self.lsm_tree.get_many_with_snapshot(
            &self.file_manager,
            Arc::clone(&snapshot),
            &mut requests,
            schema.as_ref(),
            self.schema_manager.as_ref(),
            options.columns(),
            masks.selected_mask.as_deref(),
            column_family_id,
        )?;
        let mut merge_plan = SchemaMergePlan::new(&schema, &self.schema_manager, column_family_id);
        let mut results = Vec::with_capacity(requests.len());
        for request in requests {
            results.push(finish_point_read(
                request.values,
                &mut merge_plan,
                &self.ttl_provider,
                &self.vlog_store,
                &snapshot.vlog_version,
                options.columns(),
            )?);
        }
        Ok(restore_read_order(results, positions))
    }

    pub fn get_with_options(
        &self,
        bucket: u16,
        key: &[u8],
        options: &ReadOptions,
    ) -> Result<Option<Vec<Option<Bytes>>>> {
        let schema = self.schema_manager.latest_schema();
        let (column_family_id, num_columns) = options.resolve_columns(&schema)?;

        let snapshot = self.lsm_tree.db_state().load();
        if snapshot.key_is_truncated(bucket, column_family_id, key) {
            return Ok(None);
        }
        let encoded_key = encode_key(bucket, column_family_id, key);
        let masks = options.masks(num_columns);
        let selected_mask = masks.selected_mask.as_deref();
        let mut values = Vec::new();
        let mut terminal_mask = None;
        let stopped = if let Some(memtable) = &self.memtable {
            terminal_mask = (num_columns > 1).then(|| vec![0; masks.base_mask.len()]);
            memtable.collect_values(
                &encoded_key,
                num_columns,
                &masks.base_mask,
                terminal_mask.as_deref_mut(),
                &mut values,
            )?
        } else {
            false
        };
        if !stopped {
            let older = self.lsm_tree.get(
                &self.file_manager,
                bucket,
                encoded_key.as_ref(),
                schema.as_ref(),
                self.schema_manager.as_ref(),
                options.columns(),
                selected_mask,
                terminal_mask.as_deref_mut(),
            )?;
            if values.is_empty() {
                values = older;
            } else {
                values.extend(older);
            }
        }
        let mut merge_plan = SchemaMergePlan::new(&schema, &self.schema_manager, column_family_id);
        finish_point_read(
            values,
            &mut merge_plan,
            &self.ttl_provider,
            &self.vlog_store,
            &snapshot.vlog_version,
            options.columns(),
        )
    }

    pub fn scan(&self, bucket: u16, range: Range<&[u8]>) -> Result<DbIterator> {
        self.scan_with_options(bucket, range, &self.default_scan_options)
    }

    pub fn scan_bounds(
        &self,
        bucket: u16,
        start_key_inclusive: Option<&[u8]>,
        end_key_exclusive: Option<&[u8]>,
    ) -> Result<DbIterator> {
        self.scan_with_options_bounds(
            bucket,
            start_key_inclusive,
            end_key_exclusive,
            &self.default_scan_options,
        )
    }

    pub fn scan_with_options(
        &self,
        bucket: u16,
        range: Range<&[u8]>,
        options: &ScanOptions,
    ) -> Result<DbIterator> {
        self.scan_with_options_bounds(bucket, Some(range.start), Some(range.end), options)
    }

    pub fn scan_with_options_bounds(
        &self,
        bucket: u16,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        options: &ScanOptions,
    ) -> Result<DbIterator> {
        let snapshot = self.lsm_tree.db_state().load();
        let schema = self.schema_manager.latest_schema();
        let resolved_scan_options = options.resolve_cached(&schema)?;
        let column_family_id = resolved_scan_options.column_family_id;
        let num_columns = schema.num_columns_in_family(column_family_id).unwrap_or(0);
        if let Some(max_index) = options.max_index()
            && max_index >= num_columns
        {
            return Err(Error::IoError(format!(
                "max_index {} in ScanOptions exceeds num_columns {}",
                max_index, num_columns
            )));
        }
        let truncation_cursor = snapshot.truncation_cursor(bucket, column_family_id);
        let start_key = match truncation_cursor {
            Some(ref cursor) if start.is_none_or(|candidate| candidate <= cursor.as_slice()) => {
                encode_scan_key_after(bucket, column_family_id, cursor.as_slice())
            }
            _ => encode_scan_key(bucket, column_family_id, start.unwrap_or(&[])),
        };
        let end_bound = if let Some(end) = end {
            Some((encode_scan_key(bucket, column_family_id, end), false))
        } else {
            Some((
                encode_next_column_family_scan_key(bucket, column_family_id)?,
                false,
            ))
        };
        let schema_aware = snapshot.scan_requires_schema_aware(schema.as_ref(), column_family_id);
        let lsm_iters = self.lsm_tree.scan_with_snapshot(
            &self.file_manager,
            Arc::clone(&snapshot),
            Arc::clone(&schema),
            Arc::clone(&self.schema_manager),
            options.read_ahead_bytes()?,
            options.columns(),
            bucket,
            column_family_id,
            start_key.as_ref(),
            end_bound.as_ref().map(|(end, _)| end.as_ref()),
            options.preload_scan_cursor_block(),
            schema_aware,
        )?;
        let memtable_iters = self
            .memtable
            .iter()
            .map(|memtable| memtable.scan(num_columns, options.columns(), schema_aware))
            .collect();
        let mut iter = DbIterator::new(
            memtable_iters,
            lsm_iters,
            DbIteratorOptions {
                end_bound,
                lower_bound_exclusive: truncation_cursor
                    .as_deref()
                    .map(|cursor| encode_scan_key(bucket, column_family_id, cursor)),
                max_rows: options.max_rows(),
                snapshot,
                memtable_manager: None,
                access_guard: None,
                vlog_store: Arc::clone(&self.vlog_store),
                ttl_provider: Arc::clone(&self.ttl_provider),
                schema: if schema_aware {
                    Arc::clone(&schema)
                } else {
                    resolved_scan_options.effective_schema
                },
                schema_aware,
                schema_manager: Arc::clone(&self.schema_manager),
                selected_columns: options.columns().map(ToOwned::to_owned),
                column_family_id,
                should_stop_at_block_boundary: options.should_stop_at_block_boundary(),
            },
        );
        iter.seek(start_key.as_ref())?;
        Ok(iter)
    }

    /// Register a factory for persisted schema transform specifications.
    pub fn register_schema_transform<F, T>(
        &self,
        transform_type: impl Into<String>,
        factory: F,
    ) -> Result<()>
    where
        F: Fn(&[u8]) -> Result<T> + Send + Sync + 'static,
        T: Fn(Option<Bytes>) -> Result<Option<Bytes>> + Send + Sync + 'static,
    {
        self.schema_manager
            .register_transform(transform_type, factory)
    }
}
