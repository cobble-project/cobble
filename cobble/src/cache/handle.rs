use crate::error::{Error, Result};
use foyer::{
    BlockEngineConfig, Cache, CacheBuilder, DeviceBuilder, EventListener, FsDeviceBuilder,
    HybridCache, HybridCacheBuilder, PsyncIoEngineConfig,
};
use log::warn;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;

pub trait CacheHandle<K, V>: Send + Sync {
    fn enabled(&self) -> bool {
        true
    }

    fn get(&self, key: &K) -> Option<V>;
    fn insert(&self, key: K, value: V);
    fn remove(&self, key: &K);
    fn clear(&self);
}

struct HybridCacheBackend<K, V>
where
    K: foyer::StorageKey + Clone,
    V: foyer::StorageValue + Clone,
{
    inner: HybridCache<K, V>,
    runtime: Arc<tokio::runtime::Runtime>,
    cache_root: std::path::PathBuf,
}

impl<K, V> Drop for HybridCacheBackend<K, V>
where
    K: foyer::StorageKey + Clone,
    V: foyer::StorageValue + Clone,
{
    fn drop(&mut self) {
        if let Err(err) = self.runtime.block_on(self.inner.close()) {
            warn!("failed to close hybrid block cache: {}", err);
        }
        if let Err(err) = std::fs::remove_dir_all(&self.cache_root)
            && err.kind() != ErrorKind::NotFound
        {
            warn!(
                "failed to remove hybrid cache directory {}: {}",
                self.cache_root.display(),
                err
            );
        }
    }
}

#[derive(Clone)]
enum FoyerCacheBackend<K, V>
where
    K: foyer::StorageKey + Clone,
    V: foyer::StorageValue + Clone,
{
    Memory(Cache<K, V>),
    Hybrid(Arc<HybridCacheBackend<K, V>>),
}

#[derive(Clone)]
pub struct FoyerCache<K, V>
where
    K: foyer::StorageKey + Clone,
    V: foyer::StorageValue + Clone,
{
    backend: FoyerCacheBackend<K, V>,
}

impl<K, V> FoyerCache<K, V>
where
    K: foyer::StorageKey + Clone,
    V: foyer::StorageValue + Clone,
{
    pub(crate) fn is_hybrid(&self) -> bool {
        matches!(self.backend, FoyerCacheBackend::Hybrid(_))
    }

    pub(crate) fn resize(&self, capacity: usize) -> Result<()> {
        match &self.backend {
            FoyerCacheBackend::Memory(cache) => cache.resize(capacity),
            FoyerCacheBackend::Hybrid(cache) => cache.inner.memory().resize(capacity),
        }
        .map_err(|err| Error::ConfigError(format!("Failed to resize block cache: {err}")))
    }

    pub(crate) fn usage(&self) -> usize {
        match &self.backend {
            FoyerCacheBackend::Memory(cache) => cache.usage(),
            FoyerCacheBackend::Hybrid(cache) => cache.inner.memory().usage(),
        }
    }

    pub fn new(
        capacity: usize,
        weighter: impl Fn(&K, &V) -> usize + Send + Sync + 'static,
    ) -> Self {
        Self::new_with_event_listener(capacity, weighter, None)
    }

    pub fn new_with_event_listener(
        capacity: usize,
        weighter: impl Fn(&K, &V) -> usize + Send + Sync + 'static,
        event_listener: Option<Arc<dyn EventListener<Key = K, Value = V>>>,
    ) -> Self {
        let mut builder = CacheBuilder::new(capacity).with_weighter(weighter);
        if let Some(event_listener) = event_listener {
            builder = builder.with_event_listener(event_listener);
        }
        Self {
            backend: FoyerCacheBackend::Memory(builder.build()),
        }
    }

    pub fn new_hybrid(
        memory_capacity: usize,
        disk_capacity: usize,
        disk_path: impl AsRef<Path>,
        weighter: impl Fn(&K, &V) -> usize + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::new_hybrid_with_event_listener(
            memory_capacity,
            disk_capacity,
            disk_path,
            weighter,
            None,
        )
    }

    pub fn new_hybrid_with_event_listener(
        memory_capacity: usize,
        disk_capacity: usize,
        disk_path: impl AsRef<Path>,
        weighter: impl Fn(&K, &V) -> usize + Send + Sync + 'static,
        event_listener: Option<Arc<dyn EventListener<Key = K, Value = V>>>,
    ) -> Result<Self> {
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .worker_threads(2)
                .thread_name("cobble-hybrid-cache")
                .build()
                .map_err(|err| {
                    Error::ConfigError(format!("Failed to build hybrid cache runtime: {err}"))
                })?,
        );
        let disk_path_buf = disk_path.as_ref().to_path_buf();
        std::fs::create_dir_all(&disk_path_buf).map_err(|err| {
            Error::ConfigError(format!(
                "Failed to create hybrid cache directory {}: {}",
                disk_path_buf.display(),
                err
            ))
        })?;
        let handle = runtime.handle().clone();
        let hybrid = runtime
            .block_on(async move {
                let device = FsDeviceBuilder::new(disk_path_buf)
                    .with_capacity(disk_capacity)
                    .build()
                    .map_err(|err| {
                        Error::ConfigError(format!("Failed to build hybrid cache device: {}", err))
                    })?;
                let mut builder = HybridCacheBuilder::new().with_name("cobble-block-cache");
                if let Some(event_listener) = event_listener {
                    builder = builder.with_event_listener(event_listener);
                }
                let cache = builder
                    .memory(memory_capacity)
                    .with_weighter(weighter)
                    .storage()
                    .with_io_engine_config(PsyncIoEngineConfig::new())
                    .with_engine_config(BlockEngineConfig::new(device))
                    .with_spawner(handle.into())
                    .build()
                    .await
                    .map_err(|err| {
                        Error::ConfigError(format!("Failed to build hybrid block cache: {err}"))
                    })?;
                Ok::<HybridCache<K, V>, Error>(cache)
            })
            .map_err(|err| {
                Error::ConfigError(format!("Failed to initialize hybrid cache: {err}"))
            })?;
        Ok(Self {
            backend: FoyerCacheBackend::Hybrid(Arc::new(HybridCacheBackend {
                inner: hybrid,
                runtime,
                cache_root: disk_path.as_ref().to_path_buf(),
            })),
        })
    }
}

impl<K, V> CacheHandle<K, V> for FoyerCache<K, V>
where
    K: foyer::StorageKey + Clone,
    V: foyer::StorageValue + Clone,
{
    fn get(&self, key: &K) -> Option<V> {
        match &self.backend {
            FoyerCacheBackend::Memory(cache) => cache.get(key).map(|entry| entry.value().clone()),
            FoyerCacheBackend::Hybrid(cache) => {
                if let Some(entry) = cache.inner.memory().get(key) {
                    return Some(entry.value().clone());
                }

                cache
                    .runtime
                    .block_on(cache.inner.get(key))
                    .ok()
                    .flatten()
                    .map(|entry| entry.value().clone())
            }
        }
    }

    fn insert(&self, key: K, value: V) {
        match &self.backend {
            FoyerCacheBackend::Memory(cache) => {
                cache.insert(key, value);
            }
            FoyerCacheBackend::Hybrid(cache) => {
                cache.inner.insert(key, value);
            }
        }
    }

    fn remove(&self, key: &K) {
        match &self.backend {
            FoyerCacheBackend::Memory(cache) => {
                cache.remove(key);
            }
            FoyerCacheBackend::Hybrid(cache) => {
                cache.inner.remove(key);
            }
        }
    }

    fn clear(&self) {
        match &self.backend {
            FoyerCacheBackend::Memory(cache) => cache.clear(),
            FoyerCacheBackend::Hybrid(cache) => {
                if let Err(err) = cache.runtime.block_on(cache.inner.clear()) {
                    warn!("failed to clear hybrid block cache: {}", err);
                }
            }
        }
    }
}

#[cfg(test)]
pub use tests::MockCache;

#[cfg(test)]
#[path = "../../tests/unit/cache/handle.rs"]
mod tests;
