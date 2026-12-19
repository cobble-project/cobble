use crate::error::{Error, Result};
use crate::file::file_system::FileSystem;
use crate::file::files::{RandomAccessFile, SequentialWriteFile};
use crate::file::opendal_file::{OpendalRandomAccessFile, OpendalSequentialWriteFile};
#[cfg(windows)]
use crate::file::windows_fs::same_volume;
use ::opendal::layers::{RetryLayer, TimeoutLayer};
use ::opendal::{Entry, ErrorKind, Metadata, Operator};
use std::collections::HashMap;
use std::net::IpAddr;
#[cfg(windows)]
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

pub struct OpendalFileSystem {
    pub(crate) op: Operator,
    runtime: Arc<tokio::runtime::Runtime>,
    #[cfg(windows)]
    local_root: Option<PathBuf>,
}

impl OpendalFileSystem {
    pub(super) fn local_probe_root_exists(
        url: &Url,
        custom_options: Option<HashMap<String, String>>,
    ) -> Result<bool> {
        let (_, options) = opendal_options(url, None, None, custom_options)?;
        let exists = |path: &String| {
            std::path::Path::new(path).try_exists().map_err(|err| {
                Error::IoError(format!(
                    "Failed to check local filesystem directory {path}: {err}"
                ))
            })
        };
        let root = options
            .get("root")
            .expect("local filesystem options include a root");
        if !exists(root)? {
            return Ok(false);
        }
        if let Some(dir) = options.get("atomic_write_dir")
            && !exists(dir)?
        {
            return Err(Error::ConfigError(
                "Read-only probe cannot initialize a missing OpenDAL atomic write directory"
                    .to_string(),
            ));
        }
        Ok(true)
    }

    #[cfg(windows)]
    fn local_path(&self, path: &str) -> Option<PathBuf> {
        self.local_root
            .as_ref()
            .map(|root| root.join(path.trim_start_matches('/')))
    }
}

const REMOTE_OPERATION_TIMEOUT: Duration = Duration::from_secs(60);
const REMOTE_IO_TIMEOUT: Duration = Duration::from_secs(60);

fn retry_layer() -> RetryLayer {
    RetryLayer::new()
        .with_jitter()
        .with_min_delay(Duration::from_millis(50))
        .with_max_delay(Duration::from_secs(2))
        .with_max_times(6)
}

/// Timeout must be inside RetryLayer so a cancelled I/O future becomes a retryable error rather
/// than leaving RetryLayer's reader or writer state incomplete.
fn layer_remote_operator(
    operator: Operator,
    operation_timeout: Duration,
    io_timeout: Duration,
) -> Operator {
    operator
        .layer(
            TimeoutLayer::new()
                .with_timeout(operation_timeout)
                .with_io_timeout(io_timeout),
        )
        .layer(retry_layer())
}

fn normalize_root(path: &str) -> String {
    if path.is_empty() || path == "/" {
        return "/".to_string();
    }
    let rooted = if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{}", path)
    };
    if rooted.len() > 1 {
        rooted.trim_end_matches('/').to_string()
    } else {
        rooted
    }
}

fn local_fs_root(url: &Url) -> Result<String> {
    let path = url
        .to_file_path()
        .map_err(|_| Error::ConfigError(format!("Invalid local file URL path: {url}")))?;
    path.into_os_string().into_string().map_err(|path| {
        Error::ConfigError(format!(
            "Local file URL path is not valid UTF-8: {}",
            path.to_string_lossy()
        ))
    })
}

fn split_bucket_and_root_from_path(path: &str) -> Option<(String, String)> {
    let trimmed = path.trim_start_matches('/');
    if trimmed.is_empty() {
        return None;
    }
    let mut parts = trimmed.splitn(2, '/');
    let bucket = parts.next()?.to_string();
    let root = match parts.next() {
        Some(rest) if !rest.is_empty() => normalize_root(rest),
        _ => "/".to_string(),
    };
    Some((bucket, root))
}

fn host_looks_like_endpoint(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host.trim_matches(['[', ']']).parse::<IpAddr>().is_ok()
}

fn resolve_s3_bucket_root_endpoint(
    url: &Url,
    query_options: &mut HashMap<String, String>,
) -> Result<(String, String, Option<String>)> {
    let endpoint_scheme = query_options
        .remove("endpoint_scheme")
        .unwrap_or_else(|| "https".to_string());
    let endpoint_from_query = query_options.remove("endpoint");

    let host = url.host_str().unwrap_or("");
    let path_bucket_root = split_bucket_and_root_from_path(url.path());
    let host_is_endpoint =
        !host.is_empty() && (url.port().is_some() || host_looks_like_endpoint(host));

    let default_bucket = if host_is_endpoint {
        path_bucket_root.as_ref().map(|(bucket, _)| bucket.clone())
    } else if !host.is_empty() {
        Some(host.to_string())
    } else {
        path_bucket_root.as_ref().map(|(bucket, _)| bucket.clone())
    };
    let bucket = query_options
        .remove("bucket")
        .or(default_bucket)
        .ok_or_else(|| {
            Error::ConfigError(format!(
                "S3 base_dir '{}' must include a bucket (for example: s3://my-bucket/prefix or s3://127.0.0.1:9000/my-bucket/prefix?endpoint_scheme=http)",
                url
            ))
        })?;

    let default_root = if host_is_endpoint {
        path_bucket_root
            .as_ref()
            .map(|(_, root)| root.clone())
            .unwrap_or_else(|| "/".to_string())
    } else {
        normalize_root(url.path())
    };
    let root = normalize_root(&query_options.remove("root").unwrap_or(default_root));

    let endpoint = endpoint_from_query.or_else(|| {
        if !host_is_endpoint {
            return None;
        }
        let port = url.port().map(|p| format!(":{p}")).unwrap_or_default();
        Some(format!("{endpoint_scheme}://{host}{port}"))
    });

    Ok((bucket, root, endpoint))
}

const GOOSEFS_DEFAULT_MASTER_PORT: u16 = 9200;

/// Resolve GooseFS `master_addr` and `root` from a volume URL.
///
/// Supported forms:
/// - `goosefs://10.0.0.1:9200/data`
/// - `goosefs://10.0.0.1/data` (port defaults to 9200)
/// - `goosefs:///?master_addr=10.0.0.1:9200,10.0.0.2:9200&root=/data` (HA)
fn resolve_goosefs_master_addr_root(
    url: &Url,
    query_options: &mut HashMap<String, String>,
) -> (Option<String>, String) {
    let master_addr = query_options.remove("master_addr").or_else(|| {
        let host = url.host_str()?.trim();
        if host.is_empty() {
            return None;
        }
        let port = url.port().unwrap_or(GOOSEFS_DEFAULT_MASTER_PORT);
        Some(format!("{host}:{port}"))
    });
    let default_root = normalize_root(url.path());
    let root = normalize_root(&query_options.remove("root").unwrap_or(default_root));
    (master_addr, root)
}

fn hdfs_url_options(url: &Url) -> HashMap<String, String> {
    let mut options = HashMap::from([("root".to_string(), normalize_root(url.path()))]);
    if url.host_str().is_some() {
        let authority = &url[url::Position::BeforeHost..url::Position::AfterPort];
        options.insert("name_node".to_string(), format!("hdfs://{authority}"));
    }
    if !url.username().is_empty() {
        options.insert("user".to_string(), url.username().to_string());
    }
    options
}

fn url_credential(value: &str) -> Result<String> {
    percent_encoding::percent_decode_str(value)
        .decode_utf8()
        .map(|value| value.into_owned())
        .map_err(|_| Error::ConfigError("URL credential is not valid UTF-8".to_string()))
}

/// Translate volume URLs into each service's actual OpenDAL configuration keys.
/// Explicit options override URL defaults; custom options override query options.
fn opendal_options(
    url: &Url,
    access_id: Option<String>,
    access_key: Option<String>,
    custom_options: Option<HashMap<String, String>>,
) -> Result<(String, HashMap<String, String>)> {
    let scheme = match url.scheme() {
        "file" => "fs",
        scheme => scheme,
    }
    .to_ascii_lowercase();
    let mut query_options: HashMap<String, String> = url.query_pairs().into_owned().collect();
    if let Some(custom_options) = custom_options {
        query_options.extend(custom_options);
    }
    let mut options = HashMap::new();
    match scheme.as_str() {
        "fs" => {
            // File URL paths need native conversion, especially for Windows drive letters.
            let root = if url.scheme() == "file" {
                local_fs_root(url)?
            } else {
                url.path().to_string()
            };
            options.insert("root".to_string(), root);
        }
        "s3" => {
            let (bucket, root, endpoint) =
                resolve_s3_bucket_root_endpoint(url, &mut query_options)?;
            options.insert("bucket".to_string(), bucket);
            options.insert("root".to_string(), root);
            if let Some(endpoint) = endpoint {
                options.insert("endpoint".to_string(), endpoint);
                options.insert("enable_virtual_host_style".to_string(), "false".to_string());
            }
            let access_key_id = query_options
                .remove("access_key_id")
                .or(access_id)
                .or_else(|| query_options.remove("access_id"));
            let secret_access_key = query_options
                .remove("secret_access_key")
                .or(access_key)
                .or_else(|| query_options.remove("access_key"));
            if let Some(value) = access_key_id.filter(|value| !value.is_empty()) {
                options.insert("access_key_id".to_string(), value);
            }
            if let Some(value) = secret_access_key.filter(|value| !value.is_empty()) {
                options.insert("secret_access_key".to_string(), value);
            }
        }
        "goosefs" => {
            let (master_addr, root) = resolve_goosefs_master_addr_root(url, &mut query_options);
            if let Some(master_addr) = master_addr {
                options.insert("master_addr".to_string(), master_addr);
            }
            options.insert("root".to_string(), root);
            if let Some(user) = access_id.filter(|user| !user.is_empty()) {
                options.insert("auth_username".to_string(), user);
            }
        }
        "hdfs" => {
            options.extend(hdfs_url_options(url));
            if let Some(user) = access_id.filter(|user| !user.is_empty()) {
                options.insert("user".to_string(), user);
            }
        }
        "oss" | "cos" => {
            // Object-store authorities are buckets, not service endpoints.
            if let Some(bucket) = url.host_str() {
                options.insert("bucket".to_string(), bucket.to_string());
            }
            options.insert("root".to_string(), normalize_root(url.path()));
            let (id_key, secret_key) = if scheme == "oss" {
                ("access_key_id", "access_key_secret")
            } else {
                ("secret_id", "secret_key")
            };
            let id = match access_id {
                Some(id) => id,
                None => url_credential(url.username())?,
            };
            let secret = match access_key {
                Some(secret) => secret,
                None => url_credential(url.password().unwrap_or(""))?,
            };
            if !id.is_empty() {
                options.insert(id_key.to_string(), id);
            }
            if !secret.is_empty() {
                options.insert(secret_key.to_string(), secret);
            }
        }
        "ftp" | "sftp" => {
            if url.host_str().is_some() {
                let authority = &url[url::Position::BeforeHost..url::Position::AfterPort];
                let endpoint_scheme = match scheme.as_str() {
                    "ftp" => "ftp",
                    // OpenSSH requires the URI form to recognize an explicit port.
                    _ => "ssh",
                };
                options.insert(
                    "endpoint".to_string(),
                    format!("{endpoint_scheme}://{authority}"),
                );
            }
            options.insert("root".to_string(), normalize_root(url.path()));
            let user = match access_id {
                Some(user) => user,
                None => url_credential(url.username())?,
            };
            if !user.is_empty() {
                options.insert("user".to_string(), user);
            }
            if scheme == "ftp" {
                let password = match access_key {
                    Some(password) => password,
                    None => url_credential(url.password().unwrap_or(""))?,
                };
                if !password.is_empty() {
                    options.insert("password".to_string(), password);
                }
            } else if url.password().is_some()
                || access_key.is_some_and(|secret| !secret.is_empty())
                || query_options.contains_key("password")
            {
                return Err(Error::ConfigError(
                        "SFTP password authentication is unsupported; use an SSH agent or the key option with a private-key file path".to_string(),
                    ));
            }
        }
        _ => {}
    }
    options.extend(query_options);
    Ok((scheme, options))
}

impl FileSystem for OpendalFileSystem {
    fn supports_atomic_replace(&self) -> bool {
        // Local FS uses native rename on Unix and MoveFileExW replacement on Windows.
        self.op.info().scheme() == "fs"
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn file_size(&self, path: &str) -> Result<Option<u64>> {
        self.runtime
            .block_on(self.op.stat(path))
            .map(|metadata| metadata.is_file().then_some(metadata.content_length()))
            .map_err(|e| Error::IoError(format!("Failed to stat {}: {}", path, e)))
    }

    #[cfg(windows)]
    fn can_fast_copy_to(
        &self,
        source_path: &str,
        destination: &crate::file::FastCopyDestination<'_>,
    ) -> bool {
        let Some(source_path) = self.local_path(source_path) else {
            return false;
        };
        let Some(destination_fs) = destination
            .file_system()
            .as_any()
            .downcast_ref::<OpendalFileSystem>()
        else {
            return false;
        };
        let Some(destination_path) = destination_fs.local_path(destination.path()) else {
            return false;
        };
        let Some(destination_parent) = destination_path.parent() else {
            return false;
        };
        let Ok(source_metadata) = std::fs::metadata(&source_path) else {
            return false;
        };
        let Ok(destination_metadata) = std::fs::metadata(destination_parent) else {
            return false;
        };
        source_metadata.is_file()
            && destination_metadata.is_dir()
            && same_volume(&source_path, destination_parent)
    }

    #[cfg(windows)]
    fn fast_copy_to(
        &self,
        source_path: &str,
        destination: &crate::file::FastCopyDestination<'_>,
    ) -> Result<()> {
        let source_path = self.local_path(source_path).ok_or_else(|| {
            Error::FileSystemError("Fast copy source is not a local filesystem".to_string())
        })?;
        let destination_fs = destination
            .file_system()
            .as_any()
            .downcast_ref::<OpendalFileSystem>()
            .ok_or_else(|| {
                Error::FileSystemError(
                    "Fast copy destination is not a local filesystem".to_string(),
                )
            })?;
        let destination_path = destination_fs
            .local_path(destination.path())
            .ok_or_else(|| {
                Error::FileSystemError(
                    "Fast copy destination is not a local filesystem".to_string(),
                )
            })?;
        std::fs::hard_link(&source_path, &destination_path).map_err(|error| {
            Error::IoError(format!(
                "Failed to hard link {} to {}: {}",
                source_path.display(),
                destination_path.display(),
                error
            ))
        })
    }

    fn init(
        url: &Url,
        access_id: Option<String>,
        access_key: Option<String>,
        custom_options: Option<HashMap<String, String>>,
    ) -> Result<Self> {
        let (scheme, options) = opendal_options(url, access_id, access_key, custom_options)?;
        #[cfg(windows)]
        let local_root = if scheme == "fs" {
            options.get("root").map(PathBuf::from)
        } else {
            None
        };
        let op = Operator::via_iter(&scheme, options).map_err(|e| {
            Error::FileSystemError(format!(
                "Failed to create opendal operator for scheme '{}': {}. Enable the matching cobble storage feature (for example: storage-s3, storage-oss, storage-cos, storage-goosefs).",
                scheme,
                e
            ))
        })?;
        let op = if scheme == "fs" {
            op.layer(retry_layer())
        } else {
            layer_remote_operator(op, REMOTE_OPERATION_TIMEOUT, REMOTE_IO_TIMEOUT)
        };
        // Here we would create a concrete implementation of FileSystem using `op`
        Ok(OpendalFileSystem {
            op,
            runtime: tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .map_err(|e| {
                    Error::FileSystemError(format!("Failed to create tokio runtime: {}", e))
                })?
                .into(),
            #[cfg(windows)]
            local_root,
        })
    }

    fn create_dir(&self, path: &str) -> Result<()> {
        let path = if path.ends_with('/') {
            path
        } else {
            &format!("{}/", path)
        };
        self.runtime
            .block_on(async {
                let result: opendal::Result<()> = self.op.create_dir(path).await;
                result
            })
            .map_err(|e| Error::IoError(format!("Failed to create directory {}: {}", path, e)))
    }

    fn exists(&self, path: &str) -> Result<bool> {
        self.runtime
            .block_on(async {
                let result: opendal::Result<bool> = self.op.exists(path).await;
                result
            })
            .map_err(|e| Error::IoError(format!("Failed to create directory {}: {}", path, e)))
    }

    fn delete(&self, path: &str) -> Result<()> {
        self.runtime
            .block_on(async {
                let result: opendal::Result<()> = self.op.delete(path).await;
                result
            })
            .map_err(|e| Error::IoError(format!("Failed to create directory {}: {}", path, e)))
    }

    fn delete_async(&self, path: &str) -> Result<()> {
        let path = path.to_string();
        let op = self.op.clone();
        self.runtime.spawn(async move {
            let _ = op.delete(&path).await;
        });
        Ok(())
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.runtime.block_on(async {
            let rename_result: opendal::Result<()> = self.op.rename(from, to).await;
            match rename_result {
                Ok(()) => Ok(()),
                Err(rename_err) => {
                    // Never weaken an advertised atomic replacement into copy + delete.
                    if rename_err.kind() == ErrorKind::Unsupported
                        && !self.supports_atomic_replace()
                    {
                        let copy_result: opendal::Result<Metadata> = self.op.copy(from, to).await;
                        copy_result.map_err(|copy_err| {
                            Error::IoError(format!(
                                "Failed to copy {} to {} during rename fallback: {}",
                                from, to, copy_err
                            ))
                        })?;
                        let delete_result: opendal::Result<()> = self.op.delete(from).await;
                        delete_result.map_err(|delete_err| {
                            Error::IoError(format!(
                                "Failed to delete {} after rename fallback copy to {}: {}",
                                from, to, delete_err
                            ))
                        })?;
                        Ok(())
                    } else {
                        Err(Error::IoError(format!(
                            "Failed to rename {} to {}: {}",
                            from, to, rename_err
                        )))
                    }
                }
            }
        })
    }

    fn list(&self, path: &str) -> Result<Vec<String>> {
        let path = if path.ends_with('/') {
            path.to_string()
        } else {
            format!("{}/", path)
        };
        let entries = self
            .runtime
            .block_on(async {
                let result: opendal::Result<Vec<Entry>> = self.op.list(&path).await;
                result
            })
            .map_err(|e| Error::IoError(format!("Failed to list {}: {}", path, e)))?;
        Ok(entries
            .into_iter()
            .filter(|entry| entry.path().trim_matches('/') != path.trim_matches('/'))
            .filter_map(|entry: Entry| {
                let name = entry.name().trim_end_matches('/');
                (!name.is_empty()).then(|| name.to_string())
            })
            .collect())
    }

    fn open_read(&self, path: &str) -> Result<Box<dyn RandomAccessFile>> {
        self.runtime.block_on(async {
            // Get file metadata to retrieve size
            let metadata_result: opendal::Result<Metadata> = self.op.stat(path).await;
            let metadata = metadata_result.map_err(|e| {
                Error::IoError(format!("Failed to get metadata for {}: {}", path, e))
            })?;

            let file_size = metadata.content_length() as usize;

            let reader = self.op.reader(path).await;
            match reader {
                Ok(r) => Ok(Box::new(OpendalRandomAccessFile {
                    size: file_size,
                    reader: r,
                    runtime: Arc::clone(&self.runtime),
                }) as Box<dyn RandomAccessFile>),
                Err(e) => Err(Error::IoError(format!(
                    "Failed to create reader for {}: {}",
                    path, e
                ))),
            }
        })
    }

    fn open_write(&self, path: &str) -> Result<Box<dyn SequentialWriteFile>> {
        self.runtime.block_on(async {
            let writer = self.op.writer(path).await;
            match writer {
                Ok(w) => Ok(Box::new(OpendalSequentialWriteFile {
                    size: 0, // New file starts at size 0
                    writer: w,
                    runtime: Arc::clone(&self.runtime),
                }) as Box<dyn SequentialWriteFile>),
                Err(e) => Err(Error::IoError(format!(
                    "Failed to create writer for {}: {}",
                    path, e
                ))),
            }
        })
    }

    fn last_modified(&self, path: &str) -> Result<Option<u64>> {
        self.runtime
            .block_on(async {
                let result: opendal::Result<Metadata> = self.op.stat(path).await;
                result
            })
            .map(|meta: Metadata| {
                meta.last_modified()
                    .map(|ts| ts.into_inner().as_second() as u64)
            })
            .or_else(|e| {
                if e.kind() == ErrorKind::NotFound {
                    Ok(None)
                } else {
                    Err(Error::IoError(format!("Failed to stat {}: {}", path, e)))
                }
            })
    }
}

#[cfg(test)]
#[path = "../../tests/unit/file/opendal_fs.rs"]
mod test;
