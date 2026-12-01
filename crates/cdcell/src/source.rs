//! Object storage access: the celld bucket (read) and cdcell's state prefix.

use std::sync::Arc;

use anyhow::{Context, Result};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectStore, PutPayload, UpdateVersion};

#[derive(Clone)]
pub struct Store {
    inner: Arc<dyn ObjectStore>,
    prefix: String,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Store({}, {:?})", self.inner, self.prefix)
    }
}

impl Store {
    pub fn s3(
        endpoint: &str,
        bucket: &str,
        prefix: &str,
        key: &str,
        secret: &str,
    ) -> Result<Store> {
        Store::s3_in(endpoint, "us-east-1", bucket, prefix, key, secret)
    }

    /// [`Store::s3`] in a given region.
    pub fn s3_in(
        endpoint: &str,
        region: &str,
        bucket: &str,
        prefix: &str,
        key: &str,
        secret: &str,
    ) -> Result<Store> {
        let s3 = AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_bucket_name(bucket)
            .with_region(region)
            .with_access_key_id(key)
            .with_secret_access_key(secret)
            .with_allow_http(endpoint.starts_with("http://"))
            .with_virtual_hosted_style_request(false)
            .build()
            .context("S3 client")?;
        Ok(Store {
            inner: Arc::new(s3),
            prefix: prefix.to_string(),
        })
    }

    /// The backing object store (without the prefix).
    pub fn object_store(&self) -> Arc<dyn ObjectStore> {
        self.inner.clone()
    }

    /// The key prefix (empty, or ending in `/`).
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// A store over any [`ObjectStore`] (tests wrap one to inject faults),
    /// with `prefix` prepended to every key (empty, or ending in `/`).
    pub fn new(inner: Arc<dyn ObjectStore>, prefix: &str) -> Store {
        Store {
            inner,
            prefix: prefix.to_string(),
        }
    }

    /// A store from a URL (`CDCELL_STATE_URL`):
    /// - `s3://bucket/prefix`: credentials, region and endpoint from the
    ///   standard `AWS_*` environment (`AWS_ENDPOINT` for MinIO; plain
    ///   `http://` endpoints are allowed);
    /// - `file:///abs/dir`: a local directory (created if missing). It
    ///   supports create-only PUTs but not If-Match overwrites, so state
    ///   that needs CAS (lease, checkpoint manifest, pending) fails on it
    ///   with a clear error: use it for read-only or create-only data;
    /// - `memory://` or `memory:///prefix`: a fresh in-memory store (tests).
    ///
    /// The URL's path becomes the key prefix.
    pub fn from_url(url: &str) -> Result<Store> {
        let parsed = url::Url::parse(url).with_context(|| format!("store URL {url:?}"))?;
        let path = parsed.path().trim_matches('/');
        let prefix = if path.is_empty() {
            String::new()
        } else {
            format!("{path}/")
        };
        let inner: Arc<dyn ObjectStore> = match parsed.scheme() {
            "s3" | "s3a" => {
                let bucket = parsed
                    .host_str()
                    .filter(|b| !b.is_empty())
                    .with_context(|| format!("store URL {url:?} has no bucket"))?;
                let mut b = AmazonS3Builder::from_env().with_bucket_name(bucket);
                let http = std::env::var("AWS_ENDPOINT")
                    .or_else(|_| std::env::var("AWS_ENDPOINT_URL"))
                    .is_ok_and(|e| e.starts_with("http://"));
                if http {
                    b = b.with_allow_http(true);
                }
                Arc::new(b.build().context("S3 client")?)
            }
            "file" => {
                let dir = parsed
                    .to_file_path()
                    .map_err(|()| anyhow::anyhow!("store URL {url:?} is not a local path"))?;
                std::fs::create_dir_all(&dir).with_context(|| format!("create {dir:?}"))?;
                let fs = object_store::local::LocalFileSystem::new_with_prefix(&dir)?;
                return Ok(Store {
                    inner: Arc::new(fs),
                    prefix: String::new(),
                });
            }
            "memory" => Arc::new(object_store::memory::InMemory::new()),
            other => anyhow::bail!("store URL {url:?}: unsupported scheme {other:?}"),
        };
        Ok(Store { inner, prefix })
    }

    /// An in-memory store (tests and simulation): same conditional-PUT
    /// semantics as S3 (create-only, If-Match by ETag).
    pub fn memory() -> Store {
        Store {
            inner: Arc::new(object_store::memory::InMemory::new()),
            prefix: String::new(),
        }
    }

    /// DELETE (tests: celld's bundle and epoch GC). Missing keys are fine.
    pub async fn delete(&self, key: &str) -> Result<()> {
        match self.inner.delete(&self.path(key)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    fn path(&self, key: &str) -> Path {
        Path::from(format!("{}{}", self.prefix, key))
    }

    /// GET; `None` when the object no longer exists (GC'd, design §3).
    pub async fn get(&self, key: &str) -> Result<Option<Bytes>> {
        crate::metrics::inc(&crate::metrics::M.s3_get);
        match self.inner.get(&self.path(key)).await {
            Ok(r) => Ok(Some(r.bytes().await?)),
            Err(object_store::Error::NotFound { .. }) => {
                crate::metrics::inc(&crate::metrics::M.not_found);
                Ok(None)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Keys under `prefix` (relative to the store prefix), sorted.
    pub async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        crate::metrics::inc(&crate::metrics::M.s3_list);
        let p = self.path(prefix);
        let mut keys: Vec<String> = self
            .inner
            .list(Some(&p))
            .map_ok(|m| self.rel(m.location.as_ref()))
            .try_collect()
            .await?;
        keys.sort();
        Ok(keys)
    }

    /// Keys under `prefix` that sort after `offset` (both relative to the
    /// store prefix; S3 `StartAfter`), sorted: no order is assumed from the
    /// store.
    pub async fn list_after(&self, prefix: &str, offset: &str) -> Result<Vec<String>> {
        crate::metrics::inc(&crate::metrics::M.s3_list);
        let p = self.path(prefix);
        let off = self.path(offset);
        let mut keys: Vec<String> = self
            .inner
            .list_with_offset(Some(&p), &off)
            .map_ok(|m| self.rel(m.location.as_ref()))
            .try_collect()
            .await?;
        keys.retain(|k| k.as_str() > offset);
        keys.sort();
        Ok(keys)
    }

    /// The child "directories" directly under `prefix/` (delimiter LIST),
    /// as names without the prefix or a trailing `/`, sorted. The client
    /// follows continuation tokens, so every page is returned.
    pub async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>> {
        crate::metrics::inc(&crate::metrics::M.s3_list);
        let p = self.path(prefix);
        let r = self.inner.list_with_delimiter(Some(&p)).await?;
        let mut dirs: Vec<String> = r
            .common_prefixes
            .iter()
            .filter_map(|d| d.filename().map(str::to_string))
            .collect();
        dirs.sort();
        dirs.dedup();
        Ok(dirs)
    }

    /// Ranged GET of bytes `range` (an LTX header probe needs only the
    /// first bytes). The end is clamped to the object's size; `None` when
    /// the object does not exist.
    pub async fn get_range(&self, key: &str, range: std::ops::Range<u64>) -> Result<Option<Bytes>> {
        crate::metrics::inc(&crate::metrics::M.s3_get);
        let opts = GetOptions {
            range: Some(GetRange::Bounded(range)),
            ..Default::default()
        };
        match self.inner.get_opts(&self.path(key), opts).await {
            Ok(r) => Ok(Some(r.bytes().await?)),
            Err(object_store::Error::NotFound { .. }) => {
                crate::metrics::inc(&crate::metrics::M.not_found);
                Ok(None)
            }
            Err(e) => Err(e.into()),
        }
    }

    fn rel(&self, location: &str) -> String {
        location
            .strip_prefix(&self.prefix)
            .unwrap_or(location)
            .to_string()
    }

    /// Create-only PUT (If-None-Match: *). Ok(false) if the key exists.
    pub async fn put_new(&self, key: &str, body: Vec<u8>) -> Result<bool> {
        Ok(self.put_new_v(key, body).await?.is_some())
    }

    /// Create-only PUT returning the new object's version (for a later
    /// [`Store::put_if`]); `None` if the key exists.
    pub async fn put_new_v(&self, key: &str, body: Vec<u8>) -> Result<Option<UpdateVersion>> {
        crate::metrics::inc(&crate::metrics::M.s3_put);
        let opts = object_store::PutOptions {
            mode: object_store::PutMode::Create,
            ..Default::default()
        };
        match self
            .inner
            .put_opts(&self.path(key), PutPayload::from(body), opts)
            .await
        {
            Ok(r) => Ok(Some(UpdateVersion {
                e_tag: r.e_tag,
                version: r.version,
            })),
            Err(object_store::Error::AlreadyExists { .. })
            | Err(object_store::Error::Precondition { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// GET with the version needed for a conditional overwrite.
    pub async fn get_versioned(
        &self,
        key: &str,
    ) -> Result<Option<(Bytes, object_store::UpdateVersion)>> {
        crate::metrics::inc(&crate::metrics::M.s3_get);
        match self.inner.get(&self.path(key)).await {
            Ok(r) => {
                let v = object_store::UpdateVersion {
                    e_tag: r.meta.e_tag.clone(),
                    version: r.meta.version.clone(),
                };
                Ok(Some((r.bytes().await?, v)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Conditional overwrite (If-Match). Ok(false) on a lost race.
    pub async fn put_if(
        &self,
        key: &str,
        body: Vec<u8>,
        version: object_store::UpdateVersion,
    ) -> Result<bool> {
        Ok(self.put_if_v(key, body, version).await?.is_some())
    }

    /// Conditional overwrite returning the new version; `None` on a lost
    /// race.
    pub async fn put_if_v(
        &self,
        key: &str,
        body: Vec<u8>,
        version: UpdateVersion,
    ) -> Result<Option<UpdateVersion>> {
        crate::metrics::inc(&crate::metrics::M.s3_put);
        let opts = object_store::PutOptions {
            mode: object_store::PutMode::Update(version),
            ..Default::default()
        };
        match self
            .inner
            .put_opts(&self.path(key), PutPayload::from(body), opts)
            .await
        {
            Ok(r) => Ok(Some(UpdateVersion {
                e_tag: r.e_tag,
                version: r.version,
            })),
            Err(object_store::Error::Precondition { .. })
            | Err(object_store::Error::AlreadyExists { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn put(&self, key: &str, body: Vec<u8>) -> Result<()> {
        crate::metrics::inc(&crate::metrics::M.s3_put);
        self.inner
            .put(&self.path(key), PutPayload::from(body))
            .await?;
        Ok(())
    }
}
