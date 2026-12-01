// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! [`RestLake`]: the [`Lake`] over an Iceberg REST catalog (Lakekeeper
//! locally; any catalog that serves `POST /v1/{prefix}/transactions/commit`).
//! Same semantics as [`super::mem::MemLake`] (both pass `tests/lake_contract`).
//!
//! - **Catalog** reads, namespace and table creation and scans go through
//!   iceberg-rust's `RestCatalog`, whose table `FileIO` uses the storage
//!   credentials the catalog vends (or the static `CDCELL_LAKE_S3_*`
//!   settings, or the standard AWS chain).
//! - **Commits** are raw REST requests ([`Http`]) so their outcome is
//!   classified from the status code (design §3.3): a batch commit is one
//!   `/transactions/commit` holding every table's `fast_append` (captured,
//!   [`crate::capture`], over the table's current parent) and the
//!   hand-built fence advance (`assert-ref-snapshot-id(run, expect)`,
//!   `add-snapshot`, `set-snapshot-ref`, design §3.4).
//! - **Data files** are encoded with iceberg's `DataFileWriter` (stats for
//!   the manifest) into memory, then stored create-only (`PutMode::Create`,
//!   `If-None-Match: *`) at their [`layout::data_file_path`], with their
//!   sha256 as object metadata. The `DataFile` travels to the committer as
//!   JSON next to its spec and schema ids (spike pr0 §4).

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context};
use async_trait::async_trait;
use bytes::Bytes;
use iceberg::io::FileIO;
use iceberg::spec::{
    DataFile, NestedField, PartitionKey, PrimitiveType, Schema, Struct, TableMetadata, Type,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::location_generator::{FileNameGenerator, LocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, ErrorKind, NamespaceIdent, TableCreation};
use iceberg_catalog_rest::{RestCatalog, RestCatalogBuilder};
use object_store::ObjectStore;
use reqwest::{Method, StatusCode};
use serde_json::{json, Value};

use super::layout::{self, TableName, Writer};
use super::{
    check_columns, sha256_hex, AddColumns, BatchCommit, CommitErr, Fault, FenceHead, Lake,
    LakeError, PartitionCfg, StagedFile, TableAppend, TableMeta, TableSpec,
};
use crate::iceberg_out::OutRow;

// ---------------------------------------------------------------------------
// Configuration

/// How cdcell authenticates to the catalog (v1-plan P4).
#[derive(Clone, PartialEq, Eq)]
pub enum CatalogAuth {
    /// No `Authorization` header (a local Lakekeeper without auth).
    None,
    /// A static bearer token (`CDCELL_CATALOG_TOKEN`).
    Token(String),
    /// OAuth2 client credentials (`CDCELL_CATALOG_CREDENTIAL` =
    /// `client_id:client_secret`, or a bare secret), exchanged at
    /// `oauth2_uri` (default `<catalog>/v1/oauth/tokens`) with `scope`
    /// (default `catalog`), refreshed before it expires.
    ClientCredentials {
        credential: String,
        scope: Option<String>,
        oauth2_uri: Option<String>,
    },
}

/// Static settings for the lake's object store. Each one given overrides
/// what the catalog vends for a table (explicit configuration wins, as in
/// iceberg's own property merge), so set credentials only for a catalog
/// that does not vend them. With no credentials from either side, the
/// standard AWS chain applies (env, web identity / IRSA, ECS, IMDS).
#[derive(Clone, Default, PartialEq, Eq)]
pub struct LakeS3 {
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
    pub path_style: Option<bool>,
}

/// Everything [`RestLake::connect`] needs. [`RestConfig::from_env`] reads
/// it from `CDCELL_*` variables; production has no defaults for the
/// catalog location (`CDCELL_DEV_DEFAULTS=1` fills in the e2e / quickstart
/// compose hosts).
#[derive(Clone, PartialEq, Eq)]
pub struct RestConfig {
    /// Catalog base URI, without `/v1` (`https://host/catalog`).
    pub uri: String,
    /// Warehouse name (or location) sent to `GET /v1/config`.
    pub warehouse: String,
    pub auth: CatalogAuth,
    pub s3: LakeS3,
    /// Extra catalog properties (`CDCELL_CATALOG_PROPS`), passed to
    /// iceberg's REST catalog last, so they override everything above
    /// (e.g. `header.X-Iceberg-Access-Delegation=remote-signing`).
    pub props: BTreeMap<String, String>,
    /// Per-request timeout of catalog calls. A commit that times out is
    /// [`CommitErr::Ambiguous`].
    pub timeout: Duration,
}

/// The compose hosts `CDCELL_DEV_DEFAULTS=1` uses (e2e and quickstart).
pub const DEV_CATALOG: &str = "http://lakekeeper:8181/catalog";
pub const DEV_WAREHOUSE: &str = "cdc";
const DEFAULT_TIMEOUT_S: u64 = 60;

impl fmt::Debug for CatalogAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CatalogAuth::None => write!(f, "None"),
            CatalogAuth::Token(_) => write!(f, "Token(<redacted>)"),
            CatalogAuth::ClientCredentials {
                scope, oauth2_uri, ..
            } => write!(
                f,
                "ClientCredentials {{ credential: <redacted>, scope: {scope:?}, oauth2_uri: {oauth2_uri:?} }}"
            ),
        }
    }
}

impl fmt::Debug for LakeS3 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LakeS3")
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .field("path_style", &self.path_style)
            .finish()
    }
}

impl fmt::Debug for RestConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let props: BTreeMap<&String, &str> = self
            .props
            .iter()
            .map(|(k, v)| (k, if is_secret_key(k) { "<redacted>" } else { v }))
            .collect();
        f.debug_struct("RestConfig")
            .field("uri", &self.uri)
            .field("warehouse", &self.warehouse)
            .field("auth", &self.auth)
            .field("s3", &self.s3)
            .field("props", &props)
            .field("timeout", &self.timeout)
            .finish()
    }
}

fn is_secret_key(k: &str) -> bool {
    let k = k.to_ascii_lowercase();
    ["token", "secret", "credential", "password", "authorization"]
        .iter()
        .any(|s| k.contains(s))
}

fn truthy(v: &str) -> Option<bool> {
    match v.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

impl RestConfig {
    /// A catalog without auth or static S3 settings.
    pub fn new(uri: impl Into<String>, warehouse: impl Into<String>) -> RestConfig {
        RestConfig {
            uri: uri.into(),
            warehouse: warehouse.into(),
            auth: CatalogAuth::None,
            s3: LakeS3::default(),
            props: BTreeMap::new(),
            timeout: Duration::from_secs(DEFAULT_TIMEOUT_S),
        }
    }

    /// From the process environment ([`RestConfig::from_vars`]).
    pub fn from_env() -> anyhow::Result<RestConfig> {
        RestConfig::from_vars(|k| std::env::var(k).ok())
    }

    /// From variables (an empty value counts as unset):
    ///
    /// | Variable | |
    /// |---|---|
    /// | `CDCELL_CATALOG` | catalog URI (required) |
    /// | `CDCELL_WAREHOUSE` | warehouse (required) |
    /// | `CDCELL_DEV_DEFAULTS=1` | default the two above to the compose hosts |
    /// | `CDCELL_CATALOG_TOKEN` | bearer token |
    /// | `CDCELL_CATALOG_CREDENTIAL` | OAuth2 `client_id:client_secret` |
    /// | `CDCELL_CATALOG_SCOPE`, `CDCELL_CATALOG_OAUTH2_URI` | OAuth2 scope, token endpoint |
    /// | `CDCELL_CATALOG_PROPS` | extra catalog properties, `k=v,k=v` |
    /// | `CDCELL_CATALOG_TIMEOUT_S` | per-request timeout (default 60) |
    /// | `CDCELL_LAKE_S3_ENDPOINT`, `_REGION`, `_ACCESS_KEY_ID`, `_SECRET_ACCESS_KEY`, `_SESSION_TOKEN`, `_PATH_STYLE` | static lake storage settings |
    pub fn from_vars(get: impl Fn(&str) -> Option<String>) -> anyhow::Result<RestConfig> {
        let var = |k: &str| {
            get(k)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let dev = match var("CDCELL_DEV_DEFAULTS") {
            None => false,
            Some(v) => {
                truthy(&v).with_context(|| format!("CDCELL_DEV_DEFAULTS={v}: not a bool"))?
            }
        };
        let required = |k: &str, dev_default: &str| match var(k) {
            Some(v) => Ok(v),
            None if dev => Ok(dev_default.to_string()),
            None => Err(anyhow!("{k} is required (the Iceberg REST catalog)")),
        };
        let uri = required("CDCELL_CATALOG", DEV_CATALOG)?;
        if !(uri.starts_with("http://") || uri.starts_with("https://")) {
            bail!("CDCELL_CATALOG={uri}: not an http(s) URI");
        }
        let warehouse = required("CDCELL_WAREHOUSE", DEV_WAREHOUSE)?;

        let token = var("CDCELL_CATALOG_TOKEN");
        let credential = var("CDCELL_CATALOG_CREDENTIAL");
        let scope = var("CDCELL_CATALOG_SCOPE");
        let oauth2_uri = var("CDCELL_CATALOG_OAUTH2_URI");
        let auth = match (token, credential) {
            (Some(_), Some(_)) => {
                bail!("set CDCELL_CATALOG_TOKEN or CDCELL_CATALOG_CREDENTIAL, not both")
            }
            (Some(t), None) => {
                if scope.is_some() || oauth2_uri.is_some() {
                    bail!("CDCELL_CATALOG_SCOPE / CDCELL_CATALOG_OAUTH2_URI need CDCELL_CATALOG_CREDENTIAL");
                }
                CatalogAuth::Token(t)
            }
            (None, Some(credential)) => CatalogAuth::ClientCredentials {
                credential,
                scope,
                oauth2_uri,
            },
            (None, None) => {
                if scope.is_some() || oauth2_uri.is_some() {
                    bail!("CDCELL_CATALOG_SCOPE / CDCELL_CATALOG_OAUTH2_URI need CDCELL_CATALOG_CREDENTIAL");
                }
                CatalogAuth::None
            }
        };

        let props = match var("CDCELL_CATALOG_PROPS") {
            None => BTreeMap::new(),
            Some(v) => parse_props(&v)?,
        };
        let timeout = match var("CDCELL_CATALOG_TIMEOUT_S") {
            None => Duration::from_secs(DEFAULT_TIMEOUT_S),
            Some(v) => match v.parse::<u64>() {
                Ok(s) if s > 0 => Duration::from_secs(s),
                _ => bail!("CDCELL_CATALOG_TIMEOUT_S={v}: not a positive integer"),
            },
        };
        let s3 = LakeS3 {
            endpoint: var("CDCELL_LAKE_S3_ENDPOINT"),
            region: var("CDCELL_LAKE_S3_REGION"),
            access_key_id: var("CDCELL_LAKE_S3_ACCESS_KEY_ID"),
            secret_access_key: var("CDCELL_LAKE_S3_SECRET_ACCESS_KEY"),
            session_token: var("CDCELL_LAKE_S3_SESSION_TOKEN"),
            path_style: match var("CDCELL_LAKE_S3_PATH_STYLE") {
                None => None,
                Some(v) => Some(
                    truthy(&v)
                        .with_context(|| format!("CDCELL_LAKE_S3_PATH_STYLE={v}: not a bool"))?,
                ),
            },
        };
        if s3.access_key_id.is_some() != s3.secret_access_key.is_some() {
            bail!("CDCELL_LAKE_S3_ACCESS_KEY_ID and CDCELL_LAKE_S3_SECRET_ACCESS_KEY go together");
        }
        if s3.session_token.is_some() && s3.access_key_id.is_none() {
            bail!("CDCELL_LAKE_S3_SESSION_TOKEN needs CDCELL_LAKE_S3_ACCESS_KEY_ID");
        }
        Ok(RestConfig {
            uri: uri.trim_end_matches('/').to_string(),
            warehouse,
            auth,
            s3,
            props,
            timeout,
        })
    }

    /// The properties iceberg's `RestCatalog` is loaded with: location,
    /// auth, vended credentials requested, static S3 settings, then the
    /// extra properties.
    pub fn catalog_props(&self) -> HashMap<String, String> {
        let mut p = HashMap::from([
            ("uri".to_string(), self.uri.clone()),
            ("warehouse".to_string(), self.warehouse.clone()),
            (
                "header.X-Iceberg-Access-Delegation".to_string(),
                "vended-credentials".to_string(),
            ),
        ]);
        match &self.auth {
            CatalogAuth::None => {}
            CatalogAuth::Token(t) => {
                p.insert("token".into(), t.clone());
            }
            CatalogAuth::ClientCredentials {
                credential,
                scope,
                oauth2_uri,
            } => {
                p.insert("credential".into(), credential.clone());
                if let Some(s) = scope {
                    p.insert("scope".into(), s.clone());
                }
                if let Some(u) = oauth2_uri {
                    p.insert("oauth2-server-uri".into(), u.clone());
                }
            }
        }
        let s3 = &self.s3;
        let mut set = |k: &str, v: &Option<String>| {
            if let Some(v) = v {
                p.insert(k.to_string(), v.clone());
            }
        };
        set("s3.endpoint", &s3.endpoint);
        set("s3.region", &s3.region);
        set("client.region", &s3.region);
        set("s3.access-key-id", &s3.access_key_id);
        set("s3.secret-access-key", &s3.secret_access_key);
        set("s3.session-token", &s3.session_token);
        set(
            "s3.path-style-access",
            &s3.path_style.map(|b| b.to_string()),
        );
        for (k, v) in &self.props {
            p.insert(k.clone(), v.clone());
        }
        p
    }
}

/// `k=v,k=v` (whitespace around entries ignored).
fn parse_props(s: &str) -> anyhow::Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    for entry in s.split(',').map(str::trim).filter(|e| !e.is_empty()) {
        let (k, v) = entry
            .split_once('=')
            .with_context(|| format!("CDCELL_CATALOG_PROPS: {entry:?} is not k=v"))?;
        let k = k.trim();
        if k.is_empty() {
            bail!("CDCELL_CATALOG_PROPS: {entry:?} has an empty key");
        }
        out.insert(k.to_string(), v.trim().to_string());
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Raw REST: auth, requests, outcome classification

/// A bearer token source with the semantics of iceberg's REST client (same
/// token endpoint and form), plus refresh before expiry.
struct Auth {
    mode: CatalogAuth,
    token_endpoint: String,
    /// The current token and when to refresh it.
    token: tokio::sync::Mutex<Option<(String, Option<Instant>)>>,
}

impl Auth {
    fn new(cfg: &RestConfig) -> Auth {
        let token_endpoint = match &cfg.auth {
            CatalogAuth::ClientCredentials {
                oauth2_uri: Some(u),
                ..
            } => u.clone(),
            _ => format!("{}/v1/oauth/tokens", cfg.uri),
        };
        let token = match &cfg.auth {
            CatalogAuth::Token(t) => Some((t.clone(), None)),
            _ => None,
        };
        Auth {
            mode: cfg.auth.clone(),
            token_endpoint,
            token: tokio::sync::Mutex::new(token),
        }
    }

    /// The bearer token to send, fetching or refreshing it as needed;
    /// `refreshed` tells whether a new one was fetched.
    async fn bearer(&self, client: &reqwest::Client) -> anyhow::Result<(Option<String>, bool)> {
        let CatalogAuth::ClientCredentials {
            credential, scope, ..
        } = &self.mode
        else {
            return Ok((self.token.lock().await.as_ref().map(|t| t.0.clone()), false));
        };
        let mut tok = self.token.lock().await;
        if let Some((t, refresh_at)) = tok.as_ref() {
            if refresh_at.is_none_or(|at| Instant::now() < at) {
                return Ok((Some(t.clone()), false));
            }
        }
        let (id, secret) = match credential.split_once(':') {
            Some((id, secret)) => (Some(id), secret),
            None => (None, credential.as_str()),
        };
        let mut form = vec![
            ("grant_type", "client_credentials"),
            ("client_secret", secret),
            ("scope", scope.as_deref().unwrap_or("catalog")),
        ];
        if let Some(id) = id {
            form.push(("client_id", id));
        }
        let resp = client
            .post(&self.token_endpoint)
            .form(&form)
            .send()
            .await
            .context("OAuth2 token request")?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!("OAuth2 token request: {status} {body}");
        }
        let v: Value = serde_json::from_str(&body).context("OAuth2 token response")?;
        let t = v["access_token"]
            .as_str()
            .context("OAuth2 token response: no access_token")?
            .to_string();
        // refresh at half the lifetime (iceberg's client does not refresh)
        let refresh_at = v["expires_in"]
            .as_u64()
            .map(|s| Instant::now() + Duration::from_secs(s / 2));
        *tok = Some((t.clone(), refresh_at));
        Ok((Some(t), true))
    }

    async fn invalidate(&self) {
        if matches!(self.mode, CatalogAuth::ClientCredentials { .. }) {
            *self.token.lock().await = None;
        }
    }
}

/// Raw REST calls under `/v1/{prefix}` with the catalog's auth.
struct Http {
    client: reqwest::Client,
    uri: String,
    prefix: Option<String>,
    headers: reqwest::header::HeaderMap,
    auth: Auth,
}

/// A raw response: status and body text.
struct Resp {
    status: StatusCode,
    body: String,
}

impl Http {
    /// Fetches `GET /v1/config` (the prefix) and checks that the catalog
    /// serves multi-table transactions.
    async fn connect(cfg: &RestConfig) -> anyhow::Result<Http> {
        let client = reqwest::Client::builder()
            .timeout(cfg.timeout)
            .connect_timeout(cfg.timeout.min(Duration::from_secs(10)))
            .build()?;
        let mut headers = reqwest::header::HeaderMap::new();
        for (k, v) in cfg.catalog_props() {
            if let Some(name) = k.strip_prefix("header.") {
                headers.insert(
                    reqwest::header::HeaderName::from_bytes(name.as_bytes())
                        .with_context(|| format!("catalog header {name}"))?,
                    reqwest::header::HeaderValue::from_str(&v)
                        .with_context(|| format!("catalog header {name}"))?,
                );
            }
        }
        let mut http = Http {
            client,
            uri: cfg.uri.clone(),
            prefix: None,
            headers,
            auth: Auth::new(cfg),
        };
        let url = format!("{}/v1/config", http.uri);
        let r = http
            .send(
                Method::GET,
                &url,
                &[("warehouse", cfg.warehouse.as_str())],
                None,
            )
            .await
            .with_context(|| format!("GET {url}"))?;
        if !r.status.is_success() {
            bail!("GET {url}: {} {}", r.status, r.body);
        }
        let v: Value = serde_json::from_str(&r.body).context("catalog config")?;
        http.prefix = v["overrides"]["prefix"]
            .as_str()
            .or(v["defaults"]["prefix"].as_str())
            .map(str::to_string);
        if let Some(eps) = v["endpoints"].as_array() {
            let want = "POST /v1/{prefix}/transactions/commit";
            if !eps.iter().any(|e| e.as_str() == Some(want)) {
                bail!(
                    "catalog {} does not serve {want}: cdcell commits every batch as one \
                     multi-table transaction",
                    cfg.uri
                );
            }
        }
        Ok(http)
    }

    fn url(&self, path: &str) -> String {
        match &self.prefix {
            Some(p) => format!("{}/v1/{p}/{path}", self.uri),
            None => format!("{}/v1/{path}", self.uri),
        }
    }

    fn table_url(&self, t: &TableName) -> String {
        self.url(&format!(
            "namespaces/{}/tables/{}",
            ns_path(&t.ns),
            enc(&t.name)
        ))
    }

    /// Sends one request with the bearer token; a 401 under OAuth2 fetches a
    /// new token and resends once (a 401 applied nothing).
    async fn send(
        &self,
        method: Method,
        url: &str,
        query: &[(&str, &str)],
        body: Option<&Value>,
    ) -> anyhow::Result<Resp> {
        for attempt in 0..2 {
            let (token, _) = self.auth.bearer(&self.client).await?;
            let mut req = self
                .client
                .request(method.clone(), url)
                .headers(self.headers.clone())
                .query(query);
            if let Some(t) = token {
                req = req.bearer_auth(t);
            }
            if let Some(b) = body {
                req = req.json(b);
            }
            let resp = req.send().await?;
            let status = resp.status();
            if status == StatusCode::UNAUTHORIZED
                && attempt == 0
                && matches!(self.auth.mode, CatalogAuth::ClientCredentials { .. })
            {
                self.auth.invalidate().await;
                continue;
            }
            // the status decides the outcome; a body that cannot be read
            // only loses the message
            let body = resp.text().await.unwrap_or_default();
            return Ok(Resp { status, body });
        }
        unreachable!("the second attempt returns")
    }

    async fn post(&self, url: &str, body: &Value) -> anyhow::Result<Resp> {
        self.send(Method::POST, url, &[], Some(body)).await
    }
}

/// Percent-encodes one path segment.
fn enc(s: &str) -> String {
    percent_encoding::utf8_percent_encode(s, percent_encoding::NON_ALPHANUMERIC).to_string()
}

/// A namespace as one path segment: levels joined by the unit separator
/// (REST spec), percent-encoded (`%1F`).
fn ns_path(ns: &[String]) -> String {
    enc(&ns.join("\u{1f}"))
}

fn identifier(t: &TableName) -> Value {
    json!({"namespace": t.ns, "name": t.name})
}

/// A commit's outcome from its HTTP status (design §3.3): 2xx applied; 409
/// a failed requirement (nothing applied); 408, 429 and 5xx unknown (the
/// Iceberg REST spec: "the commit state is unknown"); any other 4xx a
/// request the catalog refused (nothing applied, resending will not help).
pub fn classify(status: StatusCode, body: &str) -> Result<(), CommitErr> {
    let msg = || format!("{status} {}", body.trim());
    match status.as_u16() {
        200..=299 => Ok(()),
        409 => Err(CommitErr::Conflict(msg())),
        408 | 429 => Err(CommitErr::Ambiguous(msg())),
        400..=499 => Err(CommitErr::Rejected(msg())),
        _ => Err(CommitErr::Ambiguous(msg())),
    }
}

/// An error before or while sending: the request may have reached the
/// catalog (a timeout, a reset connection), so the outcome is unknown.
fn send_failed(e: anyhow::Error) -> CommitErr {
    CommitErr::Ambiguous(format!("{e:#}"))
}

// ---------------------------------------------------------------------------
// Object storage for data files

/// Object metadata holding a data file's sha256 (`x-amz-meta-cdcell-sha256`),
/// so a create-only check needs only a HEAD.
const SHA_META: &str = "cdcell-sha256";

/// The lake's object store for one table, built from the table's storage
/// properties (vended or static), used for create-only data file writes.
pub struct DataStore {
    store: Arc<dyn ObjectStore>,
    /// `s3://bucket/`: the prefix every path handled here starts with.
    root: String,
}

/// A file's identity in storage: size, and sha256 when recorded.
struct Stored {
    size: u64,
    sha256: Option<String>,
}

impl DataStore {
    /// From iceberg storage properties (`s3.*`, `client.region`) for the
    /// bucket of `location`. Missing credentials fall back to the standard
    /// AWS chain (`AmazonS3Builder::from_env`).
    pub fn from_props(
        props: &HashMap<String, String>,
        location: &str,
    ) -> anyhow::Result<DataStore> {
        let (scheme, rest) = location
            .split_once("://")
            .with_context(|| format!("table location {location}: no scheme"))?;
        if !matches!(scheme, "s3" | "s3a" | "s3n") {
            bail!("table location {location}: only S3 lake storage is supported");
        }
        let bucket = rest.split('/').next().unwrap_or_default();
        if bucket.is_empty() {
            bail!("table location {location}: no bucket");
        }
        let get = |k: &str| props.get(k).filter(|v| !v.is_empty());
        let mut b = object_store::aws::AmazonS3Builder::from_env().with_bucket_name(bucket);
        if let Some(r) = get("s3.region").or(get("client.region")) {
            b = b.with_region(r);
        }
        if let Some(k) = get("s3.access-key-id") {
            b = b.with_access_key_id(k);
        }
        if let Some(s) = get("s3.secret-access-key") {
            b = b.with_secret_access_key(s);
        }
        if let Some(t) = get("s3.session-token") {
            b = b.with_token(t);
        }
        let path_style = get("s3.path-style-access").and_then(|v| truthy(v));
        match get("s3.endpoint") {
            Some(e) => {
                let e = e.trim_end_matches('/');
                b = b.with_allow_http(e.starts_with("http://"));
                if path_style == Some(false) {
                    // virtual-hosted on a custom endpoint: the bucket is
                    // part of the host (object_store takes it verbatim)
                    let (sch, host) = e.split_once("://").unwrap_or(("https", e));
                    b = b
                        .with_endpoint(format!("{sch}://{bucket}.{host}"))
                        .with_virtual_hosted_style_request(true);
                } else {
                    b = b.with_endpoint(e).with_virtual_hosted_style_request(false);
                }
            }
            // AWS: virtual-hosted unless path style is asked for
            None => b = b.with_virtual_hosted_style_request(path_style != Some(true)),
        }
        Ok(DataStore {
            store: Arc::new(b.build().context("lake object store")?),
            root: format!("{scheme}://{bucket}/"),
        })
    }

    fn key(&self, path: &str) -> anyhow::Result<object_store::path::Path> {
        let key = path
            .strip_prefix(&self.root)
            .with_context(|| format!("{path} is not under {}", self.root))?;
        object_store::path::Path::parse(key).with_context(|| format!("object key {key}"))
    }

    async fn stat(&self, path: &str) -> anyhow::Result<Option<Stored>> {
        let opts = object_store::GetOptions {
            head: true,
            ..Default::default()
        };
        match self.store.get_opts(&self.key(path)?, opts).await {
            Ok(r) => Ok(Some(Stored {
                size: r.meta.size,
                sha256: r
                    .attributes
                    .get(&object_store::Attribute::Metadata(SHA_META.into()))
                    .map(|v| v.to_string()),
            })),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Size and sha256 of the stored file (hashing its bytes when the
    /// metadata is missing); `None` when absent.
    async fn identity(&self, path: &str) -> anyhow::Result<Option<(u64, String)>> {
        match self.stat(path).await? {
            None => Ok(None),
            Some(Stored {
                size,
                sha256: Some(h),
            }) => Ok(Some((size, h))),
            Some(Stored { sha256: None, .. }) => Ok(self
                .get(path)
                .await?
                .map(|b| (b.len() as u64, sha256_hex(&b)))),
        }
    }

    /// The file's bytes, `None` when absent.
    pub async fn get(&self, path: &str) -> anyhow::Result<Option<Bytes>> {
        match self.store.get(&self.key(path)?).await {
            Ok(r) => Ok(Some(r.bytes().await?)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Writes `bytes` unconditionally (no create-only check; for tests that
    /// corrupt a staged file).
    pub async fn put_overwrite(&self, path: &str, bytes: Bytes) -> anyhow::Result<()> {
        self.store.put(&self.key(path)?, bytes.into()).await?;
        Ok(())
    }

    /// Create-only write: `true` if this call created the file, `false` if
    /// a file was already there (its contents not compared).
    async fn put_create(&self, path: &str, bytes: Bytes, sha256: &str) -> anyhow::Result<bool> {
        let opts = object_store::PutOptions {
            mode: object_store::PutMode::Create,
            attributes: object_store::Attributes::from_iter([(
                object_store::Attribute::Metadata(SHA_META.into()),
                sha256.to_string(),
            )]),
            ..Default::default()
        };
        match self
            .store
            .put_opts(&self.key(path)?, bytes.into(), opts)
            .await
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. })
            | Err(object_store::Error::Precondition { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }
}

// ---------------------------------------------------------------------------
// Data file encoding

/// Writes every file into `dir` (the table's `data/<partition>`).
#[derive(Clone)]
struct InDir(String);

impl LocationGenerator for InDir {
    fn generate_location(&self, _: Option<&PartitionKey>, file_name: &str) -> String {
        format!("{}/{file_name}", self.0)
    }
}

/// [`layout::data_file_name`] numbered from 0 per (writer, partition).
#[derive(Clone)]
struct BatchNames {
    seq: u64,
    writer: Writer,
    n: Arc<AtomicU32>,
}

impl FileNameGenerator for BatchNames {
    fn generate_file_name(&self) -> String {
        layout::data_file_name(
            self.seq,
            self.writer,
            self.n.fetch_add(1, Ordering::Relaxed),
        )
    }
}

/// Default `write.target-file-size-bytes` (design §6.1).
const TARGET_FILE_SIZE: usize = 256 * 1024 * 1024;

/// Encodes one partition's rows (sorted) with iceberg's `DataFileWriter`
/// into memory: the data files (paths
/// `<location>/<layout::data_file_path>`, stats for the manifest) and
/// their bytes. Pure: same rows, schema and spec → same paths and bytes.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn encode_data_files(
    meta: &TableMeta,
    location: &str,
    seq: u64,
    writer: Writer,
    partition: &str,
    value: Struct,
    rows: &[&OutRow],
    target_size: usize,
) -> iceberg::Result<Vec<(DataFile, Bytes)>> {
    let file_io = FileIO::new_with_memory();
    let first = layout::data_file_path(partition, seq, writer, 0);
    let dir = first.rsplit_once('/').map(|(d, _)| d).unwrap_or("data");
    let arrow = Arc::new(iceberg::arrow::schema_to_arrow_schema(&meta.schema)?);
    let batch = crate::iceberg_out::to_batch(&arrow, rows)
        .map_err(|e| iceberg::Error::new(ErrorKind::DataInvalid, format!("{e:#}")))?;
    let parquet = ParquetWriterBuilder::new(layout::writer_properties(), meta.schema.clone());
    let rolling = RollingFileWriterBuilder::new(
        parquet,
        target_size,
        file_io.clone(),
        InDir(format!("{location}/{dir}")),
        BatchNames {
            seq,
            writer,
            n: Arc::new(AtomicU32::new(0)),
        },
    );
    let key = PartitionKey::new(meta.spec.clone(), meta.schema.clone(), value);
    let mut w = DataFileWriterBuilder::new(rolling).build(Some(key)).await?;
    w.write(batch).await?;
    let mut out = Vec::new();
    for df in w.close().await? {
        let bytes = file_io.new_input(df.file_path())?.read().await?;
        out.push((df, bytes));
    }
    Ok(out)
}

/// The partition type of spec `spec_id` under schema `schema_id`.
fn partition_type(
    m: &TableMetadata,
    spec_id: i32,
    schema_id: i32,
) -> Result<(iceberg::spec::StructType, Arc<Schema>), String> {
    let schema = m
        .schema_by_id(schema_id)
        .ok_or_else(|| format!("unknown schema {schema_id}"))?
        .clone();
    let spec = m
        .partition_spec_by_id(spec_id)
        .ok_or_else(|| format!("unknown partition spec {spec_id}"))?;
    let ty = spec.partition_type(&schema).map_err(|e| e.to_string())?;
    Ok((ty, schema))
}

// ---------------------------------------------------------------------------
// The lake

/// The [`Lake`] over an Iceberg REST catalog.
pub struct RestLake {
    rest: Arc<RestCatalog>,
    catalog: Arc<dyn Catalog>,
    http: Http,
    /// Test hooks ([`Fault`]): injected outcomes of the next commit-like
    /// calls, and requests held to land late.
    faults: Mutex<VecDeque<Fault>>,
    held: tokio::sync::Mutex<Vec<Value>>,
}

fn other(e: impl Into<anyhow::Error>) -> LakeError {
    LakeError::Other(e.into())
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or_default()
}

fn meta_of(t: &TableName, table: &Table) -> TableMeta {
    let m = table.metadata();
    TableMeta {
        table: t.clone(),
        schema: m.current_schema().clone(),
        spec: (**m.default_partition_spec()).clone(),
        sort: (**m.default_sort_order()).clone(),
        properties: m
            .properties()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    }
}

fn location_of(table: &Table) -> String {
    table
        .metadata()
        .location()
        .trim_end_matches('/')
        .to_string()
}

impl RestLake {
    /// Connects: `GET /v1/config` (fails fast on a wrong URI, warehouse or
    /// credentials, or a catalog without multi-table transactions), then
    /// iceberg's REST catalog with [`RestConfig::catalog_props`].
    pub async fn connect(cfg: &RestConfig) -> anyhow::Result<RestLake> {
        let http = Http::connect(cfg).await?;
        let storage: Arc<dyn iceberg::io::StorageFactory> =
            Arc::new(iceberg_storage_opendal::OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            });
        let rest = RestCatalogBuilder::default()
            .with_storage_factory(storage)
            .load("cdcell", cfg.catalog_props())
            .await
            .context("connect to the REST catalog")?;
        let rest = Arc::new(rest);
        Ok(RestLake {
            catalog: rest.clone(),
            rest,
            http,
            faults: Mutex::new(VecDeque::new()),
            held: tokio::sync::Mutex::new(Vec::new()),
        })
    }

    /// The underlying iceberg catalog (scans, inspection).
    pub fn catalog(&self) -> Arc<dyn Catalog> {
        self.catalog.clone()
    }

    /// Test hook: makes the next commit-like call fail as `fault`, injected
    /// at the transport around the real request (queued in order).
    pub fn fail_next_commit(&self, fault: Fault) {
        self.faults.lock().unwrap().push_back(fault);
    }

    /// Test hook: sends every request held by [`Fault::LandsLate`], in
    /// order, as built at the time; returns their outcomes.
    pub async fn land_late(&self) -> Vec<Result<(), CommitErr>> {
        let held = std::mem::take(&mut *self.held.lock().await);
        let mut out = Vec::with_capacity(held.len());
        for body in held {
            out.push(self.post_commit(&body).await);
        }
        out
    }

    /// Refreshes an OAuth2 token that is due, for both our requests and
    /// iceberg's client (which never refreshes on its own).
    async fn fresh_auth(&self) -> Result<(), LakeError> {
        let (_, refreshed) = self.http.auth.bearer(&self.http.client).await?;
        if refreshed {
            self.rest.regenerate_token().await?;
        }
        Ok(())
    }

    /// The current table, `None` when it does not exist.
    pub async fn table(&self, t: &TableName) -> Result<Option<Table>, LakeError> {
        self.fresh_auth().await?;
        match self.catalog.load_table(&t.to_ident()?).await {
            Ok(table) => Ok(Some(table)),
            Err(e) if e.kind() == ErrorKind::TableNotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    async fn must_table(&self, t: &TableName) -> Result<Table, LakeError> {
        self.table(t)
            .await?
            .ok_or_else(|| LakeError::NoSuchTable(t.clone()))
    }

    /// The object store holding the table's data files.
    pub async fn data_store(&self, t: &TableName) -> Result<DataStore, LakeError> {
        let table = self.must_table(t).await?;
        store_of(&table).map_err(other)
    }

    async fn ensure_namespace(&self, ns: &[String]) -> Result<(), LakeError> {
        for n in 1..=ns.len() {
            let id = NamespaceIdent::from_vec(ns[..n].to_vec())?;
            if self.catalog.namespace_exists(&id).await? {
                continue;
            }
            match self.catalog.create_namespace(&id, HashMap::new()).await {
                Ok(_) => {}
                Err(_) if self.catalog.namespace_exists(&id).await? => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// Sends a commit-like request through the fault hooks.
    async fn send_commit(&self, body: Value) -> Result<(), CommitErr> {
        let fault = self.faults.lock().unwrap().pop_front();
        match fault {
            Some(Fault::Conflict) => return Err(CommitErr::Conflict("injected: 409".into())),
            Some(Fault::LostRequest) => {
                return Err(CommitErr::Ambiguous("injected: request lost".into()))
            }
            Some(Fault::LandsLate) => {
                self.held.lock().await.push(body);
                return Err(CommitErr::Ambiguous("injected: request delayed".into()));
            }
            Some(Fault::LostResponse) | None => {}
        }
        let r = self.post_commit(&body).await;
        match (fault, r) {
            (Some(Fault::LostResponse), Ok(())) => Err(CommitErr::Ambiguous(
                "injected: applied, response lost".into(),
            )),
            (_, r) => r,
        }
    }

    /// `POST /v1/{prefix}/transactions/commit`, classified.
    async fn post_commit(&self, body: &Value) -> Result<(), CommitErr> {
        let url = self.http.url("transactions/commit");
        let r = self.http.post(&url, body).await.map_err(send_failed)?;
        classify(r.status, &r.body)
    }

    /// One table change of the fence advance to `new_id` over `expect`
    /// (design §3.4, verified shapes): `assert-ref-snapshot-id(run)`, an
    /// `add-snapshot` with an empty manifest list (written first, so every
    /// engine can read and expire it), and `set-snapshot-ref(run)`.
    async fn fence_change(
        &self,
        fence: &Table,
        fence_name: &TableName,
        expect: Option<i64>,
        new_id: i64,
        summary: BTreeMap<String, String>,
    ) -> Result<Value, CommitErr> {
        let m = fence.metadata();
        if m.snapshot_by_id(new_id).is_some() {
            return Err(CommitErr::Rejected(format!(
                "{fence_name}: snapshot id {new_id} already exists"
            )));
        }
        let seq = m.last_sequence_number() + 1;
        let manifest_list = format!(
            "{}/metadata/snap-{new_id}-cdcell-fence.avro",
            location_of(fence)
        );
        write_empty_manifest_list(fence.file_io(), &manifest_list, new_id, expect, seq)
            .await
            .map_err(|e| send_failed(e.into()))?;
        let mut summary: serde_json::Map<String, Value> = summary
            .into_iter()
            .map(|(k, v)| (k, Value::String(v)))
            .collect();
        summary.insert("operation".into(), "append".into());
        let mut snapshot = json!({
            "snapshot-id": new_id,
            "sequence-number": seq,
            "timestamp-ms": now_ms().max(m.last_updated_ms()),
            "manifest-list": manifest_list,
            "summary": summary,
            "schema-id": m.current_schema_id(),
        });
        if let Some(p) = expect {
            snapshot["parent-snapshot-id"] = json!(p);
        }
        Ok(json!({
            "identifier": identifier(fence_name),
            "requirements": [
                {"type": "assert-table-uuid", "uuid": m.uuid().to_string()},
                {"type": "assert-ref-snapshot-id", "ref": layout::FENCE_BRANCH, "snapshot-id": expect},
            ],
            "updates": [
                {"action": "add-snapshot", "snapshot": snapshot},
                {"action": "set-snapshot-ref", "ref-name": layout::FENCE_BRANCH, "type": "branch", "snapshot-id": new_id},
            ],
        }))
    }

    /// One data table's change of a batch commit: a `fast_append` of the
    /// staged files over the table's current head (captured, not sent),
    /// plus its properties. `None` when there is nothing to change.
    async fn append_change(&self, seq: u64, a: &TableAppend) -> Result<Option<Value>, CommitErr> {
        let rej = |m: String| CommitErr::Rejected(format!("{}: {m}", a.table));
        if a.files.is_empty() && a.properties.is_empty() {
            return Ok(None);
        }
        let table = match self.table(&a.table).await {
            Ok(Some(t)) => t,
            Ok(None) => return Err(rej("no such table".into())),
            Err(e) => return Err(send_failed(e.into())),
        };
        let m = table.metadata();
        let location = location_of(&table);
        let mut requirements = Vec::new();
        let mut updates = Vec::new();
        if !a.files.is_empty() {
            let store = store_of(&table).map_err(send_failed)?;
            let mut paths = BTreeSet::new();
            let mut files = Vec::with_capacity(a.files.len());
            for f in &a.files {
                if f.spec_id != m.default_partition_spec_id() {
                    // iceberg fast_append: "Data file partition spec id does
                    // not match table default partition spec id"
                    return Err(rej(format!(
                        "file {} has spec {}, the default is {}",
                        f.path,
                        f.spec_id,
                        m.default_partition_spec_id()
                    )));
                }
                if !f.path.starts_with(&format!("{location}/")) {
                    return Err(rej(format!("file {} is outside the table", f.path)));
                }
                if !paths.insert(&f.path) {
                    return Err(rej(format!("file {} is listed twice", f.path)));
                }
                let (ptype, schema) = partition_type(m, f.spec_id, f.schema_id)
                    .map_err(|e| rej(format!("file {}: {e}", f.path)))?;
                match store.stat(&f.path).await.map_err(send_failed)? {
                    None => return Err(rej(format!("file {} does not exist", f.path))),
                    Some(s)
                        if s.size != f.size
                            || s.sha256.as_ref().is_some_and(|h| h != &f.sha256) =>
                    {
                        return Err(rej(format!("file {} does not match its record", f.path)))
                    }
                    Some(_) => {}
                }
                let df = iceberg::spec::deserialize_data_file_from_json(
                    &f.data_file,
                    f.spec_id,
                    &ptype,
                    &schema,
                )
                .map_err(|e| rej(format!("file {}: data file record: {e}", f.path)))?;
                if df.file_path() != f.path || df.file_size_in_bytes() != f.size {
                    return Err(rej(format!(
                        "file {}: data file record names {} ({} bytes)",
                        f.path,
                        df.file_path(),
                        df.file_size_in_bytes()
                    )));
                }
                files.push(df);
            }
            let tx = Transaction::new(&table);
            let action = tx
                .fast_append()
                .add_data_files(files)
                .set_snapshot_properties(HashMap::from([(
                    layout::SUMMARY_BATCH.to_string(),
                    seq.to_string(),
                )]));
            let tx = action
                .apply(tx)
                .map_err(|e| rej(format!("fast append: {e}")))?;
            let capture = crate::capture::Capturing::new(self.catalog.clone());
            match tx.commit(&capture).await {
                Err(e) if e.message() == crate::capture::CAPTURED => {}
                // duplicate files, a partition value that does not fit
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::DataInvalid
                            | ErrorKind::PreconditionFailed
                            | ErrorKind::FeatureUnsupported
                    ) =>
                {
                    return Err(rej(format!("fast append: {e}")))
                }
                // storage or catalog trouble writing manifests: nothing sent
                Err(e) => return Err(send_failed(e.into())),
                Ok(_) => return Err(send_failed(anyhow!("fast append was not captured"))),
            }
            let mut c = capture
                .captured
                .lock()
                .unwrap()
                .pop()
                .ok_or_else(|| send_failed(anyhow!("no captured commit")))?;
            requirements = serde_json::to_value(c.take_requirements())
                .map_err(|e| send_failed(e.into()))?
                .as_array()
                .cloned()
                .unwrap_or_default();
            updates = serde_json::to_value(c.take_updates())
                .map_err(|e| send_failed(e.into()))?
                .as_array()
                .cloned()
                .unwrap_or_default();
        } else {
            requirements.push(json!({"type": "assert-table-uuid", "uuid": m.uuid().to_string()}));
        }
        if !a.properties.is_empty() {
            updates.push(json!({"action": "set-properties", "updates": a.properties}));
        }
        Ok(Some(json!({
            "identifier": identifier(&a.table),
            "requirements": requirements,
            "updates": updates,
        })))
    }

    /// One single-table commit (`POST .../tables/<t>`): `Ok(true)` applied,
    /// `Ok(false)` a 409.
    async fn commit_table(
        &self,
        t: &TableName,
        requirements: Value,
        updates: Value,
    ) -> Result<bool, LakeError> {
        let url = self.http.table_url(t);
        let body =
            json!({"identifier": identifier(t), "requirements": requirements, "updates": updates});
        let r = self.http.post(&url, &body).await?;
        match r.status.as_u16() {
            200..=299 => Ok(true),
            409 => Ok(false),
            404 => Err(LakeError::NoSuchTable(t.clone())),
            _ => Err(other(anyhow!("commit to {t}: {} {}", r.status, r.body))),
        }
    }
}

fn store_of(table: &Table) -> anyhow::Result<DataStore> {
    DataStore::from_props(table.file_io().config().props(), &location_of(table))
}

async fn write_empty_manifest_list(
    io: &FileIO,
    path: &str,
    snapshot_id: i64,
    parent: Option<i64>,
    seq: i64,
) -> iceberg::Result<()> {
    let w = io.new_output(path)?.writer().await?;
    iceberg::spec::ManifestListWriter::v2(w, snapshot_id, parent, seq)
        .close()
        .await
}

/// The fence branch head of the loaded fence table.
fn head_of(table: &Table) -> FenceHead {
    let Some(s) = table.metadata().snapshot_for_ref(layout::FENCE_BRANCH) else {
        return FenceHead::default();
    };
    let p = &s.summary().additional_properties;
    let num = |k: &str| p.get(k).and_then(|v| v.parse().ok());
    FenceHead {
        snapshot_id: Some(s.snapshot_id()),
        batch: num(layout::SUMMARY_BATCH),
        last_batch: num(layout::SUMMARY_LAST_BATCH),
        owner: p.get(layout::SUMMARY_FENCE_OWNER).cloned(),
    }
}

#[async_trait]
impl Lake for RestLake {
    async fn ensure_table(&self, spec: &TableSpec) -> Result<TableMeta, LakeError> {
        if let Some(t) = self.table(&spec.table).await? {
            return Ok(meta_of(&spec.table, &t));
        }
        self.ensure_namespace(&spec.table.ns).await?;
        let schema = Arc::new(spec.schema.clone());
        let mut properties: HashMap<String, String> = spec
            .properties
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (k, v) in crate::iceberg_out::TABLE_PROPERTIES {
            properties.insert(k.to_string(), v.to_string());
        }
        let creation = TableCreation::builder()
            .name(spec.table.name.clone())
            .schema(spec.schema.clone())
            .partition_spec(spec.partition.unbound(&schema)?)
            .sort_order(layout::sort_order(&schema, &spec.sort)?)
            .properties(properties)
            .build();
        let ns = NamespaceIdent::from_vec(spec.table.ns.clone())?;
        match self.catalog.create_table(&ns, creation).await {
            // reload: the create response may not carry every default
            Ok(_) => {}
            // a concurrent create won: use its table
            Err(e) if self.table(&spec.table).await?.is_some() => drop(e),
            Err(e) => return Err(e.into()),
        }
        let t = self.must_table(&spec.table).await?;
        Ok(meta_of(&spec.table, &t))
    }

    async fn load_table(&self, table: &TableName) -> Result<Option<TableMeta>, LakeError> {
        Ok(self.table(table).await?.map(|t| meta_of(table, &t)))
    }

    async fn evolve_spec(
        &self,
        table: &TableName,
        partition: &PartitionCfg,
        sort: &[String],
    ) -> Result<TableMeta, LakeError> {
        const ATTEMPTS: usize = 8;
        for _ in 0..ATTEMPTS {
            let t = self.must_table(table).await?;
            let meta = meta_of(table, &t);
            let m = t.metadata();
            let Some(ch) =
                layout::spec_change(&meta.schema, &meta.spec, &meta.sort, partition, sort)?
            else {
                return Ok(meta);
            };
            let mut updates = Vec::new();
            if let Some(spec) = ch.spec {
                updates.push(json!({"action": "add-spec", "spec": spec}));
                updates.push(json!({"action": "set-default-spec", "spec-id": -1}));
            }
            if let Some(order) = ch.sort {
                let id = m.sort_orders_iter().map(|o| o.order_id).max().unwrap_or(0) + 1;
                updates.push(
                    json!({"action": "add-sort-order", "sort-order": order.with_order_id(id)}),
                );
                updates.push(json!({"action": "set-default-sort-order", "sort-order-id": -1}));
            }
            let requirements = json!([
                {"type": "assert-default-spec-id", "default-spec-id": m.default_partition_spec_id()},
                {"type": "assert-default-sort-order-id", "default-sort-order-id": m.default_sort_order_id()},
            ]);
            // a 409: another plan evolved it first; reload and re-check
            self.commit_table(table, requirements, Value::Array(updates))
                .await?;
        }
        Err(other(anyhow!(
            "table {table}: partition spec kept changing over {ATTEMPTS} attempts"
        )))
    }

    async fn add_columns(
        &self,
        table: &TableName,
        expect_schema_id: i32,
        cols: &[(String, PrimitiveType)],
    ) -> Result<AddColumns, LakeError> {
        let t = self.must_table(table).await?;
        let m = t.metadata();
        if m.current_schema_id() != expect_schema_id {
            return Ok(AddColumns::Conflict(meta_of(table, &t)));
        }
        let cur = m.current_schema();
        let mut fields: Vec<_> = cur.as_struct().fields().to_vec();
        let mut id = m.last_column_id().max(cur.highest_field_id());
        for (name, ty) in cols {
            if fields.iter().any(|f| &f.name == name) {
                return Err(LakeError::ColumnExists {
                    table: table.clone(),
                    column: name.clone(),
                });
            }
            id += 1;
            fields.push(Arc::new(NestedField::optional(
                id,
                name,
                Type::Primitive(ty.clone()),
            )));
        }
        let schema_id = m.schemas_iter().map(|s| s.schema_id()).max().unwrap_or(0) + 1;
        let schema = Schema::builder()
            .with_schema_id(schema_id)
            .with_fields(fields)
            .build()?;
        let requirements = json!([
            {"type": "assert-current-schema-id", "current-schema-id": expect_schema_id},
            {"type": "assert-last-assigned-field-id", "last-assigned-field-id": m.last_column_id()},
        ]);
        let updates = json!([
            {"action": "add-schema", "schema": schema},
            {"action": "set-current-schema", "schema-id": -1},
        ]);
        let applied = self.commit_table(table, requirements, updates).await?;
        let meta = meta_of(table, &self.must_table(table).await?);
        Ok(if applied {
            AddColumns::Applied(meta)
        } else {
            AddColumns::Conflict(meta)
        })
    }

    async fn write_files(
        &self,
        seq: u64,
        writer: Writer,
        table: &TableName,
        spec_id: i32,
        mut rows: Vec<OutRow>,
    ) -> Result<Vec<StagedFile>, LakeError> {
        let t = self.must_table(table).await?;
        let meta = meta_of(table, &t);
        if meta.spec_id() != spec_id {
            return Err(LakeError::SpecChanged {
                table: table.clone(),
                expected: spec_id,
                actual: meta.spec_id(),
            });
        }
        check_columns(table, &meta.schema, &rows)?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let location = location_of(&t);
        let store = store_of(&t).map_err(other)?;
        let target = t
            .metadata()
            .properties()
            .get("write.target-file-size-bytes")
            .and_then(|v| v.parse().ok())
            .unwrap_or(TARGET_FILE_SIZE);
        let ptype = meta.spec.partition_type(&meta.schema)?;
        let format = t.metadata().format_version();
        layout::sort_rows(&mut rows, &meta.sort_columns());
        let mut groups: BTreeMap<String, (Struct, Vec<&OutRow>)> = BTreeMap::new();
        for row in &rows {
            let (path, value) = layout::partition_of(&meta.spec, &meta.schema, row)?;
            groups
                .entry(path)
                .or_insert_with(|| (value, Vec::new()))
                .1
                .push(row);
        }
        let mut out = Vec::new();
        for (partition, (value, group)) in groups {
            let files = encode_data_files(
                &meta, &location, seq, writer, &partition, value, &group, target,
            )
            .await?;
            for (df, bytes) in files {
                let path = df.file_path().to_string();
                let sha256 = sha256_hex(&bytes);
                let size = bytes.len() as u64;
                if !store
                    .put_create(&path, bytes, &sha256)
                    .await
                    .map_err(other)?
                {
                    // a rerun: the same bytes are reused, others fail the task
                    match store.identity(&path).await.map_err(other)? {
                        Some((s, h)) if s == size && h == sha256 => {}
                        Some(_) => return Err(LakeError::FileExists { path }),
                        // deleted between the PUT and the check
                        None => return Err(other(anyhow!("data file {path} vanished"))),
                    }
                }
                out.push(StagedFile {
                    path,
                    size,
                    sha256,
                    rows: df.record_count(),
                    spec_id,
                    schema_id: meta.schema_id(),
                    partition: partition.clone(),
                    data_file: iceberg::spec::serialize_data_file_to_json(df, &ptype, format)?,
                });
            }
        }
        Ok(out)
    }

    async fn fence_head(&self, fence: &TableName) -> Result<FenceHead, LakeError> {
        Ok(head_of(&self.must_table(fence).await?))
    }

    async fn take_fence(
        &self,
        fence: &TableName,
        expect: &FenceHead,
        new_id: i64,
        owner: &str,
    ) -> Result<FenceHead, CommitErr> {
        let t = match self.table(fence).await {
            Ok(Some(t)) => t,
            Ok(None) => return Err(CommitErr::Rejected(format!("no fence table {fence}"))),
            Err(e) => return Err(send_failed(e.into())),
        };
        let mut summary =
            BTreeMap::from([(layout::SUMMARY_FENCE_OWNER.to_string(), owner.to_string())]);
        if let Some(b) = expect.last_committed() {
            summary.insert(layout::SUMMARY_LAST_BATCH.to_string(), b.to_string());
        }
        let change = self
            .fence_change(&t, fence, expect.snapshot_id, new_id, summary)
            .await?;
        self.send_commit(json!({"table-changes": [change]})).await?;
        Ok(FenceHead {
            snapshot_id: Some(new_id),
            batch: None,
            last_batch: expect.last_committed(),
            owner: Some(owner.to_string()),
        })
    }

    async fn commit_batch(&self, c: &BatchCommit) -> Result<(), CommitErr> {
        let mut seen = BTreeSet::new();
        for a in &c.tables {
            if !seen.insert(&a.table) {
                return Err(CommitErr::Rejected(format!(
                    "{}: table appears twice",
                    a.table
                )));
            }
            if a.table == c.fence {
                return Err(CommitErr::Rejected(format!(
                    "{}: the fence table is not a data table",
                    a.table
                )));
            }
        }
        let fence = match self.table(&c.fence).await {
            Ok(Some(t)) => t,
            Ok(None) => return Err(CommitErr::Rejected(format!("no fence table {}", c.fence))),
            Err(e) => return Err(send_failed(e.into())),
        };
        // The fence decides first (as the catalog would, and MemLake does):
        // a resend of a batch that already landed must be a Conflict (the
        // committer then finds its new id at the head), not the Rejected
        // its now-duplicate files would give.
        let moved = |head: &FenceHead| {
            (head.snapshot_id != Some(c.fence_expect)).then(|| {
                CommitErr::Conflict(format!(
                    "{}: branch {} is at {:?}, expected {}",
                    c.fence,
                    layout::FENCE_BRANCH,
                    head.snapshot_id,
                    c.fence_expect
                ))
            })
        };
        if let Some(e) = moved(&head_of(&fence)) {
            return Err(e);
        }
        let mut changes = Vec::with_capacity(c.tables.len() + 1);
        for a in &c.tables {
            match self.append_change(c.seq, a).await {
                Ok(Some(ch)) => changes.push(ch),
                Ok(None) => {}
                // the fence may have moved since (our own earlier attempt
                // landing late): that outcome wins
                Err(CommitErr::Rejected(m)) => {
                    let head = self
                        .fence_head(&c.fence)
                        .await
                        .map_err(|e| send_failed(e.into()))?;
                    return Err(moved(&head).unwrap_or(CommitErr::Rejected(m)));
                }
                Err(e) => return Err(e),
            }
        }
        let batch = c.seq.to_string();
        let summary = BTreeMap::from([
            (layout::SUMMARY_BATCH.to_string(), batch.clone()),
            (layout::SUMMARY_LAST_BATCH.to_string(), batch),
            (layout::SUMMARY_FENCE_OWNER.to_string(), c.owner.clone()),
        ]);
        changes.push(
            self.fence_change(&fence, &c.fence, Some(c.fence_expect), c.fence_new, summary)
                .await?,
        );
        self.send_commit(json!({"table-changes": changes})).await
    }

    async fn live_keys(
        &self,
        table: &TableName,
        cell: &str,
    ) -> Result<BTreeSet<String>, LakeError> {
        match self.table(table).await? {
            None => Ok(BTreeSet::new()),
            Some(t) => crate::iceberg_out::scan_live_keys(&t, cell)
                .await
                .map_err(LakeError::Other),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg_out::OutValue;

    fn vars(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| m.get(k).cloned()
    }

    const BASE: [(&str, &str); 2] = [
        ("CDCELL_CATALOG", "https://cat.example/catalog/"),
        ("CDCELL_WAREHOUSE", "prod"),
    ];

    fn with(extra: &[(&'static str, &'static str)]) -> Vec<(&'static str, &'static str)> {
        BASE.iter().chain(extra).copied().collect()
    }

    #[test]
    fn config_requires_catalog_and_warehouse_without_dev_flag() {
        let err = RestConfig::from_vars(vars(&[])).unwrap_err().to_string();
        assert!(err.contains("CDCELL_CATALOG is required"), "{err}");
        let err = RestConfig::from_vars(vars(&[("CDCELL_CATALOG", "http://x")]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("CDCELL_WAREHOUSE"), "{err}");
        // empty counts as unset
        assert!(
            RestConfig::from_vars(vars(&[("CDCELL_CATALOG", ""), ("CDCELL_WAREHOUSE", "w")]))
                .is_err()
        );
        let dev = RestConfig::from_vars(vars(&[("CDCELL_DEV_DEFAULTS", "1")])).unwrap();
        assert_eq!(
            (dev.uri.as_str(), dev.warehouse.as_str()),
            (DEV_CATALOG, DEV_WAREHOUSE)
        );
        assert!(RestConfig::from_vars(vars(&[("CDCELL_DEV_DEFAULTS", "maybe")])).is_err());
        let c = RestConfig::from_vars(vars(&BASE)).unwrap();
        assert_eq!(c.uri, "https://cat.example/catalog");
        assert_eq!(c.auth, CatalogAuth::None);
        assert_eq!(c.s3, LakeS3::default());
        assert_eq!(c.timeout, Duration::from_secs(60));
        assert!(RestConfig::from_vars(vars(&[
            ("CDCELL_CATALOG", "lakekeeper:8181"),
            ("CDCELL_WAREHOUSE", "w")
        ]))
        .is_err());
    }

    #[test]
    fn config_auth_token_or_client_credentials() {
        let c = RestConfig::from_vars(vars(&with(&[("CDCELL_CATALOG_TOKEN", "t0k")]))).unwrap();
        assert_eq!(c.auth, CatalogAuth::Token("t0k".into()));
        let p = c.catalog_props();
        assert_eq!(p["token"], "t0k");
        assert!(!p.contains_key("credential"));
        assert!(!format!("{c:?}").contains("t0k"), "token redacted");

        let c = RestConfig::from_vars(vars(&with(&[
            ("CDCELL_CATALOG_CREDENTIAL", "id:s3cret"),
            ("CDCELL_CATALOG_SCOPE", "PRINCIPAL_ROLE:ALL"),
            ("CDCELL_CATALOG_OAUTH2_URI", "https://idp/token"),
        ])))
        .unwrap();
        let p = c.catalog_props();
        assert_eq!(p["credential"], "id:s3cret");
        assert_eq!(p["scope"], "PRINCIPAL_ROLE:ALL");
        assert_eq!(p["oauth2-server-uri"], "https://idp/token");
        assert!(!format!("{c:?}").contains("s3cret"), "credential redacted");
        assert_eq!(Auth::new(&c).token_endpoint, "https://idp/token");
        let c = RestConfig::from_vars(vars(&with(&[("CDCELL_CATALOG_CREDENTIAL", "s")]))).unwrap();
        assert_eq!(
            Auth::new(&c).token_endpoint,
            "https://cat.example/catalog/v1/oauth/tokens"
        );

        for bad in [
            &[
                ("CDCELL_CATALOG_TOKEN", "t"),
                ("CDCELL_CATALOG_CREDENTIAL", "c"),
            ][..],
            &[("CDCELL_CATALOG_SCOPE", "s")][..],
            &[
                ("CDCELL_CATALOG_TOKEN", "t"),
                ("CDCELL_CATALOG_OAUTH2_URI", "u"),
            ][..],
        ] {
            assert!(RestConfig::from_vars(vars(&with(bad))).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn config_props_and_static_s3() {
        let c = RestConfig::from_vars(vars(&with(&[
            (
                "CDCELL_CATALOG_PROPS",
                " header.X-Iceberg-Access-Delegation=remote-signing , a.b=c=d,",
            ),
            ("CDCELL_CATALOG_TIMEOUT_S", "5"),
            ("CDCELL_LAKE_S3_ENDPOINT", "http://minio:9000"),
            ("CDCELL_LAKE_S3_REGION", "eu-west-1"),
            ("CDCELL_LAKE_S3_ACCESS_KEY_ID", "AK"),
            ("CDCELL_LAKE_S3_SECRET_ACCESS_KEY", "SK"),
            ("CDCELL_LAKE_S3_PATH_STYLE", "true"),
        ])))
        .unwrap();
        assert_eq!(c.timeout, Duration::from_secs(5));
        let p = c.catalog_props();
        assert_eq!(
            p["header.X-Iceberg-Access-Delegation"], "remote-signing",
            "props win"
        );
        assert_eq!(p["a.b"], "c=d");
        assert_eq!(p["s3.endpoint"], "http://minio:9000");
        assert_eq!(p["s3.region"], "eu-west-1");
        assert_eq!(p["client.region"], "eu-west-1");
        assert_eq!(p["s3.access-key-id"], "AK");
        assert_eq!(p["s3.secret-access-key"], "SK");
        assert_eq!(p["s3.path-style-access"], "true");
        assert!(!format!("{c:?}").contains("SK"));
        // default: vended credentials requested, nothing static
        let p = RestConfig::from_vars(vars(&BASE)).unwrap().catalog_props();
        assert_eq!(
            p["header.X-Iceberg-Access-Delegation"],
            "vended-credentials"
        );
        assert!(!p.keys().any(|k| k.starts_with("s3.")));

        for bad in [
            &[("CDCELL_CATALOG_PROPS", "novalue")][..],
            &[("CDCELL_CATALOG_PROPS", "=v")][..],
            &[("CDCELL_CATALOG_TIMEOUT_S", "0")][..],
            &[("CDCELL_LAKE_S3_ACCESS_KEY_ID", "AK")][..],
            &[("CDCELL_LAKE_S3_SESSION_TOKEN", "T")][..],
            &[("CDCELL_LAKE_S3_PATH_STYLE", "sideways")][..],
        ] {
            assert!(RestConfig::from_vars(vars(&with(bad))).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn classify_status_codes() {
        let s = |c: u16| classify(StatusCode::from_u16(c).unwrap(), "body");
        assert!(s(200).is_ok() && s(204).is_ok());
        assert!(matches!(s(409), Err(CommitErr::Conflict(ref m)) if m.contains("body")));
        for c in [400, 401, 403, 404, 406, 422] {
            assert!(matches!(s(c), Err(CommitErr::Rejected(_))), "{c}");
        }
        for c in [408, 429, 500, 502, 503, 504, 302] {
            let e = s(c).unwrap_err();
            assert!(matches!(e, CommitErr::Ambiguous(_)), "{c}");
            assert!(!e.definitely_not_applied());
        }
        assert!(matches!(
            send_failed(anyhow!("timed out")),
            CommitErr::Ambiguous(_)
        ));
    }

    #[test]
    fn paths_encode_namespace_levels() {
        assert_eq!(ns_path(&["cdcell".into(), "app".into()]), "cdcell%1Fapp");
        assert_eq!(enc("_cdcell_fence"), "%5Fcdcell%5Ffence");
    }

    #[test]
    fn data_store_from_props() {
        let p = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let props = p(&[
            ("s3.endpoint", "http://minio-cdc:9000/"),
            ("s3.access-key-id", "AK"),
            ("s3.secret-access-key", "SK"),
            ("s3.path-style-access", "true"),
            ("s3.region", "us-east-1"),
        ]);
        let s = DataStore::from_props(&props, "s3://warehouse/cdc/0193").unwrap();
        assert_eq!(s.root, "s3://warehouse/");
        assert_eq!(
            s.key("s3://warehouse/cdc/0193/data/__ts_day=2026-11-29/b1-t0-00000.parquet")
                .unwrap()
                .as_ref(),
            "cdc/0193/data/__ts_day=2026-11-29/b1-t0-00000.parquet"
        );
        assert!(s.key("s3://other/x").is_err());
        assert!(DataStore::from_props(&props, "gs://b/t").is_err());
        assert!(DataStore::from_props(&props, "s3:///t").is_err());
        // virtual-hosted on a custom endpoint, and AWS defaults
        DataStore::from_props(
            &p(&[
                ("s3.endpoint", "https://s3.example"),
                ("s3.path-style-access", "false"),
            ]),
            "s3a://b/t",
        )
        .unwrap();
        DataStore::from_props(&p(&[("s3.region", "us-west-2")]), "s3://b/t").unwrap();
    }

    fn meta() -> TableMeta {
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(3)
                .with_fields(vec![
                    Arc::new(NestedField::required(
                        1,
                        "__cell_id",
                        Type::Primitive(PrimitiveType::String),
                    )),
                    Arc::new(NestedField::required(
                        2,
                        "__ts",
                        Type::Primitive(PrimitiveType::Timestamptz),
                    )),
                    Arc::new(NestedField::optional(
                        3,
                        "v",
                        Type::Primitive(PrimitiveType::Long),
                    )),
                ])
                .build()
                .unwrap(),
        );
        let spec = layout::bind_spec(&"day(__ts)".parse().unwrap(), &schema, 2).unwrap();
        TableMeta {
            table: TableName::new(vec!["ns".into()], "t"),
            sort: layout::sort_order(&schema, &["__cell_id".to_string()]).unwrap(),
            schema,
            spec,
            properties: BTreeMap::new(),
        }
    }

    fn row(cell: &str, ts: i64, v: i64) -> OutRow {
        OutRow::from([
            ("__cell_id".into(), OutValue::Str(cell.into())),
            ("__ts".into(), OutValue::Ts(ts)),
            ("v".into(), OutValue::Long(v)),
        ])
    }

    #[tokio::test]
    async fn data_file_json_round_trip_with_partition_and_stats() {
        let m = meta();
        let rows = [row("a", 5, 1), row("b", 6, 7)];
        let refs: Vec<&OutRow> = rows.iter().collect();
        let (part, value) = layout::partition_of(&m.spec, &m.schema, &rows[0]).unwrap();
        assert_eq!(part, "__ts_day=1970-01-01");
        let files = encode_data_files(
            &m,
            "s3://b/t",
            7,
            Writer::Task(2),
            &part,
            value,
            &refs,
            TARGET_FILE_SIZE,
        )
        .await
        .unwrap();
        assert_eq!(files.len(), 1);
        let (df, bytes) = &files[0];
        assert_eq!(
            df.file_path(),
            format!(
                "s3://b/t/{}",
                layout::data_file_path(&part, 7, Writer::Task(2), 0)
            )
        );
        assert_eq!(df.file_size_in_bytes(), bytes.len() as u64);
        assert_eq!(df.record_count(), 2);
        // bytes: pinned created_by, zstd, deterministic
        let reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
                .unwrap();
        let md = reader.metadata();
        assert_eq!(md.file_metadata().created_by(), Some(layout::CREATED_BY));
        assert_eq!(
            md.row_group(0).column(0).compression(),
            parquet::basic::Compression::ZSTD(Default::default())
        );
        let again = encode_data_files(
            &m,
            "s3://b/t",
            7,
            Writer::Task(2),
            &part,
            layout::partition_of(&m.spec, &m.schema, &rows[0])
                .unwrap()
                .1,
            &refs,
            TARGET_FILE_SIZE,
        )
        .await
        .unwrap();
        assert_eq!(&again[0].1, bytes, "same rows, same bytes");

        // across processes: JSON + spec id + schema id rebuild the DataFile
        let ptype = m.spec.partition_type(&m.schema).unwrap();
        let text = iceberg::spec::serialize_data_file_to_json(
            df.clone(),
            &ptype,
            iceberg::spec::FormatVersion::V2,
        )
        .unwrap();
        let back =
            iceberg::spec::deserialize_data_file_from_json(&text, 2, &ptype, &m.schema).unwrap();
        assert_eq!(back.partition(), df.partition());
        assert_eq!(back.file_path(), df.file_path());
        assert_eq!(back.record_count(), 2);
        assert_eq!(back.lower_bounds(), df.lower_bounds());
        assert_eq!(back.upper_bounds(), df.upper_bounds());
        assert!(back.lower_bounds().contains_key(&3), "bounds of v kept");
        assert_eq!(back.value_counts(), df.value_counts());
    }

    #[tokio::test]
    async fn encode_rolls_over_past_target_size() {
        let m = meta();
        let rows: Vec<OutRow> = (0..2000).map(|i| row(&format!("c{i:05}"), 5, i)).collect();
        let refs: Vec<&OutRow> = rows.iter().collect();
        let (part, value) = layout::partition_of(&m.spec, &m.schema, &rows[0]).unwrap();
        let files = encode_data_files(&m, "s3://b/t", 1, Writer::Committer, &part, value, &refs, 1)
            .await
            .unwrap();
        assert!(!files.is_empty());
        for (n, (df, _)) in files.iter().enumerate() {
            assert!(df.file_path().ends_with(&layout::data_file_name(
                1,
                Writer::Committer,
                n as u32
            )));
        }
        let total: u64 = files.iter().map(|(df, _)| df.record_count()).sum();
        assert_eq!(total, 2000);
    }

    #[tokio::test]
    async fn empty_manifest_list_is_readable() {
        let io = FileIO::new_with_memory();
        write_empty_manifest_list(&io, "memory://t/metadata/snap-5.avro", 5, Some(4), 9)
            .await
            .unwrap();
        let bytes = io
            .new_input("memory://t/metadata/snap-5.avro")
            .unwrap()
            .read()
            .await
            .unwrap();
        let list = iceberg::spec::ManifestList::parse_with_version(
            &bytes,
            iceberg::spec::FormatVersion::V2,
        )
        .unwrap();
        assert!(list.entries().is_empty());
    }
}
