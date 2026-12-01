// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! `cdcell run`'s configuration from the environment (docs/quickstart.md,
//! "The cdcell run environment"). Required variables have no defaults:
//! a missing one fails fast, naming every missing variable at once.

use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};

use super::budget::CellCaps;
use super::run::RunSettings;
use crate::broker::jetstream::JetStreamConfig;
use crate::lake::layout::PartitionSettings;
use crate::lake::rest::RestConfig;
use crate::source::Store;

/// An S3-compatible bucket given by endpoint, bucket, prefix and static
/// keys (all optional but the bucket: without an endpoint or keys, the
/// standard AWS chain applies).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct S3Loc {
    pub endpoint: Option<String>,
    pub bucket: String,
    pub prefix: String,
    pub region: Option<String>,
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
}

impl S3Loc {
    pub fn store(&self) -> Result<Store> {
        let region = self.region.as_deref().unwrap_or("us-east-1");
        match (&self.endpoint, &self.access_key, &self.secret_key) {
            (Some(ep), Some(k), Some(sk)) => {
                Store::s3_in(ep, region, &self.bucket, &self.prefix, k, sk)
            }
            _ => {
                let mut b = object_store::aws::AmazonS3Builder::from_env()
                    .with_bucket_name(&self.bucket)
                    .with_region(region);
                if let Some(ep) = &self.endpoint {
                    b = b
                        .with_endpoint(ep)
                        .with_allow_http(ep.starts_with("http://"))
                        .with_virtual_hosted_style_request(false);
                }
                if let (Some(k), Some(sk)) = (&self.access_key, &self.secret_key) {
                    b = b.with_access_key_id(k).with_secret_access_key(sk);
                }
                Ok(Store::new(
                    std::sync::Arc::new(b.build().context("S3 client")?),
                    &self.prefix,
                ))
            }
        }
    }
}

/// Everything `cdcell run` reads from the environment.
#[derive(Clone, Debug)]
pub struct BatchConfig {
    /// `CDCELL_RUN_INTERVAL` (default 3h); `cdcell run --once` ignores it.
    pub interval: Duration,
    pub broker: JetStreamConfig,
    /// The celld bucket (`CDCELL_SOURCE_*`).
    pub source: S3Loc,
    /// `CDCELL_STATE_URL` (`s3://bucket/prefix`, `memory://`), with
    /// `CDCELL_STATE_{ENDPOINT,REGION,ACCESS_KEY,SECRET_KEY}` for an
    /// S3-compatible endpoint.
    pub state_url: String,
    pub state: Option<S3Loc>,
    pub lake: RestConfig,
    /// `CDCELL_SCRIPT`; else `deploy/current.json` in the celld bucket.
    pub script: Option<String>,
    pub metrics_addr: Option<String>,
    pub run: RunSettings,
}

/// `30s`, `1m`, `3h`, `1d`, `500ms`, or bare seconds.
pub fn parse_duration(v: &str) -> Result<Duration> {
    let v = v.trim();
    let (num, mult_ms): (&str, u64) = if let Some(n) = v.strip_suffix("ms") {
        (n, 1)
    } else if let Some(n) = v.strip_suffix('s') {
        (n, 1000)
    } else if let Some(n) = v.strip_suffix('m') {
        (n, 60_000)
    } else if let Some(n) = v.strip_suffix('h') {
        (n, 3_600_000)
    } else if let Some(n) = v.strip_suffix('d') {
        (n, 86_400_000)
    } else {
        (v, 1000)
    };
    let n: u64 = num
        .trim()
        .parse()
        .map_err(|_| anyhow!("{v:?} is not a duration (e.g. 30s, 1m, 3h)"))?;
    if n == 0 {
        bail!("{v:?}: the duration must be positive");
    }
    Ok(Duration::from_millis(n * mult_ms))
}

fn truthy(v: &str) -> Option<bool> {
    match v.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

impl BatchConfig {
    pub fn from_env() -> Result<BatchConfig> {
        BatchConfig::from_vars(|k| std::env::var(k).ok(), std::env::vars())
    }

    /// From variables: `get` reads one (an empty value is unset); `all`
    /// lists them (for `CDCELL_PARTITION_<table>`).
    pub fn from_vars(
        get: impl Fn(&str) -> Option<String>,
        all: impl IntoIterator<Item = (String, String)>,
    ) -> Result<BatchConfig> {
        let var = |k: &str| {
            get(k)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let mut missing = Vec::new();
        let mut req = |k: &str| {
            var(k).unwrap_or_else(|| {
                missing.push(k.to_string());
                String::new()
            })
        };
        let nats_url = req("CDCELL_NATS_URL");
        let source_bucket = req("CDCELL_SOURCE_BUCKET");
        let state_url = req("CDCELL_STATE_URL");
        let catalog_missing = var("CDCELL_DEV_DEFAULTS").is_none()
            && ["CDCELL_CATALOG", "CDCELL_WAREHOUSE"]
                .iter()
                .any(|k| var(k).is_none());
        if catalog_missing {
            for k in ["CDCELL_CATALOG", "CDCELL_WAREHOUSE"] {
                if var(k).is_none() {
                    missing.push(k.to_string());
                }
            }
        }
        if !missing.is_empty() {
            bail!(
                "missing required environment variables: {} (see docs/quickstart.md, \"The cdcell run environment\")",
                missing.join(", ")
            );
        }
        let lake = RestConfig::from_vars(&get)?;

        let num = |k: &str, d: u64| -> Result<u64> {
            match var(k) {
                None => Ok(d),
                Some(v) => v
                    .parse()
                    .map_err(|_| anyhow!("{k}={v}: not a non-negative integer")),
            }
        };
        let dur = |k: &str, d: &str| -> Result<Duration> {
            parse_duration(&var(k).unwrap_or_else(|| d.to_string())).with_context(|| k.to_string())
        };
        if let Some(t) = var("CDCELL_TAIL") {
            if truthy(&t) != Some(false) {
                bail!("CDCELL_TAIL={t}: the live tail is not supported yet; set it to off");
            }
        }
        let p = num("CDCELL_PARTITIONS", 16)? as u32;
        if !p.is_power_of_two() {
            bail!("CDCELL_PARTITIONS={p}: must be a power of two");
        }
        let source_prefix = var("CDCELL_SOURCE_PREFIX").unwrap_or_default();
        let source = S3Loc {
            endpoint: var("CDCELL_SOURCE_ENDPOINT"),
            bucket: source_bucket,
            prefix: source_prefix.clone(),
            region: var("CDCELL_SOURCE_REGION"),
            access_key: var("CDCELL_SOURCE_ACCESS_KEY"),
            secret_key: var("CDCELL_SOURCE_SECRET_KEY"),
        };
        let state = if state_url.starts_with("s3://") || state_url.starts_with("s3a://") {
            let u = url::Url::parse(&state_url)
                .with_context(|| format!("CDCELL_STATE_URL={state_url}"))?;
            let bucket = u
                .host_str()
                .filter(|b| !b.is_empty())
                .with_context(|| format!("CDCELL_STATE_URL={state_url}: no bucket"))?
                .to_string();
            let path = u.path().trim_matches('/');
            Some(S3Loc {
                endpoint: var("CDCELL_STATE_ENDPOINT"),
                bucket,
                prefix: if path.is_empty() {
                    String::new()
                } else {
                    format!("{path}/")
                },
                region: var("CDCELL_STATE_REGION"),
                access_key: var("CDCELL_STATE_ACCESS_KEY"),
                secret_key: var("CDCELL_STATE_SECRET_KEY"),
            })
        } else {
            None
        };

        let mut run = RunSettings {
            p,
            owner: var("CDCELL_OWNER").unwrap_or_else(default_owner),
            lease_ttl: dur("CDCELL_LEASE_TTL", "10m")?,
            partitions: PartitionSettings::from_vars(all).map_err(|e| anyhow!("{e}"))?,
            memory_bytes: num("CDCELL_MEMORY_MB", 1024)? << 20,
            caps: CellCaps::default(),
            batch_cells: num("CDCELL_BATCH_CELLS", 100_000)? as usize,
            max_batches: num("CDCELL_MAX_BATCHES", 64)? as usize,
            drain_max: num("CDCELL_DRAIN_MAX", 50_000)? as usize,
            concurrency: num("CDCELL_CELL_CONCURRENCY", 16)? as usize,
            ..RunSettings::default()
        };
        run.cell.snapshot_every = num("CDCELL_SNAPSHOT_EVERY", 8)? as usize;
        run.cell.plan.gap_lists = num("CDCELL_GAP_LISTS", 3)? as u32;
        run.cell.max_rounds = num("CDCELL_MAX_ROUNDS", run.cell.max_rounds as u64)? as u32;
        run.cell.epoch_gc = num("CELLD_LTX_RETENTION_SECS", 0)? > 0;
        run.cell.paged_min_bytes = num("CELLD_LTX_PAGED_MIN_MB", 256)? << 20;

        Ok(BatchConfig {
            interval: dur("CDCELL_RUN_INTERVAL", "3h")?,
            broker: JetStreamConfig {
                url: nats_url,
                stream: var("CDCELL_STREAM").unwrap_or_else(|| "CELLD".into()),
                consumer: var("CDCELL_CONSUMER").unwrap_or_else(|| "cdcell".into()),
                subject: var("CDCELL_SUBJECT"),
                prefix: source_prefix,
                ack_wait: dur("CDCELL_ACK_WAIT", "5m")?,
            },
            source,
            state_url,
            state,
            lake,
            script: var("CDCELL_SCRIPT"),
            metrics_addr: var("CDCELL_METRICS_ADDR"),
            run,
        })
    }

    pub fn state_store(&self) -> Result<Store> {
        match &self.state {
            Some(s) => s.store(),
            None => Store::from_url(&self.state_url),
        }
    }
}

fn default_owner() -> String {
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "cdcell".into());
    format!("{host}-{}", std::process::id())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn cfg(vars: &[(&str, &str)]) -> Result<BatchConfig> {
        let m: BTreeMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        BatchConfig::from_vars(|k| m.get(k).cloned(), m.clone())
    }

    const BASE: &[(&str, &str)] = &[
        ("CDCELL_NATS_URL", "nats://nats:4222"),
        ("CDCELL_SOURCE_BUCKET", "celld"),
        ("CDCELL_STATE_URL", "s3://cdcell-state/"),
        ("CDCELL_CATALOG", "http://lakekeeper:8181/catalog"),
        ("CDCELL_WAREHOUSE", "cdc"),
    ];

    #[test]
    fn durations() {
        assert_eq!(parse_duration("1m").unwrap(), Duration::from_secs(60));
        assert_eq!(parse_duration("3h").unwrap(), Duration::from_secs(10800));
        assert_eq!(parse_duration("45").unwrap(), Duration::from_secs(45));
        assert_eq!(parse_duration("250ms").unwrap(), Duration::from_millis(250));
        assert!(parse_duration("soon").is_err());
        assert!(parse_duration("0s").is_err());
    }

    #[test]
    fn missing_required_vars_all_named() {
        let e = cfg(&[]).unwrap_err().to_string();
        for k in [
            "CDCELL_NATS_URL",
            "CDCELL_SOURCE_BUCKET",
            "CDCELL_STATE_URL",
            "CDCELL_CATALOG",
            "CDCELL_WAREHOUSE",
        ] {
            assert!(e.contains(k), "{e}");
        }
    }

    #[test]
    fn quickstart_env_parses() {
        let mut v = BASE.to_vec();
        v.extend([
            ("CDCELL_RUN_INTERVAL", "1m"),
            ("CDCELL_PARTITIONS", "4"),
            ("CDCELL_MEMORY_MB", "256"),
            ("CDCELL_TAIL", "off"),
            ("CDCELL_STATE_ENDPOINT", "http://minio:9000"),
            ("CDCELL_STATE_ACCESS_KEY", "minioadmin"),
            ("CDCELL_STATE_SECRET_KEY", "minioadmin"),
            ("CDCELL_LAKE_S3_ENDPOINT", "http://minio:9000"),
            ("CDCELL_LAKE_S3_PATH_STYLE", "true"),
            ("CDCELL_PARTITION_ORDERS", "month(__ts)"),
        ]);
        let c = cfg(&v).unwrap();
        assert_eq!(c.interval, Duration::from_secs(60));
        assert_eq!(c.run.p, 4);
        assert_eq!(c.run.memory_bytes, 256 << 20);
        let st = c.state.unwrap();
        assert_eq!(st.bucket, "cdcell-state");
        assert_eq!(st.prefix, "");
        assert_eq!(c.lake.s3.endpoint.as_deref(), Some("http://minio:9000"));
        assert!(c.run.partitions.per_table.contains_key("orders"));
    }

    #[test]
    fn bad_values_fail_fast() {
        let mut v = BASE.to_vec();
        v.push(("CDCELL_PARTITIONS", "12"));
        assert!(cfg(&v).is_err());
        let mut v = BASE.to_vec();
        v.push(("CDCELL_TAIL", "on"));
        assert!(cfg(&v).is_err());
        let mut v = BASE.to_vec();
        v.push(("CDCELL_RUN_INTERVAL", "often"));
        assert!(cfg(&v).is_err());
    }
}
