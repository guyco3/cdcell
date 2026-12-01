// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! The schema registry (design §3.2): per change-log table, table-schema
//! fingerprint → `__schema_version`, assigned in first-sight order through
//! a CAS document in the state prefix
//! (`_cdcell/schemas/<ns>.<table>/registry.json`), never a
//! last-writer-wins table property. The committer copies it into the
//! table property `cdcell.schemas` for readers.

use std::collections::BTreeMap;

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};

use super::state::{decode, encode};
use crate::emit::FINGERPRINT;
use crate::iceberg_out::{OutRow, OutValue};
use crate::lake::TableName;
use crate::source::Store;

const ATTEMPTS: usize = 16;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Doc {
    schemas: BTreeMap<String, i64>,
}

pub fn registry_key(t: &TableName) -> String {
    let mut parts = t.ns.clone();
    parts.push(t.name.clone());
    format!("_cdcell/schemas/{}/registry.json", parts.join("."))
}

#[derive(Clone)]
pub struct Registry {
    store: Store,
}

impl Registry {
    pub fn new(store: Store) -> Registry {
        Registry { store }
    }

    /// The table's registry (empty if none).
    pub async fn get(&self, t: &TableName) -> Result<BTreeMap<String, i64>> {
        let key = registry_key(t);
        Ok(match self.store.get(&key).await? {
            Some(b) => decode::<Doc>(&key, &b)?.schemas,
            None => BTreeMap::new(),
        })
    }

    /// The versions of `fps` (in first-sight order), assigning the next
    /// versions to the new ones under CAS. Returns the whole registry.
    pub async fn assign(&self, t: &TableName, fps: &[String]) -> Result<BTreeMap<String, i64>> {
        let key = registry_key(t);
        for _ in 0..ATTEMPTS {
            let (mut doc, ver) = match self.store.get_versioned(&key).await? {
                Some((b, v)) => (decode::<Doc>(&key, &b)?, Some(v)),
                None => (Doc::default(), None),
            };
            let before = doc.schemas.len();
            for fp in fps {
                if !doc.schemas.contains_key(fp) {
                    let next = doc.schemas.values().max().copied().unwrap_or(0) + 1;
                    doc.schemas.insert(fp.clone(), next);
                }
            }
            if doc.schemas.len() == before {
                return Ok(doc.schemas);
            }
            let ok = match ver {
                Some(v) => self.store.put_if(&key, encode(&doc), v).await?,
                None => self.store.put_new(&key, encode(&doc)).await?,
            };
            if ok {
                return Ok(doc.schemas);
            }
        }
        bail!("{key}: lost the CAS race {ATTEMPTS} times")
    }

    /// Replaces each row's fingerprint with its `__schema_version`.
    pub async fn stamp(&self, t: &TableName, rows: &mut [OutRow]) -> Result<()> {
        let mut fps: Vec<String> = Vec::new();
        for r in rows.iter() {
            if let Some(OutValue::Str(fp)) = r.get(FINGERPRINT) {
                if !fps.contains(fp) {
                    fps.push(fp.clone());
                }
            }
        }
        if fps.is_empty() {
            return Ok(());
        }
        let reg = self.assign(t, &fps).await?;
        for r in rows.iter_mut() {
            if let Some(OutValue::Str(fp)) = r.remove(FINGERPRINT) {
                r.insert("__schema_version".into(), OutValue::Long(reg[&fp]));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t() -> TableName {
        TableName::new(vec!["cdcell".into(), "app".into()], "t")
    }

    #[tokio::test]
    async fn registry_assigns_in_first_sight_order() {
        let r = Registry::new(Store::memory());
        let a = r.assign(&t(), &["z".into(), "a".into()]).await.unwrap();
        assert_eq!(a, BTreeMap::from([("z".into(), 1), ("a".into(), 2)]));
        let b = r.assign(&t(), &["a".into(), "m".into()]).await.unwrap();
        assert_eq!(b["m"], 3);
        assert_eq!(b["a"], 2);
        assert_eq!(r.get(&t()).await.unwrap(), b);
    }

    #[tokio::test]
    async fn stamp_replaces_fingerprint() {
        let r = Registry::new(Store::memory());
        let mut rows = vec![OutRow::from([(
            FINGERPRINT.to_string(),
            OutValue::Str("fp".into()),
        )])];
        r.stamp(&t(), &mut rows).await.unwrap();
        assert_eq!(rows[0].get("__schema_version"), Some(&OutValue::Long(1)));
        assert!(!rows[0].contains_key(FINGERPRINT));
    }
}
