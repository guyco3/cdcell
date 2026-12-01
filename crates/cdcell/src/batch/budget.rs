// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! The memory budget of a stage (design §3, v1-plan risk 4): a global,
//! byte-weighted semaphore shared by every cell processed at once, and
//! per-cell caps (rows, bytes, objects) after which a cell stops at a
//! proven point ([`crate::batch::plan::Proven::truncate`]) and the rest of
//! its keys stay pending.
//!
//! Object sizes come from the keys (broker notifications and LIST results
//! carry them); an object of unknown size is weighed at
//! [`CellCaps::default_obj_bytes`].

use std::collections::BTreeMap;
use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::obj::Obj;

/// Per-cell caps for one run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CellCaps {
    /// Change-log rows: the cell stops after the step that reaches it.
    pub max_rows: usize,
    /// Bytes of objects fetched in full for one plan.
    pub max_bytes: u64,
    /// Objects fetched in full for one plan.
    pub max_objects: usize,
    /// The weight of an object whose size is not known.
    pub default_obj_bytes: u64,
}

impl Default for CellCaps {
    fn default() -> Self {
        CellCaps {
            max_rows: 1_000_000,
            max_bytes: 512 << 20,
            max_objects: 4096,
            default_obj_bytes: 1 << 20,
        }
    }
}

impl CellCaps {
    /// How many of `objs` (a plan's steps, in order) to fetch in full: the
    /// longest prefix within the object and byte caps, and at least one,
    /// so a cell always makes progress (a single object larger than the
    /// cap is still processed, alone).
    pub fn prefix(&self, objs: &[Obj], sizes: &BTreeMap<Obj, u64>) -> usize {
        let mut bytes = 0u64;
        for (i, o) in objs.iter().enumerate() {
            bytes = bytes.saturating_add(self.size(o, sizes));
            if i > 0 && (i + 1 > self.max_objects || bytes > self.max_bytes) {
                return i;
            }
        }
        objs.len()
    }

    /// The weight of one object.
    pub fn size(&self, o: &Obj, sizes: &BTreeMap<Obj, u64>) -> u64 {
        sizes.get(o).copied().unwrap_or(self.default_obj_bytes)
    }
}

/// Granularity of the semaphore (its permits are KiB).
const UNIT: u64 = 1024;

/// The global byte budget (`CDCELL_MEMORY_MB`) and the per-cell caps.
#[derive(Clone, Debug)]
pub struct Budget {
    sem: Arc<Semaphore>,
    total: u32,
    pub caps: CellCaps,
}

/// Bytes held from the budget; released on drop.
#[derive(Debug)]
pub struct Held {
    _permit: Option<OwnedSemaphorePermit>,
    pub bytes: u64,
}

impl Budget {
    pub fn new(total_bytes: u64, caps: CellCaps) -> Budget {
        let total = (total_bytes / UNIT)
            .clamp(1, Semaphore::MAX_PERMITS as u64)
            .min(u32::MAX as u64) as u32;
        Budget {
            sem: Arc::new(Semaphore::new(total as usize)),
            total,
            caps,
        }
    }

    /// Waits until `bytes` fit in the budget. A request larger than the
    /// whole budget waits for all of it (it then runs alone), so it never
    /// deadlocks.
    pub async fn acquire(&self, bytes: u64) -> Held {
        let units = bytes.div_ceil(UNIT).clamp(1, self.total as u64) as u32;
        let permit = self
            .sem
            .clone()
            .acquire_many_owned(units)
            .await
            .expect("the budget semaphore is never closed");
        Held {
            _permit: Some(permit),
            bytes,
        }
    }

    /// Bytes currently free (tests, metrics).
    pub fn available(&self) -> u64 {
        self.sem.available_permits() as u64 * UNIT
    }
}

impl Default for Budget {
    fn default() -> Self {
        Budget::new(1 << 30, CellCaps::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn o(min: u64) -> Obj {
        Obj {
            epoch: 1,
            level: 0,
            min,
            max: min,
        }
    }

    #[test]
    fn prefix_respects_object_and_byte_caps() {
        let objs: Vec<Obj> = (2..12).map(o).collect();
        let sizes: BTreeMap<Obj, u64> = objs.iter().map(|x| (*x, 100)).collect();
        let caps = CellCaps {
            max_rows: 10,
            max_bytes: 350,
            max_objects: 5,
            default_obj_bytes: 1000,
        };
        assert_eq!(caps.prefix(&objs, &sizes), 3, "bytes cap");
        let caps = CellCaps {
            max_bytes: 10_000,
            ..caps
        };
        assert_eq!(caps.prefix(&objs, &sizes), 5, "object cap");
        // Unknown sizes weigh the default; one object always fits.
        assert_eq!(
            CellCaps {
                max_bytes: 10,
                ..caps
            }
            .prefix(&objs, &BTreeMap::new()),
            1
        );
        assert_eq!(caps.prefix(&[], &sizes), 0);
    }

    #[tokio::test]
    async fn budget_blocks_until_released_and_clamps_large_requests() {
        let b = Budget::new(10 * UNIT, CellCaps::default());
        let a = b.acquire(6 * UNIT).await;
        assert_eq!(b.available(), 4 * UNIT);
        // Larger than the budget: waits for all of it.
        let waiting = {
            let b = b.clone();
            tokio::spawn(async move { b.acquire(100 * UNIT).await.bytes })
        };
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        drop(a);
        assert_eq!(waiting.await.unwrap(), 100 * UNIT);
        assert_eq!(b.available(), 10 * UNIT);
    }
}
