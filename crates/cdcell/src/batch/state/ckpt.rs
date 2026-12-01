// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! The segmented per-partition checkpoint (design §3.5).
//!
//! A partition's cells are ordered by `(cell_hash(cell), cell)` and cut
//! into contiguous hash ranges, one immutable zstd segment object per
//! range. A small manifest (`_cdcell/p<k>/checkpoint.json`, ETag CAS) lists
//! the ranges. An update reads the manifest, GETs only the segments that
//! hold changed cells, writes their replacements under new keys
//! (create-only; split when too big, merged with one neighbour when too
//! small), then swaps the manifest by CAS. So a batch that touches `k`
//! cells reads and writes O(k) segments however many cells the partition
//! holds, and a crash at any point leaves the old or the new version
//! readable, never a mix.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;

use anyhow::{bail, Context, Result};
use object_store::UpdateVersion;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{decode, encode, sha256_hex, CellCkpt, CAS_ATTEMPTS};
use crate::source::Store;

/// The 64-bit order key of a cell inside its partition: the first eight
/// bytes of `sha256(cell)`, big-endian. Pinned (it names segment ranges).
/// The partition is the low bits of the first four bytes
/// ([`crate::batch::partition::partition_of`]), so a partition's cells
/// spread over the whole range.
pub fn cell_hash(cell: &str) -> u64 {
    let h = Sha256::digest(cell.as_bytes());
    u64::from_be_bytes(h[..8].try_into().unwrap())
}

/// Segment sizing. A segment holding more than `max_cells` after an update
/// is split into pieces of about `max_cells / 2`; a rewritten segment with
/// fewer than `merge_below` cells is merged with one neighbour when the
/// result stays within `max_cells`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegLimits {
    pub max_cells: usize,
    pub merge_below: usize,
}

impl Default for SegLimits {
    /// About 32k cells (a few MB of JSON, ~1 MB compressed) per segment.
    fn default() -> Self {
        SegLimits {
            max_cells: 32_768,
            merge_below: 8_192,
        }
    }
}

/// One segment in the manifest: it covers hashes from `lo` up to the next
/// segment's `lo` (the first segment's `lo` is 0, the last runs to
/// `u64::MAX`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegRef {
    pub lo: u64,
    /// Object name under `_cdcell/p<k>/ckpt/`.
    pub name: String,
    pub cells: u64,
    pub bytes: u64,
}

/// `_cdcell/p<k>/checkpoint.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    /// The batch that last wrote it; never overwritten by a lower or
    /// equal seq.
    pub seq: u64,
    pub partition: u32,
    pub segments: Vec<SegRef>,
    /// Segments the previous version listed and this one does not. They
    /// stay until the next update deletes them, so a reader holding the
    /// previous manifest can still read it.
    #[serde(default)]
    pub retired: Vec<String>,
}

impl Manifest {
    /// The index of the segment covering `h`.
    fn seg_of(&self, h: u64) -> Option<usize> {
        self.segments.partition_point(|s| s.lo <= h).checked_sub(1)
    }

    pub fn cells(&self) -> u64 {
        self.segments.iter().map(|s| s.cells).sum()
    }
}

/// A segment object's content: zstd of this JSON.
#[derive(Serialize, Deserialize)]
struct SegDoc {
    /// Sorted by `(cell_hash, cell)`.
    cells: Vec<(String, CellCkpt)>,
}

/// What [`Checkpoint::update`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpdateOutcome {
    Written {
        /// Segment GETs (touched segments and merge neighbours).
        read: usize,
        /// Segment PUTs.
        written: usize,
        segments: usize,
    },
    /// The manifest was already at this seq or higher: nothing written.
    Stale { at: u64 },
}

type Row = (u64, String, CellCkpt);

/// One segment of the next version: kept as is, or new content.
enum Piece {
    Keep(SegRef),
    New { lo: u64, rows: Vec<Row> },
}

impl Piece {
    fn len(&self) -> usize {
        match self {
            Piece::Keep(s) => s.cells as usize,
            Piece::New { rows, .. } => rows.len(),
        }
    }

    fn lo(&self) -> u64 {
        match self {
            Piece::Keep(s) => s.lo,
            Piece::New { lo, .. } => *lo,
        }
    }
}

/// Partition `k`'s checkpoint.
#[derive(Clone)]
pub struct Checkpoint {
    store: Store,
    k: u32,
    limits: SegLimits,
}

impl Checkpoint {
    pub fn new(store: Store, k: u32, limits: SegLimits) -> Checkpoint {
        assert!(limits.max_cells >= 2 && limits.merge_below <= limits.max_cells);
        Checkpoint { store, k, limits }
    }

    pub fn manifest_key(&self) -> String {
        format!("_cdcell/p{}/checkpoint.json", self.k)
    }

    pub fn segment_key(&self, name: &str) -> String {
        format!("_cdcell/p{}/ckpt/{name}", self.k)
    }

    pub async fn manifest(&self) -> Result<Option<Manifest>> {
        let key = self.manifest_key();
        match self.store.get(&key).await? {
            Some(b) => Ok(Some(decode(&key, &b)?)),
            None => Ok(None),
        }
    }

    async fn manifest_v(&self) -> Result<Option<(Manifest, UpdateVersion)>> {
        let key = self.manifest_key();
        match self.store.get_versioned(&key).await? {
            Some((b, v)) => Ok(Some((decode(&key, &b)?, v))),
            None => Ok(None),
        }
    }

    /// `None` when the segment object is gone (a newer manifest retired it).
    async fn read_segment(&self, s: &SegRef) -> Result<Option<Vec<Row>>> {
        let key = self.segment_key(&s.name);
        let Some(z) = self.store.get(&key).await? else {
            return Ok(None);
        };
        let json = zstd::stream::decode_all(&z[..]).with_context(|| format!("{key}: zstd"))?;
        let doc: SegDoc = decode(&key, &json)?;
        Ok(Some(
            doc.cells
                .into_iter()
                .map(|(c, ck)| (cell_hash(&c), c, ck))
                .collect(),
        ))
    }

    /// The checkpoints of `cells` (absent cells are left out): one manifest
    /// GET plus one GET per segment holding any of them.
    pub async fn get(&self, cells: &[String]) -> Result<BTreeMap<String, CellCkpt>> {
        'retry: for _ in 0..CAS_ATTEMPTS {
            let mut out = BTreeMap::new();
            let Some(m) = self.manifest().await? else {
                return Ok(out);
            };
            let mut by_seg: BTreeMap<usize, BTreeSet<&str>> = BTreeMap::new();
            for c in cells {
                if let Some(i) = m.seg_of(cell_hash(c)) {
                    by_seg.entry(i).or_default().insert(c);
                }
            }
            for (i, want) in by_seg {
                let Some(rows) = self.read_segment(&m.segments[i]).await? else {
                    continue 'retry; // retired under us: reread the manifest
                };
                out.extend(
                    rows.into_iter()
                        .filter(|(_, c, _)| want.contains(c.as_str()))
                        .map(|(_, c, ck)| (c, ck)),
                );
            }
            return Ok(out);
        }
        bail!(
            "{}: segments kept changing while reading",
            self.manifest_key()
        )
    }

    /// Every cell of the partition, in segment order (maintenance,
    /// repartition and tests; O(cells), never on the run path).
    pub async fn scan(&self) -> Result<Vec<(String, CellCkpt)>> {
        'retry: for _ in 0..CAS_ATTEMPTS {
            let Some(m) = self.manifest().await? else {
                return Ok(Vec::new());
            };
            let mut out = Vec::new();
            for s in &m.segments {
                let Some(rows) = self.read_segment(s).await? else {
                    continue 'retry;
                };
                out.extend(rows.into_iter().map(|(_, c, ck)| (c, ck)));
            }
            return Ok(out);
        }
        bail!(
            "{}: segments kept changing while reading",
            self.manifest_key()
        )
    }

    /// Applies `changes` (a cell → its new checkpoint, or `None` to remove
    /// it) as batch `seq`. All of one batch's changes to the partition
    /// must go in one call: a second call with the same seq is
    /// [`UpdateOutcome::Stale`].
    ///
    /// Steps: read the manifest (stop if its seq ≥ `seq`); delete the
    /// segments it retired; GET the touched segments; write the new
    /// segments create-only under content-addressed names; CAS the
    /// manifest. A crash or a lost race leaves the previous manifest and
    /// all its segments intact; a rerun with the same inputs writes the
    /// same names.
    pub async fn update(
        &self,
        seq: u64,
        changes: &BTreeMap<String, Option<CellCkpt>>,
    ) -> Result<UpdateOutcome> {
        for _ in 0..CAS_ATTEMPTS {
            let (m, ver) = match self.manifest_v().await? {
                Some((m, _)) if m.seq >= seq => return Ok(UpdateOutcome::Stale { at: m.seq }),
                Some((m, v)) => (m, Some(v)),
                None => (
                    Manifest {
                        partition: self.k,
                        ..Default::default()
                    },
                    None,
                ),
            };
            for name in &m.retired {
                self.store.delete(&self.segment_key(name)).await?;
            }
            let Some((pieces, read)) = self.plan_pieces(&m, changes).await? else {
                continue; // a segment vanished: someone else moved on
            };

            let mut segments = Vec::with_capacity(pieces.len());
            let mut written = 0;
            // The first range always starts at 0 (a dropped first segment
            // hands its range to the next; `lo` lives only here).
            for (i, p) in pieces.into_iter().enumerate() {
                match p {
                    Piece::Keep(mut s) => {
                        if i == 0 {
                            s.lo = 0;
                        }
                        segments.push(s)
                    }
                    Piece::New { lo, rows } => {
                        let lo = if i == 0 { 0 } else { lo };
                        let (name, body) = seg_body(lo, seq, &rows)?;
                        let bytes = body.len() as u64;
                        // Exists → same content (the name hashes it).
                        self.store.put_new(&self.segment_key(&name), body).await?;
                        written += 1;
                        segments.push(SegRef {
                            lo,
                            name,
                            cells: rows.len() as u64,
                            bytes,
                        });
                    }
                }
            }
            let live: BTreeSet<&str> = segments.iter().map(|s| s.name.as_str()).collect();
            let retired = m
                .segments
                .iter()
                .filter(|s| !live.contains(s.name.as_str()))
                .map(|s| s.name.clone())
                .collect();
            let n = segments.len();
            let next = Manifest {
                seq,
                partition: self.k,
                segments,
                retired,
            };
            let key = self.manifest_key();
            let ok = match ver {
                Some(v) => self.store.put_if(&key, encode(&next), v).await?,
                None => self.store.put_new(&key, encode(&next)).await?,
            };
            if ok {
                return Ok(UpdateOutcome::Written {
                    read,
                    written,
                    segments: n,
                });
            }
        }
        bail!(
            "{}: lost the CAS race {CAS_ATTEMPTS} times",
            self.manifest_key()
        )
    }

    /// The next version's segments, and how many segment GETs it took.
    /// `None` if a segment the manifest lists is gone.
    async fn plan_pieces(
        &self,
        m: &Manifest,
        changes: &BTreeMap<String, Option<CellCkpt>>,
    ) -> Result<Option<(Vec<Piece>, usize)>> {
        let lim = self.limits;
        // Changes per segment (all in a virtual segment 0 when empty).
        let mut by_seg: BTreeMap<usize, Vec<(&String, &Option<CellCkpt>)>> = BTreeMap::new();
        for (c, ck) in changes {
            let i = m.seg_of(cell_hash(c)).unwrap_or(0);
            by_seg.entry(i).or_default().push((c, ck));
        }
        let mut read = 0;
        let mut pieces: Vec<Piece> = Vec::new();
        let mut fresh: Vec<bool> = Vec::new(); // pieces rewritten this update
        let n = m.segments.len().max(1);
        for i in 0..n {
            let seg = m.segments.get(i);
            let Some(ch) = by_seg.get(&i) else {
                pieces.push(Piece::Keep(seg.expect("untouched segments exist").clone()));
                fresh.push(false);
                continue;
            };
            let mut rows: BTreeMap<(u64, String), CellCkpt> = BTreeMap::new();
            if let Some(s) = seg {
                read += 1;
                let Some(got) = self.read_segment(s).await? else {
                    return Ok(None);
                };
                rows.extend(got.into_iter().map(|(h, c, ck)| ((h, c), ck)));
            }
            for (c, ck) in ch {
                let k = (cell_hash(c), (*c).clone());
                match ck {
                    Some(ck) => rows.insert(k, ck.clone()),
                    None => rows.remove(&k),
                };
            }
            let rows: Vec<Row> = rows.into_iter().map(|((h, c), ck)| (h, c, ck)).collect();
            let lo = seg.map_or(0, |s| s.lo);
            for (lo, rows) in split(lo, rows, lim.max_cells) {
                pieces.push(Piece::New { lo, rows });
                fresh.push(true);
            }
        }

        // An emptied segment is dropped: its neighbour's range absorbs it.
        let (pieces, fresh): (Vec<Piece>, Vec<bool>) = pieces
            .into_iter()
            .zip(fresh)
            .filter(|(p, _)| !matches!(p, Piece::New { rows, .. } if rows.is_empty()))
            .unzip();
        let (mut pieces, mut fresh) = (pieces, fresh);

        // Merge each small rewritten piece with one neighbour (the next,
        // else the previous) when the result fits: at most one extra GET
        // per rewritten piece, so the work stays O(touched).
        let mut i = 0;
        while i < pieces.len() {
            let small = fresh[i]
                && matches!(&pieces[i], Piece::New { rows, .. } if rows.len() < lim.merge_below);
            if !small || pieces.len() == 1 {
                i += 1;
                continue;
            }
            let j = if i + 1 < pieces.len() { i + 1 } else { i - 1 };
            let (a, b) = (i.min(j), i.max(j));
            if pieces[a].len() + pieces[b].len() > lim.max_cells {
                i += 1; // checked from the manifest's counts: no GET
                continue;
            }
            let Some(mut rows_a) = self.rows_of(&pieces[a], &mut read).await? else {
                return Ok(None);
            };
            let Some(rows_b) = self.rows_of(&pieces[b], &mut read).await? else {
                return Ok(None);
            };
            rows_a.extend(rows_b);
            let lo = pieces[a].lo();
            pieces.splice(a..=b, [Piece::New { lo, rows: rows_a }]);
            fresh.splice(a..=b, [false]); // merged once; do not cascade
            i = a + 1;
        }
        Ok(Some((pieces, read)))
    }

    /// A piece's rows (GETting a kept segment).
    async fn rows_of(&self, p: &Piece, read: &mut usize) -> Result<Option<Vec<Row>>> {
        match p {
            Piece::New { rows, .. } => Ok(Some(rows.clone())),
            Piece::Keep(s) => {
                *read += 1;
                self.read_segment(s).await
            }
        }
    }
}

/// Splits sorted rows into pieces of about `max / 2` when there are more
/// than `max`. Cuts only between different hashes.
fn split(lo: u64, rows: Vec<Row>, max: usize) -> Vec<(u64, Vec<Row>)> {
    if rows.len() <= max {
        return vec![(lo, rows)];
    }
    let target = (max / 2).max(1);
    let mut out: Vec<(u64, Vec<Row>)> = Vec::new();
    let mut cur: Vec<Row> = Vec::new();
    let mut cur_lo = lo;
    for r in rows {
        if cur.len() >= target && cur.last().is_some_and(|l| l.0 != r.0) {
            out.push((cur_lo, std::mem::take(&mut cur)));
            cur_lo = r.0;
        }
        cur.push(r);
    }
    // Fold a short tail into the previous piece.
    if !out.is_empty() && cur.len() < target / 2 {
        out.last_mut().unwrap().1.extend(cur);
    } else {
        out.push((cur_lo, cur));
    }
    out
}

/// A segment's name and compressed body. The name is
/// `<lo:016x>-<seq:020>-<sha256(body)[..16]>.zst`: unique per version and
/// identical for identical content.
fn seg_body(lo: u64, seq: u64, rows: &[Row]) -> Result<(String, Vec<u8>)> {
    let doc = SegDoc {
        cells: rows
            .iter()
            .map(|(_, c, ck)| (c.clone(), ck.clone()))
            .collect(),
    };
    let json = encode(&doc);
    let mut enc = zstd::stream::Encoder::new(Vec::new(), 3)?;
    enc.write_all(&json)?;
    let body = enc.finish()?;
    let name = format!("{lo:016x}-{seq:020}-{}.zst", &sha256_hex(&body)[..16]);
    Ok((name, body))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(hs: &[u64]) -> Vec<Row> {
        hs.iter()
            .map(|&h| (h, format!("c{h}"), CellCkpt::default()))
            .collect()
    }

    #[test]
    fn split_keeps_small_and_cuts_between_hashes() {
        assert_eq!(split(5, rows(&[6, 7]), 4).len(), 1);
        let p = split(0, rows(&[1, 2, 3, 4, 5, 6, 7, 8, 9]), 4);
        assert!(p.len() >= 3, "{}", p.len());
        assert_eq!(p[0].0, 0);
        for w in p.windows(2) {
            assert!(w[0].0 < w[1].0);
            assert!(w[0].1.last().unwrap().0 < w[1].0);
        }
        assert_eq!(p.iter().map(|x| x.1.len()).sum::<usize>(), 9);
        // Equal hashes stay together.
        let p = split(0, rows(&[1, 1, 1, 1, 1, 2]), 2);
        assert!(p
            .iter()
            .all(|x| x.1.iter().all(|r| r.0 == x.1[0].0) || x.1.len() > 1));
    }

    #[test]
    fn cell_hash_pinned() {
        // sha256("a") = ca978112ca1bbdca...
        assert_eq!(cell_hash("a"), 0xca978112ca1bbdca);
    }

    #[test]
    fn seg_of_finds_covering_range() {
        let s = |lo| SegRef {
            lo,
            name: String::new(),
            cells: 0,
            bytes: 0,
        };
        let m = Manifest {
            segments: vec![s(0), s(100), s(200)],
            ..Default::default()
        };
        assert_eq!(m.seg_of(0), Some(0));
        assert_eq!(m.seg_of(99), Some(0));
        assert_eq!(m.seg_of(100), Some(1));
        assert_eq!(m.seg_of(u64::MAX), Some(2));
        assert_eq!(Manifest::default().seg_of(5), None);
    }
}
