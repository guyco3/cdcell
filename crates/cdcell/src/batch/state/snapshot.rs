// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! Cell snapshots (design §2.3): a cell's SQLite pages at a durable
//! boundary, `snapshots/<urlenc(cell)>/<epoch:020>-<txid:020>.zst`,
//! immutable. The body is an 8-byte header (`cdsnap` + format version as a
//! big-endian u16) followed by one zstd frame of the database image
//! (`Decoder::pages().to_image()`).

use anyhow::{bail, Context, Result};
use cdcell_core::Decoder;
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};

use crate::batch::obj::Pos;
use crate::source::Store;

const MAGIC: &[u8; 6] = b"cdsnap";
pub const SNAPSHOT_VERSION: u16 = 1;

/// Everything but ASCII letters, digits, `-` and `_` is escaped: a cell id
/// becomes one path segment (`/` is `%2F`, `.` is `%2E`), so ids that nest
/// (facets) never collide and `..` is never a segment.
const CELL: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_');

/// The snapshot key of `cell` at `pos` (relative to the state prefix).
pub fn snapshot_key(cell: &str, pos: Pos) -> String {
    format!(
        "snapshots/{}/{:020}-{:020}.zst",
        utf8_percent_encode(cell, CELL),
        pos.epoch,
        pos.txid
    )
}

/// A decoder's database image, for [`put_snapshot`].
pub fn image_of(d: &Decoder) -> Vec<u8> {
    d.pages().to_image()
}

/// Writes `cell`'s snapshot at `pos` (create-only: an existing key holds
/// the same pages, since the state at a position is fixed). Returns the
/// compressed size.
pub async fn put_snapshot(store: &Store, cell: &str, pos: Pos, image: &[u8]) -> Result<u64> {
    let mut body = Vec::with_capacity(image.len() / 3 + 16);
    body.extend_from_slice(MAGIC);
    body.extend_from_slice(&SNAPSHOT_VERSION.to_be_bytes());
    zstd::stream::copy_encode(image, &mut body, 3)?;
    let n = body.len() as u64;
    store.put_new(&snapshot_key(cell, pos), body).await?;
    Ok(n)
}

/// The database image of `cell` at `pos`; `None` if the snapshot is gone.
pub async fn get_snapshot(store: &Store, cell: &str, pos: Pos) -> Result<Option<Vec<u8>>> {
    let key = snapshot_key(cell, pos);
    let Some(b) = store.get(&key).await? else {
        return Ok(None);
    };
    if b.len() < 8 || &b[..6] != MAGIC {
        bail!("{key}: not a cdcell snapshot");
    }
    let v = u16::from_be_bytes([b[6], b[7]]);
    if v != SNAPSHOT_VERSION {
        bail!("{key}: snapshot format version {v} is not supported (this cdcell reads {SNAPSHOT_VERSION})");
    }
    Ok(Some(
        zstd::stream::decode_all(&b[8..]).with_context(|| format!("{key}: zstd"))?,
    ))
}

/// A decoder restored from `cell`'s snapshot at `pos`.
pub async fn load_decoder(store: &Store, cell: &str, pos: Pos) -> Result<Option<Decoder>> {
    match get_snapshot(store, cell, pos).await? {
        Some(img) => Ok(Some(Decoder::from_image(&img)?)),
        None => Ok(None),
    }
}

/// Deletes one snapshot key (a missing key is fine). Only ever the
/// previous checkpoint's key for the cell: never a listing or a prefix.
pub async fn delete_snapshot(store: &Store, cell: &str, pos: Pos) -> Result<()> {
    store.delete(&snapshot_key(cell, pos)).await
}
