// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Read a retained bundle in ranges. A leader of before the bounded flush puts
//! its whole backlog into one bundle, and after an outage of the store that is
//! larger than the memory of a small node.

use super::*;
use crate::bucket::{BlobConditions, BlobRange, BlobRead};
use celld_ltx::bundle::BundleRow;

/// How much of the end of a bundle is read for its footer at first. It holds the
/// rows of thousands of transactions.
const FOOTER_BYTES: u64 = 256 << 10;
/// The length of the footer and the magic, behind the footer.
const TRAILER_BYTES: u64 = 8;

pub(super) struct Footer {
    pub(super) rows: Vec<BundleRow>,
    /// Where the rows end and the footer begins.
    pub(super) data_len: u64,
}

/// The bytes of one range, with the size of the whole object, or `None` when the
/// object is gone.
async fn read(
    bucket: &Bucket,
    key: &str,
    range: BlobRange,
) -> anyhow::Result<Option<(Vec<u8>, u64)>> {
    let always = BlobConditions::default();
    let BlobRead::Hit(mut blob) = bucket.get_blob(key, range, &always).await? else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    while let Some(chunk) = blob.body.next().await {
        bytes.extend_from_slice(&chunk.map_err(|error| anyhow!(error))?);
    }
    Ok(Some((bytes, blob.meta.size)))
}

/// `length` bytes from `offset`, or `None` when the bundle is gone.
pub(super) async fn read_range(
    bucket: &Bucket,
    key: &str,
    offset: u64,
    length: u64,
) -> anyhow::Result<Option<Vec<u8>>> {
    let range = BlobRange::Bounded { offset, length };
    let Some((bytes, _)) = read(bucket, key, range).await? else {
        return Ok(None);
    };
    anyhow::ensure!(bytes.len() as u64 == length, "bundle row range is short");
    Ok(Some(bytes))
}

/// The rows that a bundle names, or `None` when it is gone. The inner error is
/// the reason why the object names none: it is damaged.
pub(super) async fn read_footer(
    bucket: &Bucket,
    key: &str,
) -> anyhow::Result<Option<Result<Footer, String>>> {
    let Some((mut end, size)) = read(bucket, key, BlobRange::Suffix(FOOTER_BYTES)).await? else {
        return Ok(None);
    };
    let length = end
        .len()
        .checked_sub(TRAILER_BYTES as usize)
        .map(|at| u32::from_le_bytes(end[at..at + 4].try_into().unwrap()));
    let whole = u64::from(length.unwrap_or(0)) + TRAILER_BYTES;
    if whole > end.len() as u64 && whole <= size {
        let Some((longer, _)) = read(bucket, key, BlobRange::Suffix(whole)).await? else {
            return Ok(None);
        };
        end = longer;
    }
    Ok(Some(match celld_ltx::bundle::decode_rows(&end) {
        Ok(rows) => Ok(Footer {
            rows,
            data_len: size.saturating_sub(whole),
        }),
        Err(error) => Err(error.to_string()),
    }))
}

/// Split rows into ranges of the object, each of at most `max` bytes unless it is
/// one row. The rows of a cell stay in their order.
pub(super) fn ranges(mut rows: Vec<BundleRow>, max: u64) -> Vec<Vec<BundleRow>> {
    rows.sort_by_key(|row| row.offset);
    let mut ranges: Vec<Vec<BundleRow>> = Vec::new();
    for row in rows {
        let end = row.offset.saturating_add(row.len);
        if let Some(open) = ranges.last_mut() {
            let (first, last) = (&open[0], &open[open.len() - 1]);
            if last.offset + last.len == row.offset && end - first.offset <= max {
                open.push(row);
                continue;
            }
        }
        ranges.push(vec![row]);
    }
    ranges
}
