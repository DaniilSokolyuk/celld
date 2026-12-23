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
/// One piece of the footer of a large bundle.
pub(super) const FOOTER_PIECE_BYTES: u64 = 1 << 20;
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

/// The footer of a large bundle, a piece at a time. A backlog of 300 MB in rows
/// of 500 bytes has 600,000 of them: 59 MiB of footer, and 78 MiB of rows.
pub(super) struct FooterReader {
    key: String,
    /// The end of the rows, where the footer begins.
    pub(super) data_len: u64,
    at: u64,
    end: u64,
    rest: Vec<u8>,
}

impl FooterReader {
    /// `None` when the bundle is gone. The inner error is the reason why it is
    /// damaged.
    pub(super) async fn open(
        bucket: &Bucket,
        key: &str,
    ) -> anyhow::Result<Option<Result<Self, String>>> {
        let Some((trailer, size)) = read(bucket, key, BlobRange::Suffix(TRAILER_BYTES)).await?
        else {
            return Ok(None);
        };
        let end = size.saturating_sub(TRAILER_BYTES);
        let footer = match trailer.split_first_chunk::<4>() {
            Some((length, b"CLB1")) => u64::from(u32::from_le_bytes(*length)),
            _ => return Ok(Some(Err("bundle: bad magic".into()))),
        };
        let Some(data_len) = end.checked_sub(footer) else {
            return Ok(Some(Err("bundle: footer overruns the object".into())));
        };
        Ok(Some(Ok(Self {
            key: key.into(),
            data_len,
            at: data_len,
            end,
            rest: Vec::new(),
        })))
    }

    /// The next rows, or `None` after the last one.
    pub(super) async fn next(
        &mut self,
        bucket: &Bucket,
        piece_bytes: u64,
    ) -> anyhow::Result<Option<Vec<BundleRow>>> {
        let mut rows = Vec::new();
        while rows.is_empty() {
            if self.at == self.end {
                let whole = self.rest.is_empty();
                anyhow::ensure!(whole, "bundle {}: truncated row", self.key);
                return Ok(None);
            }
            let length = piece_bytes.min(self.end - self.at);
            let piece = read_range(bucket, &self.key, self.at, length).await?;
            let piece = piece.ok_or_else(|| anyhow!("bundle {} disappeared", self.key))?;
            self.at += length;
            self.rest.extend_from_slice(&piece);
            let mut footer = self.rest.as_slice();
            while let Some(row) = celld_ltx::bundle::next_row(&mut footer)? {
                rows.push(row);
            }
            self.rest = footer.to_vec();
        }
        Ok(Some(rows))
    }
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
