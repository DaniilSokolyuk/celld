//! A streaming port of `superfly/ltx` v0.5.2 `Compactor`.
//!
//! The compactor keeps one decompressed page per input. It does not build a
//! database-sized page map. Inputs must be ordered by transaction range.

use crate::codec::{Decoder, Encoder};
use crate::error::{Error, Result};
use crate::ltx::{Header, PageHeader, Trailer, VERSION};
use crate::TXID;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicU32, Ordering};

/// The current progress of a compaction.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CompactorStatus {
    /// The last page number processed by the merge.
    pub page_number: u32,
    /// The final input's commit page count.
    pub total: u32,
}

impl CompactorStatus {
    pub fn is_zero(self) -> bool {
        self.page_number == 0 && self.total == 0
    }

    pub fn fraction(self) -> f64 {
        if self.total == 0 {
            0.0
        } else {
            f64::from(self.page_number) / f64::from(self.total)
        }
    }
}

/// Merges ordered LTX inputs into one byte-compatible LTX output.
pub struct Compactor<W, R> {
    encoder: Encoder<W>,
    inputs: Vec<CompactorInput<R>>,
    page_number: AtomicU32,
    total: AtomicU32,

    /// Flags to set on the compacted LTX header.
    pub header_flags: u32,
    /// Allows gaps in the ordered input transaction ranges.
    pub allow_non_contiguous_txids: bool,
    /// The last transaction and the time of the output, when they are not
    /// those of the last input.
    last: Option<(TXID, i64)>,
    /// The epoch that the output continues, 0 for the one that its first input
    /// names ([`crate::client::epochs`]).
    pub(crate) source: u64,
}

impl<W: Write, R: Read> Compactor<W, R> {
    pub fn new(writer: W, readers: Vec<R>) -> Self {
        Self {
            encoder: Encoder::new_block(writer),
            inputs: readers
                .into_iter()
                .map(|reader| CompactorInput {
                    decoder: Decoder::new(reader),
                    page: None,
                    data: Vec::new(),
                })
                .collect(),
            page_number: AtomicU32::new(0),
            total: AtomicU32::new(0),
            header_flags: 0,
            allow_non_contiguous_txids: false,
            last: None,
            source: 0,
        }
    }

    pub fn header(&self) -> Header {
        self.encoder.header
    }

    pub fn trailer(&self) -> Trailer {
        self.encoder.trailer
    }

    pub fn status(&self) -> CompactorStatus {
        CompactorStatus {
            page_number: self.page_number.load(Ordering::Relaxed),
            total: self.total.load(Ordering::Relaxed),
        }
    }

    pub fn writer(&self) -> &W {
        &self.encoder.writer
    }

    pub fn writer_mut(&mut self) -> &mut W {
        &mut self.encoder.writer
    }

    pub fn into_writer(self) -> W {
        self.encoder.writer
    }

    pub fn compact(&mut self) -> Result<()> {
        self.compact_inner(None)
    }

    /// A drained source can include transactions already in the destination.
    /// Repeating its pages is safe, but repeating its transaction range would
    /// break destination continuity. Validate every source key before changing
    /// the output range; a rebased checksum cannot be inferred from the input.
    pub(crate) fn compact_from(&mut self, min: TXID, ranges: &[(TXID, TXID)]) -> Result<()> {
        self.compact_inner(Some((min, ranges)))
    }

    /// Merges the inputs into an output that ends with `max` at `timestamp`:
    /// the same database, written by a later transaction. The output has no
    /// checksums, whatever the inputs have.
    pub(crate) fn compact_as(&mut self, max: TXID, timestamp: i64) -> Result<()> {
        if self.header_flags & crate::ltx::HEADER_FLAG_NO_CHECKSUM == 0 {
            return Err(Error::LTXCorrupted);
        }
        self.last = Some((max, timestamp));
        self.compact_inner(None)
    }

    fn compact_inner(&mut self, range: Option<(TXID, &[(TXID, TXID)])>) -> Result<()> {
        if self.inputs.is_empty() {
            return Err(Error::LTXCorrupted);
        }

        for input in &mut self.inputs {
            input.decoder.decode_header()?;
        }

        if let Some((min, ranges)) = range {
            let first = self.inputs[0].decoder.header;
            if ranges.len() != self.inputs.len()
                || min < first.min_txid
                || min > first.max_txid
                || (min != first.min_txid
                    && self.header_flags & crate::ltx::HEADER_FLAG_NO_CHECKSUM == 0)
                || self.inputs.iter().zip(ranges).any(|(input, expected)| {
                    let header = input.decoder.header;
                    (header.min_txid, header.max_txid) != *expected
                })
            {
                return Err(Error::LTXCorrupted);
            }
        }

        for index in 1..self.inputs.len() {
            let previous = self.inputs[index - 1].decoder.header;
            let current = self.inputs[index].decoder.header;
            if previous.page_size != current.page_size {
                return Err(Error::LTXCorrupted);
            }
            if !self.allow_non_contiguous_txids
                && !is_contiguous(previous.max_txid, current.min_txid, current.max_txid)
            {
                return Err(Error::LTXCorrupted);
            }
        }

        let first = self.inputs[0].decoder.header;
        let last = self.inputs[self.inputs.len() - 1].decoder.header;
        let (max_txid, timestamp) = self.last.unwrap_or((last.max_txid, last.timestamp));
        if max_txid < last.max_txid {
            return Err(Error::LTXCorrupted);
        }
        let min_txid = range.map_or(first.min_txid, |(min, _)| min);
        // An output that begins with a marker is one, or nothing tells a restore which
        // epoch it goes on from.
        let node_id = match self.source {
            0 if min_txid == first.min_txid => first.node_id,
            source => source,
        };
        self.encoder.encode_header(Header {
            version: VERSION,
            flags: self.header_flags,
            page_size: first.page_size,
            commit: last.commit,
            min_txid,
            max_txid,
            timestamp,
            pre_apply_checksum: first.pre_apply_checksum,
            node_id,
            ..Header::default()
        })?;
        self.total.store(last.commit, Ordering::Relaxed);

        for input in &mut self.inputs {
            input.data.resize(first.page_size as usize, 0);
        }

        loop {
            let Some(page_number) = self.fill_page_buffers()? else {
                break;
            };
            self.write_page_buffer(page_number)?;
            self.page_number.store(page_number, Ordering::Relaxed);
        }

        for input in &mut self.inputs {
            input.decoder.close()?;
        }

        // A snapshot of an open database has a checksum even where the rest of
        // the history has none.
        let post_apply_checksum = match self.last {
            Some(_) => 0,
            None => {
                self.inputs[self.inputs.len() - 1]
                    .decoder
                    .trailer
                    .post_apply_checksum
            }
        };
        self.encoder.close(post_apply_checksum)
    }

    fn fill_page_buffers(&mut self) -> Result<Option<u32>> {
        let mut minimum = None;
        for input in &mut self.inputs {
            if input.page.is_none() {
                input.page = input.decoder.decode_page(&mut input.data)?;
            }
            if let Some(page) = input.page {
                minimum = Some(minimum.map_or(page.pgno, |value: u32| value.min(page.pgno)));
            }
        }
        Ok(minimum)
    }

    fn write_page_buffer(&mut self, page_number: u32) -> Result<()> {
        let commit = self.encoder.header.commit;
        let mut written = false;
        for input in self.inputs.iter_mut().rev() {
            let Some(page) = input.page else {
                continue;
            };
            if page.pgno != page_number {
                continue;
            }
            input.page = None;
            if written || page_number > commit {
                continue;
            }
            written = true;
            self.encoder.encode_page(page, &input.data)?;
        }
        Ok(())
    }
}

fn is_contiguous(previous_max: TXID, min: TXID, max: TXID) -> bool {
    min.0 <= previous_max.0.wrapping_add(1) && max > previous_max
}

struct CompactorInput<R> {
    decoder: Decoder<R>,
    page: Option<PageHeader>,
    data: Vec<u8>,
}
