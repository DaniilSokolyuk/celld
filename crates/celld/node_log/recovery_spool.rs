// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Rows of many cells on the disk, until each cell has enough of them for one
//! object.

use super::*;

type Segment = (u64, usize);

/// A scratch file without a name, so a process that ends leaves nothing.
pub(super) struct Spool {
    file: celld_ltx::HostFile,
    pub(super) length: u64,
    /// Where the rows of a cell epoch lie, in the order in which they came.
    cells: BTreeMap<(String, u64), Vec<Segment>>,
}

const WRITE_BYTES: usize = 1 << 20;

impl Spool {
    pub(super) fn new(file: celld_ltx::HostFile) -> Self {
        Self {
            file,
            length: 0,
            cells: BTreeMap::new(),
        }
    }

    pub(super) fn holds(&self, cell: &str, epoch: u64) -> bool {
        self.cells.contains_key(&(cell.to_string(), epoch))
    }

    /// Append rows, which are sorted by cell. After an error the spool still
    /// holds what it held before, and takes no more.
    pub(super) fn write(
        &mut self,
        rows: &BTreeMap<(String, u64, u64), Vec<u8>>,
    ) -> std::io::Result<()> {
        let mut segments: Vec<((String, u64), Segment)> = Vec::new();
        let mut at = self.length;
        let mut buffer = Vec::with_capacity(WRITE_BYTES);
        for ((cell, epoch, txid), bytes) in rows {
            let length = u32::try_from(bytes.len()).map_err(std::io::Error::other)?;
            buffer.extend_from_slice(&txid.to_le_bytes());
            buffer.extend_from_slice(&length.to_le_bytes());
            buffer.extend_from_slice(bytes);
            let size = 12 + bytes.len();
            match segments.last_mut() {
                Some(((last, at), segment)) if last == cell && at == epoch => segment.1 += size,
                _ => segments.push(((cell.clone(), *epoch), (at, size))),
            }
            at += size as u64;
            if buffer.len() >= WRITE_BYTES {
                self.file.write_all(&buffer)?;
                buffer.clear();
            }
        }
        self.file.write_all(&buffer)?;
        self.file.leave_cache()?;
        self.length = at;
        for (cell, segment) in segments {
            self.cells.entry(cell).or_default().push(segment);
        }
        Ok(())
    }

    pub(super) fn into_parts(self) -> (celld_ltx::HostFile, BTreeMap<(String, u64), Vec<Segment>>) {
        (self.file, self.cells)
    }
}

pub(super) fn read_segment(
    file: &mut celld_ltx::HostFile,
    (offset, length): Segment,
) -> anyhow::Result<Vec<(u64, Vec<u8>)>> {
    let bytes = file.read_exact_at(offset, length)?;
    let mut rest = bytes.as_slice();
    let mut rows = Vec::new();
    while !rest.is_empty() {
        let txid = take_u64(&mut rest, "spooled row txid")?;
        let length = take_u32(&mut rest, "spooled row length")? as usize;
        rows.push((txid, take(&mut rest, length, "spooled row")?.to_vec()));
    }
    Ok(rows)
}
