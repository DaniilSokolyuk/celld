// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Rows of many cells on the disk, until each cell has enough of them for one
//! object.

use super::scratch::{Scratch, Segment};
use super::*;

pub(super) type Rows = BTreeMap<(String, u64, u64), Vec<u8>>;

pub(super) struct Spool {
    scratch: Scratch,
    /// Where the rows of a cell epoch lie, in the order in which they came.
    cells: BTreeMap<(String, u64), Vec<Segment>>,
}

/// What stands before the bytes of a row: its transaction and its length.
const ROW_HEADER_BYTES: usize = 12;

impl Spool {
    pub(super) fn open(manager: &NodeLogManager) -> std::io::Result<Self> {
        Ok(Self {
            scratch: Scratch::open(manager)?,
            cells: BTreeMap::new(),
        })
    }

    pub(super) fn length(&self) -> u64 {
        self.scratch.length
    }

    pub(super) fn holds(&self, cell: &str, epoch: u64) -> bool {
        self.cells.contains_key(&(cell.to_string(), epoch))
    }

    /// Append rows, one segment for each cell. After an error the spool still
    /// holds what it held before.
    pub(super) async fn write(&mut self, rows: Arc<Rows>) -> std::io::Result<()> {
        let size = |bytes: &Vec<u8>| (ROW_HEADER_BYTES + bytes.len()) as u64;
        let size = rows.values().map(size).sum();
        let mut cells: Vec<(String, u64)> = Vec::new();
        for (cell, epoch, _) in rows.keys() {
            if cells
                .last()
                .is_none_or(|last| last.0 != *cell || last.1 != *epoch)
            {
                cells.push((cell.clone(), *epoch));
            }
        }
        let write = move |writer: &mut scratch::Writer| {
            let mut last: Option<(&str, u64)> = None;
            for ((cell, epoch, txid), bytes) in rows.iter() {
                if last.is_some_and(|last| last != (cell.as_str(), *epoch)) {
                    writer.end();
                }
                last = Some((cell, *epoch));
                let length = u32::try_from(bytes.len()).map_err(std::io::Error::other)?;
                writer.put(&txid.to_le_bytes())?;
                writer.put(&length.to_le_bytes())?;
                writer.put(bytes)?;
            }
            writer.end();
            Ok(())
        };
        let segments = self.scratch.append(size, 0, write).await?;
        for (cell, segment) in cells.into_iter().zip(segments) {
            self.cells.entry(cell).or_default().push(segment);
        }
        Ok(())
    }

    pub(super) fn into_parts(self) -> (Scratch, BTreeMap<(String, u64), Vec<Segment>>) {
        (self.scratch, self.cells)
    }
}

pub(super) async fn read_segment(
    scratch: &mut Scratch,
    segment: Segment,
) -> anyhow::Result<Vec<(u64, Vec<u8>)>> {
    let bytes = scratch.read(segment).await?;
    let mut rest = bytes.as_slice();
    let mut rows = Vec::new();
    while !rest.is_empty() {
        let txid = take_u64(&mut rest, "spooled row txid")?;
        let length = take_u32(&mut rest, "spooled row length")? as usize;
        rows.push((txid, take(&mut rest, length, "spooled row")?.to_vec()));
    }
    Ok(rows)
}
