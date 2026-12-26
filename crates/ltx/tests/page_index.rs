//! The index at the end of a file, which a paged database reads instead of the pages.

use celld_ltx::ltx::{
    self, Header, HEADER_FLAG_NO_CHECKSUM, HEADER_SIZE, PAGE_HEADER_SIZE, TRAILER_SIZE, VERSION,
};
use celld_ltx::TXID;

fn read_uvarint(bytes: &mut &[u8]) -> u64 {
    let (mut value, mut shift) = (0, 0);
    loop {
        let byte = bytes[0];
        *bytes = &bytes[1..];
        value |= u64::from(byte & 0x7F) << shift;
        shift += 7;
        if byte < 0x80 {
            return value;
        }
    }
}

/// Each entry leads to its page, and the pages lie behind each other from the first to the
/// last, in both forms of a page. The numbers have gaps.
#[test]
fn the_index_has_the_place_of_each_page() {
    let numbers = (1..=8_000u32).map(|n| n * 2 + n / 100 * 5_000);
    let page = |number: u32| -> Vec<u8> {
        let kept = number as usize % 512;
        (0..512)
            .map(|at| {
                if at < kept {
                    (at * 31) as u8 ^ number as u8
                } else {
                    0
                }
            })
            .collect()
    };
    let pages: Vec<_> = numbers.map(|number| (number, page(number))).collect();
    let header = Header {
        version: VERSION,
        flags: HEADER_FLAG_NO_CHECKSUM,
        page_size: 512,
        commit: pages.last().unwrap().0,
        min_txid: TXID(2),
        max_txid: TXID(2),
        timestamp: 1,
        ..Header::default()
    };
    for encode in [ltx::encode_file, ltx::encode_file_v0_5_2] {
        let file = encode(&header, &pages, 0).unwrap();
        let (rest, _trailer) = file.split_at(file.len() - TRAILER_SIZE);
        let (rest, size) = rest.split_at(rest.len() - 8);
        let size = u64::from_be_bytes(size.try_into().unwrap()) as usize;
        let (frames, mut index) = rest.split_at(rest.len() - size);

        let mut at = HEADER_SIZE;
        for (number, _) in &pages {
            assert_eq!(read_uvarint(&mut index), u64::from(*number));
            assert_eq!(read_uvarint(&mut index), at as u64, "page {number}");
            assert_eq!(frames[at..at + 4], number.to_be_bytes());
            at += read_uvarint(&mut index) as usize;
        }
        assert_eq!(index, [0]);
        assert_eq!(at + PAGE_HEADER_SIZE, frames.len());
        assert_eq!(ltx::decode_file_pages(&file).unwrap(), pages);
    }
}
