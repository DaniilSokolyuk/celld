// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `point::snapshot_at`: a point of the history as one snapshot, which another
//! chain can start with.

use celld_ltx::client::file::FileReplicaClient;
use celld_ltx::ltx::{self, checksum_page, Header, HEADER_FLAG_NO_CHECKSUM};
use celld_ltx::{point, replica, LtxHost, ReplicaClient, TXID};

const PAGE: usize = 512;
/// The bit that every LTX checksum has.
const FLAG: u64 = 1 << 63;

fn page(n: u32, value: u8) -> (u32, Vec<u8>) {
    (n, vec![value; PAGE])
}

async fn put(
    client: &FileReplicaClient,
    level: i32,
    min: u64,
    commit: u32,
    flags: u32,
    pages: &[(u32, Vec<u8>)],
) {
    let header = Header {
        version: ltx::VERSION,
        flags,
        page_size: PAGE as u32,
        commit,
        min_txid: TXID(min),
        max_txid: TXID(min),
        timestamp: 1,
        ..Header::default()
    };
    // A snapshot that celld makes of an open database has checksums; its
    // other files have none.
    let checksum = match flags {
        HEADER_FLAG_NO_CHECKSUM => 0,
        _ => pages.iter().fold(FLAG, |all, (n, data)| {
            FLAG | (all ^ checksum_page(*n, data))
        }),
    };
    let bytes = ltx::encode_file(&header, pages, checksum).unwrap();
    (client.write_ltx_file(level, TXID(min), TXID(min), &bytes))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_point_becomes_a_snapshot_of_a_later_transaction() {
    let root = tempfile::tempdir().unwrap();
    let client = FileReplicaClient::new(root.path().join("e1").to_str().unwrap());
    let none = HEADER_FLAG_NO_CHECKSUM;
    put(
        &client,
        replica::SNAPSHOT_LEVEL,
        1,
        3,
        0,
        &[page(1, 1), page(2, 1), page(3, 1)],
    )
    .await;
    put(&client, 0, 2, 4, none, &[page(2, 2), page(4, 2)]).await;
    // The database shrinks, then something else happens.
    put(&client, 0, 3, 2, none, &[page(1, 3)]).await;
    put(&client, 0, 4, 3, none, &[page(3, 4)]).await;

    for (txid, want) in [(2, vec![1, 2, 1, 2]), (3, vec![3, 2])] {
        let plan = replica::calc_restore_plan(&client, TXID(txid))
            .await
            .unwrap();
        let host = LtxHost::default();
        let mut file = point::snapshot_at(&client, &plan, TXID(9), 77, &host)
            .await
            .unwrap();
        let size = file.file.file_len().unwrap();
        assert_eq!(file.length, size);
        let bytes = file.file.read_exact_at(0, size as usize).unwrap();
        let header = Header::parse(&bytes).unwrap();
        assert_eq!(
            (header.min_txid, header.max_txid, header.timestamp),
            (TXID(1), TXID(9), 77)
        );
        let image = ltx::decode_database_image(&bytes).unwrap();
        let values: Vec<u8> = image.chunks(PAGE).map(|page| page[0]).collect();
        assert_eq!(
            (values, image.len()),
            (want.clone(), want.len() * PAGE),
            "at {txid}"
        );
    }
    // It never says that it ends before what is in it.
    let plan = replica::calc_restore_plan(&client, TXID(4)).await.unwrap();
    let early = point::snapshot_at(&client, &plan, TXID(3), 77, &LtxHost::default()).await;
    assert!(early.is_err());
}
