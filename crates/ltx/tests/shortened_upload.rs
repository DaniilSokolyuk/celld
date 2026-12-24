// The files of the test are no files of a node.
#![allow(clippy::disallowed_methods)]

//! A file that is not as long as its writer made it ends its upload with an error, and
//! no object is there: it lost its end before the first read, or while it went up.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use celld_ltx::ltx::{self, Header};
use celld_ltx::object_store::memory::InMemory;
use celld_ltx::{
    FileReplicaClient, HostFile, HostFileIo, LtxHost, ObjectStoreClient, ObjectStoreConfig,
    ReplicaClient, UploadFile, TXID,
};

/// Has 6 MiB of 12 from one of the looks on.
struct Shortened {
    bytes: Vec<u8>,
    looks: usize,
    from: usize,
}

impl HostFileIo for Shortened {
    fn write_all(&mut self, _: &[u8]) -> io::Result<()> {
        unreachable!()
    }
    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        Ok(self.bytes[offset as usize..][..len].to_vec())
    }
    fn sync_all(&mut self) -> io::Result<()> {
        unreachable!()
    }
    fn file_len(&mut self) -> io::Result<u64> {
        self.looks += 1;
        if self.looks == self.from {
            self.bytes.truncate(6 << 20);
        }
        Ok(self.bytes.len() as u64)
    }
}

#[tokio::test]
async fn a_file_that_becomes_shorter_ends_its_upload() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(InMemory::new());
    let clients: [Box<dyn ReplicaClient>; 2] = [
        Box::new(ObjectStoreClient::with_store(
            ObjectStoreConfig::default(),
            store,
        )),
        Box::new(FileReplicaClient::new(directory.path().to_str().unwrap())),
    ];
    for client in clients {
        for from in [1, 2, 3] {
            let header = Header {
                min_txid: TXID(1),
                max_txid: TXID(1),
                ..Default::default()
            };
            let mut bytes = header.marshal().to_vec();
            bytes.resize(12 << 20, 0);
            let length = bytes.len() as u64;
            let looks = 0;
            let file = HostFile::from_io(Shortened { bytes, looks, from });
            let file = UploadFile { file, length };
            let upload =
                client.write_ltx_file_from_file(0, TXID(1), TXID(1), file, LtxHost::default());
            let ended = tokio::time::timeout(Duration::from_secs(5), upload).await;
            let error = ended.expect("the upload goes on without an end");
            let error = error.unwrap_err().to_string();
            assert!(error.contains("6291456 bytes, and 12582912"), "{error}");
            let written = client.ltx_files(0, TXID(0)).await.unwrap();
            assert!(written.is_empty(), "{written:?}");
        }
    }
}

/// What a file lost is found at its end, wherever the cut is, and also when the disk
/// gives zeros for it.
#[test]
fn a_file_without_its_end_is_found() {
    let header = |commit| Header {
        version: ltx::VERSION,
        flags: ltx::HEADER_FLAG_NO_CHECKSUM,
        page_size: 512,
        commit,
        min_txid: TXID(2),
        max_txid: TXID(2),
        ..Default::default()
    };
    for count in [0, 1, 40] {
        // One page in two is made of zeros, as the header of an empty page is.
        let page = |n: u32| {
            (
                n,
                (0..512).map(|i| ((i * n) % 251 * (n % 2)) as u8).collect(),
            )
        };
        let pages: Vec<(u32, Vec<u8>)> = (1..=count).map(page).collect();
        let whole = ltx::encode_file(&header(count.max(1)), &pages, 0).unwrap();
        let check = |bytes: &[u8]| {
            ltx::check_end(bytes.len() as u64, |offset, len| {
                Ok(bytes[offset as usize..][..len].to_vec())
            })
        };
        check(&whole).unwrap();
        for cut in 0..whole.len() {
            assert!(check(&whole[..cut]).is_err(), "{count} pages, {cut} bytes");
            let mut zeros = whole[..cut].to_vec();
            zeros.resize(whole.len(), 0);
            // Behind the index is only the trailer, which the decoder checks.
            assert!(check(&zeros).is_err() || cut + 17 >= whole.len() || zeros == whole);
        }
    }
}
