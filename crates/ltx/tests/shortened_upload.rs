// The files of the test are no files of a node.
#![allow(clippy::disallowed_methods)]

//! A file that becomes shorter while it goes up ends the upload with an error.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use celld_ltx::ltx::Header;
use celld_ltx::object_store::memory::InMemory;
use celld_ltx::{
    FileReplicaClient, HostFile, HostFileIo, LtxHost, ObjectStoreClient, ObjectStoreConfig,
    ReplicaClient, TXID,
};

/// Has 12 MiB at the first look and 6 MiB from then on.
struct Shortened {
    bytes: Vec<u8>,
    looks: usize,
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
        if self.looks == 2 {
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
        let header = Header {
            min_txid: TXID(1),
            max_txid: TXID(1),
            ..Default::default()
        };
        let mut bytes = header.marshal().to_vec();
        bytes.resize(12 << 20, 0);
        let file = HostFile::from_io(Shortened { bytes, looks: 0 });
        let upload = client.write_ltx_file_from_file(0, TXID(1), TXID(1), file, LtxHost::default());
        let ended = tokio::time::timeout(Duration::from_secs(5), upload).await;
        let error = ended.expect("the upload goes on without an end");
        let error = error.unwrap_err().to_string();
        assert!(error.contains("shorter"), "{error}");
        let written = client.ltx_files(0, TXID(0)).await.unwrap();
        assert!(written.is_empty(), "{written:?}");
    }
}
