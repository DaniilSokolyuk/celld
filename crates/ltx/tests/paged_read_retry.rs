// A black-box test, not node code, so the execution boundary's injected
// clock, filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! A request that reads a page of a paged database waits out a short break of the
//! bucket.

use std::io::{BufRead as _, BufReader, Write as _};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use celld_ltx::client::object_store::ObjectStoreConfig;
use celld_ltx::ltx::FileInfo;
use celld_ltx::{ObjectStoreClient, TXID};

/// A bucket that answers request number `n` with `answers(n)`: a status, or nothing at
/// all when it closes the connection.
fn bucket(answers: fn(usize) -> Option<u16>) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let count = Arc::new(AtomicUsize::new(0));
    let asked = count.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut request = BufReader::new(stream.unwrap());
            let mut line = String::new();
            while request.read_line(&mut line).is_ok_and(|read| read > 2) {
                line.clear();
            }
            if let Some(status) = answers(asked.fetch_add(1, Ordering::SeqCst)) {
                let head = "Content-Length: 4\r\nConnection: close";
                let _ = write!(
                    request.get_mut(),
                    "HTTP/1.1 {status} Status\r\n{head}\r\n\r\npage"
                );
            }
        }
    });
    (endpoint, count)
}

async fn read(answers: fn(usize) -> Option<u16>) -> (Result<Vec<u8>, String>, usize, Duration) {
    let (endpoint, count) = bucket(answers);
    let client = ObjectStoreClient::new(ObjectStoreConfig {
        bucket: "b".into(),
        path: "cells/c/ltx/e1".into(),
        region: "us-east-1".into(),
        endpoint,
        access_key_id: "id".into(),
        secret_access_key: "secret".into(),
        force_path_style: true,
        ..Default::default()
    });
    let reader = client.blocking_range_reader().await.unwrap();
    let info = FileInfo {
        min_txid: TXID(1),
        max_txid: TXID(1),
        size: 100,
        ..Default::default()
    };
    let started = Instant::now();
    let read = tokio::task::spawn_blocking(move || reader.read_range(&info, 0, 4));
    let read = read.await.unwrap().map_err(|error| error.to_string());
    (read, count.load(Ordering::SeqCst), started.elapsed())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_short_break_is_waited_out() {
    for answers in [
        (|n| if n < 4 { None } else { Some(206) }) as fn(usize) -> Option<u16>,
        |n| Some(if n < 4 { 503 } else { 206 }),
    ] {
        let (page, asked, took) = read(answers).await;
        assert_eq!(page.as_deref(), Ok(&b"page"[..]));
        assert_eq!(asked, 5);
        assert!(took < Duration::from_secs(2), "{took:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_break_ends_with_its_cause() {
    let (page, asked, took) = read(|_| Some(503)).await;
    let error = page.unwrap_err();
    assert!(error.contains("503"), "{error}");
    assert!(asked > 4, "{asked}");
    assert!(took < Duration::from_secs(4), "{took:?}");
}

/// An answer is no break: the object is not there, however often one asks.
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_is_not_asked_for_again() {
    let (page, asked, _) = read(|_| Some(404)).await;
    assert!(page.unwrap_err().contains("404"));
    assert_eq!(asked, 1);
}
