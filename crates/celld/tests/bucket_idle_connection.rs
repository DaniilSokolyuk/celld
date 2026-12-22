// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives the bucket client against a server outside the execution
// domain.
#![allow(clippy::disallowed_methods)]

//! A pooled bucket connection whose peer disappeared without closing it.

use std::time::Duration;

use celld::bucket::{Bucket, StaticCredentials};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const RESPONSE: &[u8] = b"HTTP/1.1 200 OK\r\n\
    ETag: \"1\"\r\n\
    Last-Modified: Thu, 01 Jan 2026 00:00:00 GMT\r\n\
    Content-Length: 2\r\n\r\nok";

/// Answer the first request, then keep the connection open and stay silent,
/// as an address that no longer exists does. Every request has an empty body.
async fn answer_once(mut stream: TcpStream) -> std::io::Result<()> {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        if stream.read_buf(&mut request).await? == 0 {
            return Ok(());
        }
    }
    stream.write_all(RESPONSE).await?;
    while stream.read_buf(&mut request).await? != 0 {}
    Ok(())
}

/// One request through each of the two HTTP clients of a bucket.
async fn read_and_cas(bucket: &Bucket) {
    let (read, cas) = tokio::join!(bucket.get("key"), bucket.put_cas("key", "", Some("\"1\"")));
    assert_eq!(read.unwrap().unwrap().0, "ok");
    assert_eq!(cas.unwrap().unwrap(), "\"1\"");
}

#[tokio::test]
async fn an_idle_connection_is_not_reused_after_its_peer_disappears() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(answer_once(stream));
        }
    });
    let credentials = StaticCredentials {
        access_key_id: "test".to_string(),
        secret_access_key: "test".to_string(),
        session_token: None,
    };
    let bucket = Bucket::open(
        "s3://bucket",
        Some(&endpoint),
        "us-east-1",
        Some(credentials),
        None,
    )
    .unwrap();

    read_and_cas(&bucket).await;
    // Longer than the pool's idle timeout of 3 s.
    tokio::time::sleep(Duration::from_secs(4)).await;
    // Shorter than the request timeout of 15 s, which a dead connection costs.
    tokio::time::timeout(Duration::from_secs(5), read_and_cas(&bucket))
        .await
        .expect("a request waited on a dead pooled connection");
}
