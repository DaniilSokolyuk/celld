// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive the bucket client against a server outside the execution
// domain.
#![allow(clippy::disallowed_methods)]

//! A store that aborts one of two racing writes to a key with 409
//! `OperationAborted`. The abort names no winner.

use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use celld::bucket::{BlobAttributes, BlobConditions, Bucket, StaticCredentials};
use celld::ownership_store::{now_ms, BucketOwnership, LeaseCasError};
use celld_logic::{CasGuard, LeaseCasOutcome, NodeLeaseRecord};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const ABORTED: Answer = Answer(
    "409 Conflict",
    "<Error><Code>OperationAborted</Code><Message>A conflicting conditional operation is \
     currently in progress against this resource. Please try again.</Message></Error>",
);
const CONFLICT: Answer = Answer(
    "409 Conflict",
    "<Error><Code>ConditionalRequestConflict</Code></Error>",
);
const LOST: Answer = Answer(
    "412 Precondition Failed",
    "<Error><Code>PreconditionFailed</Code></Error>",
);
const FAILED: Answer = Answer("500 Internal Server Error", "");
const APPLIED: Answer = Answer("200 OK", "");
const HEAD_MISSING: Answer = Answer("404 Not Found", "");

#[derive(Clone, Copy)]
struct Answer(&'static str, &'static str);

/// The arrival time of each PUT.
type Puts = Arc<Mutex<Vec<u64>>>;

/// Answer the PUTs in order, and repeat the last answer. Every other request
/// finds no object.
async fn serve(mut stream: TcpStream, answers: &'static [Answer], puts: Puts) {
    let mut pending = Vec::new();
    loop {
        let end = loop {
            if let Some(at) = pending.windows(4).position(|part| part == b"\r\n\r\n") {
                break at + 4;
            }
            if stream.read_buf(&mut pending).await.unwrap_or(0) == 0 {
                return;
            }
        };
        let head = String::from_utf8_lossy(&pending[..end]).to_ascii_lowercase();
        let length: usize = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .map_or(0, |value| value.trim().parse().unwrap());
        while pending.len() < end + length {
            if stream.read_buf(&mut pending).await.unwrap_or(0) == 0 {
                return;
            }
        }
        pending.drain(..end + length);
        let Answer(status, body) = if head.starts_with("put ") {
            let mut puts = puts.lock().unwrap();
            puts.push(now_ms());
            answers[(puts.len() - 1).min(answers.len() - 1)]
        } else {
            HEAD_MISSING
        };
        let reply = format!(
            "HTTP/1.1 {status}\r\nETag: \"new\"\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        if stream.write_all(reply.as_bytes()).await.is_err() {
            return;
        }
    }
}

async fn store(answers: &'static [Answer]) -> (Bucket, Puts) {
    static DOMAIN: Once = Once::new();
    // The clock and the sleeps need the process domain. Nothing is spawned on
    // it, so it can outlive the runtime of the test that installed it.
    DOMAIN.call_once(|| celld::asyncrt::set_host_handle(tokio::runtime::Handle::current()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let puts = Puts::default();
    let seen = puts.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(serve(stream, answers, seen.clone()));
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
    (bucket, puts)
}

fn count(puts: &Puts) -> usize {
    puts.lock().unwrap().len()
}

#[tokio::test]
async fn an_aborted_conditional_write_is_repeated() {
    for token in [None, Some("\"old\"")] {
        let (bucket, puts) = store(&[ABORTED, ABORTED, APPLIED]).await;
        let written = bucket.put_cas("key", "body", token).await.unwrap();
        assert_eq!(written.as_deref(), Some("\"new\""));
        assert_eq!(count(&puts), 3);
    }
}

#[tokio::test]
async fn a_conditional_write_that_stays_aborted_is_not_a_lost_race() {
    let (bucket, puts) = store(&[ABORTED]).await;
    let written = bucket.put_cas("key", "body", Some("\"old\"")).await;
    assert!(written.is_err(), "reported as {written:?}");
    assert_eq!(count(&puts), 5, "one attempt and four retries");
}

#[tokio::test]
async fn a_repeated_write_with_an_unknown_outcome_stays_unknown() {
    // The 500 can follow a commit. Another attempt would then answer 412 and
    // hide it, so the client stops here.
    let (bucket, puts) = store(&[ABORTED, FAILED, LOST]).await;
    let written = bucket.put_cas("key", "body", Some("\"old\"")).await;
    assert!(written.is_err(), "reported as {written:?}");
    assert_eq!(count(&puts), 2);
}

#[tokio::test]
async fn a_lost_race_is_reported_at_once() {
    for answers in [&[LOST] as &'static [Answer], &[CONFLICT]] {
        let (bucket, puts) = store(answers).await;
        let written = bucket.put_cas("key", "body", Some("\"old\"")).await;
        assert_eq!(written.unwrap(), None);
        assert_eq!(count(&puts), 1);
    }
    let (bucket, puts) = store(&[ABORTED, LOST]).await;
    let written = bucket.put_cas("key", "body", Some("\"old\"")).await;
    assert_eq!(written.unwrap(), None, "the retry met the winner");
    assert_eq!(count(&puts), 2);
}

#[tokio::test]
async fn an_aborted_plain_write_is_repeated() {
    let (bucket, puts) = store(&[ABORTED, ABORTED, APPLIED]).await;
    bucket.put("wake/entries/key", "body").await.unwrap();
    assert_eq!(count(&puts), 3);

    let (bucket, puts) = store(&[ABORTED, APPLIED]).await;
    bucket
        .put_with_meta("key", "body", &[("sha256", "0")])
        .await
        .unwrap();
    assert_eq!(count(&puts), 2);

    let (bucket, puts) = store(&[ABORTED]).await;
    bucket.put("key", "body").await.unwrap_err();
    assert_eq!(count(&puts), 5);
}

#[tokio::test]
async fn an_aborted_blob_write_is_repeated() {
    let absent = BlobConditions {
        if_none_match: Some("*".to_string()),
        ..BlobConditions::default()
    };
    for conditions in [BlobConditions::default(), absent] {
        let attributes = BlobAttributes::default();
        let (bucket, puts) = store(&[ABORTED, APPLIED]).await;
        let written = bucket
            .put_blob("key", "body".into(), &attributes, &conditions)
            .await
            .unwrap();
        assert!(written.is_some(), "the precondition did hold");
        assert_eq!(count(&puts), 2);
    }
}

async fn renew(bucket: Bucket, expires_ms: u64) -> Result<LeaseCasOutcome, LeaseCasError> {
    let ownership = BucketOwnership::new(bucket.clone(), bucket, "node".into(), "key".into());
    let record = NodeLeaseRecord {
        node: "node".into(),
        addr: "node:8081".into(),
        expires_ms: now_ms() + 10_000,
        peer_protocol: 1,
        generation: "g".into(),
        log_state: None,
        etag: String::new(),
    };
    ownership
        .cas_node_lease(
            CasGuard::Match("\"old\"".into()),
            &record,
            Some(expires_ms),
            &Default::default(),
        )
        .await
}

#[tokio::test]
async fn an_aborted_lease_renewal_is_repeated() {
    let (bucket, puts) = store(&[ABORTED, APPLIED]).await;
    let renewed = renew(bucket, now_ms() + 5_000).await.unwrap();
    assert!(matches!(renewed, LeaseCasOutcome::Applied { .. }));
    assert_eq!(count(&puts), 2);
}

#[tokio::test]
async fn an_aborted_lease_renewal_is_not_repeated_past_the_expiry() {
    let (bucket, puts) = store(&[ABORTED]).await;
    // Warm the connection, so the first attempt starts well before the expiry.
    bucket.get("key").await.unwrap();
    let expires_ms = now_ms() + 100;
    let renewed = renew(bucket.clone(), expires_ms).await;
    assert!(
        matches!(renewed, Err(LeaseCasError::Ambiguous(_))),
        "reported as {renewed:?}"
    );
    tokio::time::sleep(Duration::from_millis(250)).await;
    let sent = puts.lock().unwrap().clone();
    // The full schedule takes 200 ms.
    assert!(sent.len() < 5, "the full retry budget ran");
    // A retry starts before the expiry; only its delivery can take longer.
    assert!(sent.iter().all(|at| *at < expires_ms + 20), "{sent:?}");

    // The lease has expired: no retry at all.
    puts.lock().unwrap().clear();
    renew(bucket, now_ms()).await.unwrap_err();
    assert_eq!(count(&puts), 1);
}
