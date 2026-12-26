// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test needs a runtime of its own, outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! Who goes first when the sockets of a node hold too much: the one that waits
//! for its peer. A socket whose data waits for this node is not to blame, however
//! long that takes.

use std::sync::Arc;
use std::time::Duration;

use celld::js::{ws_queue, ws_register, WsLimit, WsOut, WsReceiver};
use celld::ws_memory::Peer;
use celld::ws_message::{WsMessageReader, WsRead};
use fastwebsockets::Frame;
use tokio::io::{AsyncWriteExt, DuplexStream};

const MIB: usize = 1 << 20;

fn socket(id: u64) -> WsReceiver {
    let (sender, receiver) = ws_queue(id, "");
    ws_register(id, sender);
    receiver
}

fn send(id: u64, bytes: usize) {
    celld::js::ws_emit_batch(vec![(id, WsOut::Binary(vec![0; bytes]))]);
}

/// A final binary frame that says 1 MiB and has `bytes` of it.
fn message(bytes: usize) -> Vec<u8> {
    let mut frame = vec![0x82, 127];
    frame.extend((MIB as u64).to_be_bytes());
    frame.resize(frame.len() + bytes, 0);
    frame
}

fn reader(receiver: &WsReceiver, bytes: usize) -> (WsMessageReader<DuplexStream>, DuplexStream) {
    let (stream, mut peer) = tokio::io::duplex(2 * MIB);
    let frame = message(bytes);
    let written = futures_util::FutureExt::now_or_never(peer.write_all(&frame));
    written.expect("the pipe has room").unwrap();
    let account = receiver.account().clone();
    (WsMessageReader::new(stream, account, || false), peer)
}

fn no_answer(_: Frame<'static>) -> std::future::Ready<Result<(), fastwebsockets::WebSocketError>> {
    std::future::ready(Ok(()))
}

#[test]
fn only_a_socket_that_waits_for_its_peer_is_stalled() {
    // A quarter of it is for the sockets: 8 MiB.
    std::env::set_var("CELLD_MAX_RSS_MB", "32");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime.block_on(async {
        // The message is complete, and the cell does not take it yet.
        let complete = socket(1);
        let (mut reading, _peer) = reader(&complete, MIB);
        let read = reading.read(no_answer).await;
        assert!(matches!(read, Ok(WsRead::Message(_))));

        // Nobody took these frames to write them, and nobody writes this one.
        let queued = socket(2);
        send(2, MIB);
        let mut taken = socket(3);
        send(3, MIB);
        assert!(matches!(taken.recv().await, Some(WsOut::Binary(_))));

        // This peer took a part of its frame, and this one sent a part.
        let mut unread = socket(4);
        send(4, MIB / 4);
        let (stream, _far) = tokio::io::duplex(1024);
        let mut stream = Peer::new(stream, unread.account().clone());
        let unread_account = unread.account().clone();
        let writing = tokio::spawn(async move {
            let Some(WsOut::Binary(data)) = unread.recv().await else {
                panic!("the frame is there");
            };
            let _ = stream.write_all(&data).await;
        });
        let partial = socket(5);
        let partial_account = partial.account().clone();
        let (mut begun, _peer) = reader(&partial, MIB / 4);
        let beginning = tokio::spawn(async move {
            let _partial = partial;
            let _ = begun.read(no_answer).await;
        });

        tokio::time::sleep(Duration::from_millis(10_500)).await;

        // The largest socket of all came just now.
        let large = socket(6);
        let limits = || {
            let accounts = [
                complete.account(),
                queued.account(),
                taken.account(),
                &unread_account,
                &partial_account,
                large.account(),
            ];
            accounts.map(|account: &Arc<_>| account.limit())
        };
        let none = [None; 6];
        assert_eq!(limits(), none);
        let node = Some(WsLimit::Node);
        // A little at a time, until one has to go, and then another.
        let mut order = Vec::new();
        for _ in 0..200 {
            let before = limits();
            send(6, 100_000);
            let after = limits();
            order.extend((0..6).filter(|i| before[*i] != after[*i]).map(|i| i + 1));
            if after[5] == node {
                break;
            }
        }
        order[..2].sort();
        assert_eq!(order, [4, 5, 6], "the stalled ones, and then the largest");
        assert_eq!(limits()[..3], none[..3]);
        writing.abort();
        beginning.abort();
    });
}
