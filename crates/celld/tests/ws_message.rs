// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test needs a runtime of its own, outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! The reader of celld takes the same messages as the one of fastwebsockets, and
//! refuses the same bytes.

use std::cell::RefCell;

use celld::js::{ws_queue, WsIn};
use celld::ws_message::{WsMessageReader, WsRead};
use fastwebsockets::{after_handshake_split, FragmentCollectorRead, Frame, OpCode, Role};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

/// What a reader made of the bytes: its messages, its answers, and the end.
type Heard = (Vec<(u8, Vec<u8>)>, Vec<(u8, Vec<u8>)>, &'static str);

fn sent(frame: Frame<'_>) -> (u8, Vec<u8>) {
    (frame.opcode as u8, frame.payload.to_vec())
}

async fn library(bytes: &[u8], auto_close: bool) -> Heard {
    let (mut reader, _) = after_handshake_split(bytes, tokio::io::sink(), Role::Server);
    reader.set_auto_close(auto_close);
    let mut reader = FragmentCollectorRead::new(reader);
    let (mut messages, answers) = (Vec::new(), RefCell::new(Vec::new()));
    let mut answer = |frame: Frame<'_>| {
        answers.borrow_mut().push(sent(frame));
        std::future::ready(Ok::<_, fastwebsockets::WebSocketError>(()))
    };
    let end = loop {
        match reader.read_frame(&mut answer).await {
            Ok(frame) if frame.opcode == OpCode::Pong => {}
            Ok(frame) if frame.opcode == OpCode::Close => {
                messages.push(sent(frame));
                break "close";
            }
            Ok(frame) => messages.push(sent(frame)),
            Err(_) => break "error",
        }
    };
    (messages, answers.into_inner(), end)
}

async fn ours(bytes: &[u8], auto_close: bool) -> Heard {
    let (_sender, receiver) = ws_queue(1, "");
    let mut reader = WsMessageReader::new(bytes, receiver.account().clone(), move || auto_close);
    let (mut messages, answers) = (Vec::new(), RefCell::new(Vec::new()));
    let end = loop {
        let answer = |frame: Frame<'static>| {
            answers.borrow_mut().push(sent(frame));
            std::future::ready(Ok(()))
        };
        match reader.read(answer).await {
            Ok(WsRead::Message(WsIn::Text(text))) => messages.push((1, text.into_bytes())),
            Ok(WsRead::Message(WsIn::Binary(data))) => messages.push((2, data)),
            Ok(WsRead::Close(payload)) => {
                messages.push((8, payload));
                break "close";
            }
            Err(_) => break "error",
        }
    };
    (messages, answers.into_inner(), end)
}

fn frame(random: &mut StdRng, bytes: &mut Vec<u8>, last: bool, opcode: u8, payload: &[u8]) {
    bytes.push(if last { 0x80 } else { 0 } | opcode);
    let mask = if random.gen_bool(0.9) { 0x80 } else { 0 };
    // Mostly the shortest form of the length, and sometimes a longer one.
    match payload.len() {
        length @ 0..=125 if random.gen_bool(0.9) => bytes.push(mask | length as u8),
        length @ 0..=65_535 if random.gen_bool(0.9) => {
            bytes.push(mask | 126);
            bytes.extend((length as u16).to_be_bytes());
        }
        length => {
            bytes.push(mask | 127);
            bytes.extend((length as u64).to_be_bytes());
        }
    }
    if mask == 0 {
        bytes.extend(payload);
    } else {
        let key: [u8; 4] = random.gen();
        bytes.extend(key);
        bytes.extend(payload.iter().zip(key.iter().cycle()).map(|(a, b)| a ^ b));
    }
}

fn stream(random: &mut StdRng) -> Vec<u8> {
    let mut bytes = Vec::new();
    for _ in 0..random.gen_range(1..6) {
        let size = *[0, 1, 5, 125, 126, 300, 9_000, 70_000]
            .get(random.gen_range(0..8))
            .unwrap();
        let text = random.gen_bool(0.6);
        let mut payload: Vec<u8> = if text {
            "aй😀b".bytes().cycle().take(size).collect()
        } else {
            (0..size).map(|_| random.gen()).collect()
        };
        while std::str::from_utf8(&payload).is_err() && text {
            payload.pop();
        }
        // Not UTF-8 in the middle. The library misses a character that a
        // fragmented message leaves open at its end.
        if text && size > 5 && random.gen_bool(0.05) {
            payload[2] = 0xff;
        }
        // Whole, or cut anywhere, also inside a character.
        let mut opcode = if text { 1 } else { 2 };
        while random.gen_bool(0.4) {
            let cut = random.gen_range(0..=payload.len());
            let rest = payload.split_off(cut);
            frame(random, &mut bytes, false, opcode, &payload);
            payload = rest;
            opcode = 0;
            if random.gen_bool(0.3) {
                let control = if random.gen_bool(0.5) { 9 } else { 10 };
                let whole = random.gen_bool(0.97);
                frame(random, &mut bytes, whole, control, b"are you there");
            }
        }
        // A new message inside a message. The library takes it when it has
        // fragments of its own, which RFC 6455 (5.4) forbids.
        if opcode == 0 && random.gen_bool(0.05) {
            opcode = 1;
        }
        frame(random, &mut bytes, true, opcode, &payload);
    }
    let codes = [
        1000u16, 1001, 1005, 1011, 1015, 1016, 2999, 3000, 4999, 5000, 0,
    ];
    let mut close = codes[random.gen_range(0..codes.len())]
        .to_be_bytes()
        .to_vec();
    close.extend("прощай".as_bytes());
    close.truncate(*[0, 1, 2, 5, 14].get(random.gen_range(0..5)).unwrap());
    frame(random, &mut bytes, true, 8, &close);
    // Some streams end early, and some have a wrong header.
    if random.gen_bool(0.1) {
        bytes.truncate(random.gen_range(0..bytes.len()));
    }
    if random.gen_bool(0.1) && !bytes.is_empty() {
        // Not a control frame, whose length the library does not check, nor a
        // new begin inside a message, which it takes.
        bytes[0] = (bytes[0] & 0x80) | (random.gen::<u8>() & 0x77);
    }
    bytes
}

#[tokio::test]
async fn it_reads_what_the_library_reads() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let (mut closed, mut refused, mut messages) = (0, 0, 0);
    for seed in 0..5_000 {
        let mut random = StdRng::seed_from_u64(seed);
        let bytes = stream(&mut random);
        let auto_close = random.gen_bool(0.5);
        let expected = library(&bytes, auto_close).await;
        let heard = ours(&bytes, auto_close).await;
        let short = |(messages, answers, end): &Heard| {
            let size = |(opcode, data): &(u8, Vec<u8>)| (*opcode, data.len());
            let sizes = |all: &[_]| all.iter().map(size).collect::<Vec<_>>();
            format!("{:?} {:?} {end}", sizes(messages), sizes(answers))
        };
        // The library sees wrong text a fragment earlier, before a ping in between.
        let failed = heard.2 == "error" && heard.0 == expected.0 && heard.2 == expected.2;
        if heard != expected && !failed {
            panic!("seed {seed}:\n{}\n{}", short(&heard), short(&expected));
        }
        messages += heard.0.len();
        *(if heard.2 == "close" {
            &mut closed
        } else {
            &mut refused
        }) += 1;
    }
    // The streams are of both kinds.
    assert!(
        closed > 1_000 && refused > 1_000,
        "{closed} {refused} {messages}"
    );
}
