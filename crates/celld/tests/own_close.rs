// The test drives a real `celld dev` process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! What an object hears of the end of a socket that hibernates. As in workerd, its own close
//! ends with the answer of the peer, and a lost connection is a close with 1006 and no error.

use std::time::Duration;

use celld::ws_client;
use fastwebsockets::{Frame, OpCode, Payload, WebSocket};
use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"closes", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
export class Room {
  constructor(ctx) { this.ctx = ctx; }
  async note(line) {
    const heard = (await this.ctx.storage.get("heard")) ?? [];
    await this.ctx.storage.put("heard", [...heard, line]);
  }
  async fetch(request) {
    if (request.url.endsWith("/heard"))
      return Response.json((await this.ctx.storage.get("heard")) ?? []);
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: client });
  }
  async webSocketMessage(ws, message) {
    if (message === "close") ws.close(4002, "mine");
    else await this.note(`message ${message}`);
  }
  async webSocketClose(ws, code, reason, clean) {
    await this.note(`close ${code} <${reason}> ${clean}`);
    // Many applications answer so. The peer must not get a second close.
    ws.close(4005, "answer");
  }
  webSocketError(ws, error) { return this.note(`error ${error.message}`); }
}
export default {
  async fetch(request, env) {
    const room = env.ROOM.getByName(new URL(request.url).pathname.split("/")[1]);
    if (!request.url.endsWith("/worker")) return room.fetch(request);
    const { webSocket } = await room.fetch(request.url, { headers: { Upgrade: "websocket" } });
    const closed = new Promise((done) => webSocket.addEventListener("close", done));
    webSocket.accept();
    webSocket.send("close");
    const { code, reason, wasClean } = await closed;
    return Response.json([code, reason, wasClean]);
  },
};"#;

type Client = WebSocket<TokioIo<Upgraded>>;

/// A client that answers no close by itself.
async fn connect(dev: &Dev, room: &str) -> Client {
    let url = format!("ws://127.0.0.1:{}/{room}", dev.port);
    let open = ws_client::connect(&url, Default::default()).await;
    let mut socket = open
        .unwrap_or_else(|error| panic!("{room}: {error}"))
        .socket;
    socket.set_auto_close(false);
    socket
}

/// Let the object close, and take its close.
async fn closed_by_the_object(dev: &Dev, room: &str) -> Client {
    let mut client = connect(dev, room).await;
    let ask = Frame::text(Payload::Borrowed(b"close"));
    client.write_frame(ask).await.unwrap();
    let frame = client.read_frame().await.unwrap();
    assert_eq!(frame.opcode, OpCode::Close, "{room}");
    assert_eq!(frame.payload.to_vec(), b"\x0f\xa2mine", "{room}");
    client
}

async fn heard(dev: &Dev, room: &str, expected: &str) {
    let mut answer = (0, String::new());
    for _ in 0..200 {
        answer = dev.get(&format!("/{room}/heard")).await;
        if answer.1 == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{room} heard {answer:?} and not {expected}");
}

const LOST: &str = "close 1006 <WebSocket disconnected without sending Close frame.> false";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_hears_how_its_socket_ended() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let dev = Dev::start(CONFIG, WORKER, &[]).await;

    let mut client = closed_by_the_object(&dev, "same").await;
    client
        .write_frame(Frame::close(4002, b"mine"))
        .await
        .unwrap();
    heard(&dev, "same", r#"["close 4002 <mine> true"]"#).await;
    // The connection ends, and no second close comes before that.
    let after = tokio::time::timeout(Duration::from_secs(5), client.read_frame()).await;
    assert!(after.expect("the connection stays").is_err());

    // The code is that of the peer, and what the peer said before it counts.
    let mut client = closed_by_the_object(&dev, "other").await;
    let late = Frame::text(Payload::Borrowed(b"late"));
    client.write_frame(late).await.unwrap();
    client
        .write_frame(Frame::close(4009, b"its own"))
        .await
        .unwrap();
    heard(
        &dev,
        "other",
        r#"["message late","close 4009 <its own> true"]"#,
    )
    .await;

    drop(closed_by_the_object(&dev, "cut").await);
    heard(&dev, "cut", &format!("[\"{LOST}\"]")).await;

    // A peer that says nothing does not keep the socket for good.
    let silent = closed_by_the_object(&dev, "silent").await;
    heard(&dev, "silent", &format!("[\"{LOST}\"]")).await;
    drop(silent);

    // A Worker has no connection, and answers with the same close.
    let answer = dev.get("/inside/worker").await;
    assert_eq!(answer, (200, r#"[4002,"mine",true]"#.into()));
    heard(&dev, "inside", r#"["close 4002 <mine> true"]"#).await;

    // So does a connection that is lost before any close.
    drop(connect(&dev, "lost").await);
    heard(&dev, "lost", &format!("[\"{LOST}\"]")).await;

    // A close of the peer has its answer from the object, as before.
    let mut client = connect(&dev, "peer").await;
    client
        .write_frame(Frame::close(4001, b"bye"))
        .await
        .unwrap();
    let frame = client.read_frame().await.unwrap();
    assert_eq!(frame.payload.to_vec(), b"\x0f\xa5answer");
    heard(&dev, "peer", r#"["close 4001 <bye> true"]"#).await;
}
