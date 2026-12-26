// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! Who answers the close of a peer, and what `send()` does around it. By the
//! compatibility date or `accept({ allowHalfOpen })` that is the host, before the `close`
//! event, or the application, which can still send first.

use std::convert::Infallible;
use std::time::Duration;

use celld::ws_client;
use fastwebsockets::{Frame, OpCode, WebSocket};
use http_body_util::BodyExt;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::time::timeout;

mod support;
use support::Dev;

const LIMIT: Duration = Duration::from_secs(20);

fn config(date: &str) -> String {
    format!(
        r#"{{
  "name":"half", "main":"index.js", "no_bundle":true, "compatibility_date":"{date}",
  "durable_objects":{{"bindings":[{{"name":"ROOM","class_name":"Room"}}]}},
  "migrations":[{{"tag":"v1","new_sqlite_classes":["Room"]}}]
}}"#
    )
}

const WORKER: &str = r#"
const tried = (socket, text) => {
  try { socket.send(text); return "sent"; } catch (error) { return `${error.name}: ${error.message}`; }
};
// What the listener of a close sees. It answers after a while.
const listen = (socket) => new Promise((resolve) =>
  socket.addEventListener("close", async ({ code }) => {
    const said = [code, socket.readyState, tried(socket, "after")];
    await new Promise((next) => setTimeout(next, 200));
    socket.close(4010, "mine");
    said.push(socket.readyState, tried(socket, "late"));
    resolve(said.join("|"));
  }));
const options = (request) => {
  const half = new URL(request.url).searchParams.get("half");
  return half === null ? undefined : { allowHalfOpen: half === "true" };
};
const serve = (request, wait) => {
  const [client, server] = Object.values(new WebSocketPair());
  const before = tried(server, "early");
  server.accept(options(request));
  if (request.url.includes("/tell")) server.send(before);
  server.addEventListener("message", ({ data }) => {
    if (data === "close") server.close(4001, "bye");
  });
  wait(listen(server));
  return new Response(null, { status: 101, webSocket: client });
};
export class Room {
  constructor(state) { this.state = state; }
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/said") return new Response(await this.state.storage.get("said"));
    if (pathname === "/told") {
      await this.state.storage.put("said", await request.text());
      return new Response();
    }
    if (pathname === "/dial-object") return dial(request);
    if (pathname === "/hibernates") {
      const [client, server] = Object.values(new WebSocketPair());
      this.state.acceptWebSocket(server);
      return new Response(null, { status: 101, webSocket: client });
    }
    return serve(request, (said) => said.then((said) => this.state.storage.put("said", said)));
  }
  webSocketClose(ws) {
    ws.send("after");
    ws.close(4010, "mine");
  }
}
const dial = async (request) => {
  const at = new URL(request.url).searchParams.get("at");
  const { webSocket } = await fetch(`http://${at}/`, { headers: { Upgrade: "websocket" } });
  const said = listen(webSocket);
  webSocket.accept(options(request));
  return new Response(await said);
};
export default {
  async fetch(request, env, ctx) {
    const { pathname } = new URL(request.url);
    const room = env.ROOM.getByName("a");
    if (pathname === "/dial-worker") return dial(request);
    // The Worker keeps the socket of the object, and closes it.
    if (pathname === "/kept") {
      const { webSocket } = await room.fetch(request.url, { headers: { Upgrade: "websocket" } });
      const heard = [];
      webSocket.addEventListener("message", ({ data }) => heard.push(data));
      const end = new Promise((resolve) => webSocket.addEventListener("close", ({ code, reason }) =>
        resolve(Response.json([...heard, `${code} ${reason}`]))));
      webSocket.accept();
      webSocket.close(4001, "bye");
      return end;
    }
    // The object closes, and the Worker answers.
    if (pathname === "/keeps") {
      const { webSocket } = await room.fetch(request.url, { headers: { Upgrade: "websocket" } });
      const said = listen(webSocket);
      webSocket.accept(options(request));
      webSocket.send("close");
      return new Response(await said);
    }
    if (pathname.startsWith("/worker"))
      return serve(request, (said) => ctx.waitUntil(said.then((body) =>
        room.fetch("http://room/told", { method: "POST", body }))));
    return room.fetch(request);
  },
};
"#;

const AFTER_CLOSE: &str = "TypeError: Can't call WebSocket send() after close().";

/// Close, and give the frames that come after, up to the other close or the end. The whole
/// `WebSocket` refuses a message after its own close, and its halves do not.
async fn close_and_hear<S>(socket: WebSocket<S>, close: Frame<'_>) -> Vec<String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut read, mut write) = socket.split(tokio::io::split);
    write.write_frame(close).await.unwrap();
    let mut heard = Vec::new();
    loop {
        let frame = timeout(
            LIMIT,
            read.read_frame(&mut |_| async { Ok::<_, Infallible>(()) }),
        )
        .await;
        let Ok(frame) = frame.expect("the end within 20 seconds") else {
            heard.push("the connection broke".into());
            return heard;
        };
        let payload = frame.payload.to_vec();
        if frame.opcode != OpCode::Close {
            heard.push(String::from_utf8(payload).unwrap());
            continue;
        }
        heard.push(match payload.split_at_checked(2) {
            None => "a close without a code".into(),
            Some((code, reason)) => format!(
                "{} {}",
                u16::from_be_bytes([code[0], code[1]]),
                String::from_utf8_lossy(reason)
            ),
        });
        return heard;
    }
}

async fn open(dev: &Dev, path: &str) -> WebSocket<impl AsyncRead + AsyncWrite + Unpin> {
    let url = format!("{}/{path}", dev.url.replace("http", "ws"));
    let opened = ws_client::connect(&url, Default::default()).await;
    let opened = opened.unwrap_or_else(|error| panic!("{path}: {error}\n{}", dev.log()));
    let mut socket = opened.socket;
    socket.set_auto_close(false);
    socket
}

/// A client of `path` closes, and hears this.
async fn closes(dev: &Dev, path: &str, close: Frame<'_>) -> Vec<String> {
    close_and_hear(open(dev, path).await, close).await
}

/// A server that closes at once. What it hears comes out of the channel.
async fn server() -> (String, tokio::sync::mpsc::UnboundedReceiver<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (told, heard) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let told = told.clone();
            let service = service_fn(move |mut request| {
                let told = told.clone();
                async move {
                    let (response, socket) =
                        fastwebsockets::upgrade::upgrade(&mut request).unwrap();
                    tokio::spawn(async move {
                        let mut socket = socket.await.unwrap();
                        socket.set_auto_close(false);
                        // The Worker says first who answers.
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        let close = Frame::close(4001, b"bye");
                        let _ = told.send(close_and_hear(socket, close).await);
                    });
                    Ok::<_, Infallible>(response.map(BodyExt::boxed))
                }
            });
            tokio::spawn(async move {
                let http = hyper::server::conn::http1::Builder::new();
                let served = http.serve_connection(TokioIo::new(stream), service);
                let _ = served.with_upgrades().await;
            });
        }
    });
    (address, heard)
}

async fn said(dev: &Dev) -> String {
    for _ in 0..100 {
        let (status, said) = dev.get("/said").await;
        if status == 200 && !said.is_empty() {
            return said;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no close came\n{}", dev.log());
}

/// The application answers: it is `CLOSING`, its message goes out, and its own close ends it.
fn by_hand(code: u16) -> (Vec<&'static str>, String) {
    let heard = vec!["after", "4010 mine"];
    (heard, format!("{code}|2|sent|3|{AFTER_CLOSE}"))
}

/// The host has answered: `CLOSED`, and nothing goes out any more.
fn by_host(code: u16) -> (Vec<&'static str>, String) {
    let heard = match code {
        1005 => vec!["a close without a code"],
        _ => vec!["4001 bye"],
    };
    (heard, format!("{code}|3|{AFTER_CLOSE}|3|{AFTER_CLOSE}"))
}

async fn each_way(date: &str, by_date: fn(u16) -> (Vec<&'static str>, String)) {
    let dev = Dev::start(&config(date), WORKER, &[]).await;
    let (address, mut heard) = server().await;
    let ways = [
        ("", by_date),
        ("half=true", by_hand as fn(u16) -> _),
        ("half=false", by_host as fn(u16) -> _),
    ];
    for (half, expected) in ways {
        for at in ["worker", "object"] {
            for code in [4001, 1005] {
                let (frames, state) = expected(code);
                let close = match code {
                    1005 => Frame::close_raw(vec![].into()),
                    _ => Frame::close(code, b"bye"),
                };
                let path = format!("{at}?{half}");
                let got = closes(&dev, &path, close).await;
                assert_eq!(got, frames, "{date} {path} {code}\n{}", dev.log());
                // The state of this round, and not of the one before.
                let mut now = said(&dev).await;
                for _ in 0..50 {
                    if now == state {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    now = said(&dev).await;
                }
                assert_eq!(now, state, "{date} {path} {code}");
            }
            let (frames, state) = expected(4001);
            let path = format!("/dial-{at}?{half}&at={address}");
            assert_eq!(dev.get(&path).await, (200, state), "{date} {path}");
            let got = timeout(LIMIT, heard.recv()).await.unwrap().unwrap();
            assert_eq!(got, frames, "{date} {path}");
        }
        // `webSocketClose()` answers on each date, with its own code.
        let got = closes(&dev, "hibernates", Frame::close(4001, b"bye")).await;
        assert_eq!(got, ["after", "4010 mine"], "{date}");
        // The same between a Worker and an object on this node.
        let (frames, state) = expected(4001);
        let path = format!("/kept?{half}");
        let frames = serde_json::to_string(&frames).unwrap();
        assert_eq!(dev.get(&path).await, (200, frames), "{date} {path}");
        let path = format!("/keeps?{half}");
        assert_eq!(dev.get(&path).await, (200, state), "{date} {path}");
    }
}

fn run(test: impl std::future::Future<Output = ()>) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime.block_on(test);
}

/// By an old date, by a new one, and by `accept()`. One process takes one host runtime, so
/// a peer that is lost and a socket that nobody has accepted are here too.
#[test]
fn a_close_is_answered_by_the_application_or_the_host() {
    run(async {
        each_way("2026-04-06", by_hand).await;
        each_way("2026-04-07", by_host).await;

        let dev = Dev::start(&config("2026-04-07"), WORKER, &[]).await;
        for at in ["worker", "object"] {
            let mut socket = open(&dev, &format!("{at}/tell")).await;
            let frame = timeout(LIMIT, socket.read_frame()).await.unwrap().unwrap();
            let early = String::from_utf8(frame.payload.to_vec()).unwrap();
            assert!(
                early.starts_with("TypeError: You must call one of accept()"),
                "{early}"
            );
            // The client is gone. To send throws nothing, before and after `close()`.
            drop(socket);
            let said = said(&dev).await;
            assert_eq!(said, "1006|3|sent|3|sent", "{at}");
            let clear = reqwest::Client::builder().no_proxy().build().unwrap();
            let told = clear.post(format!("{}/told", dev.url)).body("");
            told.send().await.unwrap();
        }
    });
}
