// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A WebSocket that an application gets from the `fetch()` of another one, and gives to its
//! own client: as the response it got, or between two sockets that it accepted itself.

use std::time::Duration;

use celld::ws_client;
use fastwebsockets::{FragmentCollector, Frame, OpCode, Payload};
use hyper::header::{HeaderMap, HeaderValue};
use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;

mod support;
use support::Dev;

const FRONT: &str = r#"
const connect = (request, env) => {
  const url = new URL(request.url);
  return fetch(env.BACK + "/" + url.pathname.split("/")[2], request);
};
const join = async (request, env) => {
  const { webSocket: back } = await connect(request, env);
  const [client, server] = Object.values(new WebSocketPair());
  for (const [from, to] of [[back, server], [server, back]]) {
    from.addEventListener("message", (event) => to.send(event.data));
    from.addEventListener("close", (event) => to.close(event.code, event.reason));
    from.accept();
  }
  return new Response(null, { status: 101, webSocket: client });
};
const answer = (request, env) =>
  request.url.includes("/join/") ? join(request, env) : connect(request, env);
export class Cell {
  constructor(state, env) { this.env = env; }
  fetch(request) { return answer(request, this.env); }
}
export default {
  fetch(request, env) {
    return request.headers.has("x-in-object")
      ? env.CELL.getByName("one").fetch(request)
      : answer(request, env);
  },
};"#;

const BACK: &str = r#"
export class Room {
  id = crypto.randomUUID();
  constructor(state) { this.state = state; }
  async fetch(request) {
    if (request.url.endsWith("/closed"))
      return Response.json((await this.state.storage.get("closed")) ?? []);
    const [client, server] = Object.values(new WebSocketPair());
    this.state.acceptWebSocket(server);
    server.send("early");
    return new Response(null, { status: 101, webSocket: client, headers: {
      "x-room": "yes", "sec-websocket-protocol": "two",
    } });
  }
  webSocketMessage(ws, message) {
    if (message === "id") ws.send(this.id);
    else if (message === "leave") ws.close(4002, "from the room");
    else ws.send(message);
  }
  async webSocketClose(ws, code, reason) {
    if (code !== 4001) return;
    const closed = (await this.state.storage.get("closed")) ?? [];
    await this.state.storage.put("closed", [...closed, `${code} ${reason}`]);
  }
}
export default { fetch: (request, env) => env.ROOM.getByName("one").fetch(request) };"#;

fn config(name: &str, binding: &str, class: &str, back: &str) -> String {
    format!(
        r#"{{
          "name":"{name}", "main":"index.js", "no_bundle":true,
          "compatibility_date":"2026-01-01", "vars":{{"BACK":"{back}"}},
          "durable_objects":{{"bindings":[{{"name":"{binding}","class_name":"{class}"}}]}},
          "migrations":[{{"tag":"v1","new_sqlite_classes":["{class}"]}}]
        }}"#
    )
}

struct Client(FragmentCollector<TokioIo<Upgraded>>);

impl Client {
    async fn send(&mut self, frame: Frame<'_>) {
        self.0.write_frame(frame).await.unwrap();
    }

    /// The next message, or the code and the reason of the close.
    async fn next(&mut self) -> Vec<u8> {
        let frame = tokio::time::timeout(Duration::from_secs(20), self.0.read_frame())
            .await
            .expect("the socket says nothing")
            .expect("the socket broke");
        if frame.opcode != OpCode::Close {
            return frame.payload.to_vec();
        }
        let code = u16::from_be_bytes([frame.payload[0], frame.payload[1]]);
        let reason = String::from_utf8_lossy(&frame.payload[2..]);
        format!("closed {code} {reason}").into_bytes()
    }

    async fn text(&mut self) -> String {
        String::from_utf8(self.next().await).unwrap()
    }

    async fn ask(&mut self, message: &str) -> String {
        self.send(Frame::text(Payload::Borrowed(message.as_bytes())))
            .await;
        self.text().await
    }
}

async fn connect(front: &Dev, how: &str, in_object: bool) -> (Client, HeaderMap) {
    let mut headers = HeaderMap::new();
    headers.insert(
        "sec-websocket-protocol",
        HeaderValue::from_static("one, two"),
    );
    if in_object {
        headers.insert("x-in-object", HeaderValue::from_static("yes"));
    }
    let url = format!("ws://127.0.0.1:{}/{how}/room", front.port);
    let open = ws_client::connect(&url, headers)
        .await
        .unwrap_or_else(|error| panic!("{how}, {in_object}: {error}"));
    (Client(FragmentCollector::new(open.socket)), open.headers)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_socket_of_another_application_reaches_the_client() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let sleep = [("CELLD_IDLE_EVICT_S", "2")];
    let back = Dev::start(&config("back", "ROOM", "Room", ""), BACK, &sleep).await;
    let front = Dev::start(&config("front", "CELL", "Cell", &back.url), FRONT, &sleep).await;
    let ways = [
        ("pass", false),
        ("pass", true),
        ("join", false),
        ("join", true),
    ];

    let mut clients = Vec::new();
    for (how, in_object) in ways {
        let (mut client, headers) = connect(&front, how, in_object).await;
        if how == "pass" {
            assert_eq!(headers["x-room"], "yes", "in an object: {in_object}");
            let protocols: Vec<_> = headers.get_all("sec-websocket-protocol").iter().collect();
            assert_eq!(protocols, ["two"], "in an object: {in_object}");
        }
        assert_eq!(client.text().await, "early", "{how}, {in_object}");
        assert_eq!(client.ask("hello").await, "hello", "{how}, {in_object}");
        let bytes: Vec<u8> = (0..3 << 20).map(|n: u32| (n / 7) as u8).collect();
        client
            .send(Frame::binary(Payload::Borrowed(&bytes[..])))
            .await;
        assert!(client.next().await == bytes, "{how}, {in_object}");
        let id = client.ask("id").await;
        clients.push((client, id));
    }

    // The object behind the sockets sleeps, and they stay.
    tokio::time::sleep(Duration::from_secs(5)).await;
    for ((client, id), way) in clients.iter_mut().zip(ways) {
        assert_ne!(client.ask("id").await, *id, "{way:?}");
    }

    // A close of each side reaches the other one.
    for ((client, _), way) in clients.iter_mut().zip(ways).step_by(2) {
        assert_eq!(
            client.ask("leave").await,
            "closed 4002 from the room",
            "{way:?}"
        );
    }
    for ((client, _), way) in clients.iter_mut().zip(ways).skip(1).step_by(2) {
        client.send(Frame::close(4001, b"from the client")).await;
        assert_eq!(
            client.text().await,
            "closed 4001 from the client",
            "{way:?}"
        );
    }
    let expected = r#"["4001 from the client","4001 from the client"]"#;
    let mut closed = String::new();
    for _ in 0..100 {
        closed = back.get("/closed").await.1;
        if closed == expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(closed, expected);
}
