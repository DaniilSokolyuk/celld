// The test drives a real `celld dev` process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An attachment belongs to one end of a WebSocket pair, is a copy, and stays
//! with a hibernatable socket when the node adopts a deployment, whether the
//! object set it before or after `acceptWebSocket()` (denoland/celld#329).
//! workerd keeps the serialized bytes on the socket (web-socket.c++,
//! `serializeAttachment`), and an unset attachment is `null`.

mod support;

use std::time::Duration;

use celld::ws_client::{self, Connection};
use fastwebsockets::{Frame, Payload};
use support::Dev;
use tokio::time::timeout;

const CONFIG: &str = r#"{
  "name":"attachment", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]
}"#;

const WORKER: &str = r#"
export default {
  fetch(request, env) {
    return env.ROOM.get(env.ROOM.idFromName("room")).fetch(request);
  },
};
export class Room {
  constructor(state) {
    this.state = state;
  }
  fetch(request) {
    const [client, server] = Object.values(new WebSocketPair());
    const value = { at: new Date(7), list: [1] };
    switch (new URL(request.url).pathname) {
      case "/before":
        server.serializeAttachment(value);
        value.list.push("changed after the call");
        this.state.acceptWebSocket(server);
        break;
      case "/after":
        this.state.acceptWebSocket(server);
        server.serializeAttachment(value);
        value.list.push("changed after the call");
        break;
      case "/client":
        this.state.acceptWebSocket(server);
        server.serializeAttachment(value);
        client.serializeAttachment("of the client");
        break;
      case "/none":
        this.state.acceptWebSocket(server);
        break;
    }
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws) {
    const read = ws.deserializeAttachment();
    const text = read === undefined ? "undefined" : JSON.stringify(read);
    // The next message must not see this.
    read?.list?.push("changed after the read");
    ws.send(text);
  }
}
"#;

const LIMIT: Duration = Duration::from_secs(20);

async fn ask(connection: &mut Connection) -> String {
    let question = Frame::text(Payload::Borrowed(b"?"));
    connection.socket.write_frame(question).await.unwrap();
    let answer = timeout(LIMIT, connection.socket.read_frame())
        .await
        .expect("an answer within 20 seconds")
        .unwrap();
    String::from_utf8(answer.payload.to_vec()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attachment_is_a_copy_that_survives_a_new_deployment() {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let set = r#"{"at":"1970-01-01T00:00:00.007Z","list":[1]}"#;
    let mut sockets = Vec::new();
    for (path, expected) in [
        ("before", set),
        ("after", set),
        ("client", set),
        ("none", "null"),
    ] {
        let url = format!("{}/{path}", dev.url.replace("http", "ws"));
        let connection = timeout(LIMIT, ws_client::connect(&url, Default::default()))
            .await
            .expect("the socket opens within 20 seconds")
            .unwrap_or_else(|error| panic!("{path} opens: {error}"));
        sockets.push((path, expected, connection));
    }
    let mut wrong = Vec::new();
    for round in ["first", "second", "after the deployment"] {
        if round == "after the deployment" {
            let log = dev.log();
            let internal = log
                .split_once("internal listening on ")
                .and_then(|(_, rest)| rest.split_whitespace().next())
                .unwrap_or_else(|| panic!("no internal address in the log:\n{log}"));
            let reload = reqwest::Client::builder().no_proxy().build().unwrap();
            let status = reload
                .post(format!("http://{internal}/reload"))
                .send()
                .await
                .unwrap()
                .status();
            assert!(status.is_success(), "reload answered {status}");
        }
        for (path, expected, connection) in &mut sockets {
            let answer = ask(connection).await;
            if answer != *expected {
                wrong.push(format!("{path}, {round}: {answer}"));
            }
        }
    }
    assert!(wrong.is_empty(), "wrong attachments: {wrong:#?}");
}
