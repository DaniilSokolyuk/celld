// The tests drive a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An outgoing `fetch()` sends a stream as it is read, and takes the body of
//! another response as its own (denoland/celld#324).

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"uploads", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "worker_loaders":[{"binding":"LOADER"}],
  "durable_objects":{"bindings":[{"name":"CELL","class_name":"Cell"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Cell"]}]
}"#;

const WORKER: &str = r#"
const KIB = 1024;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
let pulled = 0;
let cancelled = "no";

// `count` chunks of 64 KiB, and then `end`.
const source = (count, end = (controller) => controller.close(), ms = 0) => {
  pulled = 0;
  cancelled = "no";
  return new ReadableStream({
    async pull(controller) {
      if (ms) await sleep(ms);
      if (pulled === count) return end(controller);
      pulled++;
      controller.enqueue(new Uint8Array(64 * KIB).fill(97));
    },
    cancel(reason) { cancelled = String(reason); },
  }, { highWaterMark: 0 });
};

export class Cell {
  async fetch(request) {
    return new Response(`cell ${(await request.text()).length}`);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const to = "http://" + url.searchParams.get("to");
    const send = async (path, body, init) =>
      (await fetch(to + path, { method: "POST", body, ...init })).text();
    try {
      switch (url.pathname) {
        case "/state":
          return Response.json({ pulled, cancelled });
        case "/stream":
          return new Response(await send("/sink", source(4)));
        // Far more than an isolate of 64 MiB can hold.
        case "/large":
          return new Response(await send("/sink", source(4096)));
        case "/fixed": {
          const { readable, writable } = new FixedLengthStream(128 * KIB);
          const piped = source(2).pipeTo(writable);
          const answer = await send("/sink", readable);
          await piped;
          return new Response(answer);
        }
        // What is left is not what the stream promised.
        case "/partly-read": {
          const { readable, writable } = new FixedLengthStream(128 * KIB);
          const piped = source(2).pipeTo(writable);
          const reader = readable.getReader();
          await reader.read();
          reader.releaseLock();
          const answer = await send("/sink", readable);
          await piped;
          return new Response(answer);
        }
        case "/pass":
          return new Response(await send("/sink", (await fetch(to + "/source")).body));
        case "/pass-tee": {
          const [one, other] = (await fetch(to + "/source")).body.tee();
          const answers = await Promise.all([send("/sink", one), send("/sink", other)]);
          return new Response(answers.join());
        }
        case "/pass-cell": {
          const { body } = await fetch(to + "/source");
          return env.CELL.getByName("a").fetch("http://cell/", { method: "POST", body });
        }
        // The answer begins while the body still goes out, and then the
        // handler is cut at its budget.
        case "/cut":
          await fetch(to + "/duplex", { method: "POST", body: source(1000, undefined, 50) });
          return await new Promise(() => {});
        case "/pass-loaded": {
          const { body } = await fetch(to + "/source");
          const worker = env.LOADER.get("a", () => ({
            compatibilityDate: "2026-01-01",
            mainModule: "m.js",
            modules: { "m.js": `export default { async fetch(request) {
              return new Response("loaded " + (await request.text()).length);
            } }` },
          }));
          return await worker.getEntrypoint().fetch("http://loaded/", { method: "POST", body });
        }
        // The id of a host stream that the application made up.
        case "/forged": {
          const { body } = await fetch(to + "/source");
          const forged = source(1);
          forged.__celldStreamId = body.__celldStreamId;
          const answer = await send("/sink", forged);
          return new Response(answer + " " + (await new Response(body).text()).length);
        }
        case "/source-fails":
          return new Response(await send("/sink", source(2, () => { throw new RangeError("mine"); }, 50)));
        case "/not-bytes":
          return new Response(await send("/sink", source(1, (c) => c.enqueue(7), 50)));
        case "/redirect":
          return new Response(await send("/redirect", source(1)));
        case "/redirect-303":
          return new Response(await send("/redirect-303", source(1)));
        case "/refused":
          return new Response(await send("/early", source(4096)));
        case "/abort": {
          const signal = AbortSignal.timeout(300);
          return new Response(await send("/stall", source(4096), { signal }));
        }
        // Longer than the timeout of two seconds, with the server listening,
        // and with a pause that is longer too.
        case "/slow":
          return new Response(await send("/sink", source(8, undefined, 500)));
        case "/pause":
          return new Response(await send("/sink", source(1, undefined, 2500)));
        case "/stall":
          return new Response(await send("/stall", source(4096)));
      }
    } catch (error) {
      return new Response(`${error.name}: ${error.message}`);
    }
  },
};"#;

/// How long a sign of the end may take on a busy machine.
const LIMIT: Duration = Duration::from_secs(10);

/// What the server saw: a request, and how it ended.
type Seen = Arc<Mutex<Vec<String>>>;

struct Request {
    socket: tokio::io::BufReader<TcpStream>,
    path: String,
    length: Option<usize>,
    chunked: bool,
}

async fn head(socket: TcpStream) -> std::io::Result<Request> {
    let mut socket = tokio::io::BufReader::new(socket);
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(socket.read_u8().await?);
    }
    let head = String::from_utf8_lossy(&head).to_lowercase();
    let field = |name: &str| {
        head.lines()
            .find_map(|line| line.strip_prefix(name))
            .map(|value| value.trim().to_owned())
    };
    Ok(Request {
        socket,
        path: head.split(' ').nth(1).unwrap().to_owned(),
        length: field("content-length:").map(|value| value.parse().unwrap()),
        chunked: field("transfer-encoding:").is_some_and(|value| value == "chunked"),
    })
}

/// The bytes of the body, or an error when it breaks off.
async fn body(request: &mut Request) -> std::io::Result<usize> {
    let mut part = vec![0; 64 << 10];
    if let Some(length) = request.length {
        let mut left = length;
        while left > 0 {
            let most = left.min(part.len());
            left -= request.socket.read_exact(&mut part[..most]).await?;
        }
        return Ok(length);
    }
    let mut total = 0;
    while request.chunked {
        let mut size = Vec::new();
        while !size.ends_with(b"\r\n") {
            size.push(request.socket.read_u8().await?);
        }
        let size = std::str::from_utf8(&size).unwrap().trim();
        let size = usize::from_str_radix(size, 16).unwrap();
        part.resize(size + 2, 0);
        request.socket.read_exact(&mut part).await?;
        total += size;
        if size == 0 {
            break;
        }
    }
    Ok(total)
}

async fn serve(socket: TcpStream, seen: Seen) -> std::io::Result<()> {
    let mut request = match head(socket).await {
        Ok(request) => request,
        // A source that fails at once ends the request before it goes out.
        Err(error) => {
            seen.lock().unwrap().push("nothing".to_owned());
            return Err(error);
        }
    };
    let answer = |status: &str, headers: &str, body: &str| {
        format!(
            "HTTP/1.1 {status}\r\nConnection: close\r\n{headers}Content-Length: {}\r\n\r\n{body}",
            body.len()
        )
    };
    let text = match request.path.as_str() {
        "/source" => answer("200 OK", "", &"b".repeat(100_000)),
        "/early" => answer("413 Too Large", "", "too large"),
        "/redirect" => {
            body(&mut request).await?;
            answer("307 Temporary Redirect", "Location: /sink\r\n", "")
        }
        "/redirect-303" => {
            body(&mut request).await?;
            answer("303 See Other", "Location: /sink\r\n", "")
        }
        "/stall" => {
            // Neither reads nor answers.
            tokio::time::sleep(Duration::from_secs(20)).await;
            return Ok(());
        }
        path => {
            if path == "/duplex" {
                let head = b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nbegan";
                request.socket.get_mut().write_all(head).await?;
            }
            let framing = match request.length {
                Some(length) => format!("length {length}"),
                None if request.chunked => "chunked".to_owned(),
                None => "none".to_owned(),
            };
            let read = body(&mut request).await;
            seen.lock().unwrap().push(match &read {
                Ok(bytes) => format!("whole {bytes}"),
                Err(_) => "broken".to_owned(),
            });
            answer("200 OK", "", &format!("{framing}, got {}", read?))
        }
    };
    request.socket.get_mut().write_all(text.as_bytes()).await?;
    request.socket.get_mut().flush().await?;
    if request.path == "/early" {
        // A close with unread data resets the connection, and the answer can
        // be lost with it.
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Ok(())
}

async fn upstream() -> (std::net::SocketAddr, Seen) {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = server.local_addr().unwrap();
    let seen = Seen::default();
    let log = seen.clone();
    tokio::spawn(async move {
        loop {
            let (socket, _) = server.accept().await.unwrap();
            tokio::spawn(serve(socket, log.clone()));
        }
    });
    (address, seen)
}

async fn start(budget: &str) -> (Dev, std::net::SocketAddr, Seen) {
    let (to, seen) = upstream().await;
    let env = [
        ("CELLD_FETCH_TIMEOUT_S", "2"),
        ("CELLD_V8_HEAP_LIMIT_MB", "64"),
        ("CELLD_HANDLER_BUDGET_S", budget),
    ];
    (Dev::start(CONFIG, WORKER, &env).await, to, seen)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_goes_out_as_it_is_read() {
    let (dev, to, seen) = start("60").await;
    let mut wrong = Vec::new();
    for (path, expected) in [
        ("stream", "chunked, got 262144"),
        ("large", "chunked, got 268435456"),
        ("fixed", "length 131072, got 131072"),
        // As in workerd: a body is given whole or not at all.
        (
            "partly-read",
            "TypeError: This ReadableStream is disturbed (has already been read from), and \
             cannot be used as a body.",
        ),
        ("pass", "length 100000, got 100000"),
        (
            "pass-tee",
            "length 100000, got 100000,length 100000, got 100000",
        ),
        ("pass-cell", "cell 100000"),
        ("pass-loaded", "loaded 100000"),
        ("forged", "chunked, got 65536 100000"),
        ("redirect-303", "none, got 0"),
        ("slow", "chunked, got 524288"),
        ("pause", "chunked, got 65536"),
    ] {
        let answer = dev.get(&format!("/{path}?to={to}")).await;
        if answer != (200, expected.to_owned()) {
            wrong.push(format!("{path}: {answer:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}\n{}", dev.log());
    assert!(!seen.lock().unwrap().contains(&"broken".to_owned()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upload_that_ends_early_is_not_whole() {
    let (dev, to, seen) = start("4").await;
    let get = |path: &str| {
        let path = format!("/{path}?to={to}");
        let dev = &dev;
        async move { dev.get(&path).await.1 }
    };

    // The application gets the error of its stream, and the server no end.
    assert_eq!(get("source-fails").await, "RangeError: mine");
    assert_eq!(
        get("not-bytes").await,
        "TypeError: This ReadableStream did not return bytes."
    );
    let saw = |count: usize| {
        let seen = &seen;
        async move {
            let deadline = Instant::now() + LIMIT;
            while seen.lock().unwrap().len() < count && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let seen = seen.lock().unwrap();
            assert_eq!(seen.len(), count, "{seen:?}");
            let whole = seen.iter().any(|end| end.starts_with("whole"));
            assert!(!whole, "{seen:?}");
        }
    };
    saw(2).await;

    // Nor does a body look whole when its event is cut.
    get("cut").await;
    saw(3).await;

    // A stream cannot be read a second time.
    let answer = get("redirect").await;
    assert!(
        answer.starts_with("TypeError: A request with a one-time-use body"),
        "{answer}"
    );

    // The source stops when nobody reads, far from its end.
    for (path, expected) in [
        ("refused", "too large"),
        ("abort", "TimeoutError"),
        ("stall", "no response within 2 s"),
    ] {
        let answer = get(path).await;
        assert!(answer.contains(expected), "{path}: {answer}");
        let deadline = Instant::now() + LIMIT;
        let state = loop {
            let state = get("state").await;
            if !state.contains(r#""cancelled":"no""#) {
                break state;
            }
            assert!(Instant::now() < deadline, "{path}: {state}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let pulled = state.split([':', ',']).nth(1).unwrap();
        assert!(pulled.parse::<u32>().unwrap() < 1024, "{path}: {state}");
    }
}
