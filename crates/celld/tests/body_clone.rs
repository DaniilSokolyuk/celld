// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `clone()` of a Request or Response whose body is a stream, as in
//! `cache.put(url, response.clone())`. Both have the whole body and the same head.

use std::io::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"clones", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01"
}"#;

const WORKER: &str = r#"
const js = (chunks, size = 1000) => new ReadableStream({
  pull(controller) {
    if (chunks-- > 0) controller.enqueue(new Uint8Array(size).fill(97 + chunks % 26));
    else controller.close();
  },
});
const sum = async (body) => {
  const digest = new crypto.DigestStream("SHA-256");
  await body.pipeTo(digest);
  return new Uint8Array(await digest.digest).toHex() + " " + digest.bytesWritten;
};
const refused = (work) => {
  try { work(); return "no error"; } catch (error) { return `${error.name}: ${error.message}`; }
};
const head = (r) => JSON.stringify([
  r.status, r.statusText, r.url, r.redirected, r.type, r.ok, r.headers.get("content-length"),
  r.headers.get("content-encoding"), r.headers.get("x-a"), r.cf ?? null,
]);
const same = (a, b) => a === b ? a : `DIFFERENT ${a} | ${b}`;
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const to = "http://" + url.searchParams.get("to");
    const at = (path) => fetch(to + path);
    switch (url.pathname) {
      case "/both": {
        const one = await at("/bytes?n=" + url.searchParams.get("n"));
        const two = one.clone();
        const heads = same(head(one), head(two));
        const sums = await Promise.all([sum(one.body), sum(two.body)]);
        return new Response(heads + " " + same(...sums));
      }
      // First one half to its end, then the other.
      case "/after": {
        const one = await at("/bytes?n=" + url.searchParams.get("n"));
        const two = one.clone();
        const [a, b] = url.searchParams.has("first") ? [one, two] : [two, one];
        const first = (await a.arrayBuffer()).byteLength;
        const second = await b.arrayBuffer().then((b) => b.byteLength, (e) => e.message);
        return new Response(first + " " + second);
      }
      case "/tee": {
        const [one, two] = (await at("/bytes?n=" + url.searchParams.get("n"))).body.tee();
        const first = (await new Response(one).arrayBuffer()).byteLength;
        return new Response(first + " " + (await new Response(two).arrayBuffer()).byteLength);
      }
      case "/redirected": case "/gzip": {
        const one = await at(url.pathname);
        const two = one.clone();
        return new Response(same(head(one), head(two)) + " " + same(await sum(one.body), await sum(two.body)));
      }
      case "/js": {
        const one = new Response(js(3), { status: 201, statusText: "Made", headers: { "x-a": "b" } });
        const two = one.clone();
        two.headers.set("x-a", "c");
        return new Response([one.status, two.statusText, one.headers.get("x-a"),
          same(await one.text(), await two.text()).length].join());
      }
      case "/request": {
        const two = request.clone();
        const made = new Request("http://x/", { method: "POST", body: js(3), headers: { "x-a": "b" } });
        const copy = made.clone();
        return new Response([two.method, two.url === request.url, two.headers.get("x-a"),
          same(await sum(request.body), await sum(two.body)),
          copy.headers.get("x-a"), same(await made.text(), await copy.text()).length].join());
      }
      case "/refused": {
        const used = await at("/bytes?n=9"); await used.text();
        const locked = await at("/bytes?n=9"); locked.body.getReader();
        const read = new Response(js(3)); const reader = read.body.getReader();
        await reader.read(); reader.releaseLock();
        const whole = new Response("text"); await whole.text();
        const sent = new Request("http://x/", { method: "POST", body: js(1) }); await sent.text();
        return new Response([used, locked, read, whole, sent].map((r) => refused(() => r.clone())).join("\n"));
      }
      case "/bytes": {
        const text = (value) => value instanceof Uint8Array && value.constructor === Uint8Array
          ? new TextDecoder().decode(value) : "no bytes";
        const response = new Response("a");
        const values = [response, new Response(js(1, 2)), new Blob(["c"]),
          new Request("http://x/", { method: "POST", body: "d" })].map((r) => r.bytes());
        const read = (await Promise.all(values)).map(text).join();
        return new Response(read + " " + response.bodyUsed);
      }
      // The answer goes to the client, and nobody touches the other half.
      case "/drop": {
        const one = await at("/bytes?n=" + url.searchParams.get("n"));
        one.clone();
        return one;
      }
      case "/cancel": {
        const one = await at("/bytes?n=" + url.searchParams.get("n"));
        const two = one.clone();
        await two.body.cancel();
        return new Response(String((await one.arrayBuffer()).byteLength));
      }
      case "/endless": {
        const one = await at("/endless");
        const two = one.clone();
        await Promise.all([one, two].map(async ({ body }) => {
          const reader = body.getReader(); await reader.read(); await reader.cancel();
        }));
        return new Response("cancelled");
      }
      case "/background": {
        const one = await at("/bytes?n=" + url.searchParams.get("n"));
        const two = one.clone();
        ctx.waitUntil(two.arrayBuffer().then((b) => console.log("kept " + b.byteLength)));
        return one;
      }
      // One half is read a little, and then the heap of the isolate is full.
      case "/heap": {
        const one = await at("/endless");
        const two = one.clone();
        const reader = one.body.getReader();
        for (let i = 0; i < 20; i++) await reader.read();
        globalThis.kept = [two];
        for (;;) globalThis.kept.push(new Array(1e5).fill(Math.random()));
      }
      default: return new Response("ok");
    }
  },
};"#;

/// A server that counts its open connections.
async fn upstream() -> (String, Arc<AtomicUsize>) {
    let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = server.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let count = open.clone();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = server.accept().await.unwrap();
            count.fetch_add(1, Ordering::Relaxed);
            let count = count.clone();
            tokio::spawn(async move {
                let mut request = vec![0; 4096];
                let read = socket.read(&mut request).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&request[..read]).into_owned();
                let path = request.split(' ').nth(1).unwrap_or("/").to_owned();
                let _ = answer(&mut socket, &path).await;
                count.fetch_sub(1, Ordering::Relaxed);
            });
        }
    });
    (address, open)
}

async fn answer(socket: &mut tokio::net::TcpStream, path: &str) -> std::io::Result<()> {
    let head = "HTTP/1.1 200 Fine\r\nconnection: close\r\nx-a: b\r\n";
    if path == "/redirected" {
        let to = "HTTP/1.1 302 Found\r\nconnection: close\r\nlocation: /bytes?n=5\r\n";
        return socket
            .write_all(format!("{to}content-length: 0\r\n\r\n").as_bytes())
            .await;
    }
    if path == "/gzip" {
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gzip.write_all(b"unpacked").unwrap();
        let body = gzip.finish().unwrap();
        let length = body.len();
        let head = format!("{head}content-encoding: gzip\r\ncontent-length: {length}\r\n\r\n");
        socket.write_all(head.as_bytes()).await?;
        return socket.write_all(&body).await;
    }
    let size = path.split("n=").nth(1).map(|n| n.parse::<usize>().unwrap());
    let length = size
        .map(|n| format!("content-length: {n}\r\n"))
        .unwrap_or_default();
    socket
        .write_all(format!("{head}{length}\r\n").as_bytes())
        .await?;
    let mut left = size.unwrap_or(usize::MAX);
    while left > 0 {
        let chunk = left.min(16 << 10);
        socket.write_all(&vec![b'a'; chunk]).await?;
        left -= chunk;
    }
    Ok(())
}

struct Clones {
    dev: Dev,
    to: String,
    open: Arc<AtomicUsize>,
}

impl Clones {
    async fn start(env: &[(&str, &str)]) -> Self {
        let (to, open) = upstream().await;
        let dev = Dev::start(CONFIG, WORKER, env).await;
        Self { dev, to, open }
    }

    async fn get(&self, path: &str) -> String {
        let join = if path.contains('?') { '&' } else { '?' };
        let path = format!("{path}{join}to={}", self.to);
        match tokio::time::timeout(Duration::from_secs(15), self.dev.get(&path)).await {
            Ok((_, answer)) => answer,
            Err(_) => "no answer in 15 s".to_owned(),
        }
    }

    /// The server has no connection left that a forgotten half holds.
    async fn all_closed(&self) {
        let started = Instant::now();
        while self.open.load(Ordering::Relaxed) > 0 {
            assert!(started.elapsed().as_secs() < 10, "a connection stays open");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

const LARGE: usize = 6 << 20;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clone_has_the_whole_body_and_the_same_head() {
    let clones = Clones::start(&[]).await;
    let to = &clones.to;
    let sum = {
        use sha2::Digest as _;
        let hash = sha2::Sha256::digest(vec![b'a'; LARGE]);
        hash.iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    let head = format!(
        r#"[200,"","http://{to}/bytes?n={LARGE}",false,"default",true,"{LARGE}",null,"b",null]"#
    );
    let both = clones.get(&format!("/both?n={LARGE}")).await;
    assert_eq!(both, format!("{head} {sum} {LARGE}"));
    let redirected = clones.get("/redirected").await;
    assert!(redirected.starts_with("[200,"), "{redirected}");
    assert!(redirected.ends_with(" 5"), "{redirected}");
    // Its bytes as they came, and the header that says so.
    let gzip = clones.get("/gzip").await;
    assert!(gzip.starts_with("[200,"), "{gzip}");
    assert!(
        gzip.contains(r#""28","gzip""#) && gzip.ends_with(" 28"),
        "{gzip}"
    );
    assert_eq!(clones.get("/js").await, "201,Made,b,3000");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let request = client
        .post(format!("{}/request", clones.dev.url))
        .header("x-a", "y");
    let answer = request.body(vec![b'a'; LARGE]).send().await.unwrap();
    assert_eq!(
        answer.text().await.unwrap(),
        format!("POST,true,y,{sum} {LARGE},b,3000")
    );
    clones.all_closed().await;
}

/// The halves need not be read together. What the second has not read waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_half_can_be_read_after_the_other() {
    let clones = Clones::start(&[]).await;
    let whole = format!("{LARGE} {LARGE}");
    let mut answers = Vec::new();
    for path in ["/after?first=1&n=", "/after?n=", "/tee?n="] {
        answers.push(clones.get(&format!("{path}{LARGE}")).await);
    }
    assert_eq!(answers, [&whole[..]; 3]);
    clones.all_closed().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_half_that_nobody_reads_holds_nothing() {
    let clones = Clones::start(&[]).await;
    assert_eq!(clones.get(&format!("/drop?n={LARGE}")).await.len(), LARGE);
    assert_eq!(
        clones.get(&format!("/cancel?n={LARGE}")).await,
        LARGE.to_string()
    );
    assert_eq!(clones.get("/endless").await, "cancelled");
    assert_eq!(
        clones.get(&format!("/background?n={LARGE}")).await.len(),
        LARGE
    );
    clones.all_closed().await;
    let started = Instant::now();
    while !clones.dev.log().contains(&format!("kept {LARGE}")) {
        assert!(
            started.elapsed().as_secs() < 10,
            "the work after the answer did not end"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// 1 MiB may wait. A copy that nobody has touched gives way to the half that somebody
/// reads, and a client that is only slow holds the other half back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn above_the_limit_a_slow_client_still_gets_all() {
    let clones = Clones::start(&[("CELLD_TEE_BUFFER_MB", "1")]).await;
    let after = clones.get(&format!("/after?n={LARGE}")).await;
    let refused = format!("{LARGE} ReadableStream.tee() buffer limit exceeded.");
    assert!(after.starts_with(&refused), "{after}");
    assert_eq!(clones.get(&format!("/drop?n={LARGE}")).await.len(), LARGE);

    let size = 5 * LARGE;
    let url = format!("{}/background?n={size}&to={}", clones.dev.url, clones.to);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut answer = client.get(url).send().await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let kept = format!("kept {size}");
    assert!(!clones.dev.log().contains(&kept), "the client was not slow");
    let mut got = 0;
    while let Some(chunk) = answer.chunk().await.unwrap() {
        got += chunk.len();
    }
    assert_eq!(got, size);
    let started = Instant::now();
    while !clones.dev.log().contains(&kept) {
        assert!(
            started.elapsed().as_secs() < 10,
            "the other half has not all"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    clones.all_closed().await;
}

/// A half that waits does not outlive its isolate, and does not hold a stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_half_that_waits_goes_with_its_isolate_and_with_the_node() {
    let clones = Clones::start(&[("CELLD_V8_HEAP_LIMIT_MB", "32")]).await;
    let died = clones.get("/heap").await;
    assert_eq!(died, "Worker exceeded resource limits");
    clones.all_closed().await;
    assert_eq!(
        clones.get(&format!("/cancel?n={LARGE}")).await,
        LARGE.to_string()
    );

    let url = format!(
        "{}/background?n={}&to={}",
        clones.dev.url,
        20 * LARGE,
        clones.to
    );
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut answer = client.get(url).send().await.unwrap();
    answer.chunk().await.unwrap();
    let started = Instant::now();
    let Clones { dev, open, .. } = clones;
    tokio::task::spawn_blocking(move || dev.stop())
        .await
        .unwrap();
    assert!(started.elapsed().as_secs() < 60, "{:?}", started.elapsed());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(open.load(Ordering::Relaxed), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_used_body_has_no_clone() {
    let clones = Clones::start(&[]).await;
    let refused = "TypeError: This ReadableStream is currently locked to a reader,";
    let answer = clones.get("/refused").await;
    assert_eq!(answer.lines().collect::<Vec<_>>(), [refused; 5]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_gives_its_bytes() {
    let clones = Clones::start(&[]).await;
    assert_eq!(clones.get("/bytes").await, "a,aa,c,d true");
}
