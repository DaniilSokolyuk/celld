// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `fetch()` to a host that speaks HTTP/2 over TLS, as most hosts do.
//!
//! All requests to one host share one connection, so whatever closes it fails all of
//! them. The client closes it on purpose when the host floods it with small DATA frames
//! that nobody has read, and an ordinary application must not come near that limit.

use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};

mod support;
use support::Dev;

const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/http2-host");

const CONFIG: &str = r#"{
  "name":"http2", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01"
}"#;

const WORKER: &str = r#"
const text = async (url) => (await fetch(url)).text();
const actions = {
  async together(host) {
    await text(host + "/small");
    for (let round = 0; round < 10; round++) {
      const answers = await Promise.all(
        Array.from({ length: 150 }, () => text(host + "/small")));
      if (answers.some((answer) => answer !== "twelve bytes")) return "wrong answer";
    }
    return "ok";
  },
  async late(host) {
    const answer = await fetch(host + "/stream");
    await new Promise((resolve) => setTimeout(resolve, 1500));
    return await answer.text() === "fifteen bytes.\n".repeat(500) ? "ok" : "wrong answer";
  },
  async aborted(host) {
    for (let i = 0; i < 100; i++) {
      const streamed = new AbortController();
      const answer = await fetch(host + "/endless", { signal: streamed.signal });
      const reader = answer.body.getReader();
      await reader.read();
      streamed.abort();
      await reader.cancel();

      const waiting = new AbortController();
      const mute = fetch(host + "/mute", { signal: waiting.signal });
      setTimeout(() => waiting.abort(), 1);
      await mute.then(() => { throw Error("not aborted"); }, (error) => {
        if (error.name !== "AbortError") throw error;
      });
    }
    return await text(host + "/small") === "twelve bytes" ? "ok" : "wrong answer";
  },
};
export default {
  async fetch(request) {
    const url = new URL(request.url);
    try {
      return new Response(await actions[url.pathname.slice(1)](url.searchParams.get("host")));
    } catch (error) {
      return new Response("error: " + error.message);
    }
  },
};"#;

/// What the host saw of its client.
#[derive(Debug, Default)]
struct Seen {
    /// The most requests that came on one connection.
    busiest: usize,
    /// The first WINDOW_UPDATE of a connection as a whole.
    window_update: Option<u32>,
    resets: usize,
    /// The code and the text of each GOAWAY with an error.
    go_away: Vec<(u32, String)>,
}

/// The stream of a connection behind TLS, which reads the frames of the client along.
struct Watched<S> {
    stream: S,
    unparsed: Vec<u8>,
    in_frames: bool,
    seen: Arc<Mutex<Seen>>,
}

impl<S> Watched<S> {
    fn parse(&mut self) {
        const PREFACE: usize = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".len();
        if !self.in_frames && self.unparsed.len() >= PREFACE {
            self.unparsed.drain(..PREFACE);
            self.in_frames = true;
        }
        while self.in_frames && self.unparsed.len() >= 9 {
            let number = |at: &[u8]| at.iter().fold(0, |all, byte| all << 8 | u32::from(*byte));
            let end = 9 + number(&self.unparsed[..3]) as usize;
            if self.unparsed.len() < end {
                return;
            }
            let frame: Vec<u8> = self.unparsed.drain(..end).collect();
            let (kind, stream, payload) = (frame[3], number(&frame[5..9]), &frame[9..]);
            let mut seen = self.seen.lock().unwrap();
            match kind {
                3 => seen.resets += 1,
                7 => {
                    let text = String::from_utf8_lossy(&payload[8..]).into_owned();
                    let code = number(&payload[4..8]);
                    // With code 0 the client drops a connection that it has no use for.
                    if code != 0 {
                        seen.go_away.push((code, text));
                    }
                }
                8 if stream == 0 && seen.window_update.is_none() => {
                    seen.window_update = Some(number(payload));
                }
                _ => {}
            }
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Watched<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buffer.filled().len();
        let read = Pin::new(&mut self.stream).poll_read(context, buffer);
        self.unparsed.extend_from_slice(&buffer.filled()[before..]);
        self.parse();
        read
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Watched<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(context, bytes)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(context)
    }
}

/// The connection of a client that is `away` from the host: what it sends arrives later.
fn from_afar(client: TcpStream, away: Duration) -> tokio::io::DuplexStream {
    let (near, far) = tokio::io::duplex(1 << 20);
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_host, mut to_host) = tokio::io::split(far);
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut buffer = vec![0; 16 << 10];
        while let Ok(read @ 1..) = from_client.read(&mut buffer).await {
            let at = tokio::time::Instant::now() + away;
            let _ = sender.send((at, buffer[..read].to_vec()));
        }
    });
    tokio::spawn(async move {
        while let Some((at, bytes)) = receiver.recv().await {
            tokio::time::sleep_until(at).await;
            to_host.write_all(&bytes).await?;
        }
        to_host.shutdown().await
    });
    tokio::spawn(async move { tokio::io::copy(&mut from_host, &mut to_client).await });
    near
}

async fn answer(
    request: hyper::Request<h2::RecvStream>,
    mut respond: h2::server::SendResponse<Bytes>,
) -> Result<(), h2::Error> {
    let path = request.uri().path().to_owned();
    if path == "/mute" {
        std::future::poll_fn(|context| respond.poll_reset(context)).await?;
        return Ok(());
    }
    let mut body = respond.send_response(hyper::Response::new(()), false)?;
    match path.as_str() {
        "/small" => body.send_data(Bytes::from_static(b"twelve bytes"), false)?,
        "/stream" => {
            for _ in 0..500 {
                body.send_data(Bytes::from_static(b"fifteen bytes.\n"), false)?;
            }
        }
        // A frame each millisecond, until the reset of the client is here.
        "/endless" => loop {
            body.send_data(Bytes::from_static(b"fifteen bytes.\n"), false)?;
            tokio::time::sleep(Duration::from_millis(1)).await;
        },
        path => panic!("{path}"),
    }
    // The end comes in a frame of its own, as from a host that does not know the length.
    body.send_data(Bytes::new(), true)
}

/// An HTTP/2 host on a loopback port. It takes nothing else than HTTP/2.
async fn host(away: Duration) -> (String, Arc<Mutex<Seen>>) {
    let fixture = Path::new(FIXTURE);
    let certificate = CertificateDer::from_pem_file(fixture.join("cert.pem")).unwrap();
    let key = PrivateKeyDer::from_pem_file(fixture.join("key.pem")).unwrap();
    let mut config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap();
    config.alpn_protocols = vec![b"h2".to_vec()];
    let tls = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "https://localhost:{}",
        listener.local_addr().unwrap().port()
    );
    let seen = Arc::new(Mutex::new(Seen::default()));
    let all = seen.clone();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            client.set_nodelay(true).unwrap();
            let (tls, seen) = (tls.clone(), all.clone());
            tokio::spawn(async move {
                let Ok(stream) = tls.accept(from_afar(client, away)).await else {
                    return;
                };
                assert_eq!(stream.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
                let watched = Watched {
                    stream,
                    unparsed: Vec::new(),
                    in_frames: false,
                    seen: seen.clone(),
                };
                let Ok(mut connection) = h2::server::handshake(watched).await else {
                    return;
                };
                let mut requests = 0;
                while let Some(Ok((request, respond))) = connection.accept().await {
                    requests += 1;
                    let mut seen = seen.lock().unwrap();
                    seen.busiest = seen.busiest.max(requests);
                    drop(seen);
                    tokio::spawn(answer(request, respond));
                }
            });
        }
    });
    (url, seen)
}

/// Run one action of the Worker, and expect that no connection was closed for an error.
async fn run(action: &str, away: Duration) -> Seen {
    let certificate = Path::new(FIXTURE).join("cert.pem");
    let env = [
        ("SSL_CERT_FILE", certificate.to_str().unwrap()),
        // Each thread that runs JavaScript has connections of its own.
        ("CELLD_TOKIO_THREADS", "1"),
    ];
    let (dev, (host, seen)) = tokio::join!(Dev::start(CONFIG, WORKER, &env), host(away));
    let answer = dev.get(&format!("/{action}?host={host}")).await;
    let seen = std::mem::take(&mut *seen.lock().unwrap());
    celld::note!("{answer:?} {seen:?}");
    assert_eq!(answer, (200, "ok".to_owned()), "{seen:?}\n{}", dev.log());
    assert!(seen.go_away.is_empty(), "{seen:?}\n{}", dev.log());
    seen
}

#[tokio::test(flavor = "multi_thread")]
async fn many_small_answers_come_at_the_same_time() {
    let seen = run("together", Duration::ZERO).await;
    assert!(seen.busiest > 1000, "{seen:?}");
    // The limit for small frames is half of this window: some 10,000 frames of 12 bytes.
    assert_eq!(65_535 + seen.window_update.unwrap(), 5 << 20);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_streamed_answer_is_read_late() {
    run("late", Duration::ZERO).await;
}

/// The host is 20 ms away, so frames go on arriving for a request that is aborted.
#[tokio::test(flavor = "multi_thread")]
async fn aborted_requests_leave_the_connection_open() {
    let seen = run("aborted", Duration::from_millis(20)).await;
    assert!(seen.busiest > 150 && seen.resets > 150, "{seen:?}");
}
