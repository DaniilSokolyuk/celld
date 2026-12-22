// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive real node processes outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! Worker sockets through `HTTPS_PROXY`, against a local CONNECT proxy.
//!
//! Targets are `*.test` names, which no resolver answers: a connection works
//! only if the proxy got the name. The proxy sends every one to the loopback
//! port in the request.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use base64::Engine;
use celld::deploy;
use fastwebsockets::{Frame, OpCode};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};

const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/egress-proxy");
const GREETING: &[u8] = b"hello from the server";
const PASSWORD: &str = "p@ss-w0rd";
/// `PASSWORD` as the proxy URL spells it.
const PASSWORD_IN_URL: &str = "p%40ss-w0rd";

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(90), test).await })
        .expect("egress proxy test timed out");
}

fn authorization() -> String {
    let credentials = format!("user:{PASSWORD}");
    let encoded = base64::engine::general_purpose::STANDARD.encode(credentials);
    format!("Basic {encoded}")
}

/// Accept connections on a loopback port, one task each.
async fn serve<F>(handle: impl Fn(TcpStream) -> F + Send + 'static) -> SocketAddr
where
    F: std::future::Future<Output = std::io::Result<()>> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(handle(stream));
        }
    });
    address
}

async fn echo(mut stream: impl AsyncRead + AsyncWrite + Unpin) -> std::io::Result<()> {
    let mut buffer = [0; 1024];
    loop {
        let read = stream.read(&mut buffer).await?;
        if read == 0 {
            return stream.shutdown().await;
        }
        stream.write_all(&buffer[..read]).await?;
        stream.flush().await?;
    }
}

/// Where a request for `path` is sent on to, from any host.
fn redirect(path: &str) -> Option<&'static str> {
    path.ends_with("/redirect")
        .then_some("https://refuse-403.test/plain")
}

async fn echo_websocket(stream: TcpStream) -> std::io::Result<()> {
    let service = service_fn(|mut request| async move {
        let Ok((response, socket)) = fastwebsockets::upgrade::upgrade(&mut request) else {
            if let Some(location) = redirect(request.uri().path()) {
                return Ok(hyper::Response::builder()
                    .status(hyper::StatusCode::FOUND)
                    .header(hyper::header::LOCATION, location)
                    .body(Default::default())
                    .unwrap());
            }
            // The test reads back the host that the request named.
            let host = request.headers()[hyper::header::HOST].clone();
            return Ok(hyper::Response::builder()
                .header("x-host", host)
                .body(Default::default())
                .unwrap());
        };
        tokio::spawn(async move {
            let mut socket = socket.await.unwrap();
            while let Ok(frame) = socket.read_frame().await {
                if frame.opcode == OpCode::Close {
                    break;
                }
                let reply = Frame::new(true, frame.opcode, None, frame.payload);
                socket.write_frame(reply).await.unwrap();
            }
        });
        Ok::<_, Infallible>(response)
    });
    let _ = hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades()
        .await;
    Ok(())
}

struct Servers {
    websocket: u16,
    tcp: u16,
    tls: u16,
    starttls: u16,
    greeting: u16,
}

async fn servers() -> Servers {
    let fixture = Path::new(FIXTURE);
    let certificate = CertificateDer::from_pem_file(fixture.join("cert.pem")).unwrap();
    let key = PrivateKeyDer::from_pem_file(fixture.join("key.pem")).unwrap();
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap();
    let tls = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let starttls = tls.clone();
    Servers {
        websocket: serve(echo_websocket).await.port(),
        tcp: serve(echo).await.port(),
        tls: serve(move |stream| {
            let tls = tls.clone();
            async move { echo(tls.accept(stream).await?).await }
        })
        .await
        .port(),
        starttls: serve(move |mut stream| {
            let tls = starttls.clone();
            async move {
                let mut command = [0; "STARTTLS".len()];
                stream.read_exact(&mut command).await?;
                assert_eq!(&command, b"STARTTLS");
                stream.write_all(b"READY").await?;
                echo(tls.accept(stream).await?).await
            }
        })
        .await
        .port(),
        greeting: serve(|mut stream| async move {
            stream.write_all(GREETING).await?;
            echo(stream).await
        })
        .await
        .port(),
    }
}

/// What the proxy saw: the request line's method and target, followed by the
/// socket kind if the request named one, and the credentials that came with it.
type Journal = Arc<Mutex<Vec<(String, Option<String>)>>>;

struct Proxy {
    address: SocketAddr,
    journal: Journal,
}

impl Proxy {
    async fn start() -> Self {
        let journal = Journal::default();
        let log = journal.clone();
        let address = serve(move |stream| proxy(stream, log.clone())).await;
        Self { address, journal }
    }

    fn url(&self) -> String {
        format!("http://user:{PASSWORD_IN_URL}@{}", self.address)
    }

    /// The requests so far, which also empties the journal.
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.journal.lock().unwrap())
            .into_iter()
            .map(|(request, credentials)| {
                celld::note!("proxy: {request}");
                assert_eq!(credentials, Some(authorization()), "{request}");
                request
            })
            .collect()
    }
}

/// The journal entry of a tunnel that celld opened for a socket.
fn tunnel(kind: &str, at: &str) -> String {
    format!("CONNECT {at} [{kind}]")
}

async fn proxy(client: TcpStream, journal: Journal) -> std::io::Result<()> {
    let mut client = BufReader::new(client);
    let mut line = String::new();
    client.read_line(&mut line).await?;
    let request = line.trim_end().trim_end_matches(" HTTP/1.1").to_owned();
    let (mut credentials, mut host, mut entry) = (None, None, request.clone());
    loop {
        line.clear();
        client.read_line(&mut line).await?;
        let Some((name, value)) = line.trim_end().split_once(": ") else {
            break;
        };
        match name.to_ascii_lowercase().as_str() {
            "proxy-authorization" => credentials = Some(value.to_owned()),
            "host" => host = Some(value.to_owned()),
            // Appended each time, so a repeated or injected one shows.
            "x-celld-socket" => entry.push_str(&format!(" [{value}]")),
            _ => {}
        }
    }
    journal.lock().unwrap().push((entry, credentials));

    let Some(authority) = request.strip_prefix("CONNECT ") else {
        // A plain `http://` fetch is forwarded, not tunneled.
        if let Some(location) = redirect(&request) {
            let answer = format!(
                "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            return client.write_all(answer.as_bytes()).await;
        }
        let answer = format!(
            "HTTP/1.1 200 OK\r\nX-Host: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            host.unwrap_or_default()
        );
        return client.write_all(answer.as_bytes()).await;
    };
    assert_eq!(host.as_deref(), Some(authority));
    let (name, port) = authority.rsplit_once(':').unwrap();
    if let Some(status) = name
        .strip_prefix("refuse-")
        .and_then(|name| name.strip_suffix(".test"))
    {
        // A hostile answer repeats the credentials: none of it may surface.
        let answer = format!(
            "HTTP/1.1 {status} {PASSWORD}\r\nX-Echo: {}\r\n\r\n",
            authorization()
        );
        return client.write_all(answer.as_bytes()).await;
    }
    match name {
        "silent.test" => {
            let _ = client.read_u8().await;
            return Ok(());
        }
        // Answers after the event that asked has ended, then waits for celld
        // to close the tunnel.
        "slow.test" => {
            tokio::time::sleep(Duration::from_secs(1)).await;
            // The write fails if celld already gave the connection up.
            let _ = client.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await;
            let end = client.read_u8().await;
            assert!(end.is_err());
            let closed = (format!("closed {authority}"), Some(authorization()));
            journal.lock().unwrap().push(closed);
            return Ok(());
        }
        "endless.test" => loop {
            client.write_all(b"HTTP/1.1 200 OK\r\nX-Fill: ").await?;
            client.write_all(&[b'x'; 4096]).await?;
        },
        _ => {}
    }
    let mut target = TcpStream::connect(("127.0.0.1", port.parse::<u16>().unwrap())).await?;
    let mut answer = b"HTTP/1.1 200 Connection established\r\nVia: test\r\n\r\n".to_vec();
    if name == "greeting.test" {
        // One write, so the greeting shares a segment with the answer.
        let mut greeting = [0; GREETING.len()];
        target.read_exact(&mut greeting).await?;
        answer.extend_from_slice(&greeting);
    }
    client.write_all(&answer).await?;
    tokio::io::copy_bidirectional(&mut client, &mut target).await?;
    Ok(())
}

async fn deploy(root: &Path) {
    for file in ["index.js", "wrangler.json"] {
        std::fs::copy(Path::new(FIXTURE).join(file), root.join(file)).unwrap();
    }
    let bucket = celld::dev::open_local_bucket(&root.join("objects.sqlite3")).unwrap();
    let built = deploy::build(&deploy::Options {
        config: Some(root.to_owned()),
        bucket: None,
        endpoint: None,
        region: None,
        dry_run: false,
        json: false,
        vars: deploy::VarOverrides::None,
        local_images: true,
        no_activate: false,
    })
    .unwrap();
    celld::wake_format::ensure_ready(&bucket).await.unwrap();
    deploy::write(&bucket, &built).await.unwrap();
}

struct Node {
    _child: Child,
    address: String,
    log: Arc<Mutex<String>>,
    http: reqwest::Client,
}

fn capture(output: impl AsyncRead + Send + Unpin + 'static, log: Arc<Mutex<String>>) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(output).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let mut log = log.lock().unwrap();
            log.push_str(&line);
            log.push('\n');
        }
    });
}

impl Node {
    async fn start(root: &Path, name: &str, environment: &[(&str, &str)]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", "celld-dev"])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_INTERNAL_DEV_STORE", root.join("objects.sqlite3"))
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            .env("CELLD_EXTRA_CA_CERTS", Path::new(FIXTURE).join("cert.pem"))
            .env("RUST_LOG", "debug")
            .envs(environment.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let log = Arc::new(Mutex::new(String::new()));
        capture(child.stdout.take().unwrap(), log.clone());
        capture(child.stderr.take().unwrap(), log.clone());
        let address = loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let log = log.lock().unwrap();
            if let Some(line) = log
                .lines()
                .find_map(|line| line.strip_prefix("celld listening on "))
            {
                break line.split_whitespace().next().unwrap().to_owned();
            }
            assert!(child.try_wait().unwrap().is_none(), "{log}");
        };
        Self {
            _child: child,
            address,
            log,
            http: reqwest::Client::builder().no_proxy().build().unwrap(),
        }
    }

    /// Run one action of the fixture Worker against `at`.
    async fn call(&self, action: &str, at: &str) -> Value {
        let response = self
            .http
            .get(format!("http://{}/{action}", self.address))
            .query(&[("at", at)])
            .send()
            .await
            .unwrap();
        let reply: Value = response.json().await.unwrap();
        celld::note!("{action} {at}: {reply}");
        // Checked on every call, because any of them can fail.
        for secret in [PASSWORD, PASSWORD_IN_URL, &authorization()[6..]] {
            assert!(!reply.to_string().contains(secret), "{reply}");
            assert!(!self.log.lock().unwrap().contains(secret), "secret logged");
        }
        reply
    }
}

/// One node on its own bucket. The directory lives as long as the caller
/// keeps it.
async fn node(environment: &[(&str, &str)]) -> (tempfile::TempDir, Node) {
    let root = tempfile::tempdir().unwrap();
    deploy(root.path()).await;
    let node = Node::start(root.path(), "node", environment).await;
    (root, node)
}

async fn proxied_node(proxy: &Proxy) -> (tempfile::TempDir, Node) {
    let url = proxy.url();
    node(&[("HTTPS_PROXY", &url), ("HTTP_PROXY", &url)]).await
}

#[test]
fn every_worker_socket_uses_the_proxy() {
    run(async {
        let (servers, proxy) = (servers().await, Proxy::start().await);
        let (_root, node) = proxied_node(&proxy).await;
        for (action, host, port, expected) in [
            (
                "websocket",
                "ws.test",
                servers.websocket,
                json!({"reply": "ping"}),
            ),
            (
                "upgrade",
                "ws.test",
                servers.websocket,
                json!({"reply": "ping"}),
            ),
            // The peer is the proxy, so there is no address to report.
            (
                "tcp",
                "tcp.test",
                servers.tcp,
                json!({"reply": "ping", "remoteAddress": null}),
            ),
            (
                "tls",
                "tls.test",
                servers.tls,
                json!({"reply": "ping", "remoteAddress": null}),
            ),
            (
                "starttls",
                "tls.test",
                servers.starttls,
                json!({"ready": "READY", "reply": "ping"}),
            ),
            // The brackets of an IPv6 literal stay on.
            (
                "websocket",
                "[::1]",
                servers.websocket,
                json!({"reply": "ping"}),
            ),
            (
                "tcp",
                "[::1]",
                servers.tcp,
                json!({"reply": "ping", "remoteAddress": null}),
            ),
        ] {
            let at = format!("{host}:{port}");
            let kind = match action {
                "websocket" | "upgrade" => "websocket",
                _ => "connect",
            };
            for action in [action.to_owned(), format!("object/{action}")] {
                assert_eq!(node.call(&action, &at).await, expected, "{action}");
                assert_eq!(proxy.take(), [tunnel(kind, &at)], "{action}");
            }
        }
    });
}

#[test]
fn secure_websocket_opens_tls_inside_the_tunnel() {
    run(async {
        let (servers, proxy) = (servers().await, Proxy::start().await);
        // `HTTPS_PROXY` alone: `wss` must not depend on `HTTP_PROXY`.
        let (_root, node) = node(&[("HTTPS_PROXY", &proxy.url())]).await;
        let at = format!("tls.test:{}", servers.tls);
        // Outbound WebSockets trust public roots only, so a local server gets
        // as far as the certificate.
        let reply = node.call("websocket:wss", &at).await;
        let error = reply["error"].as_str().unwrap();
        assert!(error.contains("TLS handshake with"), "{error}");
        assert_eq!(proxy.take(), [tunnel("websocket", &at)]);
    });
}

#[test]
fn bytes_that_follow_the_proxy_answer_are_kept() {
    run(async {
        let (servers, proxy) = (servers().await, Proxy::start().await);
        let (_root, node) = proxied_node(&proxy).await;
        let at = format!("greeting.test:{}", servers.greeting);
        assert_eq!(
            node.call("greeting", &at).await,
            json!({"reply": "hello from the server"})
        );
        assert_eq!(proxy.take(), [tunnel("connect", &at)]);
    });
}

#[test]
fn no_proxy_means_the_same_for_fetch_and_sockets() {
    run(async {
        let (servers, proxy) = (servers().await, Proxy::start().await);
        let url = proxy.url();
        for (no_proxy, host, direct) in [
            ("127.0.0.0/8", "127.0.0.1", true),
            (".localhost", "localhost", true),
            ("*", "localhost", true),
            // The matcher applies `*` to names only.
            ("*", "127.0.0.1", false),
            ("other.test,10.0.0.0/8", "localhost", false),
        ] {
            let (_root, node) = node(&[
                ("HTTPS_PROXY", &url),
                ("HTTP_PROXY", &url),
                ("NO_PROXY", no_proxy),
            ])
            .await;
            let websocket = format!("{host}:{}", servers.websocket);
            let tcp = format!("{host}:{}", servers.tcp);
            for (action, at, request) in [
                ("fetch", &websocket, format!("GET http://{websocket}/plain")),
                ("websocket", &websocket, tunnel("websocket", &websocket)),
                ("upgrade", &websocket, tunnel("websocket", &websocket)),
                ("tcp", &tcp, tunnel("connect", &tcp)),
            ] {
                let reply = node.call(action, at).await;
                assert_eq!(reply.get("error"), None, "{no_proxy} {host}");
                let expected = if direct { vec![] } else { vec![request] };
                assert_eq!(proxy.take(), expected, "{no_proxy} {host} {action}");
            }
        }
    });
}

#[test]
fn fetch_cannot_forge_the_host_or_the_proxy_credentials() {
    run(async {
        let (servers, proxy) = (servers().await, Proxy::start().await);
        let url = proxy.url();
        let (_root, node) = node(&[("HTTP_PROXY", &url), ("NO_PROXY", "localhost")]).await;
        for (host, direct) in [("ws.test", false), ("localhost", true)] {
            let at = format!("{host}:{}", servers.websocket);
            for form in ["init", "headers", "incoming", "argument", "proxy"] {
                let reply = node.call(&format!("host:{form}"), &at).await;
                assert_eq!(reply, json!({"status": 200, "host": at}), "{form}");
                let forwarded = vec![format!("GET http://{at}/plain")];
                let expected = if direct { vec![] } else { forwarded };
                assert_eq!(proxy.take(), expected, "{form}");
            }
        }
    });
}

#[test]
fn each_redirect_goes_through_the_proxy() {
    run(async {
        let (servers, proxy) = (servers().await, Proxy::start().await);
        let url = proxy.url();
        let environment = [
            ("HTTP_PROXY", url.as_str()),
            ("HTTPS_PROXY", url.as_str()),
            ("NO_PROXY", "localhost"),
        ];
        let (_root, node) = node(&environment).await;
        // `NO_PROXY` for the first host must not carry over to the second.
        for (host, direct) in [("first.test", false), ("localhost", true)] {
            let at = format!("{host}:{}", servers.websocket);
            // The second host has no server. That the proxy got the request,
            // with its credentials, is the point.
            assert!(node.call("redirect", &at).await["error"].is_string());
            let mut expected = vec![format!("GET http://{at}/redirect")];
            if direct {
                expected.clear();
            }
            expected.push("CONNECT refuse-403.test:443".into());
            assert_eq!(proxy.take(), expected, "{host}");
        }
    });
}

#[test]
fn a_refused_tunnel_is_a_clear_error() {
    run(async {
        let proxy = Proxy::start().await;
        let (_root, node) = proxied_node(&proxy).await;
        for status in ["403", "407", "502"] {
            let at = format!("refuse-{status}.test:81");
            for action in ["websocket", "upgrade", "tcp", "tls", "object/websocket"] {
                let reply = node.call(action, &at).await;
                let error = reply["error"].as_str().unwrap();
                let expected = format!("proxy refused CONNECT to {at}: {status}");
                assert!(error.contains(&expected), "{action}: {error}");
                let kind = match action {
                    "tcp" | "tls" => "connect",
                    _ => "websocket",
                };
                assert_eq!(proxy.take(), [tunnel(kind, &at)], "{action}");
            }
        }
    });
}

/// A loopback port without a listener, and what the system says about it. The
/// error number differs between systems.
async fn closed_port() -> (u16, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let error = TcpStream::connect(("127.0.0.1", port)).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::ConnectionRefused);
    (port, error.to_string())
}

#[test]
fn a_failed_fetch_says_why() {
    run(async {
        let (_root, node) = node(&[]).await;
        let (port, refused) = closed_port().await;
        let reply = node.call("fetch", &format!("127.0.0.1:{port}")).await;
        let error = reply["error"].as_str().unwrap();
        let expected = format!(
            "fetch: error sending request for url (http://127.0.0.1:{port}/plain): {refused}"
        );
        assert!(error.contains(&expected), "{error}");
    });
}

#[test]
fn a_fetch_that_the_proxy_fails_says_why_without_naming_it() {
    run(async {
        let proxy = Proxy::start().await;
        let (_root, proxied) = proxied_node(&proxy).await;
        let (port, refused) = closed_port().await;
        let unreachable = format!("http://user:{PASSWORD_IN_URL}@127.0.0.1:{port}");
        let (_root, cut_off) =
            node(&[("HTTPS_PROXY", &unreachable), ("HTTP_PROXY", &unreachable)]).await;
        let proxy_port = proxy.address.port();
        // `Node::call` checks the reply and the log for the password.
        for (node, port, action, host, cause) in [
            (&cut_off, port, "fetch", "ws.test", refused.as_str()),
            (&cut_off, port, "fetch:https", "ws.test", refused.as_str()),
            (
                &proxied,
                proxy_port,
                "fetch:https",
                "refuse-407.test",
                "tunnel error: proxy authorization required",
            ),
            (
                &proxied,
                proxy_port,
                "fetch:https",
                "refuse-403.test",
                "tunnel error: unsuccessful",
            ),
        ] {
            let reply = node.call(action, &format!("{host}:81")).await;
            let error = reply["error"].as_str().unwrap();
            assert!(error.contains(&format!("/plain): {cause}")), "{error}");
            assert!(!error.contains("user"), "{error}");
            assert!(!error.contains(&format!("127.0.0.1:{port}")), "{error}");
        }
        assert_eq!(
            proxy.take(),
            ["CONNECT refuse-407.test:81", "CONNECT refuse-403.test:81"]
        );
    });
}

#[test]
fn a_failed_websocket_always_says_why() {
    run(async {
        let proxy = Proxy::start().await;
        let (_root, node) = proxied_node(&proxy).await;
        let reply = node.call("refusals", "refuse-403.test:81").await;
        assert_eq!(
            reply,
            json!({"reasons": ["WebSocket connection failed: connect refuse-403.test:81: \
                                proxy refused CONNECT to refuse-403.test:81: 403"]})
        );
    });
}

#[test]
fn a_socket_that_opens_after_its_event_is_closed() {
    run(async {
        let proxy = Proxy::start().await;
        let (_root, node) = proxied_node(&proxy).await;
        let at = "slow.test:81";
        for action in ["abandon", "object/abandon"] {
            assert_eq!(node.call(action, at).await, json!({}));
            tokio::time::sleep(Duration::from_secs(3)).await;
            let expected = [tunnel("connect", at), format!("closed {at}")];
            assert_eq!(proxy.take(), expected, "{action}");
        }
    });
}

#[test]
fn a_host_name_cannot_add_proxy_headers() {
    run(async {
        let proxy = Proxy::start().await;
        let (_root, node) = proxied_node(&proxy).await;
        for host in [
            "ws.test\r\nX-Celld-Socket: forged",
            "ws.test\nX-Celld-Socket: forged",
            "ws.test:81 HTTP/1.1\r\nX-Celld-Socket: forged\r\n\r\n",
            "ws.test X-Celld-Socket",
        ] {
            let at = format!("{host}:81");
            for action in ["websocket", "upgrade", "tcp", "tcp:object"] {
                let reply = node.call(action, &at).await;
                assert!(reply["error"].is_string(), "{action} {host:?}: {reply}");
                assert_eq!(proxy.take(), [""; 0], "{action} {host:?}");
            }
        }
    });
}

#[test]
fn an_unsupported_proxy_is_not_bypassed() {
    run(async {
        let servers = servers().await;
        for scheme in ["https", "socks5"] {
            let url = format!("{scheme}://user:{PASSWORD_IN_URL}@127.0.0.1:1");
            let (_root, node) = node(&[("ALL_PROXY", &url)]).await;
            for (action, port) in [("websocket", servers.websocket), ("tcp", servers.tcp)] {
                let reply = node.call(action, &format!("127.0.0.1:{port}")).await;
                let error = reply["error"].as_str().unwrap();
                assert!(error.contains("unsupported proxy scheme"), "{error}");
            }
        }
    });
}

#[test]
fn an_invalid_proxy_url_stops_startup() {
    let root = tempfile::tempdir().unwrap();
    for (name, value) in [
        (
            "HTTPS_PROXY",
            format!("htp://user:{PASSWORD_IN_URL}@127.0.0.1:1"),
        ),
        (
            "http_proxy",
            format!("http://user:{PASSWORD_IN_URL}@127.0.0.1:1\n"),
        ),
        ("ALL_PROXY", "http://".to_owned()),
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root.path())
            .args(["--no-control-plane", "--listen", "127.0.0.1:0"])
            .env_clear()
            // Bound the failure case even if the node ignores the value.
            .env("CELLD_TEST_SCRIPT_PATH", root.path().join("missing.js"))
            .env(name, value)
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success());
        assert!(
            error.contains(&format!("{name} is not a valid proxy URL")),
            "{error}"
        );
        assert!(!error.contains(PASSWORD_IN_URL), "{error}");
    }
}

#[test]
fn a_bad_proxy_cannot_hang_the_node() {
    run(async {
        let (servers, proxy) = (servers().await, Proxy::start().await);
        let (_root, node) = proxied_node(&proxy).await;
        let (websocket, tcp, endless) = tokio::join!(
            node.call("websocket", "silent.test:81"),
            node.call("tcp", "silent.test:81"),
            node.call("tcp", "endless.test:81"),
        );
        let error = websocket["error"].as_str().unwrap();
        // The handshake bound covers the tunnel, and either can fire first.
        assert!(
            error.contains("timed out after 10000ms") || error.contains("within 10000ms"),
            "{error}"
        );
        let error = tcp["error"].as_str().unwrap();
        assert!(error.contains("proxy did not answer CONNECT"), "{error}");
        let error = endless["error"].as_str().unwrap();
        assert!(error.contains("bytes of headers"), "{error}");
        assert_eq!(proxy.take().len(), 3);

        let at = format!("ws.test:{}", servers.websocket);
        assert_eq!(node.call("websocket", &at).await, json!({"reply": "ping"}));
    });
}

#[test]
fn sockets_connect_directly_without_a_proxy() {
    run(async {
        let servers = servers().await;
        // An empty value is how an environment turns an inherited proxy off.
        let (_root, node) = node(&[("HTTPS_PROXY", ""), ("ALL_PROXY", "")]).await;
        let at = |port| format!("localhost:{port}");
        for action in ["websocket", "upgrade", "object/websocket"] {
            let reply = node.call(action, &at(servers.websocket)).await;
            assert_eq!(reply, json!({"reply": "ping"}), "{action}");
        }
        // The listeners are IPv4 only, so a refusal shows a dialed literal.
        let reply = node.call("tcp", "[::1]:1").await;
        let error = reply["error"].as_str().unwrap();
        assert!(!error.contains("lookup"), "{error}");
        assert_eq!(
            node.call("tcp", &at(servers.tcp)).await,
            json!({"reply": "ping", "remoteAddress": format!("127.0.0.1:{}", servers.tcp)})
        );
    });
}

#[test]
fn an_object_socket_outlives_the_request_that_opened_it() {
    run(async {
        let (servers, proxy) = (servers().await, Proxy::start().await);
        let (_root, node) = proxied_node(&proxy).await;
        let at = format!("ws.test:{}", servers.websocket);
        assert_eq!(node.call("object/hold", &at).await, json!({}));
        assert_eq!(proxy.take(), [tunnel("websocket", &at)]);
        for _ in 0..2 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let reply = node.call("object/held", "").await;
            assert_eq!(reply, json!({"reply": "ping"}));
        }
        // It is still the first connection.
        assert_eq!(proxy.take(), [""; 0]);
    });
}

#[test]
fn no_proxy_keeps_peer_traffic_between_nodes() {
    run(async {
        let (servers, proxy) = (servers().await, Proxy::start().await);
        let url = proxy.url();
        let environment = [
            ("HTTPS_PROXY", url.as_str()),
            ("HTTP_PROXY", url.as_str()),
            ("NO_PROXY", "127.0.0.1"),
        ];
        let root = tempfile::tempdir().unwrap();
        deploy(root.path()).await;
        let at = format!("ws.test:{}", servers.websocket);
        let owner = Node::start(root.path(), "owner", &environment).await;
        assert_eq!(owner.call("object/hold", &at).await, json!({}));
        assert_eq!(proxy.take(), [tunnel("websocket", &at)]);
        // Only the owner holds the socket, so the reply proves the peer hop.
        let peer = Node::start(root.path(), "peer", &environment).await;
        let reply = peer.call("object/held", "").await;
        assert_eq!(reply, json!({"reply": "ping"}));
        assert_eq!(proxy.take(), [""; 0]);
    });
}
