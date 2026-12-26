// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Outbound TCP for application sockets, through the environment's HTTP proxy.
//!
//! `fetch()` gets its proxy from reqwest. The sockets celld opens itself --
//! outbound WebSockets and `cloudflare:sockets` -- share the same matcher here,
//! so `HTTPS_PROXY`, `HTTP_PROXY`, `ALL_PROXY`, and `NO_PROXY` mean one thing
//! for the whole Worker.

use hyper::http::uri::Scheme;
use hyper::Uri;
use hyper_util::client::proxy::matcher::Intercept;
use hyper_util::client::proxy::matcher::Matcher;
use std::io::Error;
use std::io::ErrorKind;
use std::net::Ipv6Addr;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

/// Bounds the proxy's part of a connection: its TCP accept and its answer to
/// CONNECT, which includes the time it takes to reach the target.
const PROXY_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_RESPONSE_HEAD: usize = 16 * 1024;

/// What the application opened. The proxy gets it as `X-Celld-Socket`, because
/// a CONNECT request alone does not separate a raw socket from a WebSocket.
///
/// The registered `ALPN` field (RFC 7639) does not either: it names the
/// protocol in the tunnel, and a WebSocket's is the `http/1.1` of any request.
#[derive(Clone, Copy)]
pub enum Socket {
    /// `connect()` from `cloudflare:sockets`.
    Connect,
    /// An outbound WebSocket, over TLS for `wss`.
    WebSocket { tls: bool },
}

impl Socket {
    /// The URL scheme that selects the proxy. The variables are per scheme and
    /// a raw socket has none. It is an opaque tunnel whether or not it carries
    /// TLS, so it goes by `https`.
    fn scheme(self) -> Scheme {
        match self {
            Socket::Connect | Socket::WebSocket { tls: true } => Scheme::HTTPS,
            Socket::WebSocket { tls: false } => Scheme::HTTP,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Socket::Connect => "connect",
            Socket::WebSocket { .. } => "websocket",
        }
    }
}

/// Refuse to start with a proxy variable that names no usable proxy.
///
/// The matcher, here and in reqwest, reads such a value as no proxy at all, so
/// a typing error would send application traffic past the proxy. The error
/// leaves the value out, because it can contain a password.
pub fn check_proxy_environment() -> anyhow::Result<()> {
    let probe = Uri::from_static("http://proxied.invalid/");
    for names in [
        ["ALL_PROXY", "all_proxy"],
        ["HTTP_PROXY", "http_proxy"],
        ["HTTPS_PROXY", "https_proxy"],
    ] {
        for name in names {
            let Some(value) = std::env::var_os(name) else {
                continue;
            };
            let usable = value.to_str().is_some_and(|value| {
                value.is_empty()
                    || Matcher::builder()
                        .all(value)
                        .build()
                        .intercept(&probe)
                        .is_some()
            });
            anyhow::ensure!(
                usable,
                "{name} is not a valid proxy URL: use http://[user:password@]host:port"
            );
        }
    }
    Ok(())
}

pub struct Connection {
    pub stream: TcpStream,
    /// The stream's peer is the proxy, not the host the caller named.
    pub proxied: bool,
}

/// Connect to `host`, through the proxy that `fetch()` would use for a URL on
/// it with the socket's scheme.
///
/// Errors name neither the proxy nor its credentials: they reach Worker code.
pub async fn connect(host: &str, port: u16, socket: Socket) -> std::io::Result<Connection> {
    static PROXIES: OnceLock<Matcher> = OnceLock::new();

    let authority = match host.parse::<Ipv6Addr>() {
        Ok(_) => format!("[{host}]:{port}"),
        Err(_) => format!("{host}:{port}"),
    };
    let target = Uri::builder()
        .scheme(socket.scheme())
        .authority(authority.as_str())
        .path_and_query("/")
        .build()
        .map_err(|error| Error::new(ErrorKind::InvalidInput, error))?;
    let Some(proxy) = PROXIES.get_or_init(Matcher::from_env).intercept(&target) else {
        return Ok(Connection {
            stream: crate::names::connect(unbracketed(host), port).await?,
            proxied: false,
        });
    };
    let stream = crate::asyncrt::timeout(PROXY_TIMEOUT, tunnel(&proxy, &authority, socket))
        .await
        .map_err(|_| {
            Error::new(
                ErrorKind::TimedOut,
                format!(
                    "proxy did not answer CONNECT to {authority} within {}ms",
                    PROXY_TIMEOUT.as_millis()
                ),
            )
        })??;
    Ok(Connection {
        stream,
        proxied: true,
    })
}

/// A URL writes an IPv6 address in brackets, and the resolver takes it without.
fn unbracketed(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host)
}

async fn tunnel(proxy: &Intercept, authority: &str, socket: Socket) -> std::io::Result<TcpStream> {
    let uri = proxy.uri();
    if uri.scheme() != Some(&Scheme::HTTP) {
        return Err(Error::new(
            ErrorKind::Unsupported,
            format!(
                "unsupported proxy scheme {:?}: sockets need an http:// proxy",
                uri.scheme_str().unwrap_or_default()
            ),
        ));
    }
    let host = unbracketed(uri.host().unwrap_or_default());
    let mut stream = crate::names::connect(host, uri.port_u16().unwrap_or(80))
        .await
        .map_err(|error| Error::new(error.kind(), format!("connect to proxy: {error}")))?;

    let mut request = format!(
        "CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\nX-Celld-Socket: {}\r\n",
        socket.name()
    )
    .into_bytes();
    if let Some(credentials) = proxy.basic_auth() {
        request.extend_from_slice(b"Proxy-Authorization: ");
        request.extend_from_slice(credentials.as_bytes());
        request.extend_from_slice(b"\r\n");
    }
    request.extend_from_slice(b"\r\n");
    stream.write_all(&request).await?;

    let head = response_head(&mut stream).await?;
    match status(&head) {
        Some(200..=299) => Ok(stream),
        Some(status) => Err(Error::other(format!(
            "proxy refused CONNECT to {authority}: {status}"
        ))),
        None => Err(Error::new(
            ErrorKind::InvalidData,
            format!("proxy sent a malformed answer to CONNECT to {authority}"),
        )),
    }
}

/// Read the response head and nothing after it. The target may speak first,
/// and its bytes can share a segment with the head, so peek before consuming.
async fn response_head(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    const END: &[u8] = b"\r\n\r\n";
    let mut head = Vec::new();
    let mut buffer = [0; 1024];
    while head.len() < MAX_RESPONSE_HEAD {
        let peeked = stream.peek(&mut buffer).await?;
        if peeked == 0 {
            return Err(Error::new(
                ErrorKind::UnexpectedEof,
                "proxy closed the connection before it answered CONNECT",
            ));
        }
        let consumed = head.len();
        head.extend_from_slice(&buffer[..peeked]);
        let end = head.windows(END.len()).position(|window| window == END);
        if let Some(end) = end {
            head.truncate(end + END.len());
        }
        let taken = head.len() - consumed;
        stream.read_exact(&mut buffer[..taken]).await?;
        if end.is_some() {
            return Ok(head);
        }
    }
    Err(Error::new(
        ErrorKind::InvalidData,
        format!("proxy answered CONNECT with more than {MAX_RESPONSE_HEAD} bytes of headers"),
    ))
}

fn status(head: &[u8]) -> Option<u16> {
    let line = std::str::from_utf8(head.split(|byte| *byte == b'\r').next()?).ok()?;
    let mut parts = line.split(' ');
    parts.next()?.strip_prefix("HTTP/1.")?;
    parts.next()?.parse().ok()
}
