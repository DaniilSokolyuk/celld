// Copyright 2026 Deno Land Inc. All rights reserved.

//! The peer tunnel: an upgraded stream per peer, plain HTTP inside.
//!
//! Establishment is an h1 upgrade on `/peer/tunnel` — CONNECT semantics with Upgrade
//! mechanics, because CONNECT's authority-form target fits this use badly.
//! After the 101 the connection is an opaque duplex stream, and app requests
//! cross as literal HTTP driven by hyper on both ends: the hop never
//! interprets the inner bytes, so the headers the cell must receive
//! byte-faithful (`Host`, `Content-Length`, `Upgrade`) are data here, not
//! metadata. Per-call control (scope, cell name, request id, capacity
//! handoff) rides `x-cells-*` headers on the inner request; node A overwrites
//! and node B strips them, so the reserved names cannot be smuggled by an
//! application in either direction.
//!
//! Idle tunnels are pooled per peer and reused for sequential calls — plain
//! h1 keep-alive inside the tunnel, never multiplexing. Without reuse every
//! call is a fresh TCP connection, and a loopback-speed caller saturates the
//! whole ephemeral-port range into TIME_WAIT within seconds (~1k calls/s is
//! the hard OS ceiling), which the pooled transport this replaces never hit.

use celld::console::INNER_REQUEST_ID_HEADER;
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::atomic::Ordering;
use std::sync::atomic::{AtomicBool, AtomicUsize};

use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use http_body_util::BodyExt;
use hyper::body::Body;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::Request;
use hyper::Response;
use hyper::StatusCode;
use hyper_util::rt::TokioIo;

use super::*;
use celld::js::HttpChunkStream;

pub(crate) const TUNNEL_PROTOCOL: &str = "celld-tunnel";
pub(crate) const TUNNEL_VERSION: &str = "5";
pub(crate) const VERSION_HEADER: &str = "x-cells-tunnel-version";
pub(crate) const KIND_HEADER: &str = "x-cells-tunnel-kind";
pub(crate) const SCOPE_HEADER: &str = "x-cells-scope";
pub(crate) const NAME_HEADER: &str = "x-cells-do-name";
pub(crate) const REQUEST_ID_HEADER: &str = "x-cells-request-id";
pub(crate) const HANDOFF_HEADER: &str = "x-cells-capacity-handoff";
/// The `Expect` of the application, empty without one, because node A sets its own on a
/// call whose body it sends only when the owner asks for it.
const EXPECT_HEADER: &str = "x-cells-expect";
/// The `TE` of the application, empty without one, because node A asks for a trailer.
const TE_HEADER: &str = "x-cells-te";
/// The trailer of an answer whose body broke off, with the cause.
const CAUSE_TRAILER: &str = "x-cells-body-error";

/// The inner headers node A owns. A overwrites them on the way in and B
/// strips them on the way out, so an application header with a reserved name
/// is dropped rather than obeyed.
const CONTROL_HEADERS: [&str; 6] = [
    SCOPE_HEADER,
    NAME_HEADER,
    REQUEST_ID_HEADER,
    HANDOFF_HEADER,
    EXPECT_HEADER,
    TE_HEADER,
];

enum TunnelKind {
    Do,
    Rpc,
    Data,
}

/// The control fields of one tunneled call, carried as inner-request headers
/// so one tunnel can serve calls for any cell.
pub(crate) struct TunnelControl {
    pub(crate) scope: String,
    pub(crate) name: Option<String>,
    pub(crate) request_id: Option<celld::js::RequestId>,
    pub(crate) capacity_handoff: bool,
}

/// A control field that an application chose: the name of an object, or of an
/// RPC method. It is UTF-8 on the wire, and `HeaderValue::to_str` takes only
/// ASCII, which left an object with a name like `комната` without `ctx.id.name`.
fn text(headers: &hyper::HeaderMap, field: &str) -> Option<String> {
    let value = headers.get(field)?;
    String::from_utf8(value.as_bytes().to_vec()).ok()
}

pub(crate) fn is_tunnel_request(request: &Request<Incoming>) -> bool {
    request
        .headers()
        .get(hyper::header::UPGRADE)
        .is_some_and(|value| value.as_bytes() == TUNNEL_PROTOCOL.as_bytes())
}

/// Node B: answer a tunnel establishment on `/peer/tunnel` with a 101 and serve the
/// inner connection until the peer closes it.
///
/// The establishment carries the fleet HMAC and nothing after it does. The
/// signature gates who can open a tunnel — the inner calls it then carries
/// are cell dispatches, and a reserved-class dispatch must demand the fleet
/// secret on every path the way `/runtime/` does. The signature does not
/// authenticate the bytes after the 101 and does not encrypt anything; the
/// private network remains the boundary for both.
pub(crate) fn accept(mut request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let path_and_query = request
        .uri()
        .path_and_query()
        .map_or_else(|| request.uri().path().to_string(), ToString::to_string);
    if let Err(error) = app.peer_auth.verify(
        request.method(),
        &path_and_query,
        request.headers(),
        b"",
        app.peer_auth.source(),
    ) {
        let mut denied = response(error.status(), error.message());
        // A wrong target means the dialer holds a stale lease for this
        // address; the stale marker lets its redispatch invalidate the
        // route instead of retrying the same dead name.
        if matches!(error, peer_auth::VerifyError::WrongTarget) {
            denied.headers_mut().insert(
                hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
                hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
            );
        }
        return peer_response(denied);
    }
    if refuses() {
        return old_route();
    }
    let headers = request.headers();
    if headers
        .get(VERSION_HEADER)
        .is_none_or(|value| value.as_bytes() != TUNNEL_VERSION.as_bytes())
    {
        return peer_response(response(
            StatusCode::UPGRADE_REQUIRED,
            "peer tunnel version is incompatible",
        ));
    }
    let kind = match headers
        .get(KIND_HEADER)
        .map(hyper::header::HeaderValue::as_bytes)
    {
        Some(b"do") => TunnelKind::Do,
        Some(b"rpc") => TunnelKind::Rpc,
        Some(b"data") => TunnelKind::Data,
        _ => {
            return peer_response(response(StatusCode::BAD_REQUEST, "unknown tunnel kind"));
        }
    };
    let upgrade = hyper::upgrade::on(&mut request);
    tokio::spawn(async move {
        let upgraded = match upgrade.await {
            Ok(upgraded) => upgraded,
            Err(_) => return,
        };
        match kind {
            TunnelKind::Do => serve_do(upgraded, app).await,
            TunnelKind::Rpc => serve_rpc(upgraded, app).await,
            TunnelKind::Data => serve_data(upgraded, app).await,
        }
    });
    let mut reply = response(StatusCode::SWITCHING_PROTOCOLS, "");
    reply.headers_mut().insert(
        hyper::header::UPGRADE,
        hyper::header::HeaderValue::from_static(TUNNEL_PROTOCOL),
    );
    reply.headers_mut().insert(
        hyper::header::CONNECTION,
        hyper::header::HeaderValue::from_static("upgrade"),
    );
    reply.headers_mut().insert(
        hyper::header::HeaderName::from_static(VERSION_HEADER),
        hyper::header::HeaderValue::from_static(TUNNEL_VERSION),
    );
    peer_response(reply)
}

/// The calls of peers whose answers have not been written. A tunnel is no longer
/// one of the connections that a stopping node waits for.
static ANSWERING: AtomicUsize = AtomicUsize::new(0);

struct Answering;

impl Answering {
    fn start() -> Self {
        ANSWERING.fetch_add(1, Ordering::SeqCst);
        Self
    }

    /// The call lasts until the connection has taken the whole answer.
    fn until_written(self, reply: HttpReply) -> HttpReply {
        reply.map(|body| {
            // Unlike `map_frame`, this keeps the length of the body.
            body.map_err(move |error| {
                let _answering = &self;
                error
            })
            .boxed_unsync()
        })
    }
}

impl Drop for Answering {
    fn drop(&mut self) {
        ANSWERING.fetch_sub(1, Ordering::SeqCst);
    }
}

/// How far a stop is with the tunnels of the peers.
#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Leaving {
    No,
    /// The objects have gone. A call gets the answer that its route is old, and its
    /// tunnel is not used again.
    Refuses,
    /// The process is about to exit.
    Closes,
}

static LEAVING: std::sync::LazyLock<watch::Sender<Leaving>> =
    std::sync::LazyLock::new(|| watch::channel(Leaving::No).0);
/// The tunnels that peers hold to this node.
static OPEN: AtomicUsize = AtomicUsize::new(0);

/// The objects of this node have gone to other nodes, so no call can run here.
pub(crate) fn refuse_calls() {
    LEAVING.send_if_modified(|leaving| {
        let first = *leaving == Leaving::No;
        if first {
            *leaving = Leaving::Refuses;
        }
        first
    });
}

fn refuses() -> bool {
    *LEAVING.borrow() >= Leaving::Refuses
}

/// Answer the last calls and close the tunnels. An exit alone would cut a call that has
/// just come, and its node could not tell whether it ran.
pub(crate) async fn close() {
    answers_gone().await;
    LEAVING.send_replace(Leaving::Closes);
    while OPEN.load(Ordering::SeqCst) > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
}

/// The owner has given the cell away, and nothing of the call has run.
pub(crate) fn is_old_route(headers: &hyper::HeaderMap) -> bool {
    let mark = headers.get(STALE_ROUTE_HEADER);
    mark.is_some_and(|value| value == STALE_ROUTE_VALUE)
}

pub(crate) fn old_route() -> HttpReply {
    let mut old = response(StatusCode::CONFLICT, "stale route");
    old.headers_mut().insert(
        hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
        hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
    );
    old.headers_mut().insert(
        hyper::header::CONNECTION,
        hyper::header::HeaderValue::from_static("close"),
    );
    peer_response(old)
}

/// Serve the calls of one tunnel until the peer or a stop closes it.
async fn serve<S>(upgraded: hyper::upgrade::Upgraded, service: S)
where
    S: hyper::service::Service<Request<Incoming>, Response = HttpReply, Error = Infallible>,
    S::Future: Send + 'static,
    S: Send + 'static,
{
    OPEN.fetch_add(1, Ordering::SeqCst);
    struct Open;
    impl Drop for Open {
        fn drop(&mut self) {
            OPEN.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let _open = Open;
    let connection = hyper::server::conn::http1::Builder::new()
        .serve_connection(upgraded, service)
        .with_upgrades();
    tokio::pin!(connection);
    let mut leaving = LEAVING.subscribe();
    let closes = async {
        let _ = leaving
            .wait_for(|leaving| *leaving == Leaving::Closes)
            .await;
    };
    celld::asyncrt::select! {
        _ = &mut connection => return,
        () = closes => {}
    }
    connection.as_mut().graceful_shutdown();
    let _ = connection.await;
}

/// Wait until no peer waits for an answer of this node.
pub(crate) async fn answers_gone() {
    while ANSWERING.load(Ordering::SeqCst) > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// Whether the call has read its request body to the end.
///
/// hyper closes a connection whose request body was not read, and does not announce
/// it. The other node had sent the body whole, into the buffers of the kernels, so it
/// put the tunnel back into its pool, and its next call was lost there.
#[derive(Clone)]
struct BodyRead(Arc<AtomicBool>);

impl BodyRead {
    fn of(body: &Incoming) -> Self {
        Self(Arc::new(AtomicBool::new(body.is_end_stream())))
    }

    /// `chunks`, which tell when they have ended.
    fn watch(&self, chunks: HttpChunkStream) -> HttpChunkStream {
        let read = self.0.clone();
        let end = futures_util::stream::poll_fn(move |_| {
            read.store(true, Ordering::SeqCst);
            std::task::Poll::Ready(None)
        });
        Box::pin(chunks.chain(end))
    }

    /// Announce the close with the answer.
    fn mark(&self, mut reply: HttpReply) -> HttpReply {
        if !self.0.load(Ordering::SeqCst) {
            let close = hyper::header::HeaderValue::from_static("close");
            reply.headers_mut().insert(hyper::header::CONNECTION, close);
        }
        reply
    }
}

/// One inner request, one call: parse the app request hyper already framed,
/// dispatch it exactly as the enveloped path did, and let the reply stream
/// back as an ordinary HTTP response. The connection serves calls until the
/// peer closes it or an inner upgrade consumes it.
async fn serve_do(upgraded: hyper::upgrade::Upgraded, app: AppHandle) {
    let service = service_fn(move |mut inner: Request<Incoming>| {
        let app = app.clone();
        let answering = Answering::start();
        let call = async move {
            if refuses() {
                return Ok::<_, Infallible>(old_route());
            }
            let Some(scope) = inner
                .headers()
                .get(SCOPE_HEADER)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
                .filter(|scope| celld_logic::cell::valid_cell_scope(scope))
            else {
                return Ok::<_, Infallible>(peer_response(malformed_scope()));
            };
            let control = TunnelControl {
                scope,
                name: text(inner.headers(), NAME_HEADER),
                request_id: inner
                    .headers()
                    .get(REQUEST_ID_HEADER)
                    .and_then(|value| value.to_str().ok())
                    .and_then(celld::js::parse_request_id),
                capacity_handoff: inner.headers().get(HANDOFF_HEADER).is_some(),
            };
            if let Some(expect) = inner.headers_mut().remove(EXPECT_HEADER) {
                inner.headers_mut().remove(hyper::header::EXPECT);
                if !expect.is_empty() {
                    inner.headers_mut().insert(hyper::header::EXPECT, expect);
                }
            }
            let tells = inner.method() != hyper::Method::HEAD && wants_cause(inner.headers_mut());
            let headers: Vec<_> = header_pairs(inner.headers())
                .filter(|(name, _)| !CONTROL_HEADERS.contains(&name.as_str()))
                .collect();
            // A Worker can request a socket with just `Upgrade: websocket`.
            // Complete the tunnel handshake only after saving the headers the
            // object should see. The ingress node answers the browser's key.
            let tunnel_upgrade = if requests_websocket_upgrade(&headers) {
                use hyper::header::{HeaderValue, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_VERSION};
                inner
                    .headers_mut()
                    .entry(SEC_WEBSOCKET_KEY)
                    .or_insert_with(|| {
                        HeaderValue::from_str(&fastwebsockets::handshake::generate_key())
                            .expect("WebSocket keys are base64")
                    });
                inner
                    .headers_mut()
                    .entry(SEC_WEBSOCKET_VERSION)
                    .or_insert(HeaderValue::from_static("13"));
                match fastwebsockets::upgrade::upgrade(&mut inner) {
                    Ok(pair) => Some(pair),
                    Err(error) => {
                        return Ok(peer_response(response(
                            StatusCode::BAD_REQUEST,
                            format!("tunneled upgrade: {error}"),
                        )));
                    }
                }
            } else {
                None
            };
            let (parts, body) = inner.into_parts();
            // Streaming by construction: the inner body is handed to the
            // isolate as a stream whatever its size, bounded the way the
            // enveloped path bounded its frame.
            let read = BodyRead::of(&body);
            let limited = http_body_util::Limited::new(body, MAX_PEER_FORWARD_BODY_BYTES);
            let chunks: HttpChunkStream = Box::pin(
                http_body_util::BodyStream::new(limited)
                    .try_filter_map(|frame| async move { Ok(frame.into_data().ok()) })
                    .map_ok(|data: Bytes| data.to_vec())
                    .map_err(
                        |error| match error.is::<http_body_util::LengthLimitError>() {
                            true => error.to_string(),
                            false => celld::engine_api::caller_gone(&error.to_string()),
                        },
                    ),
            );
            let stream_id = match celld::js::register_body_stream(read.watch(chunks)) {
                Ok(stream_id) => stream_id,
                Err(error) => {
                    return Ok(peer_response(response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("request body stream: {error}"),
                    )));
                }
            };
            let body = celld::js::RequestBody::Stream(stream_id);
            let fetch = ForwardedFetch {
                name: control.name,
                url: parts.uri.to_string(),
                method: parts.method.to_string(),
                headers,
                request_id: control.request_id,
                capacity_handoff: control.capacity_handoff,
            };
            let outcome = dispatch_forwarded_fetch(app.clone(), control.scope, fetch, body).await;
            let (websocket, worker_headers) = match outcome {
                ForwardedFetchOutcome::Reply(reply) => {
                    let reply = if tells { tell_cause(reply) } else { reply };
                    return Ok(read.mark(reply));
                }
                ForwardedFetchOutcome::WebSocket { websocket, headers } => (websocket, headers),
            };
            let Some((accept, upgrade)) = tunnel_upgrade else {
                let refusal =
                    super::websocket::refuse_websocket_without_upgrade(&app, websocket).await;
                return Ok(peer_response(refusal));
            };
            // The cell accepted: hand the inner stream to the same socket
            // task a local client gets, and answer with the real 101. The
            // Worker's application headers ride along; the sidecars and
            // the hop framing die here.
            let served = super::websocket::serve_upgrade(app, upgrade, websocket);
            tokio::spawn(async move {
                if let Err(error) = served.await {
                    eprintln!("celld tunneled upgrade failed: {error:#}");
                }
            });
            let (accept_parts, _) = accept.into_parts();
            let mut answer = Response::from_parts(
                accept_parts,
                BodyExt::boxed_unsync(http_body_util::Empty::new().map_err(|never| match never {})),
            );
            for (name, value) in &worker_headers {
                let lowered = name.to_ascii_lowercase();
                if lowered == "content-length"
                    || lowered == "upgrade"
                    || lowered == "connection"
                    || lowered == "sec-websocket-accept"
                    || is_peer_mark(&lowered)
                {
                    continue;
                }
                let Ok(name) = hyper::header::HeaderName::from_bytes(name.as_bytes()) else {
                    continue;
                };
                let Ok(value) = hyper::header::HeaderValue::from_str(value) else {
                    continue;
                };
                answer.headers_mut().append(name, value);
            }
            Ok(peer_response(answer))
        };
        async move { call.await.map(|reply| answering.until_written(reply)) }
    });
    serve(upgraded, service).await;
}

type TunnelSender = hyper::client::conn::http1::SendRequest<TunnelBody>;

/// The peer rejected the outer tunnel before an application request crossed
/// it. This is a definite stale route, so the caller can refresh ownership
/// without risking a duplicate handler invocation.
#[derive(Debug)]
pub(crate) struct StaleTunnelRoute;

impl std::fmt::Display for StaleTunnelRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("peer rejected the stale tunnel route")
    }
}

impl std::error::Error for StaleTunnelRoute {}

/// The value of [`STALE_ROUTE_HEADER`] by which a node says that it still recovers its
/// own log. It takes no tunnel until then, so no call has reached it.
const STARTING_VALUE: &str = "starting";

/// Node B: the answer to a tunnel while the node starts.
pub(crate) fn refuse_while_starting() -> HttpReply {
    let mut refused = response(
        StatusCode::SERVICE_UNAVAILABLE,
        "predecessor recovery in progress",
    );
    refused.headers_mut().insert(
        hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
        hyper::header::HeaderValue::from_static(STARTING_VALUE),
    );
    peer_response(refused)
}

/// The peer said so itself. An answer without its mark can come from anybody at that
/// address.
#[derive(Debug)]
pub(crate) struct PeerStarts;

impl std::fmt::Display for PeerStarts {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("the peer still starts")
    }
}

impl std::error::Error for PeerStarts {}

/// Who node A dials and how it proves itself. One borrow carries the
/// client, the fleet key, and the routed peer's address and name through
/// an attempt.
pub(crate) struct Peer<'a> {
    pub(crate) http: &'a reqwest::Client,
    pub(crate) auth: &'a PeerAuth,
    pub(crate) addr: &'a str,
    pub(crate) node: &'a str,
}

/// Idle tunnels per (peer, kind). A sender goes back only after its response
/// body reaches a clean end, so active replies do not consume the idle bound.
/// A dropped or poisoned connection reports `is_closed` and is purged on scan.
static TUNNELS: std::sync::OnceLock<std::sync::Mutex<HashMap<String, Vec<TunnelSender>>>> =
    std::sync::OnceLock::new();
/// Completed idle tunnels count against this bound. Active calls own their
/// senders outside the pool, so concurrency cannot evict a reusable tunnel.
const TUNNEL_POOL_CAP: usize = 64;

fn checkout(key: &str) -> Option<TunnelSender> {
    let mut pool = TUNNELS.get_or_init(Default::default).lock().unwrap();
    let senders = pool.get_mut(key)?;
    senders.retain(|sender| !sender.is_closed());
    let index = senders.iter().position(TunnelSender::is_ready)?;
    Some(senders.swap_remove(index))
}

fn park(key: &str, sender: TunnelSender) {
    let mut pool = TUNNELS.get_or_init(Default::default).lock().unwrap();
    let senders = pool.entry(key.to_string()).or_default();
    if senders.len() < TUNNEL_POOL_CAP {
        senders.push(sender);
    }
}

/// The peer did not accept the signature of an establishment.
#[derive(Debug)]
struct Unauthorized;

impl std::fmt::Display for Unauthorized {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "tunnel establishment answered {}",
            StatusCode::UNAUTHORIZED
        )
    }
}

impl std::error::Error for Unauthorized {}

/// Establish a tunnel, and sign once more if the peer refuses the signature.
///
/// A signature is valid for 30 seconds. A connection to a peer that is silent
/// waits in the peer's kernel, and the peer reads an old signature when it goes
/// on. The request of the application is still here, so nothing runs twice.
async fn establish(peer: &Peer<'_>, kind: &'static str) -> anyhow::Result<TunnelSender> {
    match establish_once(peer, kind).await {
        Err(error) if error.is::<Unauthorized>() => establish_once(peer, kind).await,
        established => established,
    }
}

/// Establish a fresh tunnel to `addr` and hand back its inner h1 client.
/// The establishment is a bodiless GET, so the fleet HMAC signs it whole —
/// the one signature every call on this tunnel then rides.
async fn establish_once(peer: &Peer<'_>, kind: &'static str) -> anyhow::Result<TunnelSender> {
    let request = peer
        .http
        .get(format!("http://{}/peer/tunnel", peer.addr))
        .header(reqwest::header::UPGRADE, TUNNEL_PROTOCOL)
        .header(reqwest::header::CONNECTION, "upgrade")
        .header(VERSION_HEADER, TUNNEL_VERSION)
        .header(KIND_HEADER, kind)
        .header(
            peer_auth::RESPONSE_VERSION_HEADER,
            peer_auth::PROTOCOL_VERSION_TEXT,
        );
    let response = peer
        .auth
        .sign(request, "GET", "/peer/tunnel", b"", peer.node)?
        .send()
        .await?;
    peer_auth::validate_response(response.headers())?;
    match response.headers().get(STALE_ROUTE_HEADER) {
        Some(value) if value == STALE_ROUTE_VALUE => return Err(StaleTunnelRoute.into()),
        Some(value) if value == STARTING_VALUE => return Err(PeerStarts.into()),
        _ => {}
    }
    if response.status() == StatusCode::UNAUTHORIZED {
        return Err(Unauthorized.into());
    }
    anyhow::ensure!(
        response.status() == reqwest::StatusCode::SWITCHING_PROTOCOLS,
        "tunnel establishment answered {}",
        response.status()
    );
    let upgraded = response.upgrade().await?;
    let (sender, connection) = hyper::client::conn::http1::Builder::new()
        .handshake(TokioIo::new(upgraded))
        .await?;
    tokio::spawn(async move {
        let _ = connection.with_upgrades().await;
    });
    Ok(sender)
}

fn inner_request(
    control: &TunnelControl,
    url: &str,
    method: &str,
    headers: &[(String, String)],
    body: TunnelBody,
) -> anyhow::Result<Request<TunnelBody>> {
    let mut inner = Request::builder().method(method).uri(url);
    for (name, value) in headers {
        if CONTROL_HEADERS
            .iter()
            .any(|reserved| reserved.eq_ignore_ascii_case(name))
        {
            continue;
        }
        inner = inner.header(name.as_str(), value.as_str());
    }
    inner = inner.header(SCOPE_HEADER, control.scope.as_str());
    if let Some(name) = &control.name {
        inner = inner.header(NAME_HEADER, name);
    }
    if let Some(request_id) = control.request_id {
        inner = inner.header(REQUEST_ID_HEADER, celld::js::request_id_string(request_id));
    }
    if control.capacity_handoff {
        inner = inner.header(HANDOFF_HEADER, "1");
    }
    Ok(inner.body(body)?)
}

/// The connection to the owner broke after it had taken the request, so the
/// owner may have run it.
#[derive(Debug)]
pub(crate) struct AnswerLost;

impl std::fmt::Display for AnswerLost {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(
            "the connection to the owner broke before the answer; whether the call ran is not known",
        )
    }
}

impl std::error::Error for AnswerLost {}

/// A body that can be read only once, and stays where it is until the owner asks for it.
///
/// An owner that has handed the object over answers without a look at the body. The call
/// then goes to the next owner, which needs the body whole. The owner asks as HTTP has
/// it: the request says `Expect: 100-continue`, and hyper answers 100 when the object
/// reads the body for the first time.
struct WaitingBody {
    stream_id: u64,
    asked: Arc<tokio::sync::Notify>,
    begins: tokio::sync::oneshot::Sender<HttpChunkStream>,
}

impl WaitingBody {
    fn new(stream_id: u64) -> (Self, TunnelBody) {
        let (begins, begun) = tokio::sync::oneshot::channel::<HttpChunkStream>();
        let body = futures_util::stream::once(begun)
            .map(|begun| match begun {
                Ok(chunks) => chunks,
                // The call is over, and so is its connection.
                Err(_) => futures_util::stream::iter([Err("the body was not sent".into())]).boxed(),
            })
            .flatten();
        let waiting = Self {
            stream_id,
            asked: Arc::default(),
            begins,
        };
        (waiting, stream_body(Box::pin(body)))
    }

    fn mark(&self, request: &mut Request<TunnelBody>) {
        use hyper::header::{HeaderValue, EXPECT};
        let own = request
            .headers_mut()
            .insert(EXPECT, HeaderValue::from_static("100-continue"));
        let own = own.unwrap_or(HeaderValue::from_static(""));
        request.headers_mut().insert(EXPECT_HEADER, own);
        let asked = self.asked.clone();
        hyper::ext::on_informational(request, move |said| {
            if said.status() == StatusCode::CONTINUE {
                asked.notify_one();
            }
        });
    }

    fn begin(self) -> anyhow::Result<()> {
        let chunks = celld::js::take_body_stream(self.stream_id)
            .map_err(|error| anyhow::anyhow!("take tunnel body: {error}"))?;
        // A connection that is gone, or a method without a body, takes none.
        let _ = self.begins.send(chunks);
        Ok(())
    }
}

/// Send one inner request, preferring a pooled tunnel. A pooled connection can
/// be dead, because its peer restarted since, or die between checkout and use.
/// hyper gives a request back that it has not begun to write, whatever its body,
/// and that one goes out on the next tunnel. Any other request is sent once: the
/// peer may have run it, and a second time is a second write.
async fn send_inner(
    peer: &Peer<'_>,
    kind: &'static str,
    build: impl FnOnce(TunnelBody) -> anyhow::Result<Request<TunnelBody>>,
    body: celld::js::RequestBody,
) -> anyhow::Result<Response<PooledResponseBody>> {
    let key = format!("{}#{kind}", peer.addr);
    let (mut waiting, mut request) = match body {
        celld::js::RequestBody::Bytes(bytes) => (None, build(full_body(bytes))?),
        celld::js::RequestBody::Stream(stream_id) => {
            let (waiting, body) = WaitingBody::new(stream_id);
            let mut request = build(body)?;
            waiting.mark(&mut request);
            (Some(waiting), request)
        }
    };
    loop {
        let (sender, fresh) = match checkout(&key) {
            Some(sender) => (sender, false),
            None => {
                let established = establish(peer, kind).await;
                (
                    established.map_err(|error| error.context(NothingSent))?,
                    true,
                )
            }
        };
        let answer = send_on_tunnel(&key, sender, request);
        tokio::pin!(answer);
        let asked = waiting.as_ref().map(|waiting| waiting.asked.clone());
        let asked = async {
            match asked {
                Some(asked) => asked.notified().await,
                None => std::future::pending().await,
            }
        };
        let answered = celld::asyncrt::select! {
            answered = &mut answer => answered,
            () = asked => {
                if let Some(waiting) = waiting.take() {
                    waiting.begin()?;
                }
                answer.await
            }
        };
        match answered {
            Ok(response) => {
                let old_route = response.headers().get(STALE_ROUTE_HEADER);
                if old_route.is_none_or(|value| value != STALE_ROUTE_VALUE) {
                    // The object can answer first and read the body later, and hyper asks
                    // for no body after an answer.
                    if let Some(waiting) = waiting {
                        waiting.begin()?;
                    }
                }
                return Ok(response);
            }
            Err(mut error) => match error.take_message() {
                Some(_) if fresh => {
                    let error = anyhow::Error::new(error.into_error());
                    return Err(error.context(NothingSent));
                }
                Some(unsent) => request = unsent,
                None => return Err(answer_lost(error)),
            },
        }
    }
}

/// No byte of the request went to the owner.
#[derive(Debug)]
pub(crate) struct NothingSent;

impl std::fmt::Display for NothingSent {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("no tunnel to the owner; the call did not run")
    }
}

impl std::error::Error for NothingSent {}

type SendError = Box<hyper::client::conn::TrySendError<Request<TunnelBody>>>;

fn answer_lost(error: SendError) -> anyhow::Error {
    anyhow::Error::new(error.into_error()).context(AnswerLost)
}

async fn send_on_tunnel(
    key: &str,
    mut sender: TunnelSender,
    request: Request<TunnelBody>,
) -> Result<Response<PooledResponseBody>, SendError> {
    let response = sender.try_send_request(request).await.map_err(Box::new)?;
    let reusable =
        (response.status() != StatusCode::SWITCHING_PROTOCOLS).then(|| (key.to_string(), sender));
    Ok(response.map(|body| PooledResponseBody { body, reusable }))
}

/// An inner response owns its tunnel until the body finishes successfully.
/// Returning the sender at the response head makes active replies consume the
/// idle-pool bound. Sustained RPC concurrency then creates and discards one
/// upgraded TCP connection for every overflow call.
pub(crate) struct PooledResponseBody {
    body: Incoming,
    reusable: Option<(String, TunnelSender)>,
}

impl Body for PooledResponseBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        match std::pin::Pin::new(&mut self.body).poll_frame(cx) {
            std::task::Poll::Ready(None) => {
                if let Some((key, sender)) = self.reusable.take() {
                    park(&key, sender);
                }
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Ready(Some(Err(error))) => {
                // The unread or failed stream cannot carry another request.
                self.reusable.take();
                std::task::Poll::Ready(Some(Err(error)))
            }
            other => other,
        }
    }

    fn is_end_stream(&self) -> bool {
        // Force one final poll while the sender is still attached. A zero-byte
        // response can otherwise skip `poll_frame` and close a reusable tunnel.
        self.reusable.is_none() && self.body.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
}

pub(crate) async fn fetch(
    peer: &Peer<'_>,
    control: &TunnelControl,
    url: String,
    method: String,
    headers: Vec<(String, String)>,
    body: celld::js::RequestBody,
) -> anyhow::Result<Response<PooledResponseBody>> {
    send_inner(
        peer,
        "do",
        |body| {
            let mut request = inner_request(control, &url, &method, &headers, body)?;
            ask_for_cause(&mut request);
            Ok(request)
        },
        body,
    )
    .await
    .map(|mut response| {
        drop_own_trailer(response.headers_mut());
        response
    })
}

/// Ask the owner for the cause when the body of its answer breaks off.
///
/// The end of the connection alone says only that it broke, and the caller could not tell an
/// object that failed from a node that is gone. HTTP has trailers for what is known after
/// the body has begun, and hyper sends them to a client that says `TE: trailers`.
fn ask_for_cause<B>(request: &mut Request<B>) {
    use hyper::header::{HeaderValue, TE};
    let own = request
        .headers_mut()
        .insert(TE, HeaderValue::from_static("trailers"));
    let own = own.unwrap_or(HeaderValue::from_static(""));
    request.headers_mut().insert(TE_HEADER, own);
}

/// Whether the caller asked, which also gives the application its own `TE` back.
fn wants_cause(headers: &mut hyper::HeaderMap) -> bool {
    let Some(own) = headers.remove(TE_HEADER) else {
        return false;
    };
    headers.remove(hyper::header::TE);
    if !own.is_empty() {
        headers.insert(hyper::header::TE, own);
    }
    true
}

/// The answer, whose body ends with the cause in a trailer where it would break off.
///
/// Only a chunked answer has room for a trailer. hyper leaves it out of any other without a
/// word, and then a part would look like the whole, so any other breaks off as before.
fn tell_cause(mut reply: HttpReply) -> HttpReply {
    use hyper::header::{HeaderValue, CONTENT_LENGTH, TRAILER};
    let status = reply.status();
    let bodiless = status.is_informational()
        || matches!(status, StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED);
    if bodiless
        || reply.headers().contains_key(CONTENT_LENGTH)
        || reply.body().size_hint().exact().is_some()
    {
        return reply;
    }
    let trailer = HeaderValue::from_static(CAUSE_TRAILER);
    reply.headers_mut().append(TRAILER, trailer);
    reply.map(|body| BodyExt::boxed_unsync(TellingBody { body, told: false }))
}

struct TellingBody {
    body: TunnelBody,
    told: bool,
}

impl Body for TellingBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, std::io::Error>>> {
        use std::task::Poll;
        if self.told {
            return Poll::Ready(None);
        }
        match std::pin::Pin::new(&mut self.body).poll_frame(cx) {
            Poll::Ready(Some(Err(error))) => {
                self.told = true;
                let trailers = hyper::HeaderMap::from_iter([(
                    hyper::header::HeaderName::from_static(CAUSE_TRAILER),
                    cause_value(&error.to_string()),
                )]);
                Poll::Ready(Some(Ok(hyper::body::Frame::trailers(trailers))))
            }
            other => other,
        }
    }
}

/// A cause as a header value: percent-encoded, and not longer than hyper takes.
fn cause_value(cause: &str) -> hyper::header::HeaderValue {
    const PLAIN: &percent_encoding::AsciiSet = &percent_encoding::CONTROLS.add(b'%');
    let cause: String = cause.chars().take(1000).collect();
    let value = percent_encoding::utf8_percent_encode(&cause, PLAIN).to_string();
    hyper::header::HeaderValue::from_str(&value).expect("percent-encoded text is ASCII")
}

fn cause_of(trailers: &hyper::HeaderMap) -> Option<String> {
    let value = trailers.get(CAUSE_TRAILER)?.as_bytes();
    let cause = percent_encoding::percent_decode(value).decode_utf8_lossy();
    Some(cause.into_owned())
}

/// The announcement of the trailer is between the two nodes. One of the object stays, and
/// hyper has joined the two into one line.
fn drop_own_trailer(headers: &mut hyper::HeaderMap) {
    use hyper::header::{HeaderValue, TRAILER};
    let announced: Vec<_> = headers.get_all(TRAILER).iter().cloned().collect();
    headers.remove(TRAILER);
    for value in announced {
        let Ok(names) = value.to_str() else {
            headers.append(TRAILER, value);
            continue;
        };
        let names = names.split(',').map(str::trim);
        let names: Vec<_> = names.filter(|name| *name != CAUSE_TRAILER).collect();
        if !names.is_empty() {
            let names = HeaderValue::from_str(&names.join(", ")).expect("parts of a value");
            headers.append(TRAILER, names);
        }
    }
}

pub(crate) const METHOD_HEADER: &str = "x-cells-rpc-method";

/// One inner request, one RPC: the method name rides a header, the
/// arguments ride the body, and the content type says which encoding the
/// caller used.
async fn serve_rpc(upgraded: hyper::upgrade::Upgraded, app: AppHandle) {
    let service = service_fn(move |inner: Request<Incoming>| {
        let app = app.clone();
        let answering = Answering::start();
        let call = async move {
            if refuses() {
                return Ok::<_, Infallible>(old_route());
            }
            let Some(scope) = inner
                .headers()
                .get(SCOPE_HEADER)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
                .filter(|scope| celld_logic::cell::valid_cell_scope(scope))
            else {
                return Ok::<_, Infallible>(peer_response(malformed_scope()));
            };
            let name = text(inner.headers(), NAME_HEADER);
            let capacity_handoff = inner.headers().contains_key(HANDOFF_HEADER);
            let structured = inner
                .headers()
                .get(hyper::header::CONTENT_TYPE)
                .is_some_and(|value| value.as_bytes() == b"application/octet-stream");
            let console_id = text(inner.headers(), INNER_REQUEST_ID_HEADER)
                .and_then(|id| celld::console::request_id(&id));
            let Some(method) = text(inner.headers(), METHOD_HEADER) else {
                return Ok::<_, Infallible>(peer_response(response(
                    StatusCode::BAD_REQUEST,
                    "RPC method header is missing",
                )));
            };
            let body =
                match collect_limited_body(inner.into_body(), MAX_PEER_FORWARD_BODY_BYTES).await {
                    Ok(body) => body,
                    Err(error) => {
                        return Ok(peer_response(body_read_error("tunnel RPC", error)));
                    }
                };
            let args = if structured {
                celld::js::RpcData::V8(body)
            } else {
                match String::from_utf8(body.to_vec()) {
                    Ok(json) => celld::js::RpcData::Json(json),
                    Err(_) => {
                        return Ok(peer_response(response(
                            StatusCode::BAD_REQUEST,
                            "JSON RPC arguments are not UTF-8",
                        )));
                    }
                }
            };
            let reply = dispatch_forwarded_rpc(
                app,
                scope,
                name,
                method,
                args,
                console_id,
                capacity_handoff,
            )
            .await;
            Ok(reply)
        };
        async move { call.await.map(|reply| answering.until_written(reply)) }
    });
    serve(upgraded, service).await;
}

/// Node A: one RPC through the pooled rpc tunnel.
pub(crate) async fn rpc(
    peer: &Peer<'_>,
    scope: &str,
    name: Option<&str>,
    method: &str,
    args: &celld::js::RpcData,
    console_id: Option<&str>,
    capacity_handoff: bool,
) -> anyhow::Result<Response<PooledResponseBody>> {
    let (content_type, payload) = match args {
        celld::js::RpcData::Json(json) => ("application/json", Bytes::from(json.clone())),
        celld::js::RpcData::V8(bytes) => ("application/octet-stream", bytes.clone()),
    };
    send_inner(
        peer,
        "rpc",
        |body| {
            let mut inner = Request::builder()
                .method("POST")
                .uri("/")
                .header(SCOPE_HEADER, scope)
                .header(METHOD_HEADER, method)
                .header(hyper::header::CONTENT_TYPE, content_type);
            if let Some(name) = name {
                inner = inner.header(NAME_HEADER, name);
            }
            if let Some(id) = console_id {
                inner = inner.header(INNER_REQUEST_ID_HEADER, id);
            }
            if capacity_handoff {
                inner = inner.header(HANDOFF_HEADER, "1");
            }
            Ok(inner.body(body)?)
        },
        celld::js::RequestBody::Bytes(payload),
    )
    .await
}

/// One inner request, one request of a control plane for the data of a cell. Node A has
/// checked its token, and the signature of the tunnel vouches for node A.
async fn serve_data(upgraded: hyper::upgrade::Upgraded, app: AppHandle) {
    let service = service_fn(move |inner: Request<Incoming>| {
        let app = app.clone();
        let answering = Answering::start();
        async move {
            let scope = text(inner.headers(), SCOPE_HEADER)
                .filter(|scope| celld_logic::cell::valid_cell_scope(scope));
            let capacity_handoff = inner.headers().contains_key(HANDOFF_HEADER);
            let reply = match scope {
                _ if refuses() => old_route(),
                None => malformed_scope(),
                Some(scope) => data_api::from_peer(&app, &scope, inner, capacity_handoff).await,
            };
            Ok::<_, Infallible>(answering.until_written(peer_response(reply)))
        }
    });
    serve(upgraded, service).await;
}

/// Node A: one request for the data of a cell.
pub(crate) async fn data(
    peer: &Peer<'_>,
    scope: &str,
    uri: &hyper::Uri,
    body: celld::js::RequestBody,
    capacity_handoff: bool,
) -> anyhow::Result<Response<PooledResponseBody>> {
    let method = match body {
        celld::js::RequestBody::Bytes(_) => "GET",
        celld::js::RequestBody::Stream(_) => "POST",
    };
    let control = TunnelControl {
        scope: scope.to_owned(),
        name: None,
        request_id: None,
        capacity_handoff,
    };
    let url = uri.to_string();
    send_inner(
        peer,
        "data",
        |body| inner_request(&control, &url, method, &[], body),
        body,
    )
    .await
}

/// The owner half of a tunneled WebSocket 101, parked until the caller's own
/// client socket finishes upgrading.
static TUNNEL_UPGRADES: std::sync::OnceLock<std::sync::Mutex<HashMap<u64, ParkedUpgrade>>> =
    std::sync::OnceLock::new();
static NEXT_TUNNEL_UPGRADE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

struct ParkedUpgrade {
    upgrade: hyper::upgrade::OnUpgrade,
    /// Ends the wait of [`park_upgrade`] when it drops.
    _claimed: tokio::sync::oneshot::Sender<()>,
}

/// A Worker can drop the response with the socket, and nothing tells the host. The
/// tunnel then closes when no handler that got the response can still run.
pub(crate) fn park_upgrade(upgrade: hyper::upgrade::OnUpgrade) -> u64 {
    let (_claimed, claimed) = tokio::sync::oneshot::channel();
    let parked = ParkedUpgrade { upgrade, _claimed };
    let id = NEXT_TUNNEL_UPGRADE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    TUNNEL_UPGRADES
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .insert(id, parked);
    tokio::spawn(async move {
        let budget = celld::js::handler_budget();
        if tokio::time::timeout(budget, claimed).await.is_err() {
            drop(remove_upgrade(id));
        }
    });
    id
}

fn remove_upgrade(parked: u64) -> Option<hyper::upgrade::OnUpgrade> {
    TUNNEL_UPGRADES
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .remove(&parked)
        .map(|parked| parked.upgrade)
}

/// Own one parked upgrade after its numeric id returns from JavaScript.
///
/// The id itself releases nothing. Binding it to this value makes every early
/// response exit and every cancelled executor task remove the stored upgrade.
/// A successful splice consumes the same value and takes the connection once.
pub(crate) struct TunnelUpgradeClaim {
    upgrade: hyper::upgrade::OnUpgrade,
}

pub(crate) fn claim_upgrade(parked: u64) -> anyhow::Result<TunnelUpgradeClaim> {
    let upgrade = remove_upgrade(parked)
        .ok_or_else(|| anyhow::anyhow!("tunneled upgrade {parked} is gone"))?;
    Ok(TunnelUpgradeClaim { upgrade })
}

impl TunnelUpgradeClaim {
    fn into_upgrade(self) -> hyper::upgrade::OnUpgrade {
        self.upgrade
    }

    /// The end of a client, for a Worker that keeps the socket.
    pub(crate) async fn into_socket(
        self,
    ) -> anyhow::Result<fastwebsockets::WebSocket<TokioIo<hyper::upgrade::Upgraded>>> {
        let stream = TokioIo::new(self.upgrade.await?);
        let role = fastwebsockets::Role::Client;
        Ok(fastwebsockets::WebSocket::after_handshake(stream, role))
    }
}

/// Splice the upgraded client socket to the tunneled owner: the hop stops
/// dispatching WebSocket frames and copies bytes until either side closes.
pub(crate) async fn splice<S>(client: S, parked: TunnelUpgradeClaim) -> anyhow::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let upgrade = parked.into_upgrade();
    let inner = upgrade.await?;
    let inner = TokioIo::new(inner);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let (mut inner_read, mut inner_write) = tokio::io::split(inner);
    let to_owner = tokio::io::copy(&mut client_read, &mut inner_write);
    tokio::pin!(to_owner);
    let ended = celld::asyncrt::select! {
        _ = &mut to_owner => {
            // The client went away; the owner sees EOF through the tunnel
            // and runs its own close dispatch.
            return Ok(());
        }
        ended = copy_owner_to_client(&mut inner_read, &mut client_write) => ended,
    };
    // A second Close fails browser channels. An incomplete frame
    // would consume a synthetic Close as payload, so only append at
    // a frame boundary before the owner starts closing.
    let (code, reason) = match ended {
        OwnerEnd::Closed => return Ok(()),
        OwnerEnd::Lost => (1012, "owner unavailable"),
        OwnerEnd::Stop => (1012, super::websocket::SERVICE_RESTART),
    };
    // One unmasked frame, whose body is short (RFC 6455, 5.2).
    let mut close = vec![0x88, 2 + reason.len() as u8];
    close.extend(u16::to_be_bytes(code));
    close.extend(reason.as_bytes());
    let written = async {
        use tokio::io::AsyncWriteExt;
        client_write.write_all(&close).await?;
        client_write.flush().await
    };
    if written.await.is_err() || matches!(ended, OwnerEnd::Lost) {
        return Ok(());
    }
    // The client answers the close, and the object hears it from that answer. What the
    // object still says comes too late.
    let mut late = tokio::io::sink();
    let answered = async {
        celld::asyncrt::select! {
            _ = to_owner => {}
            _ = tokio::io::copy(&mut inner_read, &mut late) => {}
        }
    };
    let _ = tokio::time::timeout(CLOSE_ANSWER_GRACE, answered).await;
    Ok(())
}

/// How long the node waits at its end for the answer of a client to a close. It is less
/// than what a stop gives its connections.
const CLOSE_ANSWER_GRACE: std::time::Duration = std::time::Duration::from_secs(1);

/// How the bytes of the owner ended.
enum OwnerEnd {
    /// No close can follow: the owner sent one, or a frame is not whole, or the client
    /// takes no more.
    Closed,
    /// At the end of a frame, without a close.
    Lost,
    /// This node stops, and the client has whole frames.
    Stop,
}

async fn copy_owner_to_client<R, W>(owner: &mut R, client: &mut W) -> OwnerEnd
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut scanner = celld_logic::schedule::WebSocketCloseScanner::default();
    let mut buffer = [0u8; 8192];
    let stop = super::websocket::connections_end();
    tokio::pin!(stop);
    let mut stops = false;
    loop {
        if stops && scanner.can_append_close() {
            return OwnerEnd::Stop;
        }
        let read = celld::asyncrt::select! {
            read = owner.read(&mut buffer) => read,
            () = &mut stop, if !stops => {
                stops = true;
                continue;
            }
        };
        let mut read = match read {
            Ok(0) | Err(_) if scanner.can_append_close() => return OwnerEnd::Lost,
            Ok(0) | Err(_) => return OwnerEnd::Closed,
            Ok(read) => read,
        };
        if stops {
            // Only the rest of the frame on its way.
            read = scanner.observe_frame_end(&buffer[..read]).unwrap_or(read);
        } else {
            scanner.observe(&buffer[..read]);
        }
        if client.write_all(&buffer[..read]).await.is_err() {
            return OwnerEnd::Closed;
        }
        // Flush before waiting for more owner bytes, including a peer's
        // closing-handshake response. Buffered writers must make progress.
        if client.flush().await.is_err() {
            return OwnerEnd::Closed;
        }
    }
}

type TunnelBody = http_body_util::combinators::UnsyncBoxBody<Bytes, std::io::Error>;

fn full_body(bytes: Bytes) -> TunnelBody {
    BodyExt::boxed_unsync(http_body_util::Full::new(bytes).map_err(|never| match never {}))
}

fn stream_body(payload: HttpChunkStream) -> TunnelBody {
    let frames = payload.map(|chunk| {
        chunk
            .map(|data| hyper::body::Frame::data(Bytes::from(data)))
            .map_err(std::io::Error::other)
    });
    BodyExt::boxed_unsync(http_body_util::StreamBody::new(frames))
}

/// The inner response body as the chunk stream the reply path already
/// speaks.
pub(crate) fn response_stream(body: PooledResponseBody) -> HttpChunkStream {
    Box::pin(
        TryStreamExt::map_err(http_body_util::BodyStream::new(body), |error| {
            error.to_string()
        })
        .try_filter_map(|frame| async move {
            match frame.into_data() {
                Ok(data) => Ok(Some(data.to_vec())),
                Err(frame) => match frame.trailers_ref().and_then(cause_of) {
                    Some(cause) => Err(cause),
                    None => Ok(None),
                },
            }
        }),
    )
}

#[cfg(all(test, celld_internal_tests))]
mod private_tests {
    include!(env!("CELLD_CONFORMANCE_PEER_TUNNEL_TESTS"));
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

    /// A tunnel that has carried one call and waits for the next, and the peer's
    /// end of it.
    async fn idle_tunnel() -> (TunnelSender, DuplexStream) {
        let (near, mut far) = tokio::io::duplex(1 << 16);
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(near))
            .await
            .unwrap();
        tokio::spawn(connection);
        let first = sender.try_send_request(call(full_body(Bytes::new())));
        let answer = async {
            read_head(&mut far).await;
            far.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                .await
                .unwrap();
        };
        let (first, ()) = tokio::join!(first, answer);
        first.unwrap().into_body().collect().await.unwrap();
        sender.ready().await.unwrap();
        (sender, far)
    }

    async fn read_head(far: &mut DuplexStream) {
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(far.read_u8().await.unwrap());
        }
    }

    fn call(body: TunnelBody) -> Request<TunnelBody> {
        Request::builder().uri("/").body(body).unwrap()
    }

    /// The peer has gone, and this node has not noticed: the task of the
    /// connection does not run between the two. The request comes back whole.
    #[tokio::test]
    async fn a_request_for_a_tunnel_that_is_gone_can_be_sent_again() {
        let (sender, far) = idle_tunnel().await;
        assert!(sender.is_ready() && !sender.is_closed());
        drop(far);
        let chunks = futures_util::stream::iter([Ok(b"body".to_vec())]);
        let request = call(stream_body(Box::pin(chunks)));
        let mut error = send_on_tunnel("gone", sender, request).await.err().unwrap();
        let unsent = error.take_message().expect("the request was not sent");
        let body = unsent.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body, "body".as_bytes());
    }

    #[tokio::test]
    async fn a_request_that_the_peer_has_read_does_not_come_back() {
        let (sender, mut far) = idle_tunnel().await;
        let peer = async {
            read_head(&mut far).await;
            drop(far);
        };
        let request = call(full_body(Bytes::new()));
        let (sent, ()) = tokio::join!(send_on_tunnel("lost", sender, request), peer);
        let error = sent.err().unwrap();
        assert!(error.message().is_none());
        let error = answer_lost(error);
        assert!(error.is::<AnswerLost>());
        let attempt = classify_remote_attempt(&error);
        assert_eq!(attempt, celld_logic::routing::Attempt::Ambiguous);
    }

    /// What the caller gets of `reply` through a tunnel, and what the object got as `TE`.
    async fn through_a_tunnel(
        reply: impl Fn() -> HttpReply + Send + 'static,
        te: Option<&'static str>,
    ) -> (
        hyper::HeaderMap,
        Vec<Result<Vec<u8>, String>>,
        Option<String>,
    ) {
        let (near, far) = tokio::io::duplex(1 << 16);
        let (seen, saw) = std::sync::mpsc::channel();
        let service = service_fn(move |mut request: Request<Incoming>| {
            assert!(wants_cause(request.headers_mut()));
            seen.send(text(request.headers(), "te")).unwrap();
            std::future::ready(Ok::<_, Infallible>(tell_cause(reply())))
        });
        tokio::spawn(
            hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(far), service),
        );
        let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(near))
            .await
            .unwrap();
        tokio::spawn(connection);
        let mut request = call(full_body(Bytes::new()));
        if let Some(te) = te {
            let te = hyper::header::HeaderValue::from_static(te);
            request.headers_mut().insert(hyper::header::TE, te);
        }
        ask_for_cause(&mut request);
        let mut response = send_on_tunnel("cause", sender, request).await.unwrap();
        drop_own_trailer(response.headers_mut());
        let headers = response.headers().clone();
        let parts = response_stream(response.into_body()).collect().await;
        (headers, parts, saw.recv().unwrap())
    }

    fn breaks(cause: &'static str) -> TunnelBody {
        // The pause lets the head go out before the end.
        let end = async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            Err(cause.to_owned())
        };
        let part = futures_util::stream::iter([Ok(b"part".to_vec())]);
        stream_body(Box::pin(part.chain(futures_util::stream::once(end))))
    }

    #[tokio::test]
    async fn an_answer_that_breaks_off_tells_the_cause() {
        const CAUSE: &str = "TypeError: 100% \u{43d}\u{435}\u{442}\r\nx: y";
        let reply = || {
            Response::builder()
                .header("trailer", "x-own")
                .body(breaks(CAUSE))
        };
        let (headers, parts, te) = through_a_tunnel(move || reply().unwrap(), Some("gzip")).await;
        assert_eq!(parts, [Ok(b"part".to_vec()), Err(CAUSE.to_owned())]);
        let trailers: Vec<_> = headers.get_all("trailer").iter().collect();
        assert_eq!(trailers, ["x-own"]);
        assert_eq!(te.as_deref(), Some("gzip"));

        // One that is too long for a header.
        let long = || breaks(Box::leak("\u{43d}".repeat(100_000).into_boxed_str()));
        let (_, parts, te) = through_a_tunnel(move || Response::new(long()), None).await;
        assert_eq!(parts.last().unwrap(), &Err("\u{43d}".repeat(1000)));
        assert_eq!(te, None);
    }

    /// An answer with a length has no room for the cause, and it must not look whole.
    #[tokio::test]
    async fn an_answer_with_a_length_still_breaks_off() {
        let reply = || {
            Response::builder()
                .header("content-length", "9")
                .body(breaks("cause"))
        };
        let (_, parts, _) = through_a_tunnel(move || reply().unwrap(), None).await;
        assert!(parts.last().unwrap().is_err(), "{parts:?}");
    }

    #[tokio::test]
    async fn a_whole_answer_stays_as_it_is() {
        let chunks = || futures_util::stream::iter([Ok(b"all".to_vec())]);
        let reply = move || Response::new(stream_body(Box::pin(chunks())));
        let (headers, parts, _) = through_a_tunnel(reply, None).await;
        assert_eq!(parts, [Ok(b"all".to_vec())]);
        assert!(!headers.contains_key("trailer"));
    }
}
