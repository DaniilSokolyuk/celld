// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/data/<cell>/…` on the internal listener: the data of a cell for a control plane.
//!
//! Any node answers for any cell. The node that is asked checks the token and passes
//! the request to the owner through the peer tunnel.

use std::path::PathBuf;
use std::sync::{OnceLock, RwLock};
use std::time::Duration;

use celld::cell_history;
use celld::cell_restore::Point;
use celld::cli_output::Record as _;
use celld::data_api::{self as data, export, import, restore, sql, Snapshot};
use celld::js::RequestBody;
use hyper::header::{AUTHORIZATION, CONTENT_TYPE};
use subtle::ConstantTimeEq as _;

use super::*;

pub(crate) mod idle;
pub(crate) mod leave;

#[path = "data_api/services.rs"]
mod services;

#[path = "data_api/workflows.rs"]
mod workflows;

const TOKEN_FILE: &str = "CELLD_DATA_TOKEN_FILE";

struct Api {
    file: PathBuf,
    token: RwLock<String>,
    ownership: Arc<BucketOwnership>,
}

/// Empty on a node without a token file, which has none of these paths.
static API: OnceLock<Api> = OnceLock::new();

/// Open the paths if the operator has set a token file.
pub(crate) fn install(ownership: Option<Arc<BucketOwnership>>) -> anyhow::Result<()> {
    let Some(file) = std::env::var_os(TOKEN_FILE).map(PathBuf::from) else {
        return Ok(());
    };
    for setting in ["CELLD_DATA_IMPORT_IDLE_S", "CELLD_DATA_IMPORT_TIMEOUT_S"] {
        celld::env_vars::positive_or::<u64>(setting, 1)?;
    }
    let api = Api {
        token: RwLock::new(read_token(&file)?),
        ownership: ownership.with_context(|| format!("{TOKEN_FILE} needs a bucket"))?,
        file,
    };
    anyhow::ensure!(API.set(api).is_ok(), "the data paths are already open");
    services::install()
}

/// Read the token file again. The old token stays if that fails.
pub(crate) fn reload() -> anyhow::Result<()> {
    if let Some(api) = API.get() {
        let token = read_token(&api.file)?;
        *api.token.write().unwrap() = token;
    }
    Ok(())
}

/// Whether a node whose application does not load can stay for its data. Where a healthy
/// node runs, that one has the data, and this one would only take cells from it.
pub(crate) async fn stays_without_application(ownership: &BucketOwnership) -> bool {
    std::env::var_os(TOKEN_FILE).is_some() && matches!(healthy_node(ownership).await, Ok(None))
}

/// Another node that lives and does not stop. One for data only says that it stops, so
/// nobody gives it cells or a log to follow.
async fn healthy_node(ownership: &BucketOwnership) -> anyhow::Result<Option<String>> {
    let now = celld::ownership_store::now_ms();
    let peers = ownership.read_capacity_peers().await?;
    let healthy = (peers.into_iter())
        .find(|peer| peer.node != ownership.node() && !peer.draining && peer.expires_ms > now);
    Ok(healthy.map(|peer| peer.node))
}

/// Stop a node for data only as soon as its deployment loads, or there is another one, or
/// a healthy node. The next start is an ordinary one.
pub(crate) fn leave_when_healed(
    ownership: Arc<BucketOwnership>,
    broken: celld::generation::ServingIdentity,
    options: GenerationOptions,
    shutdown: mpsc::UnboundedSender<ShutdownMode>,
) {
    use std::time::Duration;
    ownership.live().data_only.store(true, Ordering::Relaxed);
    tokio::spawn(async move {
        let bucket = ownership.bucket_client();
        let period = celld::generation::poll_interval().min(Duration::from_secs(10));
        let mut pause = Duration::from_secs(10);
        let mut next_try = tokio::time::Instant::now() + pause;
        let reason = loop {
            tokio::time::sleep(period).await;
            if let Ok(Some(node)) = healthy_node(&ownership).await {
                break format!("the node {node} is healthy");
            }
            let deployment = fleet::read_current_pointer(&bucket).await;
            if deployment.is_ok_and(|pointer| !broken.names(&pointer)) {
                break "there is a new deployment".to_owned();
            }
            // What failed can pass: a busy machine, no memory, a full disk.
            if tokio::time::Instant::now() >= next_try {
                if loads(&bucket, options.clone()).await {
                    break "the application loads".to_owned();
                }
                pause = (pause * 2).min(Duration::from_secs(300));
                next_try = tokio::time::Instant::now() + pause;
            }
        };
        eprintln!("celld serves data only and stops: {reason}");
        let _ = shutdown.send(ShutdownMode::Handoff);
    });
}

/// Whether the current deployment loads now. What the try has built is given back.
async fn loads(bucket: &Bucket, options: GenerationOptions) -> bool {
    let Ok(graph) = DeploymentGraph::load(bucket, options.node.clone()).await else {
        return false;
    };
    let build = move || Generation::build(FIRST_GENERATION, graph, options).is_ok();
    tokio::task::spawn_blocking(build).await.unwrap_or(false)
}

fn read_token(file: &std::path::Path) -> anyhow::Result<String> {
    let read = || format!("read {TOKEN_FILE} {}", file.display());
    let token = std::fs::read_to_string(file).with_context(read)?;
    let token = token.trim();
    anyhow::ensure!(
        !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_graphic()),
        "{TOKEN_FILE} {} must hold one token of visible ASCII characters",
        file.display()
    );
    Ok(token.to_owned())
}

/// What became of a request that has not succeeded.
#[derive(Clone, Copy)]
enum State {
    /// Nothing has run. The caller can send the request again.
    NotRun,
    /// It ran, and nothing of it is left.
    Failed,
    /// It may have run.
    Unknown,
}

impl State {
    fn name(self) -> &'static str {
        match self {
            Self::NotRun => "not_run",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
        }
    }
}

fn refuse(status: StatusCode, state: State, error: impl std::fmt::Display) -> HttpReply {
    let body = serde_json::json!({"error": error.to_string(), "state": state.name()});
    response(status, body.to_string())
}

static CALLS: AtomicUsize = AtomicUsize::new(0);

/// A call that works on the data of a cell, for [`idle`]. The node that is asked counts it
/// until its answer has gone out, and the owner until the work has ended. A look at what is
/// there is none. A clone is the same call.
#[derive(Clone)]
struct Call(#[allow(dead_code)] Arc<Counted>);

struct Counted;

impl Call {
    fn begin() -> Self {
        CALLS.fetch_add(1, Ordering::Relaxed);
        Self(Arc::new(Counted))
    }

    fn all() -> usize {
        CALLS.load(Ordering::Relaxed)
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        CALLS.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Keep something until the body has gone out, or its reader has gone away.
fn held_by_body(reply: HttpReply, held: impl Send + 'static) -> HttpReply {
    reply.map(|body| {
        body.map_frame(move |frame| {
            let _ = &held;
            frame
        })
        .boxed_unsync()
    })
}

/// The paths of a request that has the token.
fn opened(headers: &hyper::HeaderMap) -> Result<&'static Api, Box<HttpReply>> {
    let Some(api) = API.get() else {
        let error = "{\"error\":\"not_found\"}";
        return Err(response(StatusCode::NOT_FOUND, error).into());
    };
    let given = headers.get(AUTHORIZATION);
    let given = given.and_then(|value| value.as_bytes().strip_prefix(b"Bearer "));
    let known = given.is_some_and(|given| {
        let token = api.token.read().unwrap();
        bool::from(given.ct_eq(token.as_bytes()))
    });
    if !known {
        let error = "a valid token is required";
        return Err(refuse(StatusCode::UNAUTHORIZED, State::NotRun, error).into());
    }
    Ok(api)
}

pub(crate) async fn handle(request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let (request, body) = request.into_parts();
    let mut body = Caller::new(body, UNREAD_BYTES);
    let api = match opened(&request.headers) {
        Ok(api) => api,
        Err(refusal) => return *refusal,
    };
    body.unread = u64::MAX;
    let path = request.uri.path().strip_prefix("/data/").unwrap_or("");
    if let Some(path) = path.strip_prefix("workflows/") {
        let path = path.to_owned();
        let body = body.body.take().expect("nobody has read it");
        return workflows::handle(api, Request::from_parts(request, body), app, path).await;
    }
    if services::has(path) {
        let body = body.body.take().expect("nobody has read it");
        return services::handle(Request::from_parts(request, body), app).await;
    }
    let (uri, method) = (request.uri, request.method);
    let path = uri.path().strip_prefix("/data/").unwrap_or("");
    let (cell, action) = path.split_once('/').unwrap_or((path, ""));
    if !celld_logic::cell::valid_cell_scope(cell) || !cell.contains(':') {
        return refuse(StatusCode::BAD_REQUEST, State::NotRun, "malformed cell");
    }
    if !["", "export", "import", "sql", "restore", "history"].contains(&action) {
        return refuse(StatusCode::NOT_FOUND, State::NotRun, "no such action");
    }
    let loads = action == "import" && method == hyper::Method::POST;
    let restores = action == "restore" && method == hyper::Method::POST;
    if action == "sql" && method != hyper::Method::POST {
        let error = "SQL comes in the body of a POST";
        return refuse(StatusCode::METHOD_NOT_ALLOWED, State::NotRun, error);
    }
    if method != hyper::Method::GET && !loads && !restores && action != "sql" {
        let error = "method not allowed";
        return refuse(StatusCode::METHOD_NOT_ALLOWED, State::NotRun, error);
    }
    if action == "history" {
        return or_not_run(history(&app, cell, &uri, false).await);
    }
    if action == "restore" && !restores {
        let call = Call::begin();
        return held_by_body(
            or_not_run(restore_state(&app, cell, &uri, false).await),
            call,
        );
    }
    // Before the route, which creates a cell.
    if loads && !cell.starts_with("__D1Database:") {
        let error = "only a D1 database takes an import";
        return refuse(StatusCode::BAD_REQUEST, State::NotRun, error);
    }
    let call = (loads || ["export", "sql", "restore"].contains(&action)).then(Call::begin);
    // A new database can begin with an import, so there its caller can ask for the cell.
    let creates = loads && matches!(import_options(&uri), Ok((_, true)));
    let exists = match creates {
        true => Ok(true),
        false => exists(api, &app, cell).await,
    };
    let reply = match exists {
        Ok(true) => match Upload::of(&method, body) {
            Ok(upload) => dispatch(&app, cell, &uri, &upload).await,
            Err(error) => refuse(StatusCode::SERVICE_UNAVAILABLE, State::NotRun, error),
        },
        Ok(false) => refuse(StatusCode::NOT_FOUND, State::NotRun, "no such cell"),
        Err(error) => refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            State::NotRun,
            format!("cannot read the owner of the cell: {error:#}"),
        ),
    };
    match call {
        Some(call) => held_by_body(reply, call),
        None => reply,
    }
}

/// A route to a cell creates it, so a mistake in its name would leave one behind.
async fn exists(api: &Api, app: &AppHandle, cell: &str) -> anyhow::Result<bool> {
    let runtime = app.runtime.as_ref();
    if runtime.is_some_and(|runtime| runtime.published_epoch(cell).is_some()) {
        return Ok(true);
    }
    // A cell whose record was lost still has its history, and its activation says so.
    Ok(api.ownership.read_owner(cell).await?.is_some() || api.ownership.ltx_exists(cell).await?)
}

/// The body of a request, which is read once, by the owner of the cell. A request that
/// nobody has read ends with this.
struct Upload(Option<u64>);

impl Upload {
    fn of(method: &hyper::Method, body: Caller) -> Result<Self, String> {
        if method != hyper::Method::POST {
            return Ok(Self(None));
        }
        celld::js::register_body_stream(Box::pin(body)).map(|stream| Self(Some(stream)))
    }

    fn body(&self) -> RequestBody {
        match self.0 {
            Some(stream) => RequestBody::Stream(stream),
            None => RequestBody::Bytes(Bytes::new()),
        }
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        if let Some(stream) = self.0 {
            let _ = celld::js::take_body_stream(stream);
        }
    }
}

/// What is read of a body after the answer to a caller without a token, and for how long.
const UNREAD_BYTES: u64 = 64 << 20;
const UNREAD_TIME: Duration = Duration::from_secs(10);

/// The body as the caller sends it. An answer can be there before the end of the body, and
/// a connection that closes then can take the answer with it. So what nobody has read is
/// read when this is dropped, and thrown away.
struct Caller {
    body: Option<Incoming>,
    /// The most bytes of that.
    unread: u64,
}

impl Caller {
    fn new(body: Incoming, unread: u64) -> Self {
        let body = Some(body);
        Self { body, unread }
    }
}

impl futures_util::Stream for Caller {
    type Item = Result<Vec<u8>, String>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        loop {
            let Some(body) = &mut self.body else {
                return std::task::Poll::Ready(None);
            };
            let frame = hyper::body::Body::poll_frame(std::pin::Pin::new(body), context);
            match std::task::ready!(frame) {
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        return std::task::Poll::Ready(Some(Ok(data.to_vec())));
                    }
                }
                Some(Err(error)) => {
                    self.body = None;
                    return std::task::Poll::Ready(Some(Err(error.to_string())));
                }
                None => self.body = None,
            }
        }
    }
}

impl Drop for Caller {
    fn drop(&mut self) {
        let rest = self
            .body
            .take()
            .filter(|body| !hyper::body::Body::is_end_stream(body));
        let (Some(mut rest), Ok(tasks)) = (rest, tokio::runtime::Handle::try_current()) else {
            return;
        };
        let mut left = self.unread;
        let knows_the_token = left == u64::MAX;
        tasks.spawn(async move {
            let read = async {
                while let Ok(Some(Ok(frame))) =
                    tokio::time::timeout(import_idle(), rest.frame()).await
                {
                    left =
                        left.saturating_sub(frame.data_ref().map_or(0, |data| data.len() as u64));
                    if left == 0 {
                        return;
                    }
                }
            };
            let longest = match knows_the_token {
                true => import::longest().unwrap_or(Duration::from_secs(3600)),
                false => UNREAD_TIME,
            };
            let stops = async {
                while !celld::statement_limit::stops() {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            };
            celld::asyncrt::select! {
                _ = tokio::time::timeout(longest, read) => {}
                () = stops => {}
            }
        });
    }
}

/// Carry the request out where the cell is.
async fn dispatch(app: &AppHandle, cell: &str, uri: &hyper::Uri, upload: &Upload) -> HttpReply {
    let _asked = data::Asked::for_cell(cell);
    let mut routes = RemoteRouteRetry::new(app.operation_deadline_ms, 0);
    loop {
        // A request for the cell waits while it is closed.
        if let Some(runs) = second_restore(cell, uri) {
            return runs;
        }
        let (node, addr, epoch, protocol) = match app.request(cell.to_owned()).await {
            Ok(Routed {
                request,
                route: Route::Local,
            }) => return carry_out(app, request, cell, uri, upload).await,
            Ok(Routed {
                route:
                    Route::Remote {
                        node,
                        addr,
                        epoch,
                        peer_protocol,
                    },
                ..
            }) => (node, addr, epoch, peer_protocol),
            Err(RequestError::NoPeer)
                if routes.wait_for_peer(app, None).await == RemoteRetryOutcome::Ready =>
            {
                continue;
            }
            Err(error) => return no_route(error),
        };
        if protocol != peer_auth::PROTOCOL_VERSION {
            let error = format!("peer {node} speaks incompatible protocol {protocol}");
            return refuse(StatusCode::BAD_GATEWAY, State::NotRun, error);
        }
        if routes.observe(&node, epoch) {
            if routes.wait(None).await != RemoteRetryOutcome::Ready {
                let error = "the owner of the cell did not settle in time";
                return refuse(StatusCode::SERVICE_UNAVAILABLE, State::NotRun, error);
            }
            routes.invalidate(app, cell).await;
            continue;
        }
        let peer = peer_tunnel::Peer {
            http: &app.peer_http,
            auth: &app.peer_auth,
            addr: &addr,
            node: &node,
        };
        let error = match peer_tunnel::data(&peer, cell, uri, upload.body(), epoch == 0).await {
            Ok(reply) if peer_tunnel::is_old_route(reply.headers()) => {
                anyhow::Error::new(StalePeerRoute {
                    scope: cell.to_owned(),
                })
            }
            Ok(reply) => return pass_on(reply),
            Err(error) => error,
        };
        let attempt = classify_remote_attempt(&error);
        if routes.retry(app, cell, attempt, None, Some("data")).await != RemoteRetryOutcome::Ready {
            let ran_nothing = error.is::<peer_tunnel::NothingSent>()
                || attempt != celld_logic::routing::Attempt::Ambiguous;
            let state = match ran_nothing {
                true => State::NotRun,
                false => State::Unknown,
            };
            return refuse(StatusCode::BAD_GATEWAY, state, format!("{error:#}"));
        }
    }
}

/// The answer to a restore of a cell that one runs for already.
fn second_restore(cell: &str, uri: &hyper::Uri) -> Option<HttpReply> {
    let restores = uri.path().ends_with("/restore");
    restores.then(|| restore_runs(cell, uri, true)).flatten()
}

fn or_not_run(reply: anyhow::Result<HttpReply>) -> HttpReply {
    reply.unwrap_or_else(|error| {
        let status = StatusCode::SERVICE_UNAVAILABLE;
        refuse(status, State::NotRun, format!("{error:#}"))
    })
}

fn no_route(error: RequestError) -> HttpReply {
    let error = format!("no route to the cell: {error:?}");
    refuse(StatusCode::SERVICE_UNAVAILABLE, State::NotRun, error)
}

/// The answer of the owner. What the hop has added stays here.
fn pass_on(reply: Response<peer_tunnel::PooledResponseBody>) -> HttpReply {
    let (parts, body) = reply.into_parts();
    let body = body.map_err(std::io::Error::other).boxed_unsync();
    let mut reply = Response::new(body);
    *reply.status_mut() = parts.status;
    if let Some(kind) = parts.headers.get(CONTENT_TYPE) {
        reply.headers_mut().insert(CONTENT_TYPE, kind.clone());
    }
    reply
}

/// The request at the owner, for a peer that has checked the token.
pub(crate) async fn from_peer(
    app: &AppHandle,
    cell: &str,
    request: Request<Incoming>,
    capacity_handoff: bool,
) -> HttpReply {
    let (request, body) = request.into_parts();
    let uri = request.uri;
    let upload = match Upload::of(&request.method, Caller::new(body, u64::MAX)) {
        Ok(upload) => upload,
        Err(error) => return refuse(StatusCode::SERVICE_UNAVAILABLE, State::NotRun, error),
    };
    if uri.path().ends_with("/history") {
        return or_not_run(history(app, cell, &uri, true).await);
    }
    let _asked = data::Asked::for_cell(cell);
    if uri.path().ends_with("/restore") && upload.0.is_none() {
        // It can write how a restore ended.
        let call = Call::begin();
        return held_by_body(or_not_run(restore_state(app, cell, &uri, true).await), call);
    }
    if let Some(runs) = second_restore(cell, &uri) {
        return runs;
    }
    let routed = match capacity_handoff {
        true => app.capacity_request(cell.to_owned()).await,
        false => app.request(cell.to_owned()).await,
    };
    match routed {
        Ok(Routed {
            request,
            route: Route::Local,
        }) => carry_out(app, request, cell, &uri, &upload).await,
        // The caller looks for another node, or waits for one.
        Ok(_) | Err(RequestError::CapacityExhausted | RequestError::NoPeer) => {
            peer_tunnel::old_route()
        }
        Err(error) => no_route(error),
    }
}

async fn carry_out(
    app: &AppHandle,
    request: u64,
    cell: &str,
    uri: &hyper::Uri,
    upload: &Upload,
) -> HttpReply {
    // The cell stays open until this is dropped. For an export, that is when the database
    // was read.
    let activity = app.activity(request, cell.to_owned());
    if uri.path().ends_with("/restore") {
        // It evicts the cell.
        drop(activity);
        return or_not_run(run_restore(app, Call::begin(), cell, uri).await);
    }
    if uri.path().ends_with("/import") {
        return match (import_options(uri).map(|(id, _)| id), upload.0) {
            (Err(error), _) => refuse(StatusCode::BAD_REQUEST, State::NotRun, error),
            (Ok(id), None) => import_state(app, cell, &id).await,
            (Ok(id), Some(stream)) => {
                run_import(app, (activity, Call::begin()), cell, id, stream).await
            }
        };
    }
    if let (true, Some(stream)) = (uri.path().ends_with("/sql"), upload.0) {
        let call = Call::begin();
        let reply = run_sql(app, (activity, call.clone()), cell, uri, stream).await;
        return held_by_body(reply, call);
    }
    let failed = |status, error: String| refuse(status, State::Failed, error);
    let is_export = uri.path().ends_with("/export");
    let call = is_export.then(Call::begin);
    if let Some(closed) = import::closed_to_application(cell).filter(|_| is_export) {
        return refuse(StatusCode::CONFLICT, State::NotRun, closed);
    }
    let place = is_export.then(data::place).flatten();
    if is_export && place.is_none() {
        let error = format!("this node already runs {} exports", data::EXPORTS);
        return refuse(StatusCode::SERVICE_UNAVAILABLE, State::NotRun, error);
    }
    let snapshot = async {
        let runtime = app.runtime.as_ref().context("no cell runtime")?;
        let epoch = runtime.published_epoch(cell).context("the cell has gone")?;
        anyhow::Ok((runtime.node(), Snapshot::take(runtime, cell, epoch).await?))
    };
    let (node, snapshot) = match snapshot.await {
        Ok(taken) => taken,
        // The cell can have left between its route and here.
        Err(error) => {
            let status = StatusCode::SERVICE_UNAVAILABLE;
            return refuse(status, State::NotRun, format!("{error:#}"));
        }
    };
    let Some(place) = place else {
        return match snapshot.bytes().await {
            Ok(bytes) => {
                let body = serde_json::json!({"cell": cell, "node": node, "bytes": bytes});
                response(StatusCode::OK, body.to_string())
            }
            Err(error) => failed(StatusCode::INTERNAL_SERVER_ERROR, format!("{error:#}")),
        };
    };
    let options = match export_options(uri.query().unwrap_or_default()) {
        Ok(options) => options,
        Err(error) => return failed(StatusCode::BAD_REQUEST, error),
    };
    match snapshot.export(options, (activity, place)).await {
        Ok(text) => {
            // What was read is still on its way out when the cell is free.
            let text = text.map(move |chunk| {
                let _ = &call;
                Ok(Frame::data(chunk))
            });
            let mut reply = Response::new(StreamBody::new(text).boxed_unsync());
            let sql = hyper::header::HeaderValue::from_static("application/sql");
            reply.headers_mut().insert(CONTENT_TYPE, sql);
            reply
        }
        Err(export::Error::Refused(error)) => failed(StatusCode::BAD_REQUEST, error),
        Err(export::Error::Sqlite(error)) => {
            failed(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
        }
        Err(export::Error::Closed) => failed(
            StatusCode::INTERNAL_SERVER_ERROR,
            "the read was given up".to_owned(),
        ),
    }
}

/// `?id=<id>`: the name that the caller gives to its import, to ask for it later. With
/// `&create=1` a cell that does not exist is created.
fn import_options(uri: &hyper::Uri) -> Result<(String, bool), &'static str> {
    let (mut id, mut create) = (None, false);
    for (name, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        let visible = value.bytes().all(|byte| byte.is_ascii_graphic());
        match (&*name, &*value) {
            ("id", value) if visible && (1..=100).contains(&value.len()) => {
                id = Some(value.to_owned());
            }
            ("create", "0" | "1") => create = value == "1",
            _ => return Err("an import takes id=, 1 to 100 visible ASCII characters, and create="),
        }
    }
    Ok((id.ok_or("an import needs an id=")?, create))
}

fn done_line(id: &str, loaded: &import::Loaded) -> serde_json::Value {
    let mut line = serde_json::to_value(loaded).expect("an outcome serializes");
    line["done"] = true.into();
    line["id"] = id.into();
    line
}

fn progress(running: &import::Running) -> serde_json::Value {
    use std::sync::atomic::Ordering::SeqCst;
    let state = match running.committed.load(SeqCst) {
        // The rows are in the database of this node, and can still be lost with it.
        true => "unknown",
        false => "running",
    };
    serde_json::json!({
        "id": running.id,
        "state": state,
        "bytes": running.bytes.load(SeqCst),
        "statements": running.statements.load(SeqCst),
    })
}

/// `GET /data/<cell>/import?id=`: whether it runs, and else how it ended.
async fn import_state(app: &AppHandle, cell: &str, id: &str) -> HttpReply {
    if let Some(running) = import::running(cell).filter(|running| running.id == id) {
        return response(StatusCode::OK, progress(&running).to_string());
    }
    let known = async {
        let runtime = app.runtime.as_ref().context("no cell runtime")?;
        let epoch = runtime.published_epoch(cell).context("the cell has gone")?;
        // The snapshot waits until what it shows is durable.
        let snapshot = Snapshot::take(runtime, cell, epoch).await?;
        let asked = id.to_owned();
        snapshot
            .read(move |db| Ok((import::done(db, &asked)?, import::has_forgotten(db)?)))
            .await
    };
    let body = match known.await {
        Ok((Some(loaded), _)) => done_line(id, &loaded),
        Ok((None, forgotten)) => match (import::failure(cell, id), forgotten) {
            (Some(error), _) => serde_json::json!({"id": id, "state": "failed", "error": error}),
            // It can still be on its way here, so it has not failed.
            (None, false) => serde_json::json!({
                "id": id,
                "state": "unknown",
                "in_database": false,
                "error": "nothing of this import is in the database. The file can be sent \
                          again with the same id",
            }),
            (None, true) => serde_json::json!({
                "id": id,
                "state": "unknown",
                "error": format!(
                    "this is none of the last {} imports that the database remembers. Look \
                     whether its rows are there before you send the file again",
                    import::KEPT
                ),
            }),
        },
        Err(error) => {
            let status = StatusCode::SERVICE_UNAVAILABLE;
            return refuse(status, State::Unknown, format!("{error:#}"));
        }
    };
    response(StatusCode::OK, body.to_string())
}

/// How often an import says how far it is.
const PROGRESS_EVERY: Duration = Duration::from_secs(1);
/// The most that waits between the network and SQLite, in pieces of the network.
const PIECES: usize = 4;

/// Run an import on a task of its own. Its caller can go away once the file has arrived,
/// and ask for the end later.
async fn run_import(
    app: &AppHandle,
    (activity, call): (celld::actor::ActivityGuard, Call),
    cell: &str,
    id: String,
    stream: u64,
) -> HttpReply {
    let Some(runtime) = app.runtime.clone() else {
        return refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            State::NotRun,
            "no cell runtime",
        );
    };
    let Some(epoch) = runtime.published_epoch(cell) else {
        return refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            State::NotRun,
            "the cell has gone",
        );
    };
    // Before the look at what is done, so that no import ends in between.
    let closed = match import::Closed::begin(cell, &id) {
        Ok(closed) => closed,
        Err(error) => return refuse(StatusCode::CONFLICT, State::NotRun, error),
    };
    let known = async {
        let snapshot = Snapshot::take(&runtime, cell, epoch).await?;
        let asked = id.clone();
        snapshot.read(move |db| import::done(db, &asked)).await
    };
    match known.await {
        Ok(None) => {}
        // The caller lost the answer and sends the file again.
        Ok(Some(loaded)) => {
            return response(StatusCode::OK, format!("{}\n", done_line(&id, &loaded)));
        }
        Err(error) => {
            let status = StatusCode::SERVICE_UNAVAILABLE;
            return refuse(status, State::NotRun, format!("{error:#}"));
        }
    }
    let mut chunks = match celld::js::take_body_stream(stream) {
        Ok(chunks) => chunks,
        Err(error) => return refuse(StatusCode::SERVICE_UNAVAILABLE, State::NotRun, error),
    };
    let (pieces, taken) = tokio::sync::mpsc::channel::<data::Piece>(PIECES);
    let running = closed.running.clone();
    let mut cancelled = activity.cancellation();
    let ended = running.clone();
    let read = tokio::spawn(async move {
        let idle = import_idle();
        loop {
            let piece = celld::asyncrt::select! {
                piece = tokio::time::timeout(idle, chunks.next()) => piece,
                () = is_cancelled(&mut cancelled) => {
                    ended.ended.store(true, std::sync::atomic::Ordering::SeqCst);
                    // The import looks at this before its next piece.
                    let _ = pieces.send(Some(Err("the cell leaves this node".into()))).await;
                    return;
                }
            };
            let piece = match piece {
                Ok(piece) => piece,
                Err(_) => Some(Err("nothing came for CELLD_DATA_IMPORT_IDLE_S".to_owned())),
            };
            let last = !matches!(piece, Some(Ok(_)));
            if pieces.send(piece).await.is_err() || last {
                break;
            }
        }
        // The file is here, and a statement or the check can still take long.
        is_cancelled(&mut cancelled).await;
        ended.ended.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    let (cell, asked) = (cell.to_owned(), id.clone());
    let import = tokio::spawn(async move {
        let end = data::import(&runtime, &cell, epoch, closed, taken).await;
        read.abort();
        let line = match end {
            Ok(data::Import::Done(loaded)) => done_line(&id, &loaded),
            Ok(data::Import::Failed(error)) => {
                let text = error.to_string();
                import::remember_failure(&cell, &id, &text);
                let mut line = serde_json::json!({"error": text, "state": "failed", "id": id});
                if let import::Error::Statement { number, .. } = error {
                    line["statement"] = number.into();
                }
                line
            }
            Ok(data::Import::Unknown(error)) | Err(error) => {
                serde_json::json!({"error": format!("{error:#}"), "state": "unknown", "id": id})
            }
        };
        drop((activity, call));
        line
    });
    answer_lines(
        import,
        move || progress(&running),
        move |error| serde_json::json!({"error": error, "state": "unknown", "id": asked}),
    )
}

/// A line each second while `work` runs, and then the line with its end. `lost` is the
/// last line if the work gave up without one.
fn answer_lines(
    work: tokio::task::JoinHandle<serde_json::Value>,
    progress: impl Fn() -> serde_json::Value + Send + 'static,
    lost: impl FnOnce(String) -> serde_json::Value + Send + 'static,
) -> HttpReply {
    let state = Some((work, progress, lost));
    let lines = futures_util::stream::unfold(state, |state| async move {
        let (mut work, progress, lost) = state?;
        let (line, state) = match tokio::time::timeout(PROGRESS_EVERY, &mut work).await {
            Err(_) => (progress(), Some((work, progress, lost))),
            Ok(Ok(line)) => (line, None),
            Ok(Err(error)) => (lost(error.to_string()), None),
        };
        Some((Ok(Frame::data(Bytes::from(format!("{line}\n")))), state))
    });
    let mut reply = Response::new(StreamBody::new(lines).boxed_unsync());
    let kind = hyper::header::HeaderValue::from_static("application/x-ndjson");
    reply.headers_mut().insert(CONTENT_TYPE, kind);
    reply
}

/// The pieces of a body. One that stands still ends with an error.
fn pieces(stream: u64) -> Result<tokio::sync::mpsc::Receiver<data::Piece>, String> {
    let mut chunks = celld::js::take_body_stream(stream)?;
    let (pieces, taken) = tokio::sync::mpsc::channel::<data::Piece>(PIECES);
    tokio::spawn(async move {
        let idle = import_idle();
        loop {
            let piece = tokio::time::timeout(idle, chunks.next()).await;
            let piece = piece.unwrap_or_else(|_| {
                Some(Err("nothing came for CELLD_DATA_IMPORT_IDLE_S".to_owned()))
            });
            let last = !matches!(piece, Some(Ok(_)));
            if pieces.send(piece).await.is_err() || last {
                return;
            }
        }
    });
    Ok(taken)
}

fn sql_options(query: &str) -> Result<sql::Options, String> {
    let mut options = sql::Options::default();
    for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
        match (&*name, &*value) {
            ("write", "0" | "1") => options.write = value == "1",
            ("summary", "0" | "1") => options.summary = value == "1",
            ("timeout_ms", value) => match value.parse() {
                Ok(ms) if ms > 0 => options.timeout_ms = Some(ms),
                _ => return Err(format!("invalid parameter: {name}={value}")),
            },
            _ => return Err(format!("invalid parameter: {name}={value}")),
        }
    }
    Ok(options)
}

/// `POST /data/<cell>/sql`: a statement on each line of the body.
async fn run_sql(
    app: &AppHandle,
    held: (celld::actor::ActivityGuard, Call),
    cell: &str,
    uri: &hyper::Uri,
    stream: u64,
) -> HttpReply {
    let options = match sql_options(uri.query().unwrap_or_default()) {
        Ok(options) => options,
        Err(error) => return refuse(StatusCode::BAD_REQUEST, State::NotRun, error),
    };
    let class = cell.split(':').next().unwrap_or_default();
    let reserved = celld::deploy::is_reserved_class(class) && class != "__D1Database";
    if options.write && reserved {
        let error = "the objects of celld itself can only be read";
        return refuse(StatusCode::BAD_REQUEST, State::NotRun, error);
    }
    if let Some(closed) = import::closed_to_application(cell) {
        return refuse(StatusCode::CONFLICT, State::NotRun, closed);
    }
    let Some(place) = data::place() else {
        let error = "this node already answers as many requests for data as it can";
        return refuse(StatusCode::SERVICE_UNAVAILABLE, State::NotRun, error);
    };
    let not_run = |error: anyhow::Error| {
        let status = StatusCode::SERVICE_UNAVAILABLE;
        refuse(status, State::NotRun, format!("{error:#}"))
    };
    let runtime = app.runtime.as_ref();
    let epoch = runtime.and_then(|runtime| runtime.published_epoch(cell));
    let Some((runtime, epoch)) = runtime.zip(epoch) else {
        return not_run(anyhow::anyhow!("the cell has gone"));
    };
    let statements = match pieces(stream) {
        Ok(statements) => statements,
        Err(error) => return not_run(anyhow::anyhow!(error)),
    };
    let text = match options.write {
        false => match Snapshot::take_for_sql(runtime, cell, epoch).await {
            Ok(snapshot) => snapshot.sql(cell, options, statements, (held, place)),
            Err(error) => return not_run(error),
        },
        true => {
            let kept = match data::keep(runtime, cell, epoch, statements, options.timeout_ms).await
            {
                Ok(kept) => kept,
                Err(error) => return not_run(error),
            };
            let (runtime, scope) = (runtime.clone(), cell.to_owned());
            // A caller that goes away does not end it half way through its proof.
            let written = tokio::spawn(async move {
                let _held = (held, place);
                data::write_sql(&runtime, &scope, epoch, options, kept).await
            });
            let (file, line) = match written.await {
                Ok(Ok(data::Written::Done(total, file))) => {
                    let line = serde_json::json!({
                        "done": true, "rows": total.rows, "statements": total.statements,
                    });
                    (Some(file), line)
                }
                Ok(Ok(data::Written::Failed(error))) => (None, error.line("failed")),
                Ok(Ok(data::Written::Unknown(error)) | Err(error)) => {
                    let error = format!("{error:#}");
                    (
                        None,
                        serde_json::json!({"error": error, "state": "unknown"}),
                    )
                }
                Err(error) => {
                    let error = error.to_string();
                    (
                        None,
                        serde_json::json!({"error": error, "state": "unknown"}),
                    )
                }
            };
            return ndjson(match file {
                Some(file) => data::file_and_line(file, line),
                None => {
                    let line = Bytes::from(format!("{line}\n"));
                    futures_util::stream::once(async move { line }).boxed()
                }
            });
        }
    };
    ndjson(text)
}

fn ndjson(text: data::Text) -> HttpReply {
    let text = text.map(|chunk| Ok(Frame::data(chunk)));
    let mut reply = Response::new(StreamBody::new(text).boxed_unsync());
    let kind = hyper::header::HeaderValue::from_static("application/x-ndjson");
    reply.headers_mut().insert(CONTENT_TYPE, kind);
    reply
}

fn store() -> anyhow::Result<celld::bucket::Bucket> {
    let api = API.get().context("the data paths are not open")?;
    Ok(api.ownership.bucket_client())
}

/// `?id=<id>`, and for a new restore `&bookmark=<bookmark>` and `&seen=<bookmark>`.
struct RestoreOptions {
    id: String,
    to: Option<Point>,
    /// The last point of the cell that the caller knows.
    seen: Option<Point>,
}

fn restore_options(uri: &hyper::Uri) -> Result<RestoreOptions, String> {
    let (mut id, mut to, mut seen) = (None, None, None);
    let point = |value: &str| value.parse::<Point>().map_err(|error| format!("{error:#}"));
    for (name, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        let visible = value.bytes().all(|byte| byte.is_ascii_graphic());
        match &*name {
            "id" if visible && (1..=100).contains(&value.len()) => id = Some(value.into_owned()),
            "bookmark" => to = Some(point(&value)?),
            "seen" => seen = Some(point(&value)?),
            _ => {
                let error =
                    "a restore takes id=, 1 to 100 visible ASCII characters, bookmark= and seen=";
                return Err(error.to_owned());
            }
        }
    }
    let id = id.ok_or("a restore needs an id=")?;
    Ok(RestoreOptions { id, to, seen })
}

/// The answer while a restore of the cell runs on this node.
fn restore_runs(cell: &str, uri: &hyper::Uri, starts: bool) -> Option<HttpReply> {
    let (phase, running) = restore::running(cell)?;
    let asked = restore_options(uri).ok().map(|options| options.id);
    if starts {
        let error = format!("the restore {running} of this cell is running");
        return Some(refuse(StatusCode::CONFLICT, State::NotRun, error));
    }
    let line = match asked.as_ref() == Some(&running) {
        true => restore_line(&running, phase),
        false => serde_json::json!({"id": asked, "state": "none"}),
    };
    Some(response(StatusCode::OK, line.to_string()))
}

fn restore_line(id: &str, phase: restore::Phase) -> serde_json::Value {
    serde_json::json!({"id": id, "state": "running", "phase": phase.name()})
}

fn restore_end(record: &restore::Record) -> serde_json::Value {
    let mut line = serde_json::to_value(record).expect("a record serializes");
    for of_celld in ["earlier", "txid"] {
        line.as_object_mut().map(|line| line.remove(of_celld));
    }
    line["done"] = (record.state == restore::State::Done).into();
    line
}

/// The answer of another node, if it is another one and lives.
async fn ask_node(
    app: &AppHandle,
    node: &str,
    cell: &str,
    uri: &hyper::Uri,
) -> anyhow::Result<Option<HttpReply>> {
    if app.runtime.as_ref().map(|runtime| runtime.node()) == Some(node) {
        return Ok(None);
    }
    let ownership = &API.get().context("the data paths are not open")?.ownership;
    let lease = ownership.read_node_lease(node).await?;
    let now = celld::asyncrt::wall_ms().max(0) as u64;
    let Some(lease) = lease.filter(|lease| lease.expires_ms > now) else {
        return Ok(None);
    };
    let peer = peer_tunnel::Peer {
        http: &app.peer_http,
        auth: &app.peer_auth,
        addr: &lease.addr,
        node: &lease.node,
    };
    let nothing = RequestBody::Bytes(Bytes::new());
    let reply = peer_tunnel::data(&peer, cell, uri, nothing, false).await;
    let reply = reply.with_context(|| format!("ask node {}", lease.node))?;
    Ok(Some(pass_on(reply)))
}

/// `GET /data/<cell>/history?timestamp=`: the last point, or the last one that is not later than
/// a time. The node that has the cell open answers, and the cell is not opened for it.
async fn history(
    app: &AppHandle,
    cell: &str,
    uri: &hyper::Uri,
    here: bool,
) -> anyhow::Result<HttpReply> {
    let query = uri.query().unwrap_or_default().as_bytes();
    let given: Vec<_> = url::form_urlencoded::parse(query).collect();
    let at_ms = match &given[..] {
        [] => Ok(None),
        [(name, time)] if name == "timestamp" => cell_history::parse_time(time).map(Some),
        _ => Err(anyhow::anyhow!("a history takes timestamp=")),
    };
    let at_ms = match at_ms {
        Ok(at_ms) => at_ms,
        Err(error) => {
            let error = format!("{error:#}");
            return Ok(refuse(StatusCode::BAD_REQUEST, State::NotRun, error));
        }
    };
    let ownership = &API.get().context("the data paths are not open")?.ownership;
    let store = ownership.bucket_client();
    let open = app.runtime.as_ref().and_then(|runtime| {
        Some((
            runtime.replication()?.clone(),
            runtime.published_epoch(cell)?,
        ))
    });
    if let Some((replication, epoch)) = open {
        let answer = cell_history::of_open_cell(&replication, &store, cell, epoch, at_ms).await?;
        return Ok(response(StatusCode::OK, answer.json().to_string()));
    }
    let Some(owner) = ownership.read_owner(cell).await? else {
        return Ok(refuse(StatusCode::NOT_FOUND, State::NotRun, "no such cell"));
    };
    if let Some(node) = owner.node.filter(|_| !here) {
        if let Some(reply) = ask_node(app, &node, cell, uri).await? {
            return Ok(reply);
        }
    }
    let answer = cell_history::history(&store, cell, at_ms).await?;
    Ok(response(StatusCode::OK, answer.json().to_string()))
}

/// `GET /data/<cell>/restore?id=`: how it goes, or how it ended. Any node answers, and the
/// cell stays as it is. `here` is false when another node can be asked.
async fn restore_state(
    app: &AppHandle,
    cell: &str,
    uri: &hyper::Uri,
    here: bool,
) -> anyhow::Result<HttpReply> {
    if let Some(running) = restore_runs(cell, uri, false) {
        return Ok(running);
    }
    let id = match restore_options(uri) {
        Ok(options) => options.id,
        Err(error) => return Ok(refuse(StatusCode::BAD_REQUEST, State::NotRun, error)),
    };
    let ownership = &API.get().context("the data paths are not open")?.ownership;
    let store = ownership.bucket_client();
    let ok = |line: serde_json::Value| Ok(response(StatusCode::OK, line.to_string()));
    let node = app.runtime.as_ref().map(|runtime| runtime.node());
    let mut asked = here;
    // Another node can say the end in between, and then that one counts.
    for _ in 0..4 {
        let known = restore::Record::read(&store, cell).await?;
        let Some((record, etag)) = known else {
            return ok(serde_json::json!({"id": id, "state": "none"}));
        };
        match record.end_of(&id) {
            None => return ok(serde_json::json!({"id": id, "state": "none"})),
            Some(end) if end.state != restore::State::Running => return ok(restore_end(end)),
            Some(_) => {}
        }
        let is_here = node == Some(record.node.as_str());
        if !asked && !is_here {
            asked = true;
            if let Some(reply) = ask_node(app, &record.node, cell, uri).await? {
                return Ok(reply);
            }
        }
        // It can have begun or ended since the first look.
        if let Some(running) = restore_runs(cell, uri, false) {
            return Ok(running);
        }
        let Some(ended) = restore::after_a_crash(ownership, cell, record, is_here).await? else {
            break;
        };
        if ended.write(&store, cell, Some(&etag)).await?.is_some() {
            return ok(restore_end(&ended));
        }
    }
    // Nothing is kept, so that a later question can find the proof.
    ok(serde_json::json!({
        "id": id,
        "state": "unknown",
        "done": false,
        "error": "the node of this restore does not answer, and nobody has proven yet that it \
                  has stopped; ask again",
    }))
}

/// `POST /data/<cell>/restore?id=<id>&bookmark=<bookmark>&seen=<bookmark>`.
async fn run_restore(
    app: &AppHandle,
    call: Call,
    cell: &str,
    uri: &hyper::Uri,
) -> anyhow::Result<HttpReply> {
    let refuse = |status, error: String| Ok(refuse(status, State::NotRun, error));
    let (id, to, seen) = match restore_options(uri) {
        Ok(RestoreOptions {
            id,
            to: Some(to),
            seen: Some(seen),
        }) => (id, to, seen),
        Ok(_) => {
            let error =
                "a restore needs bookmark=, where it goes, and seen=, the last bookmark of \
                         its history";
            return refuse(StatusCode::BAD_REQUEST, error.into());
        }
        Err(error) => return refuse(StatusCode::BAD_REQUEST, error),
    };
    let class = cell.split(':').next().unwrap_or_default();
    if celld::deploy::is_reserved_class(class) && class != celld::deploy::D1_CLASS {
        let error = "only a D1 database or an object of the application can be restored";
        return refuse(StatusCode::BAD_REQUEST, error.into());
    }
    let running = match restore::Running::begin(cell, &id) {
        Ok(running) => running,
        Err(error) => return refuse(StatusCode::CONFLICT, error.into()),
    };
    let store = store()?;
    let known = restore::Record::read(&store, cell).await?;
    if let Some((record, _)) = &known {
        // The caller lost the answer and asks again, or its request comes late.
        if let Some(end) = record.end_of(&id) {
            if end.to != to.to_string() {
                let error = format!("the restore {id} of this cell is one to {}", end.to);
                return refuse(StatusCode::CONFLICT, error);
            }
            if end.state != restore::State::Running {
                return Ok(response(StatusCode::OK, format!("{}\n", restore_end(end))));
            }
        }
        if record.state == restore::State::Running {
            let error = format!(
                "the restore {} of this cell has no end yet; ask for it first",
                record.id
            );
            return refuse(StatusCode::CONFLICT, error);
        }
    }
    let runtime = app.runtime.as_ref().context("no cell runtime")?;
    // The id can be one of a restore that nobody remembers, and its request a late one. It
    // would throw away what was written since. Each restore begins an epoch.
    let last = restore::last_point(runtime, &store, cell).await?;
    if last.is_some_and(|last| last.epoch > seen.epoch) {
        let error = "the cell has gone on since the bookmark in seen=; look at its history";
        return refuse(StatusCode::CONFLICT, error.into());
    }
    let epoch = runtime.published_epoch(cell).context("the cell has gone")? + 1;
    let last = known.as_ref().map(|(record, _)| record.clone());
    let earlier = last.map_or_else(Vec::new, restore::Record::into_earlier);
    let mut record = restore::Record {
        id: id.clone(),
        to: to.to_string(),
        state: restore::State::Running,
        node: runtime.node().to_owned(),
        epoch,
        txid: None,
        before: None,
        now: None,
        error: None,
        earlier,
    };
    let etag = known.as_ref().map(|(_, etag)| etag.as_str());
    let Some(mut etag) = record.write(&store, cell, etag).await? else {
        let error = "another restore of this cell began meanwhile";
        return refuse(StatusCode::CONFLICT, error.into());
    };
    let (app, runtime, scope) = (app.clone(), runtime.clone(), cell.to_owned());
    let work = tokio::spawn(async move {
        let begun = async {
            let built = restore::prepare(&runtime, &store, &scope, to).await?;
            // From here on the restore can change the cell. Whoever has said before that
            // it failed has written this record, and then it ends here.
            record.txid = Some(built.txid());
            let now = record.write(&store, &scope, Some(&etag)).await?;
            etag = now.context("another node took this restore for a dead one")?;
            anyhow::Ok(built)
        };
        let end = match begun.await.map_err(restore::Error::NotRun) {
            Ok(built) => restore::replace(&app, &store, &record.node, &running, epoch, built).await,
            Err(error) => Err(error),
        };
        let record = record.end(&end);
        let mut line = restore_end(&record);
        if let Ok(restored) = &end {
            line["bytes"] = restored.bytes.into();
        }
        match record.write(&store, &scope, Some(&etag)).await {
            Ok(Some(_)) => {}
            // A GET finds the end again from what is in the bucket.
            other => tracing::warn!(cell = scope, ?other, "the end of a restore is not kept"),
        }
        drop(running);
        // The alarm of a restored object is known once the cell is open.
        if let Ok(Routed {
            request,
            route: Route::Local,
        }) = app.request(scope.clone()).await
        {
            drop(app.activity(request, scope));
        }
        drop(call);
        line
    });
    let (cell, asked) = (cell.to_owned(), id.clone());
    Ok(answer_lines(
        work,
        move || match restore::running(&cell) {
            Some((phase, _)) => restore_line(&id, phase),
            None => serde_json::json!({"id": id, "state": "running", "phase": "opening"}),
        },
        move |error| serde_json::json!({"error": error, "state": "unknown", "id": asked}),
    ))
}

/// The node takes the cell back, because it stops or changes the deployment.
async fn is_cancelled(activity: &mut tokio::sync::watch::Receiver<bool>) {
    let mut stops = tokio::time::interval(Duration::from_millis(250));
    loop {
        celld::asyncrt::select! {
            _ = activity.changed() => {}
            _ = stops.tick() => {}
        }
        if *activity.borrow() || celld::statement_limit::stops() {
            return;
        }
    }
}

/// How long an import waits for the next piece of its file.
fn import_idle() -> Duration {
    // `install` has reported a value that is not a number.
    let seconds = celld::env_vars::positive_or("CELLD_DATA_IMPORT_IDLE_S", 60);
    Duration::from_secs(seconds.unwrap_or(60))
}

fn export_options(query: &str) -> Result<export::Options, String> {
    let mut options = export::Options {
        tables: Vec::new(),
        schema: true,
        data: true,
    };
    for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
        match (&*name, &*value) {
            ("table", table) => options.tables.push(table.to_owned()),
            ("schema", "0" | "1") => options.schema = value == "1",
            ("data", "0" | "1") => options.data = value == "1",
            _ => return Err(format!("invalid parameter: {name}={value}")),
        }
    }
    Ok(options)
}
