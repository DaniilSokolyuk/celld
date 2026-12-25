// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/data/<cell>/…` on the internal listener: the data of a cell for a control plane.
//!
//! Any node answers for any cell. The node that is asked checks the token and passes
//! the request to the owner through the peer tunnel.

use std::path::PathBuf;
use std::sync::{OnceLock, RwLock};

use celld::data_api::{self as data, export, Snapshot};
use hyper::header::{AUTHORIZATION, CONTENT_TYPE};
use subtle::ConstantTimeEq as _;

use super::*;

pub(crate) mod idle;
pub(crate) mod leave;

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
    let api = Api {
        token: RwLock::new(read_token(&file)?),
        ownership: ownership.with_context(|| format!("{TOKEN_FILE} needs a bucket"))?,
        file,
    };
    anyhow::ensure!(API.set(api).is_ok(), "the data paths are already open");
    Ok(())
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

fn refuse(status: StatusCode, state: State, error: impl std::fmt::Display) -> HttpReply {
    let state = match state {
        State::NotRun => "not_run",
        State::Failed => "failed",
        State::Unknown => "unknown",
    };
    let body = serde_json::json!({"error": error.to_string(), "state": state});
    response(status, body.to_string())
}

/// The paths of a request that has the token.
fn opened(request: &Request<Incoming>) -> Result<&'static Api, Box<HttpReply>> {
    let Some(api) = API.get() else {
        let error = "{\"error\":\"not_found\"}";
        return Err(response(StatusCode::NOT_FOUND, error).into());
    };
    let given = request.headers().get(AUTHORIZATION);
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
    let api = match opened(&request) {
        Ok(api) => api,
        Err(refusal) => return *refusal,
    };
    let path = request.uri().path().strip_prefix("/data/").unwrap_or("");
    let (cell, action) = path.split_once('/').unwrap_or((path, ""));
    if !celld_logic::cell::valid_cell_scope(cell) || !cell.contains(':') {
        return refuse(StatusCode::BAD_REQUEST, State::NotRun, "malformed cell");
    }
    if !["", "export"].contains(&action) {
        return refuse(StatusCode::NOT_FOUND, State::NotRun, "no such action");
    }
    if request.method() != hyper::Method::GET {
        let error = "method not allowed";
        return refuse(StatusCode::METHOD_NOT_ALLOWED, State::NotRun, error);
    }
    match exists(api, &app, cell).await {
        Ok(true) => dispatch(&app, cell, request.uri()).await,
        Ok(false) => refuse(StatusCode::NOT_FOUND, State::NotRun, "no such cell"),
        Err(error) => refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            State::NotRun,
            format!("cannot read the owner of the cell: {error:#}"),
        ),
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

/// Carry the request out where the cell is.
async fn dispatch(app: &AppHandle, cell: &str, uri: &hyper::Uri) -> HttpReply {
    let mut routes = RemoteRouteRetry::new(app.operation_deadline_ms, 0);
    loop {
        let (node, addr, epoch, protocol) = match app.request(cell.to_owned()).await {
            Ok(Routed {
                request,
                route: Route::Local,
            }) => return carry_out(app, request, cell, uri).await,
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
        let error = match peer_tunnel::data(&peer, cell, uri, epoch == 0).await {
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
    uri: &hyper::Uri,
    capacity_handoff: bool,
) -> HttpReply {
    let routed = match capacity_handoff {
        true => app.capacity_request(cell.to_owned()).await,
        false => app.request(cell.to_owned()).await,
    };
    match routed {
        Ok(Routed {
            request,
            route: Route::Local,
        }) => carry_out(app, request, cell, uri).await,
        // The caller looks for another node, or waits for one.
        Ok(_) | Err(RequestError::CapacityExhausted | RequestError::NoPeer) => {
            peer_tunnel::old_route()
        }
        Err(error) => no_route(error),
    }
}

async fn carry_out(app: &AppHandle, request: u64, cell: &str, uri: &hyper::Uri) -> HttpReply {
    // The cell stays open until this is dropped.
    let activity = app.activity(request, cell.to_owned());
    let failed = |status, error: String| refuse(status, State::Failed, error);
    let is_export = uri.path().ends_with("/export");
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
    match snapshot.export(options, place).await {
        Ok(text) => {
            let text = text.map(move |chunk| {
                let _ = &activity;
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
