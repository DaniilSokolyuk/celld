// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/data/<cell>/…` on the internal listener: the data of a cell for a control plane.
//!
//! Any node answers for any cell. The node that is asked checks the token and passes
//! the request to the owner through the peer tunnel.

use std::path::PathBuf;
use std::sync::{OnceLock, RwLock};

use celld::data_api::Snapshot;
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
    if !action.is_empty() {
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
            }) => return carry_out(app, request, cell).await,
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
pub(crate) async fn from_peer(app: &AppHandle, cell: &str, capacity_handoff: bool) -> HttpReply {
    let routed = match capacity_handoff {
        true => app.capacity_request(cell.to_owned()).await,
        false => app.request(cell.to_owned()).await,
    };
    match routed {
        Ok(Routed {
            request,
            route: Route::Local,
        }) => carry_out(app, request, cell).await,
        // The caller looks for another node, or waits for one.
        Ok(_) | Err(RequestError::CapacityExhausted | RequestError::NoPeer) => {
            peer_tunnel::old_route()
        }
        Err(error) => no_route(error),
    }
}

async fn carry_out(app: &AppHandle, request: u64, cell: &str) -> HttpReply {
    // The cell stays open until this is dropped.
    let _activity = app.activity(request, cell.to_owned());
    let size = async {
        let runtime = app.runtime.as_ref().context("no cell runtime")?;
        let epoch = runtime.published_epoch(cell).context("the cell has gone")?;
        let bytes = Snapshot::take(runtime, cell, epoch).await?.bytes().await?;
        anyhow::Ok((runtime.node(), bytes))
    };
    match size.await {
        Ok((node, bytes)) => {
            let body = serde_json::json!({"cell": cell, "node": node, "bytes": bytes});
            response(StatusCode::OK, body.to_string())
        }
        Err(error) => refuse(
            StatusCode::INTERNAL_SERVER_ERROR,
            State::Failed,
            format!("{error:#}"),
        ),
    }
}
