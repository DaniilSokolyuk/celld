// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! WebSockets on the ingress: accepting them, proxying them to the owner,
//! and the tasks that pump each one.
//!
//! A socket outlives the request that opened it, so each becomes its own
//! task. Three shapes exist — a local socket to a cell on this node, a
//! socket proxied to the owning peer, and a socket the worker opened
//! outbound — and they differ only in what sits on the far end.
use super::*;
use celld::ws_memory::Peer;

/// Where the events of one socket go.
///
/// Resolved once, when the socket's task starts, and passed to every event of
/// the socket. The core's cancel path closes a socket and unregisters it
/// before the socket task dispatches the close, so a route read again at
/// that point would find no facet record and name the facet's scope as a
/// cell. Routing a request to that scope starts an activation for a cell
/// that no Worker exports.
#[derive(Clone)]
enum SocketRoute {
    /// A socket that a cell accepted.
    Cell(String),
    /// A socket that a Durable Object facet accepted. Routing, activity, and
    /// the output gate belong to the root cell. Only the handler runs in
    /// the facet.
    Facet {
        scope: String,
        facet: celld::js::FacetSocket,
    },
}

impl SocketRoute {
    /// Read the route of `target` while it is still registered.
    fn of(target: &celld::js::WsTarget) -> Self {
        match celld::js::ws_facet(target.id) {
            Some(facet) => Self::Facet {
                scope: target.scope.clone(),
                facet,
            },
            None => Self::Cell(target.scope.clone()),
        }
    }

    /// The scope that accepted the socket: the cell, or the facet.
    fn scope(&self) -> &str {
        match self {
            Self::Cell(cell) => cell,
            Self::Facet { scope, .. } => scope,
        }
    }

    /// The cell that owns the socket.
    fn cell(&self) -> &str {
        match self {
            Self::Cell(cell) => cell,
            Self::Facet { facet, .. } => &facet.root,
        }
    }
}

async fn dispatch_ws_message(
    app: &AppHandle,
    socket: &SocketRoute,
    ws_id: u64,
    data: celld::js::WsIn,
) -> anyhow::Result<()> {
    let scope = socket.scope();
    anyhow::ensure!(
        celld::js::ws_is_registered(ws_id),
        "the instance that had the WebSocket has ended"
    );
    // The auto-response short circuit: a matched text frame is answered here
    // in the shell and never becomes a `webSocketMessage`. No routing, no
    // activity, no wake — a hibernated cell stays hibernated, which is the
    // feature.
    if let celld::js::WsIn::Text(text) = &data {
        if let Some(response) = celld::js::ws_auto_response(scope, ws_id, text) {
            celld::js::ws_emit_batch(vec![(ws_id, celld::js::WsOut::Text(response))]);
            return Ok(());
        }
    }
    let Routed { request, route } = app
        .websocket_request(socket.cell().to_string(), ws_id)
        .await
        .map_err(|error| anyhow::anyhow!("route WebSocket {scope}: {error:?}"))?;
    anyhow::ensure!(route == Route::Local, "WebSocket owner moved off node");
    // The handler's output must reach the gate even when the caller stops
    // waiting. A socket task stops reading, and drops this future, once its own
    // socket closes, but the handler it started runs on regardless. A dropped
    // reply loses a captured batch that already reserved places on other
    // sockets, and a lost batch must close those sockets with 1011 because the
    // gate never answered for it. A task, which a dropped handle only
    // detaches, therefore owns everything from the handoff on. Routing stays
    // above it: a message the cell never received has no output to lose.
    let app = app.clone();
    let scope = scope.to_string();
    let socket = socket.clone();
    let (started, receive) = tokio::sync::oneshot::channel();
    let delivery = celld::asyncrt::spawn(async move {
        deliver_ws_message(&app, &socket, request, ws_id, data, started).await
    });
    // The reader waits only until the first turn. Keep observing completion:
    // ignoring the detached task would hide failures and leave a broken
    // connection open. The delivery still owns its activity and output gate
    // handoff even if this socket closes while the handler is suspended.
    celld::asyncrt::spawn(async move {
        let failure = match delivery.await {
            Ok(Ok(())) => return,
            Ok(Err(error)) => format!("{error:#}"),
            Err(panic) => format!("WebSocket message delivery panicked: {panic}"),
        };
        tracing::warn!(scope, ws_id, %failure, "WebSocket message delivery failed");
        celld::js::ws_close(ws_id, 1011, "WebSocket message delivery failed");
    })
    .detach();
    receive.await.context("WebSocket message did not start")
}

/// Run `webSocketMessage` and hand its output to the cell's barrier queue.
async fn deliver_ws_message(
    app: &AppHandle,
    socket: &SocketRoute,
    request: u64,
    ws_id: u64,
    data: celld::js::WsIn,
    started: tokio::sync::oneshot::Sender<()>,
) -> anyhow::Result<()> {
    let scope = socket.cell();
    let activity = app.activity(request, scope.to_string());
    let runtime = app.runtime.as_ref().context("no cell runtime")?;
    let dispatched = match socket {
        SocketRoute::Cell(cell) => runtime.ws_message(cell.clone(), ws_id, data, started).await,
        SocketRoute::Facet { scope, facet } => {
            runtime
                .facet_ws_message(scope.clone(), facet, ws_id, data, started)
                .await
        }
    };
    let dispatch = match dispatched {
        Ok(dispatch) => dispatch,
        // A handler that failed after it committed opens the barrier a
        // successful writer's batch opens, with no frames behind it: the
        // commit is as unproven either way, and a read-only batch or response
        // that followed would otherwise trail nothing and reveal it (#715).
        // The frames it captured before it failed are dropped, as before.
        //
        // A facet's failed handler opens no barrier. Its position counts in
        // the facet's stream, which the root cell's gate would read as its
        // own, and the facet's next output proves that whole stream anyway.
        Err(error) => {
            let position = match socket {
                SocketRoute::Cell(_) => celld::js::failed_write_position(&error),
                SocketRoute::Facet { .. } => None,
            };
            if let Some(position) = position {
                // The barrier is registered before the activity guard
                // drops: the core reads the still-pinned request when it
                // opens the barrier, and a guard dropped first would let
                // the cell be released under an unregistered write.
                if let Err(stopped) = app
                    .ws_output(request, scope.to_string(), Vec::new(), Some(position), None)
                    .await
                {
                    tracing::warn!(scope, position, %stopped, "no barrier for a failed webSocketMessage handler's write");
                }
            }
            drop(activity);
            return Err(error);
        }
    };
    // A read-only frame can reveal another event's unproven write, so all
    // captured frames pass through the cell's barrier queue before emission.
    if !dispatch.frames.is_empty() || dispatch.write_position.is_some() {
        if let Err(stopped) = app
            .ws_output(
                request,
                scope.to_string(),
                dispatch.frames,
                dispatch.write_position,
                dispatch.observed_position,
            )
            .await
        {
            tracing::warn!(scope, %stopped, "no barrier for a webSocketMessage handler's output");
        }
    }
    drop(activity);
    Ok(())
}

async fn dispatch_ws_closed(
    app: &AppHandle,
    socket: &SocketRoute,
    ws_id: u64,
    code: u16,
    reason: String,
    was_clean: bool,
) -> anyhow::Result<()> {
    // The next instance has never heard of a socket that ended with the one before it.
    if !celld::js::ws_is_registered(ws_id) {
        return Ok(());
    }
    let scope = socket.scope();
    let Routed { request, route } = app
        .websocket_request(socket.cell().to_string(), ws_id)
        .await
        .map_err(|error| anyhow::anyhow!("route WebSocket close {scope}: {error:?}"))?;
    anyhow::ensure!(route == Route::Local, "WebSocket owner moved off node");
    let _activity = app.activity(request, socket.cell().to_string());
    let runtime = app.runtime.as_ref().context("no cell runtime")?;
    match socket {
        SocketRoute::Cell(cell) => {
            let answer = runtime
                .ws_closed(cell.clone(), ws_id, code, reason, was_clean)
                .await;
            gate_lifecycle_write(app, request, cell, &answer).await;
            answer.map(|_| ())
        }
        // No lifecycle barrier, for the reason a failed facet message opens
        // none.
        SocketRoute::Facet { scope, facet } => {
            runtime
                .facet_ws_closed(scope.clone(), facet, ws_id, code, reason, was_clean)
                .await
        }
    }
}

/// Open the barrier a lifecycle handler's write needs.
///
/// `webSocketOpen` and `webSocketClose` answer nothing a client sees, so a
/// write they made opens a barrier with no frames behind it, whether the
/// handler returned or failed after it committed. A read-only batch or
/// response that follows then trails that barrier instead of revealing the
/// write while a crash can still lose it (#715).
async fn gate_lifecycle_write(
    app: &AppHandle,
    request: u64,
    scope: &str,
    answer: &anyhow::Result<Option<u64>>,
) {
    let position = match answer {
        Ok(position) => *position,
        Err(error) => celld::js::failed_write_position(error),
    };
    if let Some(position) = position {
        tracing::debug!(
            scope,
            position,
            failed = answer.is_err(),
            "gate lifecycle write"
        );
        if let Err(stopped) = app
            .ws_output(request, scope.to_string(), Vec::new(), Some(position), None)
            .await
        {
            tracing::warn!(scope, position, %stopped, "no barrier for a lifecycle handler's write");
        }
    }
}

async fn finish_websocket(
    app: &AppHandle,
    target: &celld::js::WsTarget,
    code: u16,
    reason: String,
    was_clean: bool,
) {
    let socket = SocketRoute::of(target);
    let _ = dispatch_ws_closed(app, &socket, target.id, code, reason, was_clean).await;
    app.websocket_closed(socket.cell().to_string(), target.id);
    celld::js::ws_unregister(target.id);
}

/// Release a WebSocket that the Worker accepted but that celld will not upgrade.
///
/// `accept()` registers the socket and charges it to the scope's regular-socket
/// count before the Worker's response reaches this code, and `WsTarget` is plain
/// data: dropping it releases nothing. A rejection that only returns an error
/// status therefore leaks the registration and the count for the life of the
/// process, and the Worker never sees a close. A remote target is registered on
/// the owner node instead, so the entry node has nothing to release — the same
/// split that the upgrade-failure path makes. 1006 is the code for a connection
/// that closed without a close frame, which is exactly what happened.
pub(super) async fn reject_accepted_websocket(
    app: &AppHandle,
    target: &celld::js::WsTarget,
    reason: &str,
) {
    if target.tunnel.is_none() {
        finish_websocket(app, target, 1006, reason.to_string(), false).await;
    }
}

/// Answer a Worker response on a connection that did not upgrade.
///
/// A response with a socket reaches a client only through `handle_websocket`
/// or a tunneled upgrade, so every other response path answers through this
/// function. workerd checks each response against the request it answers and
/// throws a `TypeError`, which an HTTP client receives as a 500. The object
/// that answers a Durable Object call applies the same check in
/// `dispatch_local_fetch` and `dispatch_forwarded_fetch`. This check therefore
/// covers the top-level Worker's own response, and a path such as `/do/` that
/// cannot upgrade at all.
pub(super) async fn reply_without_upgrade(
    app: &AppHandle,
    mut worker_response: HttpResponse,
    preserve_representation_length: bool,
) -> HttpReply {
    let Some(websocket) = worker_response.websocket.take() else {
        return runtime_response(worker_response, preserve_representation_length);
    };
    refuse_websocket_without_upgrade(app, websocket).await
}

/// Release a socket on a path that cannot upgrade, and answer with a 500.
///
/// Dropping a Worker socket or a tunnel claim releases it, and a local cell
/// socket needs the explicit close. workerd's 500 has an empty body; celld
/// names the `TypeError` in the body, as it does for any other Worker failure.
pub(super) async fn refuse_websocket_without_upgrade(
    app: &AppHandle,
    websocket: HttpResponseWebSocket,
) -> HttpReply {
    let error = format!("TypeError: {WEBSOCKET_WITHOUT_UPGRADE}");
    if let Ok(PendingWebSocket::Cell(target)) = PendingWebSocket::new(websocket) {
        reject_accepted_websocket(app, &target, &error).await;
    }
    failed_worker_response(error, FAILED)
}

/// One accepted WebSocket response after it returns from JavaScript.
///
/// Keep the response shape in one value through every validation and executor
/// exit. A tunneled response attaches its parked connection lifetime here,
/// so dropping an unfinished response cannot leave host state behind.
enum PendingWebSocket {
    Worker(celld::js::websocket::WorkerWebSocket),
    Cell(celld::js::WsTarget),
    Tunnel {
        target: celld::js::WsTarget,
        upgrade: super::peer_tunnel::TunnelUpgradeClaim,
    },
}

impl PendingWebSocket {
    fn new(websocket: HttpResponseWebSocket) -> anyhow::Result<Self> {
        Ok(match websocket {
            HttpResponseWebSocket::Worker(worker) => Self::Worker(worker),
            HttpResponseWebSocket::Cell(target) => match target.tunnel {
                Some(parked) => Self::Tunnel {
                    target,
                    upgrade: super::peer_tunnel::claim_upgrade(parked)?,
                },
                None => Self::Cell(target),
            },
        })
    }

    fn target(&self) -> Option<&celld::js::WsTarget> {
        match self {
            Self::Worker(_) => None,
            Self::Cell(target) => Some(target),
            Self::Tunnel { target, .. } => Some(target),
        }
    }
}

enum OutboundWebSocketSink {
    /// A socket that a Durable Object dialed. A facet's socket routes,
    /// registers, and gates through the facet's root, as an accepted facet
    /// socket does.
    Cell {
        app: Box<AppHandle>,
        socket: SocketRoute,
    },
    Isolate(celld::js::WsPullSender),
}

impl OutboundWebSocketSink {
    async fn open(&self, websocket: u64, protocol: String) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, socket } => {
                let cell = socket.cell();
                let Routed { request, route } = app
                    .request(cell.to_string())
                    .await
                    .map_err(|error| anyhow::anyhow!("route outbound WebSocket: {error:?}"))?;
                anyhow::ensure!(
                    route == Route::Local,
                    "outbound WebSocket cell moved off node"
                );
                let _activity = app.activity(request, cell.to_string());
                app.websocket_opened(cell.to_string(), websocket, WebSocketKind::Outbound)
                    .await?;
                let runtime = app.runtime.as_ref().context("no cell runtime")?;
                let answer = match socket {
                    SocketRoute::Cell(cell) => {
                        let answer = runtime.ws_open(cell.clone(), websocket, protocol).await;
                        gate_lifecycle_write(app, request, cell, &answer).await;
                        answer.map(|_| ())
                    }
                    // No lifecycle barrier, for the reason a failed facet
                    // message opens none.
                    SocketRoute::Facet { scope, facet } => {
                        runtime
                            .facet_ws_open(scope.clone(), facet, websocket, protocol)
                            .await
                    }
                };
                if answer.is_err() {
                    app.websocket_closed(cell.to_string(), websocket);
                }
                answer
            }
            Self::Isolate(tx) => tx
                .send(celld::js::WsPull::Open(protocol))
                .await
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    async fn message(&self, websocket: u64, data: celld::js::WsIn) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, socket } => dispatch_ws_message(app, socket, websocket, data).await,
            Self::Isolate(tx) => tx
                .send(data.into())
                .await
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    async fn closed(
        &self,
        websocket: u64,
        code: u16,
        reason: String,
        was_clean: bool,
    ) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, socket } => {
                let result =
                    dispatch_ws_closed(app, socket, websocket, code, reason, was_clean).await;
                app.websocket_closed(socket.cell().to_string(), websocket);
                result
            }
            Self::Isolate(tx) => tx
                .send_close(code, reason, was_clean)
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    fn scope(&self) -> &str {
        match self {
            Self::Cell { socket, .. } => socket.scope(),
            Self::Isolate(_) => "",
        }
    }

    /// Register the socket before any event of it can be dispatched. A
    /// facet's socket takes its record in the same insertion, so the
    /// registry never holds it under the facet's scope without the route.
    fn register(&self, websocket: u64) {
        if let Self::Cell { socket, .. } = self {
            let facet = match socket {
                SocketRoute::Cell(_) => None,
                SocketRoute::Facet { facet, .. } => Some(facet.clone()),
            };
            celld::js::ws_register_outbound(websocket, socket.scope(), facet);
        }
    }
}

/// The end of a socket pair that is not the caller's.
enum FarEnd {
    Cell {
        app: Box<AppHandle>,
        route: SocketRoute,
        id: u64,
    },
    /// A socket that a Worker made and drives itself.
    Worker(celld::js::WorkerWebSocket),
}

impl FarEnd {
    fn id(&self) -> u64 {
        match self {
            Self::Cell { id, .. } => *id,
            Self::Worker(worker) => worker.id(),
        }
    }

    async fn message(&self, data: celld::js::WsIn) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, route, id } => dispatch_ws_message(app, route, *id, data).await,
            Self::Worker(worker) => worker
                .inbound()
                .send(data.into())
                .await
                .map_err(|_| anyhow::anyhow!("Worker stopped reading WebSocket")),
        }
    }

    async fn closed(&self, code: u16, reason: String, clean: bool) {
        match self {
            Self::Cell { app, route, id } => {
                let _ = dispatch_ws_closed(app, route, *id, code, reason, clean).await;
            }
            Self::Worker(worker) => {
                let _ = worker.inbound().send_close(code, reason, clean);
            }
        }
    }

    /// The pair is over, by the close `own` of this end if it sent one. A cell
    /// knows that already, while a Worker still waits for its next frame. Only
    /// the first close that a Worker gets counts.
    fn over(&self, own: Option<(u16, String)>) {
        match self {
            Self::Cell { app, route, id } => app.websocket_closed(route.cell().to_string(), *id),
            Self::Worker(worker) => {
                let clean = own.is_some();
                let (code, reason) = own.unwrap_or((1006, String::new()));
                let _ = worker.inbound().send_close(code, reason, clean);
            }
        }
    }
}

/// Carry frames between a Durable Object's socket and a client end another
/// isolate in this process kept, after a `stub.fetch` upgrade.
///
/// A same-isolate pair links its two ends directly and never involves the
/// host. This pair cannot: the cell end lives in the cell's isolate and the
/// client end in the caller's, and neither can reach the other's heap. So
/// each direction takes the route an external client's frames take —
/// `dispatch_ws_message` into the cell, a pull queue out to the caller —
/// which is also why a hibernatable server end needs nothing special here.
/// The socket of a Worker, such as a loaded one, has a pull queue on both ends.
///
/// The task ends when either side closes, and it unregisters both.
async fn local_websocket_pipe(
    app: AppHandle,
    id: u64,
    target: celld::js::WsTarget,
    joined: Option<celld::js::WorkerWebSocket>,
    pull: Option<celld::js::WsPullSender>,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<celld::js::OutboundWsOpen>>,
) -> anyhow::Result<()> {
    let Some(pull) = pull else {
        let _ = reply.send(Err(anyhow::anyhow!(
            "a bound WebSocket target needs an isolate queue"
        )));
        return Ok(());
    };
    // Both registrations flush whatever each end queued before it had
    // anywhere to send: the cell's greeting frame is queued while its own
    // fetch handler still runs, and the caller can send the moment it
    // accepts.
    let far = match joined {
        Some(worker) => FarEnd::Worker(worker),
        None => FarEnd::Cell {
            app: Box::new(app),
            route: SocketRoute::of(&target),
            id: target.id,
        },
    };
    let (caller_tx, mut from_caller) = celld::js::ws_queue(id, &target.scope);
    let (cell_tx, mut from_cell) = celld::js::ws_queue(far.id(), &target.scope);
    // An end can wait for the other while its own queue fills.
    let accounts = [from_caller.account().clone(), from_cell.account().clone()];
    let limit = || accounts.iter().find_map(|account| account.limit());
    let ended = || async {
        celld::asyncrt::select! {
            () = accounts[0].ended() => {}
            () = accounts[1].ended() => {}
        }
    };
    celld::js::ws_register(id, caller_tx);
    celld::js::ws_register(far.id(), cell_tx);
    let _ = reply.send(Ok(celld::js::OutboundWsOpen {
        protocol: None,
        headers: Vec::new(),
        declined: None,
    }));
    let mut caller_close: Option<(u16, String)> = None;
    let mut caller_gone = false;
    let mut far_close: Option<(u16, String)> = None;
    let carry = async {
        loop {
            celld::asyncrt::select! {
                frame = from_caller.recv() => {
                    let data = match frame {
                        // The instance of the caller ended and took its socket with it.
                        None => {
                            caller_gone = true;
                            break;
                        }
                        Some(celld::js::WsOut::Close(code, reason)) => {
                            caller_close = Some((code, reason));
                            break;
                        }
                        Some(celld::js::WsOut::Text(text)) => celld::js::WsIn::Text(text),
                        Some(celld::js::WsOut::Binary(bytes)) => celld::js::WsIn::Binary(bytes),
                    };
                    if let Err(error) = far.message(data).await {
                        tracing::warn!(%error, scope = %target.scope, "kept WebSocket message failed");
                        break;
                    }
                }
                frame = from_cell.recv() => {
                    let data = match frame {
                        None => break,
                        // The limit below has its own answer for both ends.
                        Some(celld::js::WsOut::Close(..)) if limit().is_some() => break,
                        Some(celld::js::WsOut::Close(code, reason)) => {
                            far_close = Some((code, reason.clone()));
                            let _ = pull.send_close(code, reason, true);
                            break;
                        }
                        Some(celld::js::WsOut::Text(text)) => celld::js::WsPull::Text(text),
                        Some(celld::js::WsOut::Binary(bytes)) => celld::js::WsPull::Binary(bytes),
                    };
                    if pull.send(data).await.is_err() {
                        break;
                    }
                }
            }
        }
    };
    celld::asyncrt::select! {
        () = carry => {}
        () = ended() => {}
    }
    if let Some(limit) = limit() {
        // The caller first: the close handler of the cell can wait for it.
        let _ = pull.send_close(limit.code(), limit.reason().into(), false);
        let reason = limit.reason().to_string();
        far.closed(limit.code(), reason, false).await;
    } else if let Some((code, reason)) = caller_close {
        // The caller hears its own close, as from a socket over the network, unless the
        // other end answers it itself.
        let half_open = celld::js::ws_half_open(far.id());
        if !half_open {
            let _ = pull.send_close(code, reason.clone(), true);
        }
        far.closed(code, reason, true).await;
        if half_open {
            let answer = async {
                while let Some(frame) = from_cell.recv().await {
                    let data = match frame {
                        celld::js::WsOut::Close(code, reason) => {
                            far_close = Some((code, reason.clone()));
                            let _ = pull.send_close(code, reason, true);
                            break;
                        }
                        celld::js::WsOut::Text(text) => celld::js::WsPull::Text(text),
                        celld::js::WsOut::Binary(bytes) => celld::js::WsPull::Binary(bytes),
                    };
                    if pull.send(data).await.is_err() {
                        break;
                    }
                }
            };
            celld::asyncrt::select! {
                () = answer => {}
                () = until_gone(&mut from_caller) => {}
                () = ended() => {}
            }
        }
    } else if caller_gone {
        far.closed(1006, String::new(), false).await;
    } else if far_close.is_some() && celld::js::ws_half_open(id) {
        let answer = async {
            while let Some(frame) = from_caller.recv().await {
                let data = match frame {
                    celld::js::WsOut::Close(code, reason) => return Some((code, reason)),
                    celld::js::WsOut::Text(text) => celld::js::WsIn::Text(text),
                    celld::js::WsOut::Binary(bytes) => celld::js::WsIn::Binary(bytes),
                };
                if far.message(data).await.is_err() {
                    return None;
                }
            }
            None
        };
        let answer = celld::asyncrt::select! {
            answer = answer => answer,
            () = ended() => None,
        };
        let clean = answer.is_some();
        let (code, reason) = answer.unwrap_or((1006, String::new()));
        far.closed(code, reason, clean).await;
    } else if let (Some((code, reason)), FarEnd::Cell { .. }) = (&far_close, &far) {
        // The caller answers a close with the same one, as a client over the network.
        far.closed(*code, reason.clone(), true).await;
    }
    // A pipe that ended without a close. The first close of a queue is the
    // only one, so this changes nothing after one.
    let _ = pull.send_close(1006, String::new(), false);
    far.over(far_close);
    celld::js::ws_unregister(far.id());
    celld::js::ws_unregister(id);
    release_when_read(id, pull);
    Ok(())
}

/// Wait until the instance of an end that has closed is over.
async fn until_gone(end: &mut celld::js::WsReceiver) {
    while end.recv().await.is_some() {}
}

/// What the cell sent before its close can still wait in the queue, and the
/// caller asks for it by id. The queue goes when the caller read the close
/// or retired, or after the budget of a handler: a caller that is a Durable
/// Object leaves no other sign that it stopped reading. This is not work
/// that a shutdown should wait for, so it does not stay in the task of the socket.
fn release_when_read(id: u64, pull: celld::js::WsPullSender) {
    celld::asyncrt::op_handle().spawn(async move {
        let _ = tokio::time::timeout(celld::js::handler_budget(), pull.closed()).await;
        celld::js::ws_pull_unregister(id);
    });
}

/// The same for a cell on another node. The caller is the client of the socket that
/// comes through the tunnel, and the node of the cell serves it like any other.
async fn remote_websocket_pipe(
    id: u64,
    scope: &str,
    parked: u64,
    pull: Option<celld::js::WsPullSender>,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<celld::js::OutboundWsOpen>>,
) -> anyhow::Result<()> {
    let opened = async {
        let pull = pull.context("a bound WebSocket target needs an isolate queue")?;
        let socket = super::peer_tunnel::claim_upgrade(parked)?
            .into_socket()
            .await?;
        Ok((pull, socket))
    };
    let (pull, socket) = match opened.await {
        Ok(opened) => opened,
        Err(error) => {
            celld::js::ws_unregister(id);
            let _ = reply.send(Err(error));
            return Ok(());
        }
    };
    let (outbound, mut outputs) = celld::js::ws_queue(id, scope);
    celld::js::ws_register(id, outbound);
    let _ = reply.send(Ok(celld::js::OutboundWsOpen {
        protocol: None,
        headers: Vec::new(),
        declined: None,
    }));
    let (close, writer, reader) = {
        let pull = &pull;
        pump_cell_socket(
            socket,
            Some(id),
            &mut outputs,
            None,
            move |data| async move {
                pull.send(data.into())
                    .await
                    .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket"))
            },
        )
        .await
    };
    let _ = pull.send_close(close.state.0, close.state.1, close.state.2);
    if close.initiator == CloseInitiator::Peer && celld::js::ws_half_open(id) {
        until_own_close(reader, &writer, &mut outputs).await;
    }
    celld::js::ws_unregister(id);
    release_when_read(id, pull);
    Ok(())
}

pub(crate) async fn outbound_websocket_task(
    app: AppHandle,
    request: celld::js::OutboundWsReq,
) -> anyhow::Result<()> {
    use hyper::header::{HeaderMap, HeaderName, HeaderValue, SEC_WEBSOCKET_PROTOCOL};

    let celld::js::OutboundWsReq {
        scope,
        id,
        url,
        protocols,
        pull,
        headers,
        want_response,
        target,
        joined,
        facet,
        reply,
    } = request;
    if let Some(target) = target {
        if let Some(parked) = target.tunnel {
            return remote_websocket_pipe(id, &target.scope, parked, pull, reply).await;
        }
        return local_websocket_pipe(app, id, target, joined, pull, reply).await;
    }
    let sink = match pull {
        Some(pull) => OutboundWebSocketSink::Isolate(pull),
        None => OutboundWebSocketSink::Cell {
            app: Box::new(app),
            socket: match facet {
                Some(facet) => SocketRoute::Facet { scope, facet },
                None => SocketRoute::Cell(scope),
            },
        },
    };
    let mut handshake = HeaderMap::new();
    for (name, value) in &headers {
        if matches!(
            name.to_ascii_lowercase().as_str(),
            "upgrade"
                | "connection"
                | "sec-websocket-key"
                | "sec-websocket-version"
                | "sec-websocket-protocol"
                | "host"
        ) {
            continue;
        }
        let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) else {
            continue;
        };
        handshake.insert(name, value);
    }
    if !protocols.is_empty() {
        handshake.insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_str(&protocols.join(", "))
                .context("invalid WebSocket subprotocol")?,
        );
    }
    let timeout = std::time::Duration::from_secs(10);
    let connected = tokio::time::timeout(timeout, celld::ws_client::connect(&url, handshake)).await;
    let connection = match connected {
        Ok(Ok(connection)) => connection,
        Ok(Err(celld::ws_client::Error::Declined(declined))) if want_response => {
            let declined = celld::js::DeclinedUpgrade {
                status: declined.status.as_u16(),
                headers: super::header_pairs(&declined.headers).collect(),
                body: declined.body,
            };
            let _ = reply.send(Ok(celld::js::OutboundWsOpen {
                protocol: None,
                headers: Vec::new(),
                declined: Some(declined),
            }));
            return Ok(());
        }
        Ok(Err(error)) => {
            let _ = reply.send(Err(anyhow::anyhow!("{error}")));
            return Ok(());
        }
        Err(_) => {
            let _ = reply.send(Err(anyhow::anyhow!(
                "outbound WebSocket handshake timed out after {}ms",
                timeout.as_millis()
            )));
            return Ok(());
        }
    };
    let socket = connection.socket;
    let protocol = connection
        .headers
        .get(SEC_WEBSOCKET_PROTOCOL)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if protocol
        .as_ref()
        .is_some_and(|selected| !protocols.iter().any(|offered| offered == selected))
    {
        let _ = reply.send(Err(anyhow::anyhow!(
            "server selected an unrequested WebSocket subprotocol"
        )));
        return Ok(());
    }

    // The event that opened it has ended meanwhile, perhaps with its instance.
    if reply.is_closed() {
        return Ok(());
    }
    let (outbound, mut outputs) = celld::js::ws_queue(id, sink.scope());
    sink.register(id);
    celld::js::ws_register(id, outbound);
    if let Err(error) = sink
        .open(id, protocol.as_deref().unwrap_or_default().to_string())
        .await
    {
        celld::js::ws_unregister(id);
        let _ = reply.send(Err(error));
        return Ok(());
    }
    if reply
        .send(Ok(celld::js::OutboundWsOpen {
            protocol,
            headers: super::header_pairs(&connection.headers).collect(),
            declined: None,
        }))
        .is_err()
    {
        let _ = sink
            .closed(id, 1006, "opening event was cancelled".into(), false)
            .await;
        celld::js::ws_unregister(id);
        return Ok(());
    }

    // Ping and Close are answered by the reader's auto-pong and auto-close, as
    // the previous client library also did unprompted. The pump writes those
    // replies on the same socket, so nothing about that changes here.
    let (close, writer, reader) = {
        let sink = &sink;
        pump_cell_socket(socket, Some(id), &mut outputs, None, move |data| {
            sink.message(id, data)
        })
        .await
    };
    let _ = sink
        .closed(id, close.state.0, close.state.1, close.state.2)
        .await;
    if close.initiator == CloseInitiator::Peer && celld::js::ws_half_open(id) {
        until_own_close(reader, &writer, &mut outputs).await;
    }
    celld::js::ws_unregister(id);
    Ok(())
}

/// A close frame the peer sent is a clean close, as workerd reports it, even
/// when its payload is malformed and the code becomes a protocol error; only
/// a transport end without a frame (1006) is unclean.
fn websocket_close_details(payload: &[u8]) -> (u16, String) {
    match payload {
        [] => (1005, String::new()),
        [_] => (1002, String::new()),
        [first, second, reason @ ..] => {
            let Ok(reason) = std::str::from_utf8(reason) else {
                return (1007, String::new());
            };
            let code = u16::from_be_bytes([*first, *second]);
            if !celld_logic::schedule::websocket_close_code_is_allowed(code) {
                return (1002, String::new());
            }
            (code, reason.to_string())
        }
    }
}

/// The write half of a cell socket, shared by the reader and the writer.
///
/// The reader needs it because auto-pong and auto-close hand their reply back to
/// the caller once a socket is split. The writer needs it for the cell's own
/// frames, and the close path needs it after both directions stop.
type SocketWriter<S> = std::sync::Arc<
    tokio::sync::Mutex<fastwebsockets::WebSocketWrite<Peer<tokio::io::WriteHalf<S>>>>,
>;

type SocketReader<S> = celld::ws_message::WsMessageReader<tokio::io::ReadHalf<S>>;

/// Close details: the code, the reason, and whether the close was clean.
type CloseState = (u16, String, bool);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CloseInitiator {
    Peer,
    Application,
    Transport,
}

#[derive(Debug, Eq, PartialEq)]
struct PumpClose {
    state: CloseState,
    initiator: CloseInitiator,
}

async fn write_ws_out<S>(ws: &SocketWriter<S>, out: celld::js::WsOut) -> bool
where
    S: tokio::io::AsyncWrite + Unpin,
{
    use fastwebsockets::Frame;
    let keep_open = matches!(out, celld::js::WsOut::Text(_) | celld::js::WsOut::Binary(_));
    let frame = match out {
        celld::js::WsOut::Text(text) => Frame::text(text.into_bytes().into()),
        celld::js::WsOut::Binary(data) => Frame::binary(data.into()),
        // The other side of a passed on socket ended like this. A frame cannot say so.
        celld::js::WsOut::Close(1006 | 1015, _) => return false,
        celld::js::WsOut::Close(1005, _) => Frame::close_raw(Vec::new().into()),
        celld::js::WsOut::Close(code, reason) => Frame::close(code, reason.as_bytes()),
    };
    ws.lock().await.write_frame(frame).await.is_ok() && keep_open
}

/// The peer has closed, and the application answers that itself. As in workerd, what it
/// sends still goes out, up to its own close, or until the peer hangs up.
async fn until_own_close<S>(
    mut reader: SocketReader<S>,
    writer: &SocketWriter<S>,
    outputs: &mut celld::js::WsReceiver,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let account = outputs.account().clone();
    let send = async {
        while let Some(output) = outputs.recv().await {
            if !write_ws_out(writer, output).await {
                break;
            }
        }
    };
    celld::asyncrt::select_biased! {
        "an answer that ties the end of the connection still goes out";
        () = send => {}
        () = reader.discard() => {}
        () = account.abandoned() => {}
    }
}

async fn echo_websocket_close<S>(
    writer: &SocketWriter<S>,
    close: &CloseState,
    application_sent_close: bool,
) where
    S: tokio::io::AsyncWrite + Unpin,
{
    if let Some(code) =
        celld_logic::schedule::websocket_echo_close(close.0, close.2, application_sent_close)
    {
        // As workerd, a close without a code gets one without a code.
        let code = if close.0 == 1005 { 1005 } else { code };
        let _ = write_ws_out(writer, celld::js::WsOut::Close(code, close.1.clone())).await;
    }
}

/// Carry frames between a socket and the cell behind it until one side stops.
///
/// The read is never cancelled. `fastwebsockets::read_frame` consumes header
/// bytes from its buffer and then awaits for the payload, holding what it parsed
/// in local variables, so dropping that future keeps the buffer advanced and
/// loses the header. The next read then treats a payload byte as a frame header
/// and the stream never realigns. Earlier versions of both callers read the
/// socket in the same select as the cell's outbound queue, which drops the losing
/// future on every iteration. Cancelling a read mid-payload fails against that
/// shape.
///
/// One async block therefore owns each direction. The halves are split so that
/// the writer can write while the reader reads, and the writer stops on a signal
/// instead of being dropped, because dropping it can leave a partial frame on
/// the socket.
///
/// A ping is answered here, and with the id of an `auto_close` a close too, on the same
/// socket, unless the application of that socket answers itself. Without it the caller
/// answers, after the application.
///
/// A limit of [`celld::ws_memory`] ends the pump: the peer gets the close that
/// says so instead of what waited for it. The frame on its way goes first, but a
/// peer that takes nothing does not hold the pump.
///
/// With `patience` the pump reads on after a close that the application sends, until
/// the peer has answered it or `patience` is over. The close state is then the answer,
/// or 1006 without one. Otherwise the close itself is the state.
/// The initiator remains separate because only a peer close needs a protocol echo.
///
/// The returned writer is still live, so the caller can write the close frames
/// that follow, and the reader tells it when the peer hangs up.
async fn pump_cell_socket<S, F, Fut>(
    socket: fastwebsockets::WebSocket<S>,
    auto_close: Option<u64>,
    outputs: &mut celld::js::WsReceiver,
    patience: Option<Patience>,
    mut inbound: F,
) -> (PumpClose, SocketWriter<S>, SocketReader<S>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    F: FnMut(celld::js::WsIn) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    use celld::ws_message::{WsMessageReader, WsRead};

    let own_close_is_the_state = patience.is_none();
    let account = outputs.account().clone();
    // The library writes, and a reader of our own reads. Nobody read from this
    // socket yet, so its half of the library holds no bytes.
    let taken = std::cell::Cell::new(None);
    let (_, writer) = socket.split(|stream| {
        let (read, stream) = tokio::io::split(stream);
        taken.set(Some(read));
        let account = account.clone();
        (tokio::io::empty(), Peer::new(stream, account))
    });
    let read = taken.take().expect("a split gives both halves");
    let answers = move || auto_close.is_some_and(|id| !celld::js::ws_half_open(id));
    let mut reader = WsMessageReader::new(read, account.clone(), answers);
    let writer: SocketWriter<S> = std::sync::Arc::new(tokio::sync::Mutex::new(writer));

    let mut close = PumpClose {
        state: (1006, String::new(), false),
        initiator: CloseInitiator::Transport,
    };
    let (stop_writer, mut stopped) = tokio::sync::oneshot::channel::<()>();
    {
        let read = async {
            let result = {
                let messages = async {
                    loop {
                        account.other_side_has_room().await;
                        let writer = &writer;
                        let reply =
                            |frame| async move { writer.lock().await.write_frame(frame).await };
                        match reader.read(reply).await {
                            Ok(WsRead::Message(data)) => {
                                account.hand_over();
                                if inbound(data).await.is_err() {
                                    return None;
                                }
                            }
                            Ok(WsRead::Close(payload)) => {
                                let (code, reason) = websocket_close_details(&payload);
                                return Some(PumpClose {
                                    state: (code, reason, true),
                                    initiator: CloseInitiator::Peer,
                                });
                            }
                            Err(_) => return None,
                        }
                    }
                };
                celld::asyncrt::select_biased! {
                    "a socket at a limit is over, whatever its reader found";
                    () = account.ended() => None,
                    result = messages => Some(result),
                }
            };
            match result {
                Some(result) if account.limit().is_none() => result,
                _ => {
                    // The peer can still send. The writer has the close for it.
                    reader.discard().await;
                    None
                }
            }
        };

        // `recv` and the stop signal are both cancel-safe, and the write runs in
        // the branch body, so no write is ever cancelled either.
        let write = async {
            loop {
                celld::asyncrt::select_biased! {
                    "a stop signal that ties an outbound frame prevents one more socket write";
                    _ = &mut stopped => return None,
                    output = outputs.recv() => {
                        let output = output?;
                        let closed = match &output {
                            celld::js::WsOut::Close(code, reason) => Some(PumpClose {
                                state: if own_close_is_the_state {
                                    (*code, reason.clone(), true)
                                } else {
                                    (1006, String::new(), false)
                                },
                                initiator: CloseInitiator::Application,
                            }),
                            _ => None,
                        };
                        if !write_ws_out(&writer, output).await { return closed; }
                    }
                }
            }
        };

        let mut read = std::pin::pin!(read);
        let mut write = std::pin::pin!(write);
        celld::asyncrt::select! {
            result = &mut read => {
                if let Some(details) = result { close = details; }
                // Stop the writer between frames rather than dropping it, so a
                // frame it started reaches the socket whole.
                let _ = stop_writer.send(());
                celld::asyncrt::select! {
                    _ = &mut write => {}
                    () = account.abandoned() => {}
                }
            }
            result = &mut write => {
                let closed = result.is_some();
                if let Some(details) = result { close = details; }
                if let (true, None, Some(patience)) = (closed, account.limit(), patience) {
                    celld::asyncrt::select! {
                        answer = &mut read => {
                            if let Some(answer) = answer { close.state = answer.state; }
                        }
                        () = patience => {}
                    }
                }
                if account.limit().is_some() {
                    // Let the close arrive before the connection goes.
                    let linger = std::time::Duration::from_secs(1);
                    let _ = celld::asyncrt::timeout(linger, &mut read).await;
                }
                // The read is dropped here. That is safe only because the pump
                // is over and the socket is never read again.
            }
            () = account.abandoned() => {}
        }
    }
    if let Some(limit) = account.limit() {
        close = PumpClose {
            state: (limit.code(), limit.reason().to_string(), false),
            initiator: CloseInitiator::Application,
        };
    }
    (close, writer, reader)
}

/// What a client hears when the node that has its connection or its object stops.
pub(crate) const SERVICE_RESTART: &str = "service restart";

/// Set for good when a stop is about to close the connections of the clients.
static CONNECTIONS_END: std::sync::LazyLock<tokio::sync::watch::Sender<bool>> =
    std::sync::LazyLock::new(|| tokio::sync::watch::channel(false).0);

/// Tell the clients of the sockets that no object of this node serves. The objects have
/// told theirs when they left.
pub(crate) fn end_connections() {
    CONNECTIONS_END.send_replace(true);
}

pub(crate) async fn connections_end() {
    let mut end = CONNECTIONS_END.subscribe();
    let _ = end.wait_for(|end| *end).await;
}

/// Carry a client socket into the top-level Worker request that returned it.
///
/// A Durable Object has a stable scope, so its frames can return through a
/// later cell dispatch. A stateless Worker has no such address. Its pending
/// `__ws_next` operation therefore keeps this request and isolate resident,
/// and this task carries each client frame through that operation's queue.
async fn worker_websocket_task<S>(
    worker: celld::js::WorkerWebSocket,
    socket: fastwebsockets::WebSocket<S>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let id = worker.id();
    let inbound = worker.inbound();
    let (outbound, mut outputs) = celld::js::ws_queue(id, "");
    celld::js::ws_register(id, outbound);
    let pump = pump_cell_socket(socket, None, &mut outputs, None, move |data| {
        let inbound = inbound.clone();
        async move {
            inbound
                .send(data.into())
                .await
                .map_err(|_| anyhow::anyhow!("Worker stopped reading WebSocket"))
        }
    });
    let (close, writer, reader) = or_restart(id, pump).await;
    let half_open = close.initiator == CloseInitiator::Peer && celld::js::ws_half_open(id);
    if close.initiator == CloseInitiator::Peer && !half_open {
        echo_websocket_close(&writer, &close.state, false).await;
    }
    let _ = worker
        .inbound()
        .send_close(close.state.0, close.state.1, close.state.2);
    if half_open {
        or_restart(id, until_own_close(reader, &writer, &mut outputs)).await;
    }
}

/// Drive a socket of a Worker, and close it when the node stops.
async fn or_restart<T>(id: u64, socket: impl std::future::Future<Output = T>) -> T {
    tokio::pin!(socket);
    celld::asyncrt::select! {
        ended = &mut socket => ended,
        () = connections_end() => {
            celld::js::ws_close(id, 1012, SERVICE_RESTART);
            socket.await
        }
    }
}

type Patience = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

/// How long the peer has to answer the close of an object. workerd waits without an end.
/// A node that stops does not wait: it hands its objects over, and the peer has its close.
async fn patience(app: AppHandle) {
    let limit = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while !app.is_draining() && tokio::time::Instant::now() < limit {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

pub(super) async fn websocket_task<S>(
    app: AppHandle,
    target: celld::js::WsTarget,
    socket: fastwebsockets::WebSocket<S>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let route = SocketRoute::of(&target);
    let (outbound, mut outputs) = celld::js::ws_queue(target.id, &target.scope);
    celld::js::ws_register(target.id, outbound);
    // Its instance ended while the 101 was on its way. What is left is a close, if it got
    // one, and then the connection drops.
    if !celld::js::ws_is_registered(target.id) {
        celld::js::ws_unregister(target.id);
    }
    // A close the cell sends does not become the close state here: as in workerd, the
    // cell hears the code of the peer's answer.
    let (close, writer, reader) = {
        let app = &app;
        let route = &route;
        let id = target.id;
        let patience = Box::pin(patience(app.clone()));
        pump_cell_socket(socket, None, &mut outputs, Some(patience), move |data| {
            dispatch_ws_message(app, route, id, data)
        })
        .await
    };
    if let Err(error) = dispatch_ws_closed(
        &app,
        &route,
        target.id,
        close.state.0,
        close.state.1.clone(),
        close.state.2,
    )
    .await
    {
        tracing::warn!(
            %error,
            scope = %target.scope,
            websocket = target.id,
            "WebSocket close dispatch failed"
        );
    }

    if close.initiator == CloseInitiator::Application && outputs.account().limit().is_none() {
        // The peer has the close of the cell. What the handler of the answer sends, often
        // a close again, comes too late.
        app.websocket_closed(route.cell().to_string(), target.id);
        celld::js::ws_unregister(target.id);
        return;
    }

    if close.initiator == CloseInitiator::Peer && celld::js::ws_half_open(target.id) {
        until_own_close(reader, &writer, &mut outputs).await;
        app.websocket_closed(route.cell().to_string(), target.id);
        celld::js::ws_unregister(target.id);
        return;
    }

    // The close handler is allowed to choose the response code and reason.
    // Its output is queued while dispatch_ws_closed drives V8, so flush it
    // before unregistering the socket or considering a protocol-level echo.
    //
    // Its output can also still be behind the output gate: the handler may
    // read, and what it reads can belong to a write another request has not
    // proved durable yet. The drain below does not block, so a frame still in
    // flight leaves `handler_sent_close` false and the peer is answered with
    // the echo of its own close -- a clean close carrying the wrong reason,
    // which is indistinguishable from the handler choosing it.
    //
    // Bounded, and skipped outright on a draining node. The drain loop polls
    // the gate calls it already dispatched but never receives a new one: it
    // has no `gate_rx` arm. A ticket taken after the main loop broke is sent
    // to a live but unread channel and parks for good, so waiting on it here
    // would hold the socket task open until the drain hits its deadline. The
    // bound covers the same park reached the other way: `is_draining` is read
    // once, and shutdown can begin between that read and the wait. Giving up
    // costs the reason the handler chose, never a frame the gate has not
    // cleared -- the drain below still finds nothing, the echo still answers
    // the peer, and a frame released later lands on a socket that is gone.
    if !app.is_draining() {
        let waited = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            celld::js::ws_await_flushes(target.id),
        )
        .await;
        if waited.is_err() {
            tracing::warn!(
                scope = %target.scope,
                websocket = target.id,
                "gave up waiting for the close handler's frames"
            );
        }
    }
    let mut handler_sent_close = false;
    while let Some(output) = outputs.try_recv() {
        handler_sent_close |= matches!(output, celld::js::WsOut::Close(_, _));
        if !write_ws_out(&writer, output).await {
            break;
        }
    }
    echo_websocket_close(&writer, &close.state, handler_sent_close).await;
    app.websocket_closed(route.cell().to_string(), target.id);
    celld::js::ws_unregister(target.id);
}

/// Headers that the WebSocket server must compute or remove for a 101.
///
/// `fastwebsockets` creates its response before the Worker runs, so blindly
/// appending the Worker's response afterwards can replace the accept hash or
/// restore framing fields that an upgrade cannot carry. This is the exclusion
/// set in kj's `acceptWebSocket`: it forces the three handshake fields, drops
/// the obsolete or request-only fields, and drops `Sec-WebSocket-Extensions`.
fn forwards_worker_websocket_header(name: &str) -> bool {
    !is_peer_mark(name)
        && !matches!(
            name.to_ascii_lowercase().as_str(),
            "connection"
                | "upgrade"
                | "sec-websocket-accept"
                | "keep-alive"
                | "te"
                | "trailer"
                | "content-length"
                | "transfer-encoding"
                | "sec-websocket-key"
                | "sec-websocket-version"
                | "sec-websocket-extensions"
        )
}

pub(crate) async fn handle_websocket(mut request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let started = Instant::now();
    let cancellation = celld::runtime::RequestCancellationLifetime::stateless();
    let request_id = cancellation.request_id();
    let (mut upgrade_response, upgrade) = match fastwebsockets::upgrade::upgrade(&mut request) {
        Ok(upgrade) => upgrade,
        Err(error) => return response(StatusCode::BAD_REQUEST, format!("ws upgrade: {error}")),
    };
    let runtime = app.runtime.as_ref().expect("WebSocket runtime checked");
    let body_started = Instant::now();
    let (url, method, body, headers) = match ingress_payload(
        request,
        app.trust_forwarded_headers,
        app.max_request_body_bytes,
    )
    .await
    {
        Ok(payload) => payload,
        Err(response) => return *response,
    };
    let body_read_us = body_started.elapsed().as_micros() as u64;
    let worker_started = Instant::now();
    let mut worker_response = match runtime
        .fetch_worker_pool(url, method, body, headers, cancellation)
        .await
    {
        Ok(response) => response,
        Err(error) => {
            let failed = failed_fetch_response(error);
            emit_websocket_connection_timing(
                runtime,
                request_id,
                started,
                body_read_us,
                worker_started.elapsed().as_micros() as u64,
                WebSocketConnectionOutcome {
                    outcome: "worker_error",
                    route: "",
                    scope: "",
                    status: failed.status().as_u16(),
                },
            );
            return failed;
        }
    };
    let worker_dispatch_us = worker_started.elapsed().as_micros() as u64;
    let websocket = match worker_response.websocket.take() {
        Some(websocket) => match PendingWebSocket::new(websocket) {
            Ok(websocket) => websocket,
            Err(error) => {
                return response(
                    StatusCode::BAD_GATEWAY,
                    format!("tunneled WebSocket upgrade: {error}"),
                );
            }
        },
        None => {
            emit_websocket_connection_timing(
                runtime,
                request_id,
                started,
                body_read_us,
                worker_dispatch_us,
                WebSocketConnectionOutcome {
                    outcome: "rejected",
                    route: "",
                    scope: "",
                    status: worker_response.status,
                },
            );
            return runtime_response(worker_response, false);
        }
    };
    let target = websocket.target();
    if worker_response.status != 101 {
        emit_websocket_connection_timing(
            runtime,
            request_id,
            started,
            body_read_us,
            worker_dispatch_us,
            WebSocketConnectionOutcome {
                outcome: "rejected",
                route: "",
                scope: target.map_or("", |target| target.scope.as_str()),
                status: worker_response.status,
            },
        );
        if let Some(target) = target {
            reject_accepted_websocket(&app, target, "unsupported WebSocket route").await;
        }
        return response(StatusCode::BAD_GATEWAY, "unsupported WebSocket route");
    }
    // Workerd shallow-copies the Worker's complete header list into
    // `acceptWebSocket`, which preserves duplicate application fields such as
    // `Set-Cookie`. Validate the complete batch before changing the response,
    // because returning a partially copied handshake is never useful.
    let mut worker_headers = Vec::new();
    for (name, value) in &worker_response.headers {
        if !forwards_worker_websocket_header(name) {
            continue;
        }
        let parsed = hyper::header::HeaderName::from_bytes(name.as_bytes())
            .ok()
            .zip(hyper::header::HeaderValue::from_str(value).ok());
        let Some(header) = parsed else {
            let reason = format!("invalid WebSocket response header: {name}");
            emit_websocket_connection_timing(
                runtime,
                request_id,
                started,
                body_read_us,
                worker_dispatch_us,
                WebSocketConnectionOutcome {
                    outcome: "rejected",
                    route: "",
                    scope: target.map_or("", |target| target.scope.as_str()),
                    status: StatusCode::BAD_GATEWAY.as_u16(),
                },
            );
            if let Some(target) = target {
                reject_accepted_websocket(&app, target, &reason).await;
            }
            return response(StatusCode::BAD_GATEWAY, "invalid WebSocket response header");
        };
        worker_headers.push(header);
    }
    for (name, value) in worker_headers {
        upgrade_response.headers_mut().append(name, value);
    }
    emit_websocket_connection_timing(
        runtime,
        request_id,
        started,
        body_read_us,
        worker_dispatch_us,
        WebSocketConnectionOutcome {
            outcome: "accepted",
            route: match target {
                Some(target) if target.tunnel.is_some() => "remote",
                Some(_) => "local",
                None => "worker",
            },
            scope: target.map_or("", |target| target.scope.as_str()),
            status: 101,
        },
    );
    let task_app = app.clone();
    let task = Box::pin(run_websocket_upgrade(task_app, upgrade, websocket));
    if app.websockets.send(task).is_err() {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            "WebSocket executor stopped",
        );
    }
    upgrade_response.map(|body| body.map_err(|never| match never {}).boxed_unsync())
}

/// Serve the socket of an object as a local client has it, over a tunnel.
pub(super) async fn serve_upgrade(
    app: AppHandle,
    upgrade: fastwebsockets::upgrade::UpgradeFut,
    websocket: HttpResponseWebSocket,
) -> anyhow::Result<()> {
    run_websocket_upgrade(app, upgrade, PendingWebSocket::new(websocket)?).await;
    Ok(())
}

/// Finish the client upgrade through the same owned response value that
/// survives validation. Keeping this work in one future makes a failed client
/// upgrade and a cancelled executor task drop the same owned response.
/// Serve the socket of an object as a local client has it, over a tunnel.
pub(super) async fn serve_upgrade(
    app: AppHandle,
    upgrade: fastwebsockets::upgrade::UpgradeFut,
    websocket: HttpResponseWebSocket,
) -> anyhow::Result<()> {
    run_websocket_upgrade(app, upgrade, PendingWebSocket::new(websocket)?).await;
    Ok(())
}

async fn run_websocket_upgrade(
    task_app: AppHandle,
    upgrade: fastwebsockets::upgrade::UpgradeFut,
    websocket: PendingWebSocket,
) {
    match (upgrade.await, websocket) {
        (Ok(socket), PendingWebSocket::Worker(worker)) => {
            worker_websocket_task(worker, socket).await;
        }
        (Ok(socket), PendingWebSocket::Tunnel { upgrade, .. }) => {
            if let Err(error) = super::peer_tunnel::splice(socket.into_inner(), upgrade).await {
                eprintln!("celld tunneled WebSocket splice ended: {error:#}");
            }
        }
        (Ok(socket), PendingWebSocket::Cell(target)) => {
            websocket_task(task_app, target, socket).await;
        }
        (Err(error), PendingWebSocket::Worker(_)) => {
            eprintln!("celld Worker WebSocket upgrade failed: {error}");
        }
        (Err(error), PendingWebSocket::Cell(target)) => {
            eprintln!("celld WebSocket upgrade failed: {error}");
            finish_websocket(&task_app, &target, 1006, String::new(), false).await;
        }
        (Err(error), PendingWebSocket::Tunnel { .. }) => {
            eprintln!("celld tunneled WebSocket upgrade failed: {error}");
        }
    }
}

#[cfg(all(test, celld_internal_tests))]
pub(super) async fn run_websocket_upgrade_for_test(
    task_app: AppHandle,
    upgrade: fastwebsockets::upgrade::UpgradeFut,
    websocket: HttpResponseWebSocket,
) {
    let websocket = PendingWebSocket::new(websocket).unwrap();
    run_websocket_upgrade(task_app, upgrade, websocket).await;
}

struct WebSocketConnectionOutcome<'a> {
    outcome: &'a str,
    route: &'a str,
    scope: &'a str,
    status: u16,
}

fn emit_websocket_connection_timing(
    runtime: &RuntimeManager,
    request_id: celld::js::RequestId,
    started: Instant,
    body_read_us: u64,
    worker_dispatch_us: u64,
    event_outcome: WebSocketConnectionOutcome<'_>,
) {
    let WebSocketConnectionOutcome {
        outcome,
        route,
        scope,
        status,
    } = event_outcome;
    tracing::debug!(
        target: "timing",
        event = "websocket_connection_timing",
        outcome,
        route,
        scope,
        request_id = %celld::js::request_id_string(request_id),
        node = runtime.node(),
        region = runtime.region(),
        runtime_version = env!("CARGO_PKG_VERSION"),
        status,
        total_us = started.elapsed().as_micros() as u64,
        body_read_us,
        worker_dispatch_us,
        "WebSocket connection resolved"
    );
}

// Both cell socket loops had the same hazard as the tunnel: they read the socket
// in the same select! as the cell's outbound queue, so an outbound frame that
// won the race dropped a read in progress. A lost frame keeps the workload
// ledger exact while delivery is not, so frame-level observation is required.
#[cfg(all(test, celld_internal_tests))]
mod socket_cancel_private {
    include!(env!("CELLD_CONFORMANCE_SOCKET_CANCEL_TESTS"));
}
