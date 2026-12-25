// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/data/kv/<id>`, `/data/queue/<name>` and `/data/r2/<bucket>`: the services that the
//! deployment binds, for a caller that is not the application.
//!
//! A KV namespace and a queue are cells of the runtime, and a call reaches them on the
//! way of the binding. An R2 bucket has no cell: the node that is asked reads and writes
//! the fleet bucket itself.

use std::time::Duration;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use serde_json::{json, Value};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::*;

mod kv;
mod queues;
mod r2;

/// The most of a JSON body that has no limit of its own.
const MAX_JSON: usize = 8 << 20;
/// The most that a cell answers: a KV value, or 100 messages as base64.
const MAX_CELL_ANSWER: usize = 32 << 20;
const MIB: u64 = 1 << 20;

/// The answer to a request that has not succeeded.
struct Refusal {
    status: StatusCode,
    code: &'static str,
    state: State,
    error: String,
    /// The keys of a list that are written or deleted in spite of the error.
    done: Option<(&'static str, usize)>,
}

type Answer<T = HttpReply> = Result<T, Refusal>;

impl Refusal {
    fn new(
        status: StatusCode,
        code: &'static str,
        state: State,
        error: impl std::fmt::Display,
    ) -> Self {
        Self {
            status,
            code,
            state,
            error: error.to_string(),
            done: None,
        }
    }

    /// The request is wrong as it is, and nothing has run.
    fn invalid(code: &'static str, error: impl std::fmt::Display) -> Self {
        Self::new(StatusCode::BAD_REQUEST, code, State::NotRun, error)
    }

    fn missing(code: &'static str, error: impl std::fmt::Display) -> Self {
        Self::new(StatusCode::NOT_FOUND, code, State::NotRun, error)
    }

    fn too_large(code: &'static str, error: impl std::fmt::Display) -> Self {
        Self::new(StatusCode::PAYLOAD_TOO_LARGE, code, State::NotRun, error)
    }

    /// It passes, and nothing has run.
    fn later(code: &'static str, error: impl std::fmt::Display) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, code, State::NotRun, error)
    }

    fn unsure(error: impl std::fmt::Display) -> Self {
        let status = StatusCode::INTERNAL_SERVER_ERROR;
        Self::new(status, "internal", State::Unknown, error)
    }

    /// The call of a list failed after `count` of its keys were done.
    fn after(mut self, what: &'static str, count: usize) -> Self {
        if count > 0 {
            self.state = State::Unknown;
        }
        self.done = Some((what, count));
        self
    }

    /// A read has left nothing, whatever happened to it, so it can be sent again.
    fn of_a_read(self) -> Self {
        Self {
            state: State::NotRun,
            ..self
        }
    }

    /// Why a call to a cell brought no answer.
    fn of_call(error: anyhow::Error) -> Self {
        let text = format!("{error:#}");
        if error.chain().any(|cause| cause.is::<RoutedRequestError>()) {
            return Self::later("no_route", text);
        }
        if cell_overload_error(&error) {
            return Self::later("overloaded", text);
        }
        if error.is::<peer_tunnel::NothingSent>()
            || classify_remote_attempt(&error) != celld_logic::routing::Attempt::Ambiguous
        {
            return Self::later("owner_unreachable", text);
        }
        Self::unsure(text)
    }

    fn json(&self) -> Value {
        let mut body = json!({
            "error": self.error,
            "code": self.code,
            "state": match self.state {
                State::NotRun => "not_run",
                State::Failed => "failed",
                State::Unknown => "unknown",
            },
        });
        if let Some((what, count)) = self.done {
            body[what] = count.into();
        }
        body
    }

    fn reply(self) -> HttpReply {
        response(self.status, self.json().to_string())
    }
}

fn answer(body: Value) -> Answer {
    Ok(response(StatusCode::OK, body.to_string()))
}

/// Whether the path belongs here. The name of a cell has a `:`, so none is one of these.
pub(super) fn has(path: &str) -> bool {
    let service = path.split('/').next();
    matches!(service, Some("kv" | "queue" | "r2"))
}

pub(super) async fn handle(request: Request<Incoming>, app: AppHandle) -> HttpReply {
    // A stop waits for what has begun, as for a request of the application.
    let Some(admission) = app.admit_public() else {
        return Refusal::later("stopping", "this node stops").reply();
    };
    let reads = matches!(*request.method(), hyper::Method::GET | hyper::Method::HEAD);
    let request = request.map(|body| Upload(Some(body)));
    let mut cut = app.public_cut.clone();
    let answered = celld::asyncrt::select_biased! {
        "an answer that is there goes out";
        answered = route(request, &app) => answered,
        // The stop has no more time, and a connection that only breaks says less.
        Ok(_) = cut.wait_for(|cut| *cut) => {
            let status = StatusCode::SERVICE_UNAVAILABLE;
            let error = "this node stopped before the request had ended";
            Err(Refusal::new(status, "stopping", State::Unknown, error))
        }
    };
    let reply = answered.unwrap_or_else(|refusal| match reads {
        true => refusal.of_a_read().reply(),
        false => refusal.reply(),
    });
    held_by_body(reply, admission)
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

fn decoded(part: &str) -> Answer<String> {
    let decoded = percent_encoding::percent_decode_str(part).decode_utf8();
    decoded
        .map(|text| text.into_owned())
        .map_err(|_| Refusal::invalid("invalid_path", "the path is not UTF-8"))
}

async fn route(request: Request<Upload>, app: &AppHandle) -> Answer {
    let path = request.uri().path().to_owned();
    let mut parts = path.strip_prefix("/data/").unwrap_or("").splitn(3, '/');
    let mut part = || parts.next().unwrap_or("");
    let (service, name, action) = (part(), decoded(part())?, part());

    // Only what the application has in its configuration: a mistake in the name would
    // make a new and empty namespace, and the runtime has data of its own beside these.
    let runtime = app.runtime.as_ref();
    let runtime = runtime.ok_or_else(|| Refusal::later("no_runtime", "no cell runtime"))?;
    let generation = runtime.generation();
    let names = generation.service_names();
    let (names, what, code) = match service {
        "kv" => (&names.kv, "KV namespace", "no_such_namespace"),
        "queue" => (&names.queues, "queue", "no_such_queue"),
        _ => (&names.r2, "R2 bucket", "no_such_bucket"),
    };
    if !names.contains(&name) {
        let error = format!("no script of the deployment has the {what} {name:?}");
        return Err(Refusal::missing(code, error));
    }
    match service {
        "kv" => kv::handle(&name, action, request).await,
        "queue" => {
            let has_consumer = generation.consumed_queues().contains(&name);
            queues::handle(&name, has_consumer, action, request).await
        }
        _ => r2::handle(&name, action, request).await,
    }
}

/// The value of one parameter of the query.
fn parameter(query: &str, name: &str) -> Option<String> {
    let mut pairs = url::form_urlencoded::parse(query.as_bytes());
    let found = pairs.find(|(key, _)| key == name);
    found.map(|(_, value)| value.into_owned())
}

fn number<T: std::str::FromStr>(query: &str, name: &'static str) -> Answer<Option<T>> {
    let value = parameter(query, name).filter(|value| !value.is_empty());
    let parsed = value.map(|value| {
        let refused =
            || Refusal::invalid("invalid_number", format!("{name} is no number: {value:?}"));
        value.parse().map_err(|_| refused())
    });
    parsed.transpose()
}

fn no_action() -> Refusal {
    Refusal::missing("no_such_action", "no such action")
}

// ---- bodies ---------------------------------------------------------------

/// How much of a body is still read when the answer does not need it.
const MAX_UNREAD: usize = 64 << 20;

/// The body of a request. What nobody reads of it is thrown away after the answer: a
/// caller that still sends when the connection closes loses an answer that is on its way,
/// and with it the code of a refusal.
struct Upload(Option<Incoming>);

impl Upload {
    /// The next bytes. A caller that sends none for a while gives its room back.
    async fn next(&mut self) -> Answer<Option<Bytes>> {
        while let Some(body) = &mut self.0 {
            let frame = tokio::time::timeout(memory().wait, body.frame()).await;
            let frame = frame.map_err(|_| {
                let status = StatusCode::REQUEST_TIMEOUT;
                let error = "the body does not go on";
                Refusal::new(status, "body_stalled", State::NotRun, error)
            })?;
            match frame.transpose() {
                Err(error) => {
                    self.0 = None;
                    return Err(Refusal::invalid("broken_body", error));
                }
                Ok(None) => self.0 = None,
                Ok(Some(frame)) => {
                    if let Ok(bytes) = frame.into_data() {
                        return Ok(Some(bytes));
                    }
                }
            }
        }
        Ok(None)
    }

    fn length(&self) -> Option<u64> {
        self.0
            .as_ref()
            .map_or(Some(0), |body| body.size_hint().exact())
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        let rest = self.0.take().filter(|body| !body.is_end_stream());
        let Some(rest) = rest else { return };
        tokio::spawn(async move {
            let mut rest = Upload(Some(rest));
            let mut left = MAX_UNREAD;
            while let Ok(Some(bytes)) = rest.next().await {
                left = left.saturating_sub(bytes.len());
                if left == 0 {
                    break;
                }
            }
            rest.0 = None;
        });
    }
}

/// The body in one piece of memory, which is as large as the body where its length is known.
async fn whole(request: Request<Upload>, most: usize) -> Answer<Vec<u8>> {
    let too_large =
        || Refusal::too_large("too_large", format!("the body has more than {most} bytes"));
    let length = request.body().length().unwrap_or(0);
    if length > most as u64 {
        return Err(too_large());
    }
    let mut whole = Vec::with_capacity(length as usize);
    let mut body = request.into_body();
    while let Some(chunk) = body.next().await? {
        if whole.len() + chunk.len() > most {
            return Err(too_large());
        }
        whole.extend_from_slice(&chunk);
    }
    Ok(whole)
}

/// The JSON of a small body. No body at all is the default.
async fn json_body<T: serde::de::DeserializeOwned + Default>(
    request: Request<Upload>,
) -> Answer<T> {
    let body = whole(request, MAX_JSON).await?;
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    serde_json::from_slice(&body).map_err(|error| Refusal::invalid("invalid_json", error))
}

// ---- memory ---------------------------------------------------------------

struct Memory {
    /// One permit for each MiB.
    free: Arc<Semaphore>,
    all: u32,
    wait: Duration,
}

static MEMORY: OnceLock<Memory> = OnceLock::new();

pub(super) fn install() -> anyhow::Result<()> {
    let all = celld::env_vars::positive_or("CELLD_DATA_SERVICES_MEMORY_MB", 64_u32)?;
    let wait = celld::env_vars::positive_or("CELLD_DATA_SERVICES_WAIT_MS", 30_000_u64)?;
    let memory = Memory {
        free: Arc::new(Semaphore::new(all as usize)),
        all,
        wait: Duration::from_millis(wait),
    };
    anyhow::ensure!(MEMORY.set(memory).is_ok(), "the services are already open");
    Ok(())
}

fn memory() -> &'static Memory {
    MEMORY.get().expect("installed with the token")
}

/// Room for a large body, until the answer is dropped. The calls wait for each other, so
/// that all of them together stay small beside the memory of the application. A request
/// waits for room only while it has none, or two could wait for each other. A small one
/// is not counted.
async fn room(bytes: u64) -> Answer<Option<OwnedSemaphorePermit>> {
    if bytes < MIB {
        return Ok(None);
    }
    let memory = memory();
    let permits = bytes.div_ceil(MIB).min(u64::from(memory.all)) as u32;
    let permit = memory.free.clone().acquire_many_owned(permits);
    match tokio::time::timeout(memory.wait, permit).await {
        Ok(permit) => Ok(Some(permit.expect("the semaphore stays open"))),
        Err(_) => Err(Refusal::later(
            "busy",
            "other large requests take the memory that this node has for them",
        )),
    }
}

/// Bytes on their way out, with the room that they take.
struct Roomy(Vec<u8>, #[allow(dead_code)] Option<OwnedSemaphorePermit>);

impl AsRef<[u8]> for Roomy {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

// ---- calls to a cell ------------------------------------------------------

/// Send a request to the cell of a service. `path` is the one that its `fetch` sees.
async fn call(cell: &str, name: Option<&str>, path: &str, body: Vec<u8>) -> Answer {
    let (reply, receive) = oneshot::channel();
    let (cancel_tx, cancel) = oneshot::channel();
    let accepted = celld::js::submit_do_call(DoCallReq {
        request_id: Some(celld::js::next_request_id()),
        cancel: Some(cancel),
        deliver_abort_to_handler: false,
        scope: cell.to_owned(),
        name: name.map(str::to_owned),
        url: format!("http://cell{path}"),
        method: "POST".to_owned(),
        body: celld::js::RequestBody::Bytes(body.into()),
        body_guard: celld::js::RequestBodyGuard::of(&celld::js::RequestBody::Bytes(Bytes::new())),
        headers: Vec::new(),
        reply,
        order: None,
        parent: None,
    });
    if !accepted {
        return Err(Refusal::later("stopping", "this node takes no more calls"));
    }
    // A caller that goes away cancels the call.
    let _hangup = HangUp(Some(cancel_tx));
    match receive.await {
        Ok(Ok(answer)) => Ok(runtime_response(answer, false)),
        Ok(Err(error)) => Err(Refusal::of_call(error)),
        Err(_) => Err(Refusal::unsure("the node dropped the call")),
    }
}

async fn bytes_of(reply: HttpReply) -> Answer<Bytes> {
    let body = Limited::new(reply.into_body(), MAX_CELL_ANSWER)
        .collect()
        .await;
    body.map(|body| body.to_bytes())
        .map_err(|error| Refusal::unsure(format!("the answer of the cell broke off: {error}")))
}

/// What a cell says about a call that it refused.
async fn cell_error(reply: HttpReply) -> String {
    let body = bytes_of(reply).await.unwrap_or_default();
    let json = serde_json::from_slice::<Value>(&body).unwrap_or_default();
    match json["error"].as_str() {
        Some(error) => error.to_owned(),
        None => String::from_utf8_lossy(&body).into_owned(),
    }
}

/// Run one operation of the protocol that `celld kv` and `celld queue` use too.
async fn operate(cell: &str, name: Option<&str>, body: Value) -> Answer<Value> {
    let reply = call(cell, name, "/", body.to_string().into_bytes()).await?;
    if reply.status() != StatusCode::OK {
        return Err(Refusal::unsure(cell_error(reply).await));
    }
    let mut body: Value =
        serde_json::from_slice(&bytes_of(reply).await?).map_err(Refusal::unsure)?;
    Ok(body["result"].take())
}
