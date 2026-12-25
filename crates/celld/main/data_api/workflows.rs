// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/data/workflows/<script>/<workflow>/runs…`: the runs of a Workflow for a control plane.
//!
//! Each request is a call to one object: to the list of the Workflow, or to the run. Both
//! say with a code what they refuse (`__wfOutside` in the harness).

use serde_json::{json, Value};

use super::*;

/// As many runs as `createBatch()` and `deleteBatch()` take.
const MAX_BATCH: usize = 100;
/// The parameters of a run have at most 1 MiB, and JSON can take six bytes for one.
const MAX_BODY_BYTES: usize = 8 << 20;
const DEFAULT_PAGE: u64 = 100;
const MAX_PAGE: u64 = 1_000;
/// Batches go in parallel, but not all at once: each run can start an object.
const AT_ONCE: usize = 8;
const STATUSES: [&str; 8] = [
    "queued",
    "running",
    "waiting",
    "waitingForPause",
    "paused",
    "complete",
    "errored",
    "terminated",
];

/// Why a request ends without what it asked for.
struct Refusal {
    status: StatusCode,
    state: State,
    code: &'static str,
    error: String,
    /// The status of the run, when that is why.
    run: Value,
}

impl Refusal {
    fn invalid(error: impl std::fmt::Display) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            state: State::NotRun,
            code: "invalid",
            error: error.to_string(),
            run: Value::Null,
        }
    }

    fn no_such_run() -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "no_such_run",
            ..Self::invalid("there is no such run")
        }
    }

    /// What an object has refused, in its own words.
    fn of(answer: &Value) -> Self {
        let (status, code) = match answer["code"].as_str() {
            Some("no_such_run") => return Self::no_such_run(),
            Some("wrong_state") => (StatusCode::CONFLICT, "wrong_state"),
            Some("exists") => (StatusCode::CONFLICT, "exists"),
            _ => (StatusCode::BAD_REQUEST, "invalid"),
        };
        Self {
            status,
            code,
            run: answer["status"].clone(),
            ..Self::invalid(answer["error"].as_str().unwrap_or_default())
        }
    }

    /// A call that got no answer. One that only reads has changed nothing.
    fn unanswered(error: &anyhow::Error, reads: bool) -> Self {
        let not_sent = cell_overload_error(error)
            || error.chain().any(|cause| cause.is::<RoutedRequestError>())
            || error.is::<peer_tunnel::NothingSent>()
            || classify_remote_attempt(error) != celld_logic::routing::Attempt::Ambiguous;
        Self {
            status: StatusCode::BAD_GATEWAY,
            state: match reads || not_sent {
                true => State::NotRun,
                false => State::Unknown,
            },
            code: "no_answer",
            ..Self::invalid(format!("{error:#}"))
        }
    }

    fn body(&self) -> Value {
        let mut body = json!({
            "error": self.error,
            "code": self.code,
            "state": self.state.name(),
        });
        if !self.run.is_null() {
            body["status"] = self.run.clone();
        }
        body
    }
}

/// `path` is what follows `/data/workflows/`.
pub(super) async fn handle(
    api: &Api,
    request: Request<Incoming>,
    app: AppHandle,
    path: String,
) -> HttpReply {
    // A stop waits for what has begun, as for a request of the application.
    let Some(_admission) = app.admit_public() else {
        let refusal = Refusal {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "stopping",
            ..Refusal::invalid("this node stops")
        };
        return response(refusal.status, refusal.body().to_string());
    };
    let reads = request.method() == hyper::Method::GET;
    let mut cut = app.public_cut.clone();
    let answered = celld::asyncrt::select_biased! {
        "an answer that is there goes out";
        answered = answer(api, request, &app, &path) => answered,
        // The stop has no more time, and a connection that only breaks says less.
        Ok(_) = cut.wait_for(|cut| *cut) => Err(Refusal {
            status: StatusCode::SERVICE_UNAVAILABLE,
            state: if reads { State::NotRun } else { State::Unknown },
            code: "stopping",
            ..Refusal::invalid("this node stopped before the request had ended")
        }),
    };
    match answered {
        // The object has written a large answer already.
        Ok(Value::String(json)) => response(StatusCode::OK, json),
        Ok(body) => response(StatusCode::OK, body.to_string()),
        Err(refusal) => response(refusal.status, refusal.body().to_string()),
    }
}

async fn answer(
    api: &Api,
    request: Request<Incoming>,
    app: &AppHandle,
    path: &str,
) -> Result<Value, Refusal> {
    let parts: Vec<&str> = path.split('/').collect();
    let [script, name, "runs", rest @ ..] = parts[..] else {
        return Err(Refusal {
            status: StatusCode::NOT_FOUND,
            ..Refusal::invalid("the path is /data/workflows/<script>/<workflow>/runs")
        });
    };
    let generation = app.runtime.as_ref().map(|runtime| runtime.generation());
    let known = generation.is_some_and(|generation| {
        let workflows = generation.workflows(script);
        workflows.iter().any(|workflow| workflow == name)
    });
    if !known {
        return Err(Refusal {
            status: StatusCode::NOT_FOUND,
            code: "no_such_workflow",
            ..Refusal::invalid(format!("the deployment has no workflow {name} in {script}"))
        });
    }
    let runs = Runs {
        api,
        app,
        script,
        name,
    };
    let query = request.uri().query().unwrap_or_default().to_owned();
    let reads = request.method() == hyper::Method::GET;
    match (request.method().as_str(), rest) {
        ("GET", []) => runs.page(&query).await,
        ("GET", [id]) => runs.run(id, "status", Value::Null, reads).await,
        ("GET", [id, "steps"]) => {
            let options = page_options(&query, |name, value| match name {
                "cursor" => value.parse::<u64>().ok().map(Value::from),
                _ => None,
            })?;
            runs.run(id, "steps", options, reads).await
        }
        ("DELETE", [id]) => runs.delete(id).await,
        ("POST", []) => runs.create(body(request).await?).await,
        // An id can be "delete" too, but no action is a POST to a run alone.
        ("POST", ["delete"]) => runs.delete_all(body(request).await?).await,
        ("POST", [id, action @ ("pause" | "resume" | "terminate")]) => {
            runs.run(id, action, Value::Null, reads).await
        }
        ("POST", [id, action @ ("restart" | "event")]) => {
            let options = body(request).await?;
            // The harness reads nothing from a restart without options.
            let options = Some(options).filter(|options| !options.is_null());
            let options = options.unwrap_or_else(|| json!({}));
            runs.run(id, action, options, reads).await
        }
        _ => Err(Refusal {
            status: StatusCode::METHOD_NOT_ALLOWED,
            ..Refusal::invalid("no such action")
        }),
    }
}

/// The JSON of a body, or null for none.
async fn body(request: Request<Incoming>) -> Result<Value, Refusal> {
    let bytes = collect_limited_body(request.into_body(), MAX_BODY_BYTES)
        .await
        .map_err(|error| match error {
            BodyReadError::TooLarge => Refusal {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                ..Refusal::invalid(format!("the body is over {MAX_BODY_BYTES} bytes"))
            },
            BodyReadError::Invalid(error) => Refusal::invalid(format!("read the body: {error}")),
        })?;
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(Value::Null);
    }
    serde_json::from_slice(&bytes)
        .map_err(|error| Refusal::invalid(format!("the body is not JSON: {error}")))
}

/// `limit=`, and what else `option` knows, which gives nothing for a wrong value.
fn page_options(
    query: &str,
    option: impl Fn(&str, &str) -> Option<Value>,
) -> Result<Value, Refusal> {
    let mut options = json!({"limit": DEFAULT_PAGE});
    for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
        let known = match &*name {
            "limit" => value
                .parse::<u64>()
                .ok()
                .filter(|limit| (1..=MAX_PAGE).contains(limit))
                .map(Value::from),
            name => option(name, &value),
        };
        let wrong = || Refusal::invalid(format!("wrong option {name}={value}"));
        options[&*name] = known.ok_or_else(wrong)?;
    }
    Ok(options)
}

fn list_option(name: &str, value: &str) -> Option<Value> {
    match name {
        "status" => STATUSES.contains(&value).then(|| value.into()),
        "from" | "to" => value.parse::<u64>().ok().map(Value::from),
        // `<created_ms>.<id>` of the last run of the page before.
        "cursor" => {
            let (created, id) = value.split_once('.')?;
            valid_id(id).then_some(json!([created.parse::<u64>().ok()?, id]))
        }
        _ => None,
    }
}

/// As `__WF_NAME_RE` in the harness, with its limit.
fn valid_id(id: &str) -> bool {
    let known = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-';
    (1..=100).contains(&id.len()) && !id.starts_with('-') && id.bytes().all(known)
}

fn random_id() -> String {
    let mut bytes = [0; 16];
    rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut bytes);
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A deleted run resets its object, and that is the error of the call then. It is no answer
/// while nobody knows whether the commit is kept. From another node both come as text.
fn has_deleted(error: &anyhow::Error) -> bool {
    let text = format!("{error:#}");
    text.contains("WORKFLOW_INSTANCE_DELETED") && !text.contains("durability unproven")
}

struct Runs<'a> {
    api: &'a Api,
    app: &'a AppHandle,
    script: &'a str,
    name: &'a str,
}

impl Runs<'_> {
    /// Call the list, or with an `id` that run.
    async fn call(
        &self,
        id: Option<&str>,
        action: &str,
        options: Value,
        reads: bool,
    ) -> Result<Value, Refusal> {
        let (scope, name) = celld::engine_api::workflow_cell(self.script, self.name, id);
        // A call would create the object, so a wrong id would leave one behind.
        if action != "create" {
            match exists(self.api, self.app, &scope).await {
                Ok(true) => {}
                Ok(false) => return Err(Refusal::no_such_run()),
                Err(error) => return Err(Refusal::unanswered(&error, true)),
            }
        }
        let (reply, receive) = oneshot::channel();
        let call = RpcCallReq {
            scope,
            name: Some(name),
            method: "__wfOutside".to_owned(),
            args: celld::js::RpcData::Json(json!([action, options]).to_string()),
            reply,
        };
        dispatch_rpc_call(self.app.clone(), call).await;
        let answer = receive.await.context("the call was given up");
        let answer = match answer.and_then(|answer| answer) {
            Ok(celld::js::RpcData::Json(json)) => serde_json::from_str::<Value>(&json)
                .map_err(|error| Refusal::unanswered(&error.into(), reads))?,
            Ok(celld::js::RpcData::V8(_)) => {
                let error = anyhow::anyhow!("the answer is not JSON");
                return Err(Refusal::unanswered(&error, reads));
            }
            Err(error) if action == "delete" && has_deleted(&error) => return Ok(Value::Null),
            Err(error) => return Err(Refusal::unanswered(&error, reads)),
        };
        // The answer to `create` has a code for an id that is taken, which is no refusal.
        match answer.get("error").is_some() && answer.get("code").is_some() {
            true => Err(Refusal::of(&answer)),
            false => Ok(answer),
        }
    }

    async fn run(
        &self,
        id: &str,
        action: &str,
        options: Value,
        reads: bool,
    ) -> Result<Value, Refusal> {
        if !valid_id(id) {
            return Err(Refusal::no_such_run());
        }
        self.call(Some(id), action, options, reads).await
    }

    async fn page(&self, query: &str) -> Result<Value, Refusal> {
        let options = page_options(query, list_option)?;
        let mut page = match self.call(None, "page", options, true).await {
            // Nothing has run yet.
            Err(refusal) if refusal.code == "no_such_run" => {
                json!({"runs": [], "cursor": null, "complete_since_ms": null})
            }
            page => page?,
        };
        if let Some([created, id]) = page["cursor"].as_array().map(Vec::as_slice) {
            let cursor = format!("{created}.{}", id.as_str().unwrap_or_default());
            page["cursor"] = cursor.into();
        }
        Ok(page)
    }

    async fn delete(&self, id: &str) -> Result<Value, Refusal> {
        self.run(id, "delete", Value::Null, false).await?;
        // The run is gone, whatever comes of this: its object also tells the list by itself.
        let _ = self.call(Some(id), "told", Value::Null, true).await;
        Ok(json!({"deleted": [id], "errors": []}))
    }

    async fn delete_all(&self, body: Value) -> Result<Value, Refusal> {
        let ids: Option<Vec<String>> = serde_json::from_value(body["ids"].clone()).ok();
        let ids = ids.filter(|ids| (1..=MAX_BATCH).contains(&ids.len()));
        let ids = ids.ok_or_else(|| {
            Refusal::invalid(format!("the body is {{\"ids\": [1 to {MAX_BATCH} ids]}}"))
        })?;
        let ids: std::collections::BTreeSet<String> = ids.into_iter().collect();
        let (mut deleted, mut errors) = (Vec::new(), Vec::new());
        let mut results = futures_util::stream::iter(ids)
            .map(|id| async move { (self.delete(&id).await, id) })
            .buffered(AT_ONCE);
        while let Some((result, id)) = results.next().await {
            match result {
                Ok(_) => deleted.push(id),
                Err(refusal) => {
                    let mut error = refusal.body();
                    error["id"] = id.into();
                    errors.push(error);
                }
            }
        }
        Ok(json!({"deleted": deleted, "errors": errors}))
    }

    async fn create(&self, body: Value) -> Result<Value, Refusal> {
        let wrong = |what| {
            let shape = "[{\"id\": \"<id>\", \"params\": …}, …]";
            Refusal::invalid(format!(
                "the body is {shape} with 1 to {MAX_BATCH} runs: {what}"
            ))
        };
        let Value::Array(runs) = body else {
            return Err(wrong("it is no array".to_owned()));
        };
        if !(1..=MAX_BATCH).contains(&runs.len()) {
            return Err(wrong(format!("it has {}", runs.len())));
        }
        // Nothing is created when one of them cannot be.
        let mut checked = Vec::with_capacity(runs.len());
        for mut run in runs {
            let Some(fields) = run.as_object_mut() else {
                return Err(wrong("a run is no object".to_owned()));
            };
            if let Some(field) = (fields.keys()).find(|key| !["id", "params"].contains(&&***key)) {
                return Err(wrong(format!("unknown field {field:?}")));
            }
            let id = match fields.get("id") {
                None => random_id(),
                Some(Value::String(id)) if valid_id(id) => id.clone(),
                Some(id) => return Err(wrong(format!("wrong id {id}"))),
            };
            fields.insert("id".to_owned(), id.clone().into());
            fields.insert("workflowName".to_owned(), self.name.into());
            checked.push((id, run));
        }
        let results = futures_util::stream::iter(checked).map(|(id, run)| async move {
            match self.call(Some(&id), "create", run, false).await {
                Ok(created) => created,
                Err(refusal) => {
                    let mut error = refusal.body();
                    error["id"] = id.into();
                    error["created"] = false.into();
                    error
                }
            }
        });
        let runs: Vec<Value> = results.buffered(AT_ONCE).collect().await;
        Ok(json!({"runs": runs}))
    }
}
