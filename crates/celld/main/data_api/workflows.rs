// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/data/workflows/<script>/<workflow>/instances…`: the runs of a Workflow for a control
//! plane. The paths under it, the fields and the limits are those of Cloudflare's REST API.
//!
//! Each request is a call to one object: to the list of the Workflow, or to the run. Both
//! say with a code what they refuse (`__wfOutside` in the harness).

use serde_json::{json, Value};

use super::*;

/// As many runs as `createBatch()` and `deleteBatch()` take.
const MAX_BATCH: usize = 100;
/// The parameters of a run have at most 1 MiB, and JSON can take six bytes for one.
const MAX_BODY_BYTES: usize = 8 << 20;
/// The default and the most of `per_page`.
const PAGE: (u64, u64) = (50, 100);
/// Cloudflare gives all steps at once, up to 25,000 of them.
const PAGE_OF_STEPS: (u64, u64) = (100, 1_000);
/// Batches go in parallel, but not all at once: each run can start an object.
const AT_ONCE: usize = 8;
const STATUSES: [&str; 9] = [
    "queued",
    "running",
    "waiting",
    "waitingForPause",
    "paused",
    "complete",
    "errored",
    "terminated",
    // celld has no rollback, so no run has this.
    "rollingBack",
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
            code: "body",
            error: error.to_string(),
            run: Value::Null,
        }
    }

    fn not_found() -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "instance.not_found",
            ..Self::invalid("instance does not exist")
        }
    }

    fn invalid_id(id: &str) -> Self {
        Self {
            code: "instance.invalid_id",
            ..Self::invalid(format!(
                "invalid instance id {id:?}: use letters, digits, \"-\" and \"_\" \
                 (not starting with \"-\"), at most 100 characters"
            ))
        }
    }

    /// What an object has refused, in its own words.
    fn of(answer: &Value) -> Self {
        const CONFLICTS: [&str; 5] = [
            "instance.already_exists",
            "instance.cannot_restart",
            "instance.cannot_resume",
            "instance.cannot_send_event",
            "instance.cannot_terminate",
        ];
        let code = answer["code"].as_str().unwrap_or_default();
        if code == "instance.not_found" {
            return Self::not_found();
        }
        let conflict = CONFLICTS.into_iter().find(|conflict| *conflict == code);
        let (status, code) = match conflict {
            Some(code) => (StatusCode::CONFLICT, code),
            None => (StatusCode::BAD_REQUEST, "body"),
        };
        Self {
            status,
            code,
            run: answer["status"].clone(),
            ..Self::invalid(answer["error"].as_str().unwrap_or_default())
        }
    }

    /// A node for data only has the instances and runs no call into them.
    fn no_application() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "no_application",
            ..Self::invalid(celld::runtime::NO_APPLICATION)
        }
    }

    /// A call that got no answer. One that only reads has changed nothing.
    fn unanswered(error: &anyhow::Error, reads: bool) -> Self {
        // The owner can be another node than this one, and then this comes as text.
        if format!("{error:#}").contains(celld::runtime::NO_APPLICATION) {
            return Self::no_application();
        }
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

    /// The same for one run of a batch, as Cloudflare has it.
    fn of_batch(&self, id: &str) -> Value {
        json!({
            "id": id,
            "code": self.code,
            "message": self.error,
            "state": self.state.name(),
        })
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
    let [script, name, "instances", rest @ ..] = &parts[..] else {
        return Err(Refusal {
            status: StatusCode::NOT_FOUND,
            ..Refusal::invalid("the path is /data/workflows/<script>/<workflow>/instances")
        });
    };
    let generation = app.runtime.as_ref().map(|runtime| runtime.generation());
    let known = generation.as_ref().is_some_and(|generation| {
        let workflow = (script.to_string(), name.to_string());
        generation.service_names().workflows.contains(&workflow)
    });
    if !known {
        return Err(Refusal {
            status: StatusCode::NOT_FOUND,
            code: "workflow.not_found",
            ..Refusal::invalid(format!("the deployment has no workflow {name} in {script}"))
        });
    }
    // Before an object is opened for nothing.
    if generation.is_some_and(|generation| generation.is_data_only()) {
        return Err(Refusal::no_application());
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
            let options = page_options(&query, PAGE_OF_STEPS, |name, value| match name {
                "cursor" => value.parse::<u64>().ok().map(Value::from),
                "order" => ["asc", "desc"].contains(&value).then(|| value.into()),
                _ => None,
            })?;
            runs.run(id, "steps", options, reads).await
        }
        ("POST", []) => runs.create(body(request).await?).await,
        ("POST", ["batch"]) => runs.create_batch(body(request).await?).await,
        ("POST", ["batch", "delete"]) => runs.delete_batch(body(request).await?).await,
        ("PATCH", [id, "status"]) => {
            let mut options = body(request).await?;
            let action = options["status"].take();
            let action = match action.as_str() {
                Some(action @ ("pause" | "resume" | "terminate" | "restart")) => action,
                _ => {
                    let known = "status is one of pause, resume, terminate, restart";
                    return Err(Refusal::invalid(known));
                }
            };
            let options = match (action, options["from"].take()) {
                ("restart", Value::Null) => json!({}),
                ("restart", from) => json!({ "from": from }),
                _ => options,
            };
            runs.run(id, action, options, reads).await
        }
        ("POST", [id, "events", kind]) => {
            let event = json!({"type": kind, "payload": body(request).await?});
            runs.run(id, "event", event, reads).await
        }
        ("DELETE", [id]) => runs.delete(id).await,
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

/// `per_page=`, and what else `option` knows, which gives nothing for a wrong value.
fn page_options(
    query: &str,
    (default, most): (u64, u64),
    option: impl Fn(&str, &str) -> Option<Value>,
) -> Result<Value, Refusal> {
    let mut options = json!({"per_page": default});
    for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
        let known = match &*name {
            "per_page" => value
                .parse::<u64>()
                .ok()
                .filter(|limit| (1..=most).contains(limit))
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
        // The list reads the times.
        "date_start" | "date_end" => Some(value.into()),
        "direction" => ["asc", "desc"].contains(&value).then(|| value.into()),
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

/// As `crypto.randomUUID()`.
fn random_id() -> String {
    let mut bytes = [0; 16];
    rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut bytes);
    bytes[6] = bytes[6] & 0x0f | 0x40;
    bytes[8] = bytes[8] & 0x3f | 0x80;
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    let part = |from, to| &hex[from..to];
    let parts = [
        part(0, 8),
        part(8, 12),
        part(12, 16),
        part(16, 20),
        part(20, 32),
    ];
    parts.join("-")
}

/// A run to create, `{"instance_id", "params", "instance_retention", "location_hint"}`, as
/// the options of `create()`.
fn checked_run(run: Value, workflow: &str) -> Result<(String, Value), Refusal> {
    let run = match run {
        Value::Null => Default::default(),
        Value::Object(run) => run,
        _ => return Err(Refusal::invalid("an instance is an object")),
    };
    let mut id = None;
    let mut options = json!({"workflowName": workflow});
    for (field, value) in run {
        match field.as_str() {
            "instance_id" => match value {
                Value::String(own) if valid_id(&own) => id = Some(own),
                Value::String(own) => return Err(Refusal::invalid_id(&own)),
                _ => return Err(Refusal::invalid("instance_id is no text")),
            },
            // null is the same as nothing.
            "params" if value.is_null() => {}
            "params" => options["params"] = value,
            "location_hint" => options["locationHint"] = value,
            "instance_retention" => {
                let Value::Object(fields) = value else {
                    return Err(Refusal::invalid("instance_retention is no object"));
                };
                options["retention"] = json!({});
                for (field, value) in fields {
                    let own = match field.as_str() {
                        "success_retention" => "successRetention",
                        "error_retention" => "errorRetention",
                        _ => {
                            let error = format!("instance_retention has no field {field:?}");
                            return Err(Refusal::invalid(error));
                        }
                    };
                    options["retention"][own] = value;
                }
            }
            _ => return Err(Refusal::invalid(format!("unknown field {field:?}"))),
        }
    }
    let id = id.unwrap_or_else(random_id);
    options["id"] = id.clone().into();
    Ok((id, options))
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
        if !["create", "check"].contains(&action) {
            match exists(self.api, self.app, &scope).await {
                Ok(true) => {}
                Ok(false) => return Err(Refusal::not_found()),
                Err(error) => return Err(Refusal::unanswered(&error, true)),
            }
        }
        let (reply, receive) = oneshot::channel();
        let call = RpcCallReq {
            console_id: None,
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
        match answer.get("code").is_some() {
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
            return Err(Refusal::not_found());
        }
        self.call(Some(id), action, options, reads).await
    }

    async fn page(&self, query: &str) -> Result<Value, Refusal> {
        let options = page_options(query, PAGE, list_option)?;
        let mut page = match self.call(None, "page", options, true).await {
            // Nothing has run yet.
            Err(refusal) if refusal.code == "instance.not_found" => {
                json!({"instances": [], "cursor": null, "complete_since": null})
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
        let now = chrono::DateTime::from_timestamp_millis(celld::asyncrt::wall_ms());
        let now = now.map(|now| now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        Ok(json!({"instanceId": id, "timestamp": now}))
    }

    /// `{"instances": [ids]}`. An id that comes twice counts twice, and has two answers.
    async fn delete_batch(&self, mut body: Value) -> Result<Value, Refusal> {
        let ids: Option<Vec<String>> = serde_json::from_value(body["instances"].take()).ok();
        let ids = ids.filter(|ids| (1..=MAX_BATCH).contains(&ids.len()));
        let ids = ids.ok_or_else(|| {
            Refusal::invalid(format!(
                "the body is {{\"instances\": [1 to {MAX_BATCH} ids]}}"
            ))
        })?;
        if let Some(wrong) = ids.iter().find(|id| !valid_id(id)) {
            return Err(Refusal::invalid_id(wrong));
        }
        let unique: std::collections::BTreeSet<String> = ids.iter().cloned().collect();
        let results = futures_util::stream::iter(unique)
            .map(|id| async move { (self.delete(&id).await, id) })
            .buffer_unordered(AT_ONCE)
            .map(|(result, id)| (id, result.err()));
        let results: std::collections::HashMap<String, Option<Refusal>> = results.collect().await;
        let (mut deleted, mut errors) = (Vec::new(), Vec::new());
        for id in &ids {
            match &results[id] {
                None => deleted.push(json!({ "id": id })),
                Some(refusal) => errors.push(refusal.of_batch(id)),
            }
        }
        Ok(json!({"deleted": deleted, "errors": errors}))
    }

    async fn create(&self, body: Value) -> Result<Value, Refusal> {
        let (id, options) = checked_run(body, self.name)?;
        self.call(Some(&id), "create", options, false).await
    }

    /// What was created and what was not, as `createBatch({instances})` says it.
    async fn create_batch(&self, body: Value) -> Result<Value, Refusal> {
        let runs = match body {
            Value::Array(runs) if (1..=MAX_BATCH).contains(&runs.len()) => runs,
            _ => {
                let error = format!("the body is an array of 1 to {MAX_BATCH} instances");
                return Err(Refusal::invalid(error));
            }
        };
        // Nothing is created when the options of one are wrong.
        let runs = runs.into_iter().map(|run| checked_run(run, self.name));
        let runs: Vec<(String, Value)> = runs.collect::<Result<_, _>>()?;
        let more = |run: &&(String, Value)| {
            run.1.get("retention").is_some() || run.1.get("locationHint").is_some()
        };
        let mut check: Vec<Value> = runs.iter().filter(more).map(|run| run.1.clone()).collect();
        if !check.is_empty() {
            for options in &mut check {
                options["params"] = Value::Null;
            }
            self.call(None, "check", check.into(), true).await?;
        }
        let mut seen = std::collections::BTreeSet::new();
        let runs = runs.into_iter().map(|(id, options)| {
            let first = seen.insert(id.clone());
            (id, first.then_some(options))
        });
        let runs: Vec<_> = runs.collect();
        let mut results = futures_util::stream::iter(runs)
            .map(|(id, options)| async move {
                let result = match options {
                    Some(options) => self.call(Some(&id), "create", options, false).await,
                    None => Err(Refusal {
                        code: "instance.duplicate_in_batch",
                        ..Refusal::invalid("an earlier entry of the batch has this id")
                    }),
                };
                (id, result)
            })
            .buffered(AT_ONCE)
            .enumerate();
        let (mut created, mut errors) = (Vec::new(), Vec::new());
        while let Some((index, (id, result))) = results.next().await {
            match result {
                Ok(run) => created.push(run),
                Err(refusal) => {
                    let mut error = refusal.of_batch(&id);
                    error["index"] = index.into();
                    errors.push(error);
                }
            }
        }
        Ok(json!({"created": created, "errors": errors}))
    }
}
