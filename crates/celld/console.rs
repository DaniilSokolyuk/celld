// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Worker console records share the node's non-blocking log queue, without
//! putting a tracing prefix in front of JSON consumed by container log agents.

use crate::telemetry::Severity;
use serde::Serialize;
use serde_json::value::RawValue;
use std::collections::BTreeMap;
use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};
use tracing_appender::non_blocking::NonBlocking;

static JSON_WRITER: OnceLock<NonBlocking> = OnceLock::new();
const MAX_LINE_BYTES: usize = 64 * 1024;
// Even if every byte expands to a six-byte JSON escape, a truncated message
// and script name together leave space for the envelope and newline.
const PREVIEW_BYTES: usize = 8 * 1024;
const SCRIPT_PREVIEW_BYTES: usize = 1024;
/// What of the name of an event and of the class of an object a record holds.
const NAME_PREVIEW_BYTES: usize = 256;
/// A longer id of a request is none.
const MAX_REQUEST_ID_BYTES: usize = 128;
const _: () = assert!(
    6 * (PREVIEW_BYTES + SCRIPT_PREVIEW_BYTES + 2 * NAME_PREVIEW_BYTES + MAX_REQUEST_ID_BYTES)
        + 512
        <= MAX_LINE_BYTES
);

/// The id that a proxy gave the public request behind an event.
pub type RequestId = Arc<str>;

/// The public header with the id, in lower case. Unset without JSON records: only they
/// carry it, so nothing is spent on it then.
static REQUEST_ID_HEADER: OnceLock<String> = OnceLock::new();

/// Carries the id on a fetch between isolates and nodes. The ops that call another isolate
/// set it, empty when they have no id, and the event that begins there takes it out, so an
/// application neither sees nor sets it.
pub const INNER_REQUEST_ID_HEADER: &str = "x-cells-console-request-id";

pub fn enable_json(writer: NonBlocking, request_id_header: Option<String>) {
    JSON_WRITER.set(writer).expect("console initialized twice");
    if let Some(name) = request_id_header {
        let _ = REQUEST_ID_HEADER.set(name.to_ascii_lowercase());
    }
}

pub(crate) fn writes_json() -> bool {
    JSON_WRITER.get().is_some()
}

pub(crate) fn has_request_ids() -> bool {
    REQUEST_ID_HEADER.get().is_some()
}

/// `value` as an id, if a header can carry it and it is not too long.
pub fn request_id(value: &str) -> Option<RequestId> {
    let fits = (1..=MAX_REQUEST_ID_BYTES).contains(&value.len());
    (fits && value.bytes().all(|byte| byte.is_ascii_graphic())).then(|| value.into())
}

/// Take the id out of the headers of a fetch that begins: the one of the calling event, or
/// for a request from outside the one that its proxy gave it.
pub(crate) fn take_request_id(headers: &mut Vec<(String, String)>) -> Option<RequestId> {
    let public = REQUEST_ID_HEADER.get()?;
    let inner = headers
        .iter()
        .position(|(name, _)| name == INNER_REQUEST_ID_HEADER);
    if let Some(inner) = inner {
        return request_id(&headers.remove(inner).1);
    }
    let (_, value) = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(public))?;
    request_id(value)
}

/// Give the id of the calling event to a fetch that goes to another isolate.
pub(crate) fn pass_request_id(headers: &mut Vec<(String, String)>, id: Option<RequestId>) {
    if has_request_ids() {
        headers.retain(|(name, _)| !name.eq_ignore_ascii_case(INNER_REQUEST_ID_HEADER));
        let id = id.map_or_else(String::new, |id| id.to_string());
        headers.push((INNER_REQUEST_ID_HEADER.to_string(), id));
    }
}

/// The event that a console call or an uncaught error belongs to.
pub(crate) struct Event {
    kind: &'static str,
    /// The method of an RPC, the queue of a batch, or what happened to a WebSocket.
    name: Option<String>,
    /// The class of the Durable Object.
    class: Option<String>,
    request_id: Option<RequestId>,
    /// The cron expression that runs now. The alarm of one internal object runs them all.
    cron: Mutex<Option<String>>,
    /// What the handler threw, with its stack, and whether that came from another event.
    thrown: Mutex<Option<(String, bool)>>,
}

impl Event {
    pub(crate) fn new(
        kind: &'static str,
        name: Option<String>,
        request_id: Option<RequestId>,
    ) -> Self {
        Self {
            kind,
            name,
            class: None,
            request_id,
            cron: Mutex::new(None),
            thrown: Mutex::new(None),
        }
    }

    /// The same event of the Durable Object `scope`.
    pub(crate) fn of_object(mut self, scope: &str) -> Self {
        let class = scope.split_once(':').map_or(scope, |(class, _)| class);
        self.class = Some(class.to_string());
        self
    }

    pub(crate) fn request_id(&self) -> Option<RequestId> {
        self.request_id.clone()
    }

    pub(crate) fn runs_cron(&self, cron: String) {
        *self.cron.lock().unwrap() = Some(cron);
    }

    pub(crate) fn threw(&self, text: String, remote: bool) {
        *self.thrown.lock().unwrap() = Some((text, remote));
    }

    pub(crate) fn take_thrown(&self) -> Option<(String, bool)> {
        self.thrown.lock().unwrap().take()
    }

    /// Whether code of celld handles it. What it throws goes to its caller, which is the
    /// application and can catch it.
    pub(crate) fn is_internal(&self) -> bool {
        let class = self.class.as_deref();
        class.is_some_and(crate::deploy::is_reserved_class)
    }
}

/// [`Event`] in a record.
#[derive(Serialize)]
struct EventFields {
    #[serde(rename = "type")]
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    class: Option<String>,
    /// The error came from another event, to which this one had made a call.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    remote: bool,
}

impl EventFields {
    fn of(event: &Event, remote: bool) -> Self {
        let cut = |text: &str| text[..text.floor_char_boundary(NAME_PREVIEW_BYTES)].to_string();
        if let Some(cron) = event.cron.lock().unwrap().as_deref() {
            return Self {
                kind: "scheduled",
                name: Some(cut(cron)),
                class: None,
                remote,
            };
        }
        Self {
            kind: event.kind,
            name: event.name.as_deref().map(cut),
            class: event.class.as_deref().map(cut),
            remote,
        }
    }
}

pub(crate) fn log(worker: &str, method: &str, body: String, event: Option<&Event>) {
    write(worker, method, body, event, false);
}

/// An error that the application did not catch. `remote`: it came from another event.
pub(crate) fn uncaught(worker: &str, error: &str, event: &Event, remote: bool) {
    failure(worker, format!("Uncaught {error}"), event, remote);
}

/// The same with a text of its own.
pub(crate) fn failure(worker: &str, text: String, event: &Event, remote: bool) {
    write(worker, "error", text, Some(event), remote);
}

fn write(worker: &str, method: &str, body: String, event: Option<&Event>, remote: bool) {
    if let Some(writer) = JSON_WRITER.get() {
        if tracing::enabled!(target: "cell_console", tracing::Level::INFO) {
            let line = record(worker, method, &body, event, remote, has_request_ids());
            // Enqueue the entire record in one write, including the newline.
            let _ = writer.clone().write_all(line.as_bytes());
        }
    } else {
        let displayed = match method {
            "error" => format!("ERROR {body}"),
            "warn" => format!("WARN {body}"),
            _ => body,
        };
        tracing::info!(target: "cell_console", "{}", displayed);
    }
}

type Fields<'a> = BTreeMap<String, &'a RawValue>;

#[derive(Serialize)]
struct Record<'a> {
    worker: &'a str,
    severity: &'static str,
    time: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_event: Option<EventFields>,
    #[serde(flatten)]
    fields: Fields<'a>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    worker_fields: Fields<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<&'a str>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    truncated: bool,
}

fn severity(method: &str, fields: &Fields<'_>) -> &'static str {
    // Structured loggers can send every level through console.log.
    match Severity::from_console_level(method) {
        Severity::Warn => return "WARNING",
        Severity::Error => return "ERROR",
        Severity::Debug => return "DEBUG",
        Severity::Info => {}
    }
    let Some(level) = fields
        .get("severity")
        .or_else(|| fields.get("level"))
        .and_then(|value| serde_json::from_str::<String>(value.get()).ok())
    else {
        return "INFO";
    };
    match level.to_ascii_uppercase().as_str() {
        "DEFAULT" => "DEFAULT",
        "TRACE" | "DEBUG" => "DEBUG",
        "NOTICE" => "NOTICE",
        "WARN" | "WARNING" => "WARNING",
        "ERROR" => "ERROR",
        "FATAL" | "CRITICAL" => "CRITICAL",
        "ALERT" => "ALERT",
        "EMERGENCY" => "EMERGENCY",
        _ => "INFO",
    }
}

/// `request_ids`: whether the field `request_id` is one of celld here.
fn record(
    worker: &str,
    method: &str,
    body: &str,
    event: Option<&Event>,
    remote: bool,
    request_ids: bool,
) -> String {
    let oversized = body.len() >= MAX_LINE_BYTES || worker.len() >= MAX_LINE_BYTES;
    let (mut fields, message) = if !oversized && body.trim_start().starts_with('{') {
        match serde_json::from_str::<Fields>(body) {
            Ok(fields) => (fields, None),
            Err(_) => (Fields::new(), Some(body)),
        }
    } else {
        (Fields::new(), Some(body))
    };
    let severity = severity(method, &fields);
    fields.remove("severity");
    // GKE interprets an object-valued timestamp as seconds/nanos. Leave
    // ordinary numeric application timestamps queryable at the top level.
    let worker_fields = fields
        .extract_if(.., |key, value| {
            matches!(
                key.as_str(),
                "worker"
                    | "worker_event"
                    | "worker_fields"
                    | "truncated"
                    | "stream"
                    | "httpRequest"
                    | "time"
                    | "timestampSeconds"
                    | "timestampNanos"
            ) || key.starts_with("logging.googleapis.com/")
                || (key == "timestamp" && value.get().starts_with('{'))
                || (request_ids && key == "request_id")
        })
        .collect();
    let mut row = Record {
        worker,
        severity,
        time: chrono::DateTime::from_timestamp_micros(crate::telemetry::now_unix_us())
            .unwrap_or_default()
            .to_rfc3339(),
        request_id: event.and_then(|event| event.request_id.as_deref()),
        worker_event: event.map(|event| EventFields::of(event, remote)),
        fields,
        worker_fields,
        message,
        truncated: false,
    };
    if !oversized {
        let mut line = serde_json::to_string(&row).expect("JSON console record");
        // Raw values preserve pretty-printing. Literal CR/LF can only be JSON
        // whitespace, since newlines inside strings must already be escaped.
        line.retain(|c| !matches!(c, '\r' | '\n'));
        if line.len() < MAX_LINE_BYTES {
            line.push('\n');
            return line;
        }
    }
    row.fields.clear();
    row.worker_fields.clear();
    row.worker = &worker[..worker.floor_char_boundary(SCRIPT_PREVIEW_BYTES)];
    row.message = Some(&body[..body.floor_char_boundary(PREVIEW_BYTES)]);
    row.truncated = true;
    let mut line = serde_json::to_string(&row).expect("truncated JSON console record");
    line.push('\n');
    line
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    #[test]
    fn oversized_messages_stay_bounded_after_json_escaping() {
        for body in ["🦀".repeat(20000), "\0".repeat(20000)] {
            let line = record("api", "error", &body, None, false, false);
            assert!(line.len() <= MAX_LINE_BYTES);
            let row: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(row["truncated"], true);
            assert_eq!(row["severity"], "ERROR");
            assert!(!row["message"].as_str().unwrap().is_empty());
        }
        let id = request_id(&"\"".repeat(MAX_REQUEST_ID_BYTES));
        let event = Event::new("rpc", Some("\0".repeat(1000)), id).of_object(&"\0".repeat(1000));
        let line = record(
            &"\0".repeat(MAX_LINE_BYTES),
            "warn",
            &"\0".repeat(MAX_LINE_BYTES),
            Some(&event),
            false,
            true,
        );
        assert!(line.len() <= MAX_LINE_BYTES);
    }

    #[test]
    fn pretty_json_retains_large_integers_and_escaped_newlines() {
        let body = "{\n \"data\": {\r\n \"id\": 1234567890123456789012345, \"text\":\"a\\nb\"}}";
        let line = record("api", "log", body, None, false, false);
        assert!(!line.strip_suffix('\n').unwrap().contains(['\n', '\r']));
        assert!(line.contains("1234567890123456789012345"));
        assert!(line.contains(r#"a\nb"#));
    }

    #[test]
    fn worker_metadata_cannot_set_collector_fields() {
        for severity in ["NOTICE", "ALERT", "EMERGENCY"] {
            let body = json!({
                "severity": severity, "stream": "stderr",
                "logging.googleapis.com/insertId": "duplicate",
                "httpRequest": {"status": 500}, "timestamp": {"seconds": 1}
            });
            let row: Value =
                serde_json::from_str(&record("api", "log", &body.to_string(), None, false, false))
                    .unwrap();
            assert_eq!(row["severity"], severity);
            for key in [
                "stream",
                "logging.googleapis.com/insertId",
                "httpRequest",
                "timestamp",
            ] {
                assert!(row.get(key).is_none());
                assert_eq!(row["worker_fields"][key], body[key]);
            }
        }
    }

    #[test]
    fn worker_fields_remain_queryable_but_cannot_replace_the_script_name() {
        let body = r#"{"worker":"other","level":"ERROR","request":{"id":"42"}}"#;
        let row: Value =
            serde_json::from_str(&record("api", "log", body, None, false, false)).unwrap();
        assert_eq!(row["worker"], "api");
        assert_eq!(row["severity"], "ERROR");
        assert_eq!(row["request"]["id"], "42");
    }

    #[test]
    fn a_record_names_its_event_and_no_application_can() {
        let event = Event::new("fetch", None, request_id("abc-1")).of_object("Room:0123");
        let body = r#"{"request_id":"mine","worker_event":1,"a":2}"#;
        let line = record("api", "log", body, Some(&event), false, true);
        let named: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(named["request_id"], "abc-1");
        assert_eq!(
            named["worker_event"],
            json!({"type": "fetch", "class": "Room"})
        );
        assert_eq!(named["a"], 2);
        assert_eq!(
            named["worker_fields"],
            json!({"request_id": "mine", "worker_event": 1})
        );
        // Without the setting the name belongs to the application, as before.
        let line = record("api", "log", body, None, false, false);
        let row: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(row["request_id"], "mine");

        event.runs_cron("* * * * *".into());
        let line = record(
            "api",
            "log",
            &"x".repeat(MAX_LINE_BYTES),
            Some(&event),
            false,
            true,
        );
        let row: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(row["truncated"], true);
        assert_eq!(row["request_id"], "abc-1");
        assert_eq!(
            row["worker_event"],
            json!({"type": "scheduled", "name": "* * * * *"})
        );
    }

    #[test]
    fn an_id_is_short_and_fits_a_header() {
        for wrong in ["", "a b", "a\n", "ä", &"x".repeat(MAX_REQUEST_ID_BYTES + 1)] {
            assert_eq!(request_id(wrong), None, "{wrong}");
        }
        assert_eq!(request_id("8c1f-FRA").as_deref(), Some("8c1f-FRA"));
    }

    #[test]
    fn multiline_text_is_one_log_record() {
        let line = record("router", "warn", "first\nsecond", None, false, false);
        assert_eq!(line.lines().count(), 1);
        let row: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(row["message"], "first\nsecond");
        assert_eq!(row["severity"], "WARNING");
    }
}
