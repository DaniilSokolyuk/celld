// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Worker console records share the node's non-blocking log queue, without
//! putting a tracing prefix in front of JSON consumed by container log agents.

use crate::telemetry::Severity;
use serde::Serialize;
use serde_json::value::RawValue;
use std::collections::BTreeMap;
use std::io::Write;
use std::sync::OnceLock;
use tracing_appender::non_blocking::NonBlocking;

static JSON_WRITER: OnceLock<NonBlocking> = OnceLock::new();
const MAX_LINE_BYTES: usize = 64 * 1024;
// Even if every byte expands to a six-byte JSON escape, a truncated message
// and script name together leave space for the envelope and newline.
const PREVIEW_BYTES: usize = 8 * 1024;
const SCRIPT_PREVIEW_BYTES: usize = 1024;
const _: () = assert!(6 * (PREVIEW_BYTES + SCRIPT_PREVIEW_BYTES) + 512 <= MAX_LINE_BYTES);

pub fn enable_json(writer: NonBlocking) {
    JSON_WRITER.set(writer).expect("console initialized twice");
}

pub(crate) fn log(worker: &str, method: &str, body: String) {
    if let Some(writer) = JSON_WRITER.get() {
        if tracing::enabled!(target: "cell_console", tracing::Level::INFO) {
            let line = record(worker, method, &body);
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

fn record(worker: &str, method: &str, body: &str) -> String {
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
                    | "worker_fields"
                    | "truncated"
                    | "stream"
                    | "httpRequest"
                    | "time"
                    | "timestampSeconds"
                    | "timestampNanos"
            ) || key.starts_with("logging.googleapis.com/")
                || (key == "timestamp" && value.get().starts_with('{'))
        })
        .collect();
    let mut row = Record {
        worker,
        severity,
        time: chrono::DateTime::from_timestamp_micros(crate::telemetry::now_unix_us())
            .unwrap_or_default()
            .to_rfc3339(),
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
            let line = record("api", "error", &body);
            assert!(line.len() <= MAX_LINE_BYTES);
            let row: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(row["truncated"], true);
            assert_eq!(row["severity"], "ERROR");
            assert!(!row["message"].as_str().unwrap().is_empty());
        }
        let line = record(
            &"\0".repeat(MAX_LINE_BYTES),
            "warn",
            &"\0".repeat(MAX_LINE_BYTES),
        );
        assert!(line.len() <= MAX_LINE_BYTES);
    }

    #[test]
    fn pretty_json_retains_large_integers_and_escaped_newlines() {
        let body = "{\n \"data\": {\r\n \"id\": 1234567890123456789012345, \"text\":\"a\\nb\"}}";
        let line = record("api", "log", body);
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
                serde_json::from_str(&record("api", "log", &body.to_string())).unwrap();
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
        let row: Value = serde_json::from_str(&record("api", "log", body)).unwrap();
        assert_eq!(row["worker"], "api");
        assert_eq!(row["severity"], "ERROR");
        assert_eq!(row["request"]["id"], "42");
    }

    #[test]
    fn multiline_text_is_one_log_record() {
        let line = record("router", "warn", "first\nsecond");
        assert_eq!(line.lines().count(), 1);
        let row: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(row["message"], "first\nsecond");
        assert_eq!(row["severity"], "WARNING");
    }
}
