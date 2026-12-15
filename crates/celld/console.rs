// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Worker console records share the node's non-blocking log queue, without
//! putting a tracing prefix in front of JSON consumed by container log agents.

use crate::telemetry::Severity;
use serde_json::{Map, Value};
use std::io::Write;
use std::sync::OnceLock;
use tracing_appender::non_blocking::NonBlocking;

static JSON_WRITER: OnceLock<NonBlocking> = OnceLock::new();

pub fn enable_json(writer: NonBlocking) {
    JSON_WRITER.set(writer).expect("console initialized twice");
}

pub(crate) fn log(worker: &str, method: &str, body: String) {
    if let Some(writer) = JSON_WRITER.get() {
        if tracing::enabled!(target: "cell_console", tracing::Level::INFO) {
            let mut line = record(worker, method, body).to_string();
            line.push('\n');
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

fn record(worker: &str, method: &str, body: String) -> Value {
    let mut fields = serde_json::from_str::<Map<String, Value>>(&body).unwrap_or_else(|_| {
        let mut fields = Map::new();
        fields.insert("message".into(), Value::String(body));
        fields
    });
    // Structured loggers can send every level through console.log.
    let mut severity = Severity::from_console_level(method).text();
    if matches!(method, "log" | "info") {
        if let Some(level) = fields
            .get("severity")
            .or_else(|| fields.get("level"))
            .and_then(Value::as_str)
        {
            severity = match level.to_ascii_uppercase().as_str() {
                "TRACE" | "DEBUG" => "DEBUG",
                "WARN" | "WARNING" => "WARNING",
                "ERROR" => "ERROR",
                "FATAL" | "CRITICAL" => "CRITICAL",
                _ => severity,
            };
        }
    }
    if severity == "WARN" {
        severity = "WARNING";
    }
    fields.insert("severity".into(), severity.into());
    fields.insert("worker".into(), worker.into());
    Value::Object(fields)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn worker_fields_remain_queryable_but_cannot_replace_the_script_name() {
        let body = r#"{"worker":"other","level":"ERROR","request":{"id":"42"}}"#;
        assert_eq!(
            record("api", "log", body.into()),
            json!({"worker":"api","severity":"ERROR","level":"ERROR","request":{"id":"42"}})
        );
    }

    #[test]
    fn multiline_text_is_one_log_record() {
        let line = record("router", "warn", "first\nsecond".into()).to_string();
        assert_eq!(line.lines().count(), 1);
        assert_eq!(
            serde_json::from_str::<Value>(&line).unwrap(),
            json!({"worker":"router","severity":"WARNING","message":"first\nsecond"})
        );
    }
}
