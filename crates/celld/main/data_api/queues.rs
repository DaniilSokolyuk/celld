// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/data/queue/<name>`: the messages of a queue.

use celld_logic::queue::{
    MAX_BATCH_MESSAGES, MAX_DELAY_SECONDS, MAX_MESSAGE_BYTES, MAX_SEND_BATCH_BYTES,
};
use serde_json::value::RawValue;

use super::*;

/// The limits of a pull at Cloudflare, and its defaults.
const PULL_BATCH: u64 = 5;
const VISIBILITY_MS: u64 = 30_000;
const MAX_VISIBILITY_MS: u64 = 12 * 3_600_000;
/// Where an answer with messages ends, also below its limit. It is there several times,
/// in the cell and here.
const MAX_BYTES: u64 = 1 << 20;

pub(super) async fn handle(
    name: &str,
    has_consumer: bool,
    action: &str,
    request: Request<Upload>,
) -> Answer {
    let query = request.uri().query().unwrap_or_default().to_owned();
    let operation = match (request.method().as_str(), action) {
        ("GET", "") => json!({"op": "info"}),
        ("GET", "peek") => {
            json!({"op": "peek", "limit": limit(&query, 10)?, "maxBytes": MAX_BYTES})
        }
        ("POST", "purge" | "pause" | "resume") => json!({"op": action}),
        ("POST", "redrive") => json!({"op": "redrive", "limit": limit(&query, 100)?}),
        ("POST", "send") => send(json_body(request).await?)?,
        ("POST", "pull") if has_consumer => {
            let error = "a Worker consumes this queue, so nobody else can take its messages";
            let status = StatusCode::CONFLICT;
            return Err(Refusal::new(status, "has_consumer", State::NotRun, error));
        }
        ("POST", "pull") => pull(json_body(request).await?)?,
        ("POST", "ack") => ack(json_body(request).await?)?,
        _ => return Err(no_action()),
    };
    let cell = celld::js::queue_cell_scope(name);
    // The first call to a queue can come from here, and its cell has to know its name.
    answer(operate(&cell, Some(name), operation).await?)
}

fn limit(query: &str, default: u64) -> Answer<u64> {
    count("limit", number(query, "limit")?.unwrap_or(default))
}

fn count(name: &str, count: u64) -> Answer<u64> {
    match count {
        1..=100 => Ok(count),
        _ => Err(Refusal::invalid(
            "invalid_number",
            format!("{name} is 1 to 100, not {count}"),
        )),
    }
}

#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
struct Batch {
    messages: Vec<Message>,
    delay_seconds: Option<u32>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Message {
    body: Box<RawValue>,
    content_type: Option<String>,
    delay_seconds: Option<u32>,
}

fn delay(seconds: Option<u32>) -> Answer<u32> {
    match seconds.unwrap_or(0) {
        seconds @ 0..=MAX_DELAY_SECONDS => Ok(seconds),
        seconds => Err(Refusal::invalid(
            "invalid_delay",
            format!("a delay has at most {MAX_DELAY_SECONDS} seconds, not {seconds}"),
        )),
    }
}

/// The messages as the cell takes them, with the limits of `sendBatch()`.
fn send(batch: Batch) -> Answer<Value> {
    if !(1..=MAX_BATCH_MESSAGES).contains(&batch.messages.len()) {
        let error = format!("one request sends 1 to {MAX_BATCH_MESSAGES} messages");
        return Err(Refusal::invalid("invalid_batch", error));
    }
    let mut all = 0;
    let mut messages = Vec::with_capacity(batch.messages.len());
    for message in &batch.messages {
        let kind = message.content_type.as_deref().unwrap_or("json");
        let body = body_of(message.body.get(), kind)?;
        all += body.len();
        if body.len() > MAX_MESSAGE_BYTES {
            let error = format!(
                "a message has at most {MAX_MESSAGE_BYTES} bytes, not {}",
                body.len()
            );
            return Err(Refusal::too_large("message_too_large", error));
        }
        messages.push(json!({
            "bodyBase64": BASE64.encode(body),
            "contentType": kind,
            "delaySeconds": delay(message.delay_seconds.or(batch.delay_seconds))?,
        }));
    }
    if all > MAX_SEND_BATCH_BYTES {
        let error = format!("one request sends at most {MAX_SEND_BATCH_BYTES} bytes, not {all}");
        return Err(Refusal::too_large("batch_too_large", error));
    }
    Ok(json!({"op": "send", "messages": messages}))
}

fn body_of(json: &str, kind: &str) -> Answer<Vec<u8>> {
    let invalid = |error: String| Refusal::invalid("invalid_message", error);
    let text = || {
        serde_json::from_str::<String>(json)
            .map_err(|_| invalid(format!("the body of a {kind} message is a string")))
    };
    match kind {
        // The JSON as the caller wrote it: no number loses a digit.
        "json" => Ok(json.as_bytes().to_vec()),
        "text" => Ok(text()?.into_bytes()),
        "bytes" => BASE64
            .decode(text()?)
            .map_err(|error| invalid(format!("the body of a bytes message is base64: {error}"))),
        _ => Err(invalid(format!(
            "contentType is json, text or bytes, not {kind:?}"
        ))),
    }
}

#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
struct Pull {
    batch_size: Option<u64>,
    visibility_timeout_ms: Option<u64>,
}

fn pull(ask: Pull) -> Answer<Value> {
    let limit = count("batchSize", ask.batch_size.unwrap_or(PULL_BATCH))?;
    let visible = ask.visibility_timeout_ms.unwrap_or(VISIBILITY_MS);
    if !(1..=MAX_VISIBILITY_MS).contains(&visible) {
        let error = format!("visibilityTimeoutMs is 1 to {MAX_VISIBILITY_MS}, not {visible}");
        return Err(Refusal::invalid("invalid_number", error));
    }
    Ok(json!({"op": "pull", "limit": limit, "visibilityMs": visible, "maxBytes": MAX_BYTES}))
}

#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
struct Ack {
    acks: Vec<String>,
    retries: Vec<Retry>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Retry {
    lease_id: String,
    delay_seconds: Option<u32>,
}

/// The lease of a message is its id and the number of the lease.
fn lease(text: &str) -> Answer<(&str, u64)> {
    let parts = text.rsplit_once('.');
    let lease = parts.and_then(|(id, number)| Some((id, number.parse().ok()?)));
    lease.ok_or_else(|| Refusal::invalid("invalid_lease", format!("no lease of a pull: {text:?}")))
}

fn ack(ask: Ack) -> Answer<Value> {
    if ask.acks.len() + ask.retries.len() > 10 * MAX_BATCH_MESSAGES {
        let error = "one request settles at most 1000 messages";
        return Err(Refusal::invalid("invalid_batch", error));
    }
    let acks = ask.acks.iter().map(|text| {
        let (id, generation) = lease(text)?;
        Ok(json!({"id": id, "generation": generation}))
    });
    let retries = ask.retries.iter().map(|retry| {
        let (id, generation) = lease(&retry.lease_id)?;
        let seconds = delay(retry.delay_seconds)?;
        Ok(json!({"id": id, "generation": generation, "delaySeconds": seconds}))
    });
    Ok(json!({
        "op": "ack",
        "acks": acks.collect::<Answer<Vec<_>>>()?,
        "retries": retries.collect::<Answer<Vec<_>>>()?,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sent(body: Value) -> Result<Value, &'static str> {
        let batch = serde_json::from_str(&body.to_string()).unwrap();
        send(batch).map_err(|refusal| refusal.code)
    }

    #[test]
    fn a_message_goes_as_the_binding_encodes_it() {
        let batch = json!({"delaySeconds": 9, "messages": [
            {"body": {"a": [1, null]}},
            {"body": "я", "contentType": "text", "delaySeconds": 0},
            {"body": "AP8=", "contentType": "bytes"},
        ]});
        let messages = sent(batch).unwrap()["messages"].take();
        let body = |n: usize| {
            BASE64
                .decode(messages[n]["bodyBase64"].as_str().unwrap())
                .unwrap()
        };
        assert_eq!(body(0), br#"{"a":[1,null]}"#);
        assert_eq!(body(1), "я".as_bytes());
        assert_eq!(body(2), [0, 255]);
        let delays = [0, 1, 2].map(|n| messages[n]["delaySeconds"].as_u64().unwrap());
        assert_eq!(delays, [9, 0, 9]);
    }

    #[test]
    fn a_batch_has_the_limits_of_the_binding() {
        let one = |body: Value| sent(json!({"messages": [body]})).unwrap_err();
        assert_eq!(sent(json!({"messages": []})), Err("invalid_batch"));
        assert_eq!(
            one(json!({"body": 1, "contentType": "text"})),
            "invalid_message"
        );
        assert_eq!(
            one(json!({"body": "x", "contentType": "v8"})),
            "invalid_message"
        );
        assert_eq!(
            one(json!({"body": 1, "delaySeconds": 86_401})),
            "invalid_delay"
        );
        let text = |size: usize| json!({"body": "x".repeat(size), "contentType": "text"});
        assert_eq!(one(text(128_001)), "message_too_large");
        assert!(sent(json!({"messages": [text(128_000), text(128_000)]})).is_ok());
        let over = json!({"messages": [text(128_000), text(128_000), text(1)]});
        assert_eq!(sent(over), Err("batch_too_large"));
    }

    #[test]
    fn a_lease_names_its_message() {
        assert_eq!(lease("019a-b.3").ok(), Some(("019a-b", 3)));
        assert!(lease("019a").is_err() && lease("a.x").is_err());
    }
}
