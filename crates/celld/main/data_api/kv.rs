// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/data/kv/<id>`: the keys of a KV namespace.

use std::borrow::Cow;

use celld::data_api::items::{self, Items};
use celld_logic::kv::{
    list_limit, MAX_BULK_KEYS, MAX_KEY_BYTES, MAX_LIST_LIMIT, MAX_METADATA_BYTES,
};
use celld_logic::kv::{MAX_INLINE_VALUE_BYTES, MAX_VALUE_BYTES, MIN_EXPIRATION_TTL_MS};
use serde_json::value::RawValue;

use super::*;

const METADATA: &str = "celld-metadata";

/// The limits of one bulk write at Cloudflare.
const MAX_BULK_ENTRIES: usize = 10_000;
const MAX_BULK_BYTES: u64 = 100_000_000;
/// One entry of a bulk write: a value of 25 MiB as base64, and what is about it.
const MAX_ENTRY_BYTES: usize = 40 << 20;
/// How many keys go to the cell in one transaction.
const GROUP: usize = 1_000;

struct Namespace {
    cell: String,
}

pub(super) async fn handle(id: &str, action: &str, request: Request<Upload>) -> Answer {
    let namespace = Namespace {
        cell: celld::js::kv_cell_scope(id, 0),
    };
    // One cell has the whole namespace.
    const { assert!(celld_logic::kv::SHARDS == 1) };
    let query = request.uri().query().unwrap_or_default().to_owned();
    if let Some(key) = action.strip_prefix("values/") {
        let key = decoded(key)?;
        check_key(&key)?;
        return match request.method().as_str() {
            "GET" => namespace.get(&key).await,
            "PUT" => namespace.put(key, &query, request).await,
            "DELETE" => namespace.delete(&[key]).await,
            _ => Err(no_action()),
        };
    }
    match (request.method().as_str(), action) {
        ("GET", "") => namespace.info().await,
        ("GET", "keys") => namespace.list(&query).await,
        ("POST", "get") => namespace.bulk_get(request).await,
        ("POST", "put") => namespace.bulk_put(request).await,
        ("POST", "delete") => {
            let keys: Vec<String> = json_body(request).await?;
            if keys.len() > MAX_BULK_ENTRIES {
                return Err(too_many_keys());
            }
            keys.iter().try_for_each(|key| check_key(key))?;
            namespace.delete(&keys).await
        }
        _ => Err(no_action()),
    }
}

fn too_many_keys() -> Refusal {
    let error = format!("one request takes at most {MAX_BULK_ENTRIES} keys");
    Refusal::too_large("too_many_keys", error)
}

fn check_key(key: &str) -> Answer<()> {
    match key.len() {
        1..=MAX_KEY_BYTES => Ok(()),
        length => Err(Refusal::invalid(
            "invalid_key",
            format!("a key has 1 to {MAX_KEY_BYTES} bytes, not {length}"),
        )),
    }
}

/// What is written beside a value. The cell checks it once more with the same limits.
#[derive(serde::Deserialize, serde::Serialize)]
struct Entry {
    key: String,
    /// JSON, as text.
    metadata: Option<String>,
    expiration: Option<i64>,
    #[serde(rename = "expirationTtl")]
    expiration_ttl: Option<i64>,
    size: usize,
}

impl Entry {
    fn check(&self) -> Answer<()> {
        check_key(&self.key)?;
        if self.size > MAX_VALUE_BYTES {
            let error = format!(
                "a value has at most {MAX_VALUE_BYTES} bytes, not {}",
                self.size
            );
            return Err(Refusal::too_large("value_too_large", error));
        }
        let metadata = self.metadata.as_ref().map_or(0, String::len);
        if metadata > MAX_METADATA_BYTES {
            let error = format!("metadata has at most {MAX_METADATA_BYTES} bytes, not {metadata}");
            return Err(Refusal::too_large("metadata_too_large", error));
        }
        let least = MIN_EXPIRATION_TTL_MS / 1000;
        if self.expiration_ttl.is_some_and(|ttl| ttl < least) {
            let error = format!("a value lives for at least {least} seconds");
            return Err(Refusal::invalid("invalid_expiration", error));
        }
        let now = celld::asyncrt::wall_ms() / 1000;
        if self.expiration_ttl.is_none() && self.expiration.is_some_and(|at| at <= now) {
            let error = "the expiration is in the past";
            return Err(Refusal::invalid("invalid_expiration", error));
        }
        Ok(())
    }
}

/// JSON as the binding writes it: without space around the values, and without escapes
/// for characters that need none. The order of the fields and the digits of the numbers
/// stay, which a `Value` would change.
fn plain_json(text: &str) -> serde_json::Result<String> {
    serde_json::from_str::<&RawValue>(text)?;
    let mut plain = String::with_capacity(text.len());
    let mut rest = text;
    let mut quoted = false;
    while let Some(next) = rest.chars().next() {
        let mut taken = next.len_utf8();
        match next {
            ' ' | '\t' | '\n' | '\r' if !quoted => {}
            '\\' => match unescaped(rest) {
                Some((character, length)) => {
                    plain.push(character);
                    taken = length;
                }
                // The backslash and what it escapes, which can be a quote.
                None => {
                    plain.push_str(&rest[..2]);
                    taken = 2;
                }
            },
            _ => {
                quoted ^= next == '"';
                plain.push(next);
            }
        }
        rest = &rest[taken..];
    }
    Ok(plain)
}

/// The character of a `\uXXXX` at the beginning of the text, or of two of them that
/// belong together, and their length. `None`: it has to stay an escape.
fn unescaped(text: &str) -> Option<(char, usize)> {
    let unit = |at: usize| {
        let digits = text.get(at..at + 6)?.strip_prefix("\\u")?;
        u16::from_str_radix(digits, 16).ok()
    };
    let first = unit(0).filter(|unit| *unit >= 0x80)?;
    let units = [Some(first), unit(6)];
    let units = units.into_iter().map_while(|unit| unit);
    let character = char::decode_utf16(units).next()?.ok()?;
    Some((character, 6 * character.len_utf16()))
}

fn metadata_to_write(text: &str) -> Answer<String> {
    plain_json(text)
        .map_err(|error| Refusal::invalid("invalid_metadata", format!("no JSON: {error}")))
}

/// Entries of a list that go into one transaction.
#[derive(Default)]
struct Group {
    entries: Vec<Entry>,
    values: Vec<u8>,
}

impl Group {
    fn is_full_for(&self, value: &[u8]) -> bool {
        self.entries.len() == GROUP
            || (!self.entries.is_empty()
                && self.values.len() + value.len() > MAX_INLINE_VALUE_BYTES)
    }
}

/// A line of the file that `wrangler kv bulk put` takes.
#[derive(serde::Deserialize)]
struct Line<'a> {
    key: String,
    /// A large one stays where it is, unless it has escapes.
    #[serde(borrow)]
    value: Cow<'a, str>,
    #[serde(default)]
    base64: bool,
    metadata: Option<Box<RawValue>>,
    expiration: Option<i64>,
    expiration_ttl: Option<i64>,
}

impl Line<'_> {
    fn parse(line: &[u8]) -> Answer<(Entry, Vec<u8>)> {
        let invalid = |error: String| Refusal::invalid("invalid_entry", error);
        let line: Line =
            serde_json::from_slice(line).map_err(|error| invalid(error.to_string()))?;
        let value = match line.base64 {
            true => BASE64
                .decode(line.value.as_bytes())
                .map_err(|error| invalid(format!("the value of {:?}: {error}", line.key)))?,
            false => line.value.into_owned().into_bytes(),
        };
        let metadata = line.metadata.filter(|metadata| metadata.get() != "null");
        let entry = Entry {
            key: line.key,
            metadata: metadata
                .map(|json| metadata_to_write(json.get()))
                .transpose()?,
            expiration: line.expiration,
            expiration_ttl: line.expiration_ttl,
            size: value.len(),
        };
        entry.check()?;
        Ok((entry, value))
    }
}

fn list_error(error: items::Error) -> Refusal {
    match error {
        items::Error::TooLarge => {
            Refusal::too_large("value_too_large", "an entry is larger than a value can be")
        }
        items::Error::Malformed(error) => Refusal::invalid("invalid_json", error),
    }
}

/// The cursor of a list is the last key in hexadecimal digits, as in the binding.
fn key_of_cursor(cursor: &str) -> Answer<String> {
    let digits = cursor.as_bytes();
    let known = |digit: &u8| matches!(digit, b'0'..=b'9' | b'a'..=b'f');
    let valid = digits.len().is_multiple_of(2) && digits.iter().all(known);
    let bytes = digits.chunks(2).map(|pair| {
        let pair = std::str::from_utf8(pair).ok()?;
        u8::from_str_radix(pair, 16).ok()
    });
    let bytes = valid.then(|| bytes.collect::<Option<Vec<u8>>>()).flatten();
    let key = bytes.and_then(|bytes| String::from_utf8(bytes).ok());
    key.ok_or_else(|| Refusal::invalid("invalid_cursor", "the cursor is not one of a list"))
}

fn cursor_of_key(key: &str) -> String {
    key.bytes().map(|byte| format!("{byte:02x}")).collect()
}

impl Namespace {
    async fn operate(&self, body: Value) -> Answer<Value> {
        operate(&self.cell, None, body).await
    }

    /// The answer of the cell whose body is the value, and the room for a large one.
    async fn read(&self, key: &str) -> Answer<Option<(HttpReply, Option<OwnedSemaphorePermit>)>> {
        let mut most = MAX_INLINE_VALUE_BYTES;
        let mut held = None;
        loop {
            let ask = json!({"key": key, "most": most}).to_string();
            let reply = call(&self.cell, None, "/value", ask.into_bytes()).await?;
            match reply.status() {
                StatusCode::OK => return Ok(Some((reply, held))),
                StatusCode::NOT_FOUND => return Ok(None),
                // The isolate has the value once and this node has it twice, as the answer
                // of the cell and as the one that goes out. A value that grew meanwhile
                // is asked for once more.
                StatusCode::PAYLOAD_TOO_LARGE => {
                    let size = reply.headers().get("celld-size");
                    let size = size.and_then(|size| size.to_str().ok()?.parse().ok());
                    most = size.unwrap_or(MAX_VALUE_BYTES);
                    drop(held.take());
                    held = room(3 * most as u64).await?;
                }
                _ => return Err(Refusal::unsure(cell_error(reply).await)),
            }
        }
    }

    async fn get(&self, key: &str) -> Answer {
        let Some((mut reply, mut held)) = self.read(key).await? else {
            return Err(Refusal::missing("no_such_key", format!("no key {key:?}")));
        };
        // Only the answer is left, for as long as the caller takes to read it.
        if let Some(held) = &mut held {
            drop(held.split(held.num_permits() / 3 * 2));
        }
        let bytes = hyper::header::HeaderValue::from_static("application/octet-stream");
        reply.headers_mut().insert(CONTENT_TYPE, bytes);
        Ok(held_by_body(reply, held))
    }

    async fn put(&self, key: String, query: &str, request: Request<Upload>) -> Answer {
        let metadata = request.headers().get(METADATA);
        let metadata = metadata.map(|value| {
            let text = value.to_str();
            let refused = |_| Refusal::invalid("invalid_metadata", "write the JSON in ASCII");
            text.map_err(refused).and_then(metadata_to_write)
        });
        let mut entry = Entry {
            key,
            metadata: metadata.transpose()?,
            expiration: number(query, "expiration")?,
            expiration_ttl: number(query, "expiration_ttl")?,
            size: 0,
        };
        // Before the body: a caller learns at once what is wrong.
        entry.check()?;
        let length = request.body().length().unwrap_or(MAX_VALUE_BYTES as u64);
        let _held = match length > MAX_INLINE_VALUE_BYTES as u64 {
            true => room(3 * length.min(MAX_VALUE_BYTES as u64)).await?,
            false => None,
        };
        let value = whole(request, MAX_VALUE_BYTES).await;
        let value = value.map_err(|refusal| match refusal.code {
            "too_large" => Refusal {
                code: "value_too_large",
                ..refusal
            },
            _ => refusal,
        })?;
        entry.size = value.len();
        let group = Group {
            entries: vec![entry],
            values: value,
        };
        self.write(group).await?;
        answer(json!({"ok": true}))
    }

    /// One transaction of the cell, whose write is durable when this returns.
    async fn write(&self, group: Group) -> Answer<usize> {
        let count = group.entries.len();
        if count == 0 {
            return Ok(0);
        }
        // `_writeValues` of the cell reads this. The values come first, so a large one is
        // not copied for it.
        let mut body = group.values;
        let about = serde_json::to_string(&group.entries).map_err(Refusal::unsure)?;
        body.reserve_exact(about.len() + 10);
        body.extend(about.bytes());
        body.extend(format!("{:010}", about.len()).bytes());
        let reply = call(&self.cell, None, "/values", body).await?;
        match reply.status() {
            StatusCode::NO_CONTENT => Ok(count),
            StatusCode::BAD_REQUEST => {
                let error = cell_error(reply).await;
                Err(Refusal::invalid("invalid_entry", error))
            }
            _ => Err(Refusal::unsure(cell_error(reply).await)),
        }
    }

    async fn bulk_put(&self, request: Request<Upload>) -> Answer {
        let mut written = 0;
        let refused = |refusal: Refusal, written| Err(refusal.after("written", written));
        if request
            .body()
            .length()
            .is_some_and(|length| length > MAX_BULK_BYTES)
        {
            return refused(bulk_too_large(), 0);
        }
        match self.write_list(request.into_body(), &mut written).await {
            Ok(()) => answer(json!({"written": written})),
            Err(refusal) => refused(refusal, written),
        }
    }

    async fn write_list(&self, mut body: Upload, written: &mut usize) -> Answer<()> {
        let mut items = Items::new(MAX_ENTRY_BYTES);
        let mut group = Group::default();
        let (mut bytes, mut entries) = (0, 0);
        // Only an entry that is larger than a piece of the body needs room.
        let mut held = None;
        while let Some(chunk) = body.next().await? {
            bytes += chunk.len() as u64;
            if bytes > MAX_BULK_BYTES {
                return Err(bulk_too_large());
            }
            items.push(&chunk);
            while let Some(item) = items.next_item().map_err(list_error)? {
                entries += 1;
                if entries > MAX_BULK_ENTRIES {
                    return Err(too_many_keys());
                }
                let (entry, value) = Line::parse(item)?;
                if group.is_full_for(&value) {
                    items.forget();
                    *written += self.write(std::mem::take(&mut group)).await?;
                }
                group.entries.push(entry);
                match group.values.is_empty() {
                    true => group.values = value,
                    false => group.values.extend_from_slice(&value),
                }
            }
            if held.is_none() && items.held() as u64 > 2 * MIB {
                held = room(u64::from(u32::MAX) * MIB).await?;
            }
            if held.is_some() && items.held() == 0 {
                items.forget();
                *written += self.write(std::mem::take(&mut group)).await?;
                held = None;
            }
        }
        items.finish().map_err(list_error)?;
        *written += self.write(group).await?;
        Ok(())
    }

    /// One line for each key, in the order of the request.
    async fn bulk_get(&self, request: Request<Upload>) -> Answer {
        let keys: Vec<String> = json_body(request).await?;
        if !(1..=MAX_BULK_KEYS).contains(&keys.len()) {
            let error = format!("one request reads 1 to {MAX_BULK_KEYS} keys");
            return Err(Refusal::invalid("too_many_keys", error));
        }
        keys.iter().try_for_each(|key| check_key(key))?;
        // An error before the first line still has a status of its own.
        let first = self.line(&keys[0]).await.map_err(Refusal::of_a_read)?;
        let cell = self.cell.clone();
        let rest = futures_util::stream::unfold(keys.into_iter().skip(1), move |mut keys| {
            let cell = cell.clone();
            async move {
                let key = keys.next()?;
                let line = Namespace { cell }.line(&key).await;
                let line = line.unwrap_or_else(|refusal| {
                    // The caller counts the lines, and nothing follows an error.
                    keys.by_ref().for_each(drop);
                    Bytes::from(format!("{}\n", refusal.of_a_read().json()))
                });
                Some((line, keys))
            }
        });
        let lines = futures_util::stream::iter([first]).chain(rest);
        let lines = lines.map(|line| Ok(Frame::data(line)));
        let mut reply = Response::new(StreamBody::new(lines).boxed_unsync());
        let kind = hyper::header::HeaderValue::from_static("application/x-ndjson");
        reply.headers_mut().insert(CONTENT_TYPE, kind);
        Ok(reply)
    }

    async fn line(&self, key: &str) -> Answer<Bytes> {
        let Some((reply, held)) = self.read(key).await? else {
            let line = json!({"key": key, "value": null});
            return Ok(Bytes::from(format!("{line}\n")));
        };
        let metadata = text_of(&reply, METADATA).map(metadata_of);
        let expiration = text_of(&reply, "celld-expiration");
        let expiration = expiration.and_then(|at| at.parse::<i64>().ok());
        let value = bytes_of(reply).await?;
        // Written by hand, so the value is there as base64 only once.
        let mut line = Vec::with_capacity(value.len().div_ceil(3) * 4 + 2_048);
        line.extend(format!("{{\"key\":{},\"value\":\"", json!(key)).bytes());
        let mut text = base64::write::EncoderWriter::new(&mut line, &BASE64);
        std::io::Write::write_all(&mut text, &value).map_err(Refusal::unsure)?;
        text.finish().map_err(Refusal::unsure)?;
        drop(text);
        let metadata = metadata.as_deref().unwrap_or("null");
        line.extend(format!("\",\"metadata\":{metadata}").bytes());
        if let Some(expiration) = expiration {
            line.extend(format!(",\"expiration\":{expiration}").bytes());
        }
        line.extend(b"}\n");
        Ok(Bytes::from_owner(Roomy(line, held)))
    }

    async fn delete(&self, keys: &[String]) -> Answer {
        let mut deleted = 0;
        for keys in keys.chunks(GROUP) {
            let gone = self.operate(json!({"op": "delete", "keys": keys})).await;
            gone.map_err(|refusal| refusal.after("deleted", deleted))?;
            deleted += keys.len();
        }
        answer(json!({"deleted": deleted}))
    }

    async fn info(&self) -> Answer {
        let found = self.operate(json!({"op": "info"})).await?;
        answer(json!({
            "keys": found["live"],
            "bytes": found["bytes"],
            "stored": found["stored"],
        }))
    }

    async fn list(&self, query: &str) -> Answer {
        let limit = number::<i64>(query, "limit")?;
        if limit.is_some_and(|limit| !(1..=MAX_LIST_LIMIT as i64).contains(&limit)) {
            let error = format!("limit is 1 to {MAX_LIST_LIMIT}");
            return Err(Refusal::invalid("invalid_number", error));
        }
        let cursor = parameter(query, "cursor").unwrap_or_default();
        let page = self.operate(json!({
            "op": "list",
            "prefix": parameter(query, "prefix").unwrap_or_default(),
            "limit": list_limit(limit),
            "after": key_of_cursor(&cursor)?,
        }));
        let mut page = page.await?;
        let mut keys = match page["keys"].take() {
            Value::Array(keys) => keys,
            _ => return Err(Refusal::unsure("the cell answered no keys")),
        };
        let complete = page["complete"] == true;
        let last = keys.last().and_then(|key| key["name"].as_str());
        let cursor = last.filter(|_| !complete).map(cursor_of_key);
        let keys = keys.iter_mut().map(|key| {
            let metadata = key["metadata"].as_str().map(metadata_of);
            Key {
                expiration: key["expiration"].as_i64().map(|ms| ms / 1000),
                metadata: metadata.and_then(|json| RawValue::from_string(json).ok()),
                name: key["name"].take(),
            }
        });
        let page = Page {
            keys: keys.collect(),
            list_complete: complete,
            cursor,
        };
        let page = serde_json::to_vec(&page).map_err(Refusal::unsure)?;
        Ok(response(StatusCode::OK, page))
    }
}

#[derive(serde::Serialize)]
struct Page {
    keys: Vec<Key>,
    list_complete: bool,
    cursor: Option<String>,
}

#[derive(serde::Serialize)]
struct Key {
    name: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    expiration: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata: Option<Box<RawValue>>,
}

/// The metadata as JSON in one line. `celld kv put --metadata` can have written any text,
/// and that is a string then.
fn metadata_of(text: &str) -> String {
    plain_json(text).unwrap_or_else(|_| json!(text).to_string())
}

fn text_of<'a>(reply: &'a HttpReply, header: &str) -> Option<&'a str> {
    reply.headers().get(header)?.to_str().ok()
}

fn bulk_too_large() -> Refusal {
    let error = format!("one bulk write has at most {MAX_BULK_BYTES} bytes");
    Refusal::too_large("too_large", error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cursor_is_the_one_of_the_binding() {
        for key in ["", "a", "ключ/1", "a\0b"] {
            assert_eq!(
                key_of_cursor(&cursor_of_key(key)).ok().as_deref(),
                Some(key)
            );
        }
        assert_eq!(cursor_of_key("az"), "617a");
        for wrong in ["6", "6A", "zz", "ff", "+1", "ä"] {
            assert!(key_of_cursor(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn a_line_of_the_bulk_file_keeps_its_metadata() {
        let line = r#"{"key":"a","value":"AP8=","base64":true,"metadata":{"z":1.0,"a":[]},"expiration_ttl":60}"#;
        let (entry, value) = Line::parse(line.as_bytes()).ok().unwrap();
        assert_eq!(value, [0, 255]);
        assert_eq!(entry.metadata.as_deref(), Some(r#"{"z":1.0,"a":[]}"#));
        let refused = |line: &str| Line::parse(line.as_bytes()).err().unwrap().code;
        assert_eq!(refused(r#"{"key":"a"}"#), "invalid_entry");
        assert_eq!(refused(r#"{"key":"","value":""}"#), "invalid_key");
        let short = r#"{"key":"a","value":"","expiration_ttl":59}"#;
        assert_eq!(refused(short), "invalid_expiration");
        assert_eq!(
            refused(r#"{"key":"a","value":"","expiration":1}"#),
            "invalid_expiration"
        );
        let large = format!(
            r#"{{"key":"a","value":"","metadata":"{}"}}"#,
            "x".repeat(1023)
        );
        assert_eq!(refused(&large), "metadata_too_large");
    }

    #[test]
    fn metadata_loses_only_space_and_the_escapes_of_a_header() {
        for (written, plain) in [
            (
                r#"{"z":12345678901234567890123,"a":"\u044f"}"#,
                r#"{"z":12345678901234567890123,"a":"я"}"#,
            ),
            ("{\n \"a b\" : [ 1.0,\t2 ] }", r#"{"a b":[1.0,2]}"#),
            // A pair, half a pair, a control character, and what only looks like one.
            (r#""\ud83d\ude42""#, "\"🙂\""),
            (r#""\ud83dx""#, r#""\ud83dx""#),
            (r#""\u000a\"\\u044f""#, r#""\u000a\"\\u044f""#),
        ] {
            assert_eq!(plain_json(written).unwrap(), plain);
        }
        assert!(plain_json("{").is_err());
        assert_eq!(metadata_of("a\nb"), r#""a\nb""#);
    }
}
