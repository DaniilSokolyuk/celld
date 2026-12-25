// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/data/r2/<bucket>`: the objects of an R2 bucket, as streams between the request and
//! the fleet bucket.

use celld::data_api::r2::{self as objects, BlobConditions, BlobRange, Object, Read};
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};

use super::*;

/// The whole record of an object, as JSON.
const RECORD: HeaderName = HeaderName::from_static("celld-r2-object");
/// What a write has beside the ordinary headers, as JSON.
const OPTIONS: &str = "celld-r2-options";
/// The header of Cloudflare for it.
const STORAGE_CLASS: HeaderName = HeaderName::from_static("cf-r2-storage-class");
/// The headers that are part of an object, and their names in its record.
const HTTP: [(HeaderName, &str); 5] = [
    (CONTENT_TYPE, "contentType"),
    (header::CONTENT_LANGUAGE, "contentLanguage"),
    (header::CONTENT_DISPOSITION, "contentDisposition"),
    (header::CONTENT_ENCODING, "contentEncoding"),
    (header::CACHE_CONTROL, "cacheControl"),
];
/// The most keys that one delete takes, as on R2.
const MAX_DELETE: usize = 1_000;

pub(super) async fn handle(bucket: &str, action: &str, request: Request<Upload>) -> Answer {
    let query = request.uri().query().unwrap_or_default().to_owned();
    let method = request.method().clone();
    if let Some(key) = action.strip_prefix("objects/") {
        let key = decoded(key)?;
        objects::check_key(&key).map_err(refusal)?;
        return match method.as_str() {
            "GET" => get(bucket, &key, request.headers()).await,
            "HEAD" => head(bucket, &key).await,
            "PUT" => put(bucket, key, request).await,
            "DELETE" => {
                let keys = [key];
                objects::delete(bucket, &keys).await.map_err(refusal)?;
                answer(json!({"key": keys[0]}))
            }
            _ => Err(no_action()),
        };
    }
    if let Some(key) = action.strip_prefix("uploads/") {
        let key = decoded(key)?;
        return upload(bucket, &key, &query, request).await;
    }
    match (method.as_str(), action) {
        ("GET", "objects") => list(bucket, &query).await,
        ("POST", "delete") => {
            let keys: Vec<String> = json_body(request).await?;
            if keys.len() > MAX_DELETE {
                let error = format!("one request deletes at most {MAX_DELETE} objects");
                return Err(Refusal::too_large("too_many_keys", error));
            }
            objects::delete(bucket, &keys).await.map_err(refusal)?;
            answer(json!({"deleted": keys.len()}))
        }
        _ => Err(no_action()),
    }
}

fn refusal(error: objects::Error) -> Refusal {
    use objects::Error::{Refused, Undone, Unsure};
    let (code, error) = match error {
        Refused(code, error) => (code, error),
        Undone(error) => {
            let status = StatusCode::BAD_GATEWAY;
            return Refusal::new(status, "store_failed", State::Failed, error);
        }
        Unsure(error) => {
            let status = StatusCode::BAD_GATEWAY;
            return Refusal::new(status, "store_failed", State::Unknown, error);
        }
    };
    let status = match code {
        "precondition_failed" => StatusCode::PRECONDITION_FAILED,
        "no_such_upload" => StatusCode::NOT_FOUND,
        "not_supported" => StatusCode::NOT_IMPLEMENTED,
        _ => StatusCode::BAD_REQUEST,
    };
    Refusal::new(status, code, State::NotRun, error)
}

/// A read that failed has changed nothing.
fn read_failed(error: String) -> Refusal {
    let status = StatusCode::BAD_GATEWAY;
    Refusal::new(status, "store_failed", State::NotRun, error)
}

fn missing(key: &str) -> Refusal {
    Refusal::missing("no_such_object", format!("no object {key:?}"))
}

fn text<'a>(headers: &'a HeaderMap, name: &HeaderName) -> Answer<Option<&'a str>> {
    let value = headers.get(name).map(|value| value.to_str());
    let refused = |_| Refusal::invalid("invalid_header", format!("{name} is no ASCII text"));
    value.transpose().map_err(refused)
}

/// The time of a header, which has seconds only.
fn time(headers: &HeaderMap, name: &HeaderName) -> Answer<Option<i64>> {
    let Some(value) = text(headers, name)? else {
        return Ok(None);
    };
    let time = httpdate::parse_http_date(value);
    let time = time
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok());
    let refused = || {
        Refusal::invalid(
            "invalid_header",
            format!("{name} is no HTTP date: {value:?}"),
        )
    };
    Ok(Some(time.ok_or_else(refused)?.as_millis() as i64))
}

/// `If-Match` and the others. An object of the second that a header names is neither
/// older nor newer than it.
fn conditions(headers: &HeaderMap) -> Answer<BlobConditions> {
    let owned = |name| Ok(text(headers, name)?.map(str::to_owned));
    Ok(BlobConditions {
        if_match: owned(&header::IF_MATCH)?,
        if_none_match: owned(&header::IF_NONE_MATCH)?,
        uploaded_before_ms: time(headers, &header::IF_UNMODIFIED_SINCE)?.map(|ms| ms + 1_000),
        uploaded_after_ms: time(headers, &header::IF_MODIFIED_SINCE)?.map(|ms| ms + 999),
    })
}

/// One range of bytes. Any other header stands for the whole object, as HTTP says.
fn range(headers: &HeaderMap) -> Option<BlobRange> {
    let range = headers.get(header::RANGE)?.to_str().ok()?;
    let (from, to) = range.strip_prefix("bytes=")?.split_once('-')?;
    let number = |text: &str| text.trim().parse::<u64>().ok();
    match (from.trim(), to.trim()) {
        ("", to) => number(to).map(BlobRange::Suffix),
        (from, "") => number(from).map(BlobRange::From),
        (from, to) => {
            let (offset, last) = (number(from)?, number(to)?);
            let length = last.checked_sub(offset)?.checked_add(1)?;
            Some(BlobRange::Bounded { offset, length })
        }
    }
}

/// The record of an object as Cloudflare names it in its REST API.
fn described(record: &Value) -> Value {
    // The etag has quotes in a header only.
    let plain = |tag: &Value| {
        let tag = tag.as_str().map(|tag| tag.trim_matches('"'));
        Value::from(tag)
    };
    let date = |ms: &Value| {
        let time = ms
            .as_i64()
            .and_then(chrono::DateTime::from_timestamp_millis);
        let text = time.map(|time| time.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string());
        Value::from(text)
    };
    let mut http = record["http"].clone();
    if http["cacheExpiry"].is_i64() {
        http["cacheExpiry"] = date(&http["cacheExpiry"]);
    }
    json!({
        "key": record["key"],
        "size": record["size"],
        "etag": plain(&record["etag"]),
        "version": plain(&record["version"]),
        "last_modified": date(&record["uploaded"]),
        "http_metadata": http,
        "custom_metadata": record["custom"],
        "checksums": record["checksums"],
        "storage_class": record["storageClass"],
    })
}

/// The answer to a write, where Cloudflare calls the time `uploaded`.
fn stored(record: &Value) -> Value {
    let mut body = described(record);
    body["uploaded"] = body["last_modified"].clone();
    body
}

/// The record of an object in headers. A value that no header takes is in the JSON only.
fn describe(headers: &mut HeaderMap, record: &Value) {
    let mut set = |name: HeaderName, value: &str| {
        if let Ok(value) = HeaderValue::from_str(value) {
            headers.insert(name, value);
        }
    };
    for (name, field) in HTTP {
        if let Some(value) = record["http"][field].as_str() {
            set(name, value);
        }
    }
    if let Some(etag) = record["etag"].as_str() {
        set(header::ETAG, etag);
    }
    let date = |ms: i64| {
        let time = Duration::from_millis(u64::try_from(ms).unwrap_or(0));
        httpdate::fmt_http_date(std::time::UNIX_EPOCH + time)
    };
    if let Some(ms) = record["uploaded"].as_i64() {
        set(header::LAST_MODIFIED, &date(ms));
    }
    if let Some(ms) = record["http"]["cacheExpiry"].as_i64() {
        set(header::EXPIRES, &date(ms));
    }
    set(header::ACCEPT_RANGES, "bytes");
    set(RECORD, &objects::ascii(&described(record)));
}

fn empty(status: StatusCode) -> HttpReply {
    let mut reply = response(status, "");
    reply.headers_mut().remove(CONTENT_TYPE);
    reply
}

async fn head(bucket: &str, key: &str) -> Answer {
    let record = objects::head(bucket, key).await.map_err(read_failed)?;
    let record = record.ok_or_else(|| missing(key))?;
    let mut reply = empty(StatusCode::OK);
    describe(reply.headers_mut(), &record);
    let size = record["size"].as_u64().unwrap_or(0);
    reply
        .headers_mut()
        .insert(header::CONTENT_LENGTH, size.into());
    Ok(reply)
}

async fn get(bucket: &str, key: &str, headers: &HeaderMap) -> Answer {
    let conditions = conditions(headers)?;
    let mut range = range(headers);
    // Somebody who goes on with a download wants the rest of the same version, or else the
    // whole of the new one. The store checks the version together with the read.
    let mut read = None;
    if let Some(version) = headers.get(header::IF_RANGE).filter(|_| range.is_some()) {
        let version = version.to_str().ok().filter(|text| text.starts_with('"'));
        let same = BlobConditions {
            if_match: version.map(str::to_owned),
            ..BlobConditions::default()
        };
        if let (Some(asked), Some(_), true) = (range, version, conditions.if_match.is_none()) {
            let rest = objects::read(bucket, key, asked, &same).await;
            read = Some(rest).filter(|rest| !matches!(rest, Ok(Read::Unmet(_))));
        }
        range = range.filter(|_| read.is_some());
    }
    let status = match range {
        Some(_) => StatusCode::PARTIAL_CONTENT,
        None => StatusCode::OK,
    };
    let asked = range.unwrap_or(BlobRange::Whole);
    let read = match read {
        Some(read) => read,
        None => objects::read(bucket, key, asked, &conditions).await,
    };
    let object = match read {
        Ok(Read::Hit(object)) => object,
        Ok(Read::Missing) => return Err(missing(key)),
        Ok(Read::Unmet(record)) => {
            let read_before =
                conditions.if_match.is_none() && conditions.uploaded_before_ms.is_none();
            if !read_before {
                let status = StatusCode::PRECONDITION_FAILED;
                let error = "the condition is not met";
                return Err(Refusal::new(
                    status,
                    "precondition_failed",
                    State::NotRun,
                    error,
                ));
            }
            let mut reply = empty(StatusCode::NOT_MODIFIED);
            describe(reply.headers_mut(), &record);
            return Ok(reply);
        }
        Err(error) if status == StatusCode::PARTIAL_CONTENT => {
            // The stores have different words for a range behind the end.
            let record = objects::head(bucket, key).await.map_err(read_failed)?;
            let size = record.and_then(|record| record["size"].as_u64());
            return Err(match (range, size) {
                (Some(BlobRange::From(offset) | BlobRange::Bounded { offset, .. }), Some(size))
                    if offset >= size =>
                {
                    let status = StatusCode::RANGE_NOT_SATISFIABLE;
                    let error = format!("the object has {size} bytes");
                    Refusal::new(status, "invalid_range", State::NotRun, error)
                }
                _ => read_failed(error),
            });
        }
        Err(error) => return Err(read_failed(error)),
    };
    let Object {
        record,
        size,
        range: (offset, length),
        body,
    } = object;
    let body = body.map(|chunk| {
        let chunk = chunk.map(|bytes| Frame::data(Bytes::from(bytes)));
        chunk.map_err(std::io::Error::other)
    });
    let mut reply = Response::new(StreamBody::new(body).boxed_unsync());
    *reply.status_mut() = status;
    let headers = reply.headers_mut();
    describe(headers, &record);
    headers.insert(header::CONTENT_LENGTH, length.into());
    if status == StatusCode::PARTIAL_CONTENT {
        let last = (offset + length).saturating_sub(1);
        let range = format!("bytes {offset}-{last}/{size}");
        let range = HeaderValue::from_str(&range).expect("digits are a header value");
        headers.insert(header::CONTENT_RANGE, range);
    }
    Ok(reply)
}

/// What `celld-r2-options` can have.
#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct Options {
    custom_metadata: Option<std::collections::BTreeMap<String, String>>,
    checksums: Option<std::collections::BTreeMap<String, String>>,
}

/// The options of a write, in the shape that the binding gives them.
fn options(headers: &HeaderMap) -> Answer<Value> {
    let given = text(headers, &HeaderName::from_static(OPTIONS))?;
    let given = given.map(|given| match given.trim_start().starts_with('{') {
        true => serde_json::from_str::<Options>(given).map_err(|error| error.to_string()),
        // A list would pass for the fields in their order.
        false => Err("no JSON object".into()),
    });
    let given = given.transpose();
    let given = given
        .map_err(|error| Refusal::invalid("invalid_options", format!("{OPTIONS}: {error}")))?
        .unwrap_or_default();
    let mut options = json!({});
    if let Some(custom) = given.custom_metadata {
        options["custom"] = json!(custom);
    }
    if let Some(checksums) = given.checksums {
        options["verify"] = json!(checksums);
    }
    if let Some(class) = text(headers, &STORAGE_CLASS)? {
        if !["Standard", "InfrequentAccess"].contains(&class) {
            let error = format!("{STORAGE_CLASS} is Standard or InfrequentAccess, not {class:?}");
            return Err(Refusal::invalid("invalid_header", error));
        }
        options["storageClass"] = class.into();
    }
    for (name, field) in HTTP {
        if let Some(value) = text(headers, &name)? {
            options["http"][field] = value.into();
        }
    }
    if let Some(expires) = time(headers, &header::EXPIRES)? {
        options["http"]["cacheExpiry"] = expires.into();
    }
    let when = conditions(headers)?;
    for (field, value) in [
        ("etagMatches", when.if_match.map(Value::from)),
        ("etagDoesNotMatch", when.if_none_match.map(Value::from)),
        ("uploadedBefore", when.uploaded_before_ms.map(Value::from)),
        ("uploadedAfter", when.uploaded_after_ms.map(Value::from)),
    ] {
        if let Some(value) = value {
            options["onlyIf"][field] = value;
        }
    }
    Ok(options)
}

async fn put(bucket: &str, key: String, request: Request<Upload>) -> Answer {
    let options = options(request.headers())?;
    let length = request.body().length();
    let held = room(length.unwrap_or(u64::MAX).min(objects::PUT_MEMORY)).await?;
    let bucket = bucket.to_owned();
    // In a task of its own: when the caller goes away, the body breaks off there, and the
    // parts that are in the store already are removed.
    let written = tokio::spawn(async move {
        let _held = held;
        let body = futures_util::stream::try_unfold(request.into_body(), |mut body| async move {
            let bytes = body.next().await;
            let bytes = bytes.map_err(|refusal| refusal.error)?;
            Ok::<_, String>(bytes.map(|bytes| (bytes, body)))
        });
        objects::put(&bucket, &key, &options, length, body).await
    });
    match written.await {
        Ok(Ok(record)) => answer(stored(&record)),
        Ok(Err(error)) => Err(refusal(error)),
        Err(error) => Err(Refusal::unsure(error)),
    }
}

async fn list(bucket: &str, query: &str) -> Answer {
    let limit = number::<i64>(query, "per_page")?;
    if limit.is_some_and(|limit| !(1..=1_000).contains(&limit)) {
        return Err(Refusal::invalid("invalid_number", "per_page is 1 to 1000"));
    }
    let options = json!({
        "prefix": parameter(query, "prefix").unwrap_or_default(),
        "delimiter": parameter(query, "delimiter"),
        "cursor": parameter(query, "cursor"),
        "startAfter": parameter(query, "start_after"),
        "limit": limit,
        "include": parameter(query, "include").as_deref() == Some("1"),
    });
    let page = objects::list(bucket, &options);
    let page = page.await.map_err(read_failed)?;
    let objects = page["objects"].as_array().into_iter().flatten();
    let mut body = json!({
        "objects": objects.map(described).collect::<Vec<_>>(),
        "delimited": page["prefixes"],
        "is_truncated": page["truncated"],
    });
    if page["cursor"].is_string() {
        body["cursor"] = page["cursor"].clone();
    }
    answer(body)
}

/// An upload in parts. `?uploadId=` names it, and the store has it, so each request can
/// go to another node.
async fn upload(bucket: &str, key: &str, query: &str, request: Request<Upload>) -> Answer {
    let method = request.method().clone();
    let Some(id) = parameter(query, "uploadId") else {
        if method != hyper::Method::POST {
            return Err(Refusal::invalid(
                "no_upload_id",
                "the request needs uploadId=",
            ));
        }
        let id = objects::begin_upload(bucket, key, options(request.headers())?).await;
        return answer(json!({"key": key, "uploadId": id.map_err(refusal)?}));
    };
    match method.as_str() {
        "PUT" => {
            let number = number::<usize>(query, "partNumber")?.filter(|n| (1..=10_000).contains(n));
            let number = number.ok_or_else(|| {
                Refusal::invalid(
                    "invalid_number",
                    "the request needs partNumber=, 1 to 10000",
                )
            })?;
            let part = part(request).await?;
            let sent = objects::put_part(bucket, key, &id, number, part.0).await;
            answer(json!({"partNumber": number, "etag": sent.map_err(refusal)?}))
        }
        "POST" => {
            let parts: Value = json_body(request).await?;
            let done = objects::complete_upload(bucket, key, &id, parts).await;
            answer(stored(&done.map_err(refusal)?))
        }
        "DELETE" => {
            objects::abort_upload(bucket, key, &id)
                .await
                .map_err(refusal)?;
            answer(json!({"aborted": true}))
        }
        _ => Err(no_action()),
    }
}

/// A part, and the room that it takes: the client of the store sends it from memory.
async fn part(request: Request<Upload>) -> Answer<(Vec<Bytes>, Option<OwnedSemaphorePermit>)> {
    let most = u64::from(memory().all) * MIB;
    let too_large = || {
        let error = format!("a part has at most {most} bytes here (CELLD_DATA_SERVICES_MEMORY_MB)");
        Refusal::too_large("part_too_large", error)
    };
    let length = request.body().length().ok_or_else(|| {
        let status = StatusCode::LENGTH_REQUIRED;
        Refusal::new(
            status,
            "length_required",
            State::NotRun,
            "a part needs its length",
        )
    })?;
    if length > most {
        return Err(too_large());
    }
    let held = room(length).await?;
    let mut part = Vec::new();
    let mut body = request.into_body();
    while let Some(bytes) = body.next().await? {
        part.push(bytes);
    }
    Ok((part, held))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let pairs = pairs.iter().map(|(name, value)| {
            (
                HeaderName::from_static(name),
                HeaderValue::from_str(value).unwrap(),
            )
        });
        pairs.collect()
    }

    #[test]
    fn one_range_is_taken_and_any_other_is_the_whole() {
        let range = |text| match range(&headers(&[("range", text)])) {
            Some(BlobRange::Bounded { offset, length }) => format!("{offset}+{length}"),
            Some(BlobRange::From(offset)) => format!("{offset}.."),
            Some(BlobRange::Suffix(length)) => format!("-{length}"),
            Some(BlobRange::Whole) | None => "all".into(),
        };
        let cases = [
            ("bytes=0-0", "0+1"),
            ("bytes=5-", "5.."),
            ("bytes=-7", "-7"),
            ("bytes=9-3", "all"),
            ("bytes=0-1,4-5", "all"),
            ("bytes=0-18446744073709551615", "all"),
            ("lines=1-2", "all"),
        ];
        for (text, expected) in cases {
            assert_eq!(range(text), expected, "{text}");
        }
    }

    #[test]
    fn the_headers_and_the_options_of_a_write_are_one_request() {
        let options = |pairs: &[(&'static str, &str)]| options(&headers(pairs)).map_err(|e| e.code);
        let written = options(&[
            ("content-type", "text/plain"),
            ("expires", "Thu, 01 Jan 1970 00:00:02 GMT"),
            ("if-match", "\"a\""),
            ("cf-r2-storage-class", "InfrequentAccess"),
            (
                OPTIONS,
                r#"{"custom_metadata":{"a":"\u044f"},"checksums":{"md5":"0"}}"#,
            ),
        ]);
        let expected = json!({
            "custom": {"a": "я"},
            "verify": {"md5": "0"},
            "storageClass": "InfrequentAccess",
            "http": {"contentType": "text/plain", "cacheExpiry": 2000},
            "onlyIf": {"etagMatches": "\"a\""},
        });
        assert_eq!(written.unwrap(), expected);
        for wrong in ["[]", "[null,null]", "1", r#"{"custom":{}}"#] {
            assert_eq!(
                options(&[(OPTIONS, wrong)]),
                Err("invalid_options"),
                "{wrong}"
            );
        }
        let class = ("cf-r2-storage-class", "standard");
        assert_eq!(options(&[class]), Err("invalid_header"));
        assert_eq!(options(&[("expires", "0")]), Err("invalid_header"));
    }

    #[test]
    fn a_record_has_the_names_of_cloudflare() {
        let record = json!({
            "key": "a", "size": 1, "etag": "\"6f\"", "version": null, "uploaded": 1_798_194_000_007_i64,
            "http": {"contentType": "text/plain", "cacheExpiry": 2_000}, "custom": {"A": "b"},
            "checksums": {}, "storageClass": "Standard",
        });
        let expected = json!({
            "key": "a", "size": 1, "etag": "6f", "version": null,
            "last_modified": "2026-12-25T10:20:00.007Z",
            "http_metadata": {"contentType": "text/plain", "cacheExpiry": "1970-01-01T00:00:02.000Z"},
            "custom_metadata": {"A": "b"}, "checksums": {}, "storage_class": "Standard",
        });
        assert_eq!(described(&record), expected);
    }

    #[test]
    fn a_time_condition_counts_whole_seconds() {
        let second = "Thu, 01 Jan 1970 00:00:02 GMT";
        let when = conditions(&headers(&[
            ("if-modified-since", second),
            ("if-unmodified-since", second),
        ]));
        let when = when.ok().unwrap();
        // An object of 2.000 to 2.999 is not newer than the second, and not older.
        assert_eq!(when.uploaded_after_ms, Some(2_999));
        assert_eq!(when.uploaded_before_ms, Some(3_000));
    }
}
