// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The objects of an `r2_buckets` binding for a caller that is not the application. The
//! key, the record and the choice between one request and an upload in parts are the ones
//! of the binding, from `r2_store`. Bodies pass through as streams.

use bytes::Bytes;
use futures_util::stream::BoxStream;
use futures_util::{Stream, StreamExt as _};
use object_store::PutPayload;
use serde_json::Value;

pub use crate::bucket::{BlobConditions, BlobRange};
use crate::bucket::{BlobMeta, BlobRead};
use crate::js::r2_ops;
use crate::r2_store::{self, blob_key, object_json, store, STREAM_PART};
use crate::r2_upload::{part_ids, UploadName, UploadedPart};

/// What a write holds in memory at most: the part that goes out, and the next one.
pub const PUT_MEMORY: u64 = 2 * STREAM_PART as u64;

/// Why a call did not succeed, and what is left of it.
#[derive(Debug)]
pub enum Error {
    /// It was refused before it changed anything.
    Refused(&'static str, String),
    /// It ran, and nothing of it is left.
    Undone(String),
    /// The store gave no answer that says what became of it.
    Unsure(String),
}

pub enum Read {
    Missing,
    /// The condition of the request refused the object with this record.
    Unmet(Value),
    Hit(Object),
}

pub struct Object {
    pub record: Value,
    pub size: u64,
    /// The part of the object that `body` has: offset and length.
    pub range: (u64, u64),
    pub body: BoxStream<'static, Result<Vec<u8>, String>>,
}

fn record(key: &str, meta: &BlobMeta) -> Value {
    object_json(key, meta, None)
}

/// The record as a header takes it.
pub fn ascii(record: &Value) -> String {
    r2_store::ascii_json(record)
}

pub async fn head(bucket: &str, key: &str) -> Result<Option<Value>, String> {
    let meta = r2_store::head(bucket, key).await?;
    Ok(meta.map(|meta| record(key, &meta)))
}

pub async fn read(
    bucket: &str,
    key: &str,
    range: BlobRange,
    conditions: &BlobConditions,
) -> Result<Read, String> {
    Ok(
        match r2_store::read(bucket, key, range, conditions).await? {
            BlobRead::Missing => Read::Missing,
            BlobRead::Unmet(meta) => Read::Unmet(record(key, &meta)),
            BlobRead::Hit(blob) => Read::Hit(Object {
                record: record(key, &blob.meta),
                size: blob.meta.size,
                range: blob.range,
                body: blob.body,
            }),
        },
    )
}

/// A key that R2 can have. Each write checks it here, and a read before it asks the store.
pub fn check_key(key: &str) -> Result<(), Error> {
    match key.len() {
        1..=1024 => Ok(()),
        length => Err(Error::Refused(
            "invalid_key",
            format!("a key has 1 to 1024 bytes, not {length}"),
        )),
    }
}

/// Write an object, and answer its record. `options` is `R2PutOptions` as the binding
/// normalizes it. The caller lets this run to its end also when its client went away:
/// `body` ends with an error then, and the parts that are in the store go.
pub async fn put(
    bucket: &str,
    key: &str,
    options: &Value,
    length: Option<u64>,
    body: impl Stream<Item = Result<Bytes, String>> + Send,
) -> Result<Value, Error> {
    check_key(key)?;
    let refused = |code, error: String| Err(Error::Refused(code, error));
    let too_large = |size: u64| options.get("onlyIf").is_some() && size > STREAM_PART as u64;
    let no_condition = || {
        let error = format!(
            "a condition works for a write of at most {STREAM_PART} bytes, because the store \
             takes none for an upload in parts"
        );
        refused("condition_not_possible", error)
    };
    if length.is_some_and(too_large) {
        return no_condition();
    }
    let put = r2_store::open_put(bucket.to_owned(), key.to_owned(), &options.to_string());
    let mut put = match put {
        Ok(put) => put,
        Err(error) => {
            let invalid = |error| Error::Refused("invalid_options", error);
            return Err(write_error(error, invalid));
        }
    };
    let mut body = std::pin::pin!(body);
    let mut broken = None;
    let mut size = 0;
    while let Some(chunk) = body.next().await {
        size += chunk.as_ref().map_or(0, |chunk| chunk.len() as u64);
        // Without a length it shows only now. No part has gone out yet.
        if too_large(size) {
            return no_condition();
        }
        let pushed = match chunk {
            Ok(chunk) => put.push(chunk.into()).await,
            Err(error) => Err(format!("the body broke off: {error}")),
        };
        if let Err(error) = pushed {
            broken = Some(error);
            break;
        }
    }
    if let Some(error) = broken {
        if let Some(mut upload) = put.upload.take() {
            if let Err(error) = upload.abort().await {
                tracing::warn!(%error, key, "the parts of a failed R2 write could not be removed");
            }
        }
        return Err(write_error(error, Error::Undone));
    }
    let done = put.finish().await.map_err(|error| {
        // The words of a checksum that does not match. Nothing is written then.
        match error.starts_with("R2 put: ") {
            true => Error::Refused("checksum_mismatch", error),
            false => write_error(error, Error::Unsure),
        }
    })?;
    let mut done = json_of(&done)?;
    match done["stored"] == true {
        true => Ok(done["object"].take()),
        false => refused("precondition_failed", "the condition is not met".into()),
    }
}

/// The metadata is too long for R2, or already for the store, which can take less: S3
/// has 2 KB. Neither has written anything.
fn metadata_too_large(error: &str) -> bool {
    error.contains("(10012)") || error.contains("MetadataTooLarge")
}

fn write_error(error: String, other: fn(String) -> Error) -> Error {
    match metadata_too_large(&error) {
        true => Error::Refused("metadata_too_large", error),
        false => other(error),
    }
}

fn json_of(text: &str) -> Result<Value, Error> {
    serde_json::from_str(text).map_err(|error| Error::Unsure(error.to_string()))
}

/// Remove objects. One that is not there counts as removed.
pub async fn delete(bucket: &str, keys: &[String]) -> Result<(), Error> {
    for key in keys {
        check_key(key)?;
    }
    let deleted = r2_store::delete(bucket, keys).await;
    deleted.map_err(Error::Unsure)
}

/// One page of the list. `options` is `R2ListOptions` as the binding normalizes it.
pub async fn list(bucket: &str, options: &Value) -> Result<Value, String> {
    r2_store::list(bucket, &options.to_string()).await
}

// ---- uploads in parts ----------------------------------------------------

/// What the store says about an upload, with the code of it.
fn upload_error(error: String) -> Error {
    let says = |number: &str| error.contains(number);
    let code = match () {
        () if says("(10024)") => "no_such_upload",
        () if says("(10025)") => "no_such_part",
        () if says("(10011)") => "part_too_small",
        () => return Error::Unsure(error),
    };
    Error::Refused(code, error)
}

fn store_of_uploads() -> Result<(), Error> {
    let store = store().map_err(Error::Undone)?;
    match store.uploads.is_some() {
        true => Ok(()),
        false => Err(Error::Refused(
            "not_supported",
            "this object store keeps no uploads that every node can go on with".into(),
        )),
    }
}

pub async fn begin_upload(bucket: &str, key: &str, options: Value) -> Result<String, Error> {
    check_key(key)?;
    store_of_uploads()?;
    if options.get("onlyIf").is_some() || options.get("verify").is_some() {
        let error = "an upload in parts takes no condition and no checksum";
        return Err(Error::Refused("condition_not_possible", error.into()));
    }
    let options = serde_json::from_value(options)
        .map_err(|error| Error::Refused("invalid_options", error.to_string()))?;
    let opened = r2_ops::open_in_store(bucket, key, options).await;
    // An upload that nobody can name is no object.
    opened.map_err(|error| write_error(error, Error::Undone))
}

/// Send one part, and answer its etag. The client of the store takes a part only as a
/// whole, so the caller holds it in memory.
pub async fn put_part(
    bucket: &str,
    key: &str,
    upload: &str,
    number: usize,
    part: Vec<Bytes>,
) -> Result<String, Error> {
    check_key(key)?;
    store_of_uploads()?;
    let store = store().map_err(Error::Undone)?;
    let uploads = store.uploads.as_ref().expect("checked above");
    let upload = UploadName::parse(upload).map_err(upload_error)?;
    let key = blob_key(bucket, key);
    let part = PutPayload::from_iter(part);
    let sent = store.put_upload_part(uploads.as_ref(), &key, &upload, number, part);
    sent.await.map_err(upload_error)
}

/// Make the object of the parts, and answer its record. This can be repeated.
pub async fn complete_upload(
    bucket: &str,
    key: &str,
    upload: &str,
    parts: Value,
) -> Result<Value, Error> {
    check_key(key)?;
    store_of_uploads()?;
    let invalid = |error: String| Error::Refused("invalid_parts", error);
    let read = |parts| {
        serde_json::from_value::<Vec<UploadedPart>>(parts)
            .map_err(|error| invalid(error.to_string()))
    };
    // Only to refuse a wrong list as such.
    part_ids(read(parts.clone())?).map_err(invalid)?;
    let done = r2_ops::complete_in_store(bucket, key, upload, read(parts)?).await;
    json_of(&done.map_err(upload_error)?)
}

/// End an upload. One that is not there has ended.
pub async fn abort_upload(bucket: &str, key: &str, upload: &str) -> Result<(), Error> {
    check_key(key)?;
    store_of_uploads()?;
    let store = store().map_err(Error::Undone)?;
    let uploads = store.uploads.as_ref().expect("checked above");
    let upload = UploadName::parse(upload).map_err(upload_error)?;
    let key = blob_key(bucket, key);
    let ended = store.abort_upload(uploads.as_ref(), &key, &upload).await;
    ended.map_err(upload_error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_that_the_store_does_not_take_is_the_fault_of_the_request() {
        let s3 = "Client error with status 400 Bad Request: <Error><Code>MetadataTooLarge</Code>";
        for error in [s3, "put: too large (10012)"] {
            let error = write_error(error.into(), Error::Unsure);
            assert!(matches!(error, Error::Refused("metadata_too_large", _)));
        }
        let other = write_error("connection reset".into(), Error::Unsure);
        assert!(matches!(other, Error::Unsure(_)));
    }
}
