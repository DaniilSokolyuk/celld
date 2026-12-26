// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Uploads in parts that live in the object store alone. Every call names the upload by
//! the id that the store gave it, so any node can go on with it, also after a restart,
//! as on Cloudflare.
//!
//! `object_store` 0.12 opens an upload either with the attributes of the object and
//! keeps the id to itself, or gives the id and takes no attributes. So the opening goes
//! the first way, and [`ReadUploadId`] reads the id from the answer. Azure has no such
//! id: its uploads stay in the memory of a node, see `js/r2_ops.rs`.

use crate::bucket::{BlobAttributes, Bucket};
use anyhow::{anyhow, Context as _};
use async_trait::async_trait;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
};
use object_store::multipart::{MultipartStore, PartId};
use object_store::{ClientConfigKey, ClientOptions, Error, PutMultipartOptions, PutPayload};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// Goes with the request that opens an upload, and comes back with the id.
#[derive(Clone, Debug, Default)]
pub(crate) struct UploadIdSlot(Arc<OnceLock<String>>);

impl UploadIdSlot {
    pub(crate) fn fill(&self, id: String) {
        let _ = self.0.set(id);
    }
}

/// The HTTP client of `object_store` as its own connector builds it, except that the names
/// go through [`crate::names`]. It looks only at the answer to a request that carries an
/// [`UploadIdSlot`].
#[derive(Debug)]
pub(crate) struct ReadUploadId;

impl HttpConnector for ReadUploadId {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let client = client(options).map_err(|error| Error::Generic {
            store: "HTTP client",
            source: error.into(),
        })?;
        Ok(HttpClient::new(ReadingClient(HttpClient::new(client))))
    }
}

/// `object_store` 0.12 takes no resolver, and its own client asks for a name on Tokio's
/// blocking threads. This one has the options that `bucket.rs` sets, that `object_store`
/// changes for the endpoints of credentials, and that differ from reqwest's by default.
fn client(options: &ClientOptions) -> anyhow::Result<reqwest::Client> {
    let text = |key| options.get_config_value(&key);
    let time = |key| -> anyhow::Result<Option<Duration>> {
        let time = text(key).map(|time| humantime::parse_duration(&time));
        time.transpose().context("time of an object store client")
    };
    let is_on = |key| text(key).is_some_and(|value| value == "true");
    let mut client = crate::names::of_node(reqwest::Client::builder())
        .user_agent(text(ClientConfigKey::UserAgent).unwrap_or_else(|| "object_store".into()))
        .https_only(!is_on(ClientConfigKey::AllowHttp))
        // Compression would change the length of an object.
        .no_gzip()
        .no_brotli()
        .no_zstd()
        .no_deflate();
    if is_on(ClientConfigKey::Http1Only) {
        client = client.http1_only();
    }
    if let Some(time) = time(ClientConfigKey::Timeout)? {
        client = client.timeout(time);
    }
    if let Some(time) = time(ClientConfigKey::ConnectTimeout)? {
        client = client.connect_timeout(time);
    }
    if let Some(time) = time(ClientConfigKey::PoolIdleTimeout)? {
        client = client.pool_idle_timeout(time);
    }
    Ok(client.build()?)
}

#[derive(Debug)]
struct ReadingClient(HttpClient);

#[async_trait]
impl HttpService for ReadingClient {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let slot = request.extensions().get::<UploadIdSlot>().cloned();
        let response = self.0.execute(request).await?;
        let Some(slot) = slot.filter(|_| response.status().is_success()) else {
            return Ok(response);
        };
        let (head, body) = response.into_parts();
        let body = body.bytes().await?;
        if let Some(id) = upload_id_of(&body) {
            slot.fill(id);
        }
        Ok(HttpResponse::from_parts(head, body.into()))
    }
}

fn upload_id_of(body: &[u8]) -> Option<String> {
    let (_, rest) = std::str::from_utf8(body).ok()?.split_once("<UploadId>")?;
    let (id, _) = rest.split_once("</UploadId>")?;
    Some(id.trim().to_owned())
}

/// Whether a store can have given this id. The id comes back from the application, and
/// nothing that could end a query or an XML element goes to the store.
fn is_upload_id(id: &str) -> bool {
    (1..=1024).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && !b"<>&\"'?#%\\".contains(&byte))
}

/// An upload as the application names it: a mark that celld made, and the id of the store.
///
/// The mark goes into the record of the object. After a completion whose answer was lost
/// it says whether the object under the key is the one of this upload.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct UploadName {
    pub(crate) mark: String,
    store: String,
}

impl UploadName {
    pub(crate) fn parse(name: &str) -> Result<Self, String> {
        name.split_once('.')
            .filter(|(mark, id)| {
                mark.len() == 32 && mark.bytes().all(|b| b.is_ascii_hexdigit()) && is_upload_id(id)
            })
            .map(|(mark, id)| Self {
                mark: mark.to_owned(),
                store: id.to_owned(),
            })
            .ok_or_else(|| NO_SUCH_UPLOAD.to_owned())
    }
}

impl std::fmt::Display for UploadName {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}.{}", self.mark, self.store)
    }
}

// The errors of Cloudflare R2, with their numbers.
pub(crate) const NO_SUCH_UPLOAD: &str = "The specified multipart upload does not exist. (10024)";
const INVALID_PART: &str = "One or more of the specified parts could not be found. (10025)";
const TOO_SMALL: &str =
    "Your proposed upload is smaller than the minimum allowed object size. (10011)";

/// What the store says about an upload, in the words of R2 where R2 has some.
fn refusal(upload: &UploadName, error: object_store::Error) -> String {
    let error = anyhow::Error::from(error);
    let text = format!("{error:#}");
    let says = |code: &str| text.contains(&format!("<Code>{code}</Code>"));
    let missing = matches!(error.downcast_ref(), Some(Error::NotFound { .. }));
    // RustFS and MinIO keep an upload in a directory with its name. One that no file
    // system takes was never there, and they have errors of their own for it.
    let unnamable =
        upload.store.len() > 255 && (says("InvalidArgument") || says("XMinioInvalidObjectName"));
    if says("NoSuchUpload") || unnamable || (missing && !says("NoSuchBucket")) {
        NO_SUCH_UPLOAD.to_owned()
    } else if says("InvalidPart") {
        INVALID_PART.to_owned()
    } else if says("EntityTooSmall") {
        TOO_SMALL.to_owned()
    } else {
        text
    }
}

/// One entry of the list that `complete` takes.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct UploadedPart {
    pub(crate) part_number: usize,
    #[serde(default)]
    pub(crate) etag: String,
}

/// The list for the store, in the order of the numbers.
pub(crate) fn part_ids(mut parts: Vec<UploadedPart>) -> Result<Vec<PartId>, String> {
    parts.sort_by_key(|part| part.part_number);
    for (at, part) in parts.iter().enumerate() {
        if part.etag.is_empty() {
            return Err(format!(
                "R2 multipart complete: part {} has no etag; give the answer of uploadPart",
                part.part_number
            ));
        }
        // `object_store` numbers the parts by their place in the list.
        if part.part_number != at + 1 {
            return Err(format!(
                "R2 multipart complete: celld takes the parts 1, 2, 3 without a gap, and the \
                 list has part {} in place {}",
                part.part_number,
                at + 1
            ));
        }
    }
    let quoted = |etag: String| match etag.starts_with(['"', '<']) {
        true => etag,
        false => format!("\"{etag}\""),
    };
    let ids = parts.into_iter().map(|part| PartId {
        content_id: quoted(part.etag),
    });
    Ok(ids.collect())
}

impl Bucket {
    /// Open an upload that lives in the store.
    pub(crate) async fn open_upload(
        &self,
        key: &str,
        attributes: &BlobAttributes,
        mark: String,
    ) -> anyhow::Result<UploadName> {
        let slot = UploadIdSlot::default();
        let mut options = PutMultipartOptions {
            attributes: attributes.write(self.backend),
            ..PutMultipartOptions::default()
        };
        options.extensions.insert(slot.clone());
        let answer = self
            .store
            .put_multipart_opts(&self.blob_path(key), options)
            .await
            .map(drop)
            .with_context(|| format!("begin multipart {key}"));
        let id = slot.0.get().filter(|id| is_upload_id(id)).cloned();
        match (answer, id) {
            (Ok(()), Some(store)) => Ok(UploadName { mark, store }),
            (Err(error), None) => Err(error),
            // Nobody can name this upload, so nobody can end it.
            (answer, _) => {
                tracing::warn!(
                    event = "r2_upload_without_an_id",
                    key,
                    "the store opened an upload and gave no id that can be used; it stays open \
                     until a lifecycle rule of the bucket ends it"
                );
                Err(answer.err().unwrap_or_else(|| {
                    anyhow!("the store opened a multipart upload of {key} without an UploadId")
                }))
            }
        }
    }

    /// Send one part, and answer its etag.
    pub(crate) async fn put_upload_part(
        &self,
        store: &dyn MultipartStore,
        key: &str,
        upload: &UploadName,
        number: usize,
        bytes: PutPayload,
    ) -> Result<String, String> {
        let part = store
            .put_part(&self.blob_path(key), &upload.store, number - 1, bytes)
            .await
            .map_err(|error| refusal(upload, error))?;
        let etag = part.content_id;
        let bare = etag.strip_prefix('"').and_then(|e| e.strip_suffix('"'));
        Ok(bare.map_or_else(|| etag.clone(), str::to_owned))
    }

    pub(crate) async fn complete_upload(
        &self,
        store: &dyn MultipartStore,
        key: &str,
        upload: &UploadName,
        parts: Vec<PartId>,
    ) -> Result<(), String> {
        store
            .complete_multipart(&self.blob_path(key), &upload.store, parts)
            .await
            .map(drop)
            .map_err(|error| refusal(upload, error))
    }

    /// End an upload. One that has ended already is what the caller wants.
    pub(crate) async fn abort_upload(
        &self,
        store: &dyn MultipartStore,
        key: &str,
        upload: &UploadName,
    ) -> Result<(), String> {
        let ended = store
            .abort_multipart(&self.blob_path(key), &upload.store)
            .await;
        match ended.map_err(|error| refusal(upload, error)) {
            Err(error) if error != NO_SUCH_UPLOAD => Err(error),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MARK: &str = "0123456789abcdef0123456789abcdef";

    /// The lease of the node counts on the times that `bucket.rs` sets.
    #[tokio::test]
    async fn the_client_keeps_the_options_of_the_bucket() {
        let options = ClientOptions::new()
            .with_timeout(Duration::from_millis(300))
            .with_connect_timeout(Duration::from_secs(3))
            .with_pool_idle_timeout(Duration::from_secs(3));
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", silent.local_addr().unwrap());
        let https_only = client(&options).unwrap().get(&url).send().await;
        assert!(https_only.unwrap_err().is_builder());
        let client = client(&options.with_allow_http(true)).unwrap();
        let error = client.get(&url).send().await.unwrap_err();
        assert!(error.is_timeout(), "{error:?}");
    }

    #[test]
    fn only_a_name_of_ours_goes_to_the_store() {
        let good = format!("{MARK}.2~a.b-c_d/e+f=");
        assert_eq!(UploadName::parse(&good).unwrap().to_string(), good);
        let long = "x".repeat(1025);
        for id in [
            "",
            "a b",
            "a&partNumber=1",
            "a#b",
            "a?b",
            "a%26",
            "<a>",
            "a\"b",
            "ä",
            &long,
        ] {
            let name = format!("{MARK}.{id}");
            assert_eq!(UploadName::parse(&name), Err(NO_SUCH_UPLOAD.into()), "{id}");
        }
        // The count of an older release, and a mark that is none.
        for name in ["1", "", "x.id", &format!("{MARK}id")] {
            assert_eq!(
                UploadName::parse(name),
                Err(NO_SUCH_UPLOAD.into()),
                "{name}"
            );
        }
    }

    #[test]
    fn an_answer_without_an_id_gives_none() {
        let body = b"<Result><Key>a</Key><UploadId>VX~1.b</UploadId></Result>";
        assert_eq!(upload_id_of(body).as_deref(), Some("VX~1.b"));
        for body in [&b"<Result></Result>"[..], b"<UploadId>half", b"\xff"] {
            assert_eq!(upload_id_of(body), None);
        }
        assert!(!is_upload_id(
            &upload_id_of(b"<UploadId></UploadId>").unwrap()
        ));
    }

    #[test]
    fn a_list_of_parts_is_in_order_and_without_gaps() {
        let list = |parts: &[(usize, &str)]| {
            let parts = parts.iter().map(|(part_number, etag)| UploadedPart {
                part_number: *part_number,
                etag: (*etag).to_owned(),
            });
            part_ids(parts.collect()).map(|ids| {
                let ids = ids.into_iter().map(|id| id.content_id);
                ids.collect::<Vec<_>>()
            })
        };
        let sorted = list(&[(2, "b"), (1, "\"a\"")]).unwrap();
        assert_eq!(sorted, ["\"a\"", "\"b\""]);
        assert!(list(&[(1, "a"), (3, "c")]).unwrap_err().contains("gap"));
        assert!(list(&[(1, "a"), (1, "b")]).unwrap_err().contains("gap"));
        assert!(list(&[(1, "")]).unwrap_err().contains("no etag"));
    }
}
