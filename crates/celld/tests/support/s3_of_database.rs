// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! A bucket in memory that speaks S3, writes down every request, and can be slow or
//! refuse some of them. Real nodes use it through `S3_ENDPOINT`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::Response;
use md5::Digest as _;

pub const BUCKET: &str = "test-bucket";

/// One request: `PUT` for a plain write, `CAS` for a conditional one, `PART`, `BEGIN`,
/// `COMPLETE` and `ABORT` for an upload in parts, and `LIST` for each page.
#[derive(Clone, Debug)]
pub struct Call {
    pub op: &'static str,
    /// The key, or the prefix of a listing.
    pub key: String,
    /// The bytes of the body, sent or received.
    pub bytes: u64,
    /// The number of a `PART`, from 1.
    #[allow(dead_code)]
    pub part: u32,
}

impl Call {
    /// S3 bills these like an upload, a `GET` at a twelfth of it, and a delete not.
    pub fn is_class_a(&self) -> bool {
        !matches!(self.op, "GET" | "HEAD" | "DELETE" | "ABORT")
    }

    pub fn is_read(&self) -> bool {
        matches!(self.op, "GET" | "HEAD")
    }
}

#[derive(Clone, Copy, Debug)]
#[allow(dead_code)] // Each suite uses some of them.
pub enum Fault {
    None,
    /// Carry the request out, and answer after this time.
    Slow(Duration),
    /// Carry the request out after this time, also when nobody waits for it any more.
    Late(Duration),
    /// Answer 503 and do nothing.
    Refuse,
    /// Answer 400 with this code, and do nothing.
    Deny(&'static str),
    /// Carry the request out, and answer 503.
    Lose,
    /// Do nothing, and answer 200 with this body.
    Say(&'static str),
    /// Carry the request out, and answer once the rule says something else.
    Hold,
    /// Carry the request out, and break the answer off after so many bytes of its body.
    Break(usize),
}

type Rule = Box<dyn Fn(&Call) -> Fault + Send>;

#[derive(Clone)]
struct Object {
    body: Bytes,
    etag: u64,
    modified: SystemTime,
    metadata: Vec<(String, String)>,
}

/// An upload in parts. It belongs to its key, and has the metadata of the object.
struct Upload {
    key: String,
    headers: HeaderMap,
    parts: BTreeMap<u32, (String, Bytes)>,
}

#[derive(Default)]
struct Inner {
    objects: BTreeMap<String, Object>,
    uploads: BTreeMap<String, Upload>,
    next: u64,
    calls: Vec<Call>,
}

#[derive(Clone)]
pub struct S3 {
    inner: Arc<Mutex<Inner>>,
    rule: Arc<Mutex<Option<Rule>>>,
    pub endpoint: String,
    client: celld::bucket::Bucket,
}

/// One for each store. On macOS a new client asks the system for its certificates, which
/// can take a second beside other tests and blocks the thread: the time of a test runs out.
fn client(endpoint: &str) -> celld::bucket::Bucket {
    let credentials = celld::bucket::StaticCredentials {
        access_key_id: "id".into(),
        secret_access_key: "secret".into(),
        session_token: None,
    };
    let credentials = Some(credentials);
    celld::bucket::Bucket::open(BUCKET, Some(endpoint), "us-east-1", credentials, None).unwrap()
}

impl S3 {
    pub async fn serve() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let s3 = Self {
            inner: Arc::default(),
            rule: Arc::default(),
            client: client(&endpoint),
            endpoint,
        };
        let app = axum::Router::new()
            .fallback(answer)
            .layer(DefaultBodyLimit::disable())
            .with_state(s3.clone());
        tokio::spawn(async move { axum::serve(listener, app).await });
        s3
    }

    pub fn env(&self) -> [(&str, &str); 4] {
        [
            ("S3_ENDPOINT", &self.endpoint),
            ("AWS_REGION", "us-east-1"),
            ("AWS_ACCESS_KEY_ID", "id"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
        ]
    }

    pub fn open(&self) -> celld::bucket::Bucket {
        self.client.clone()
    }

    /// The requests since the last call of this.
    pub fn take_calls(&self) -> Vec<Call> {
        std::mem::take(&mut self.inner.lock().unwrap().calls)
    }

    pub fn keys(&self, prefix: &str) -> Vec<String> {
        let inner = self.inner.lock().unwrap();
        let keys = inner.objects.keys().filter(|key| key.starts_with(prefix));
        keys.cloned().collect()
    }

    /// The uploads in parts that nobody has completed or aborted.
    #[allow(dead_code)]
    pub fn open_uploads(&self) -> usize {
        self.inner.lock().unwrap().uploads.len()
    }

    pub fn misbehave(&self, rule: impl Fn(&Call) -> Fault + Send + 'static) {
        *self.rule.lock().unwrap() = Some(Box::new(rule));
    }

    pub fn behave(&self) {
        *self.rule.lock().unwrap() = None;
    }
}

struct Request {
    call: Call,
    query: BTreeMap<String, String>,
    headers: HeaderMap,
    body: Bytes,
}

async fn answer(
    State(s3): State<S3>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let url = reqwest::Url::parse(&format!("http://s3{uri}")).unwrap();
    let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
    let path = percent_encoding::percent_decode_str(url.path())
        .decode_utf8()
        .unwrap();
    let mut key = path
        .trim_start_matches('/')
        .trim_start_matches(BUCKET)
        .trim_start_matches('/')
        .to_owned();
    let conditional = headers.contains_key("if-match") || headers.contains_key("if-none-match");
    let op = match method.as_str() {
        "GET" if query.contains_key("list-type") => {
            key = query.get("prefix").cloned().unwrap_or_default();
            "LIST"
        }
        "GET" => "GET",
        "HEAD" => "HEAD",
        "PUT" if query.contains_key("partNumber") => "PART",
        "PUT" if conditional => "CAS",
        "PUT" => "PUT",
        "POST" if query.contains_key("uploads") => "BEGIN",
        "POST" if query.contains_key("uploadId") => "COMPLETE",
        // A list of keys. One request, which costs nothing.
        "POST" | "DELETE" if !query.contains_key("uploadId") => "DELETE",
        _ => "ABORT",
    };
    let call = Call {
        op,
        key,
        bytes: body.len() as u64,
        part: (query.get("partNumber")).map_or(0, |part| part.parse().unwrap()),
    };
    let fault = {
        let rule = s3.rule.lock().unwrap();
        rule.as_ref().map_or(Fault::None, |rule| rule(&call))
    };
    let asked = call.clone();
    let request = Request {
        call,
        query,
        headers,
        body,
    };
    if let Fault::Late(time) = fault {
        s3.inner.lock().unwrap().calls.push(request.call.clone());
        let s3 = s3.clone();
        let work = tokio::spawn(async move {
            tokio::time::sleep(time).await;
            s3.inner.lock().unwrap().carry_out(&request)
        });
        let (status, extra, answer) = work.await.unwrap();
        let mut response = Response::builder().status(status);
        for (name, value) in extra {
            response = response.header(name, value);
        }
        return response.body(answer.into()).unwrap();
    }
    let (status, extra, answer) = {
        let mut inner = s3.inner.lock().unwrap();
        let answered = match fault {
            Fault::Refuse => plain(StatusCode::SERVICE_UNAVAILABLE),
            Fault::Say(body) => {
                let (status, _, body) = xml(body.to_owned());
                (status, vec![etag(0)], body)
            }
            Fault::Deny(code) => refuse(StatusCode::BAD_REQUEST, code),
            Fault::Lose => {
                inner.carry_out(&request);
                plain(StatusCode::SERVICE_UNAVAILABLE)
            }
            Fault::None | Fault::Slow(_) | Fault::Hold | Fault::Break(_) | Fault::Late(_) => {
                inner.carry_out(&request)
            }
        };
        let mut call = request.call;
        call.bytes = call.bytes.max(answered.2.len() as u64);
        inner.calls.push(call);
        answered
    };
    if let Fault::Slow(time) = fault {
        tokio::time::sleep(time).await;
    }
    let held = |s3: &S3| {
        let rule = s3.rule.lock().unwrap();
        (rule.as_ref()).is_some_and(|rule| matches!(rule(&asked), Fault::Hold))
    };
    while held(&s3) {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let mut response = Response::builder().status(status);
    for (name, value) in extra {
        response = response.header(name, value);
    }
    if let Fault::Break(at) = fault {
        if at < answer.len() {
            let cut = futures_util::stream::iter([
                Ok(answer.slice(..at)),
                Err(std::io::Error::other("cut")),
            ]);
            return response
                .header("content-length", answer.len())
                .body(axum::body::Body::from_stream(cut))
                .unwrap();
        }
    }
    response.body(answer.into()).unwrap()
}

type Answer = (StatusCode, Vec<(String, String)>, Bytes);

fn plain(status: StatusCode) -> Answer {
    (status, Vec::new(), Bytes::new())
}

fn xml(text: String) -> Answer {
    (StatusCode::OK, Vec::new(), text.into())
}

fn refuse(status: StatusCode, code: &str) -> Answer {
    let body = format!("<Error><Code>{code}</Code></Error>");
    (status, Vec::new(), body.into())
}

/// A key as XML has it, and back.
fn escaped(key: &str) -> String {
    let key = key.replace('&', "&amp;").replace('<', "&lt;");
    key.replace('>', "&gt;")
}

fn unescaped(text: &str) -> String {
    let marks = [
        ("&lt;", "<"),
        ("&gt;", ">"),
        ("&quot;", "\""),
        ("&apos;", "'"),
        ("&#39;", "'"),
    ];
    let text = marks
        .iter()
        .fold(text.to_owned(), |text, (is, mark)| text.replace(is, mark));
    text.replace("&amp;", "&")
}

fn etag(object: u64) -> (String, String) {
    ("ETag".into(), format!("\"{object}\""))
}

impl Inner {
    fn carry_out(&mut self, request: &Request) -> Answer {
        let key = &request.call.key;
        // An upload is only there under its own key.
        let upload = request.query.get("uploadId").cloned().unwrap_or_default();
        // RustFS and MinIO cannot have a longer one.
        if upload.len() > 255 {
            return refuse(StatusCode::BAD_REQUEST, "InvalidArgument");
        }
        let is_open = self.uploads.get(&upload).is_some_and(|u| u.key == *key);
        if matches!(request.call.op, "PART" | "COMPLETE" | "ABORT") && !is_open {
            return refuse(StatusCode::NOT_FOUND, "NoSuchUpload");
        }
        match request.call.op {
            "LIST" => self.list(&request.query),
            "GET" | "HEAD" => self.read(key, &request.headers),
            "PUT" | "CAS" => {
                let current = self.objects.get(key).map(|object| object.etag);
                let header = |name| request.headers.get(name).and_then(|v| v.to_str().ok());
                let wanted = header("if-match").map(|etag| etag.trim_matches('"').parse().ok());
                if (header("if-none-match").is_some() && current.is_some())
                    || wanted.is_some_and(|wanted| wanted != current)
                {
                    return plain(StatusCode::PRECONDITION_FAILED);
                }
                let etag = self.put(key, request.body.clone(), &request.headers);
                (StatusCode::OK, vec![etag], Bytes::new())
            }
            "BEGIN" => {
                self.next += 1;
                let id = format!("{}~x.Y_z-", self.next);
                let upload = Upload {
                    key: key.clone(),
                    headers: request.headers.clone(),
                    parts: BTreeMap::new(),
                };
                self.uploads.insert(id.clone(), upload);
                xml(format!(
                    "<InitiateMultipartUploadResult><UploadId>{id}</UploadId>\
                     </InitiateMultipartUploadResult>"
                ))
            }
            "PART" => {
                let part: u32 = request.query["partNumber"].parse().unwrap();
                let etag = format!("\"{:x}\"", md5::Md5::digest(&request.body));
                let parts = &mut self.uploads.get_mut(&upload).unwrap().parts;
                parts.insert(part, (etag.clone(), request.body.clone()));
                let etag = ("ETag".to_owned(), etag);
                (StatusCode::OK, vec![etag], Bytes::new())
            }
            "COMPLETE" => {
                let list = String::from_utf8_lossy(&request.body).replace("&quot;", "\"");
                let named = |part: &str, name: &str| {
                    let (_, rest) = part.split_once(&format!("<{name}>")).unwrap();
                    rest.split_once('<').unwrap().0.to_owned()
                };
                let mut body = Vec::new();
                let mut last_was_small = false;
                for part in list.split("<Part>").skip(1) {
                    if last_was_small {
                        return refuse(StatusCode::BAD_REQUEST, "EntityTooSmall");
                    }
                    let number: u32 = named(part, "PartNumber").parse().unwrap();
                    match self.uploads[&upload].parts.get(&number) {
                        Some((etag, bytes)) if *etag == named(part, "ETag") => {
                            body.extend_from_slice(bytes);
                            last_was_small = bytes.len() < 5 << 20;
                        }
                        _ => return refuse(StatusCode::BAD_REQUEST, "InvalidPart"),
                    }
                }
                let upload = self.uploads.remove(&upload).unwrap();
                let (_, etag) = self.put(key, body.into(), &upload.headers);
                xml(format!(
                    "<CompleteMultipartUploadResult><ETag>{etag}</ETag>\
                     </CompleteMultipartUploadResult>"
                ))
            }
            "ABORT" => {
                self.uploads.remove(&upload);
                plain(StatusCode::NO_CONTENT)
            }
            "DELETE" if request.query.contains_key("delete") => {
                let body = String::from_utf8_lossy(&request.body).into_owned();
                let mut gone = String::new();
                for part in body.split("<Key>").skip(1) {
                    let key = part.split("</Key>").next().unwrap();
                    self.objects.remove(&unescaped(key));
                    gone += &format!("<Deleted><Key>{key}</Key></Deleted>");
                }
                xml(format!("<DeleteResult>{gone}</DeleteResult>"))
            }
            _ => {
                self.objects.remove(key);
                plain(StatusCode::NO_CONTENT)
            }
        }
    }

    fn put(&mut self, key: &str, body: Bytes, headers: &HeaderMap) -> (String, String) {
        self.next += 1;
        let metadata = headers
            .iter()
            .filter(|(name, _)| name.as_str().starts_with("x-amz-meta-") || *name == "content-type")
            .map(|(name, value)| (name.to_string(), value.to_str().unwrap().to_owned()))
            .collect();
        let object = Object {
            body,
            etag: self.next,
            modified: SystemTime::now(),
            metadata,
        };
        self.objects.insert(key.to_owned(), object);
        etag(self.next)
    }

    fn read(&self, key: &str, headers: &HeaderMap) -> Answer {
        let Some(object) = self.objects.get(key) else {
            return plain(StatusCode::NOT_FOUND);
        };
        let wanted = headers.get("if-match").and_then(|etag| etag.to_str().ok());
        if wanted.is_some_and(|wanted| wanted != etag(object.etag).1) {
            return plain(StatusCode::PRECONDITION_FAILED);
        }
        let mut head = object.metadata.clone();
        head.push(etag(object.etag));
        let modified = httpdate::fmt_http_date(object.modified);
        head.push(("Last-Modified".into(), modified));
        let body = &object.body;
        let Some(range) = headers.get("range") else {
            return (StatusCode::OK, head, body.clone());
        };
        let range = range.to_str().unwrap().trim_start_matches("bytes=");
        let (from, to) = range.split_once('-').unwrap();
        let size = body.len();
        let (from, end) = match (from.parse::<usize>(), to.parse::<usize>()) {
            (Ok(from), Ok(to)) => (from, size.min(to + 1)),
            (Ok(from), Err(_)) => (from, size),
            (Err(_), last) => (size.saturating_sub(last.unwrap()), size),
        };
        if from >= end {
            return plain(StatusCode::RANGE_NOT_SATISFIABLE);
        }
        let range = format!("bytes {from}-{}/{size}", end - 1);
        head.push(("Content-Range".into(), range));
        (StatusCode::PARTIAL_CONTENT, head, body.slice(from..end))
    }

    /// At most 1000 keys and common prefixes, as S3 answers.
    fn list(&self, query: &BTreeMap<String, String>) -> Answer {
        let get = |name: &str| query.get(name).cloned().unwrap_or_default();
        let prefix = get("prefix");
        let after = get("continuation-token").max(get("start-after"));
        let most = query.get("max-keys").map_or(1000, |n| n.parse().unwrap());
        let mut parents = BTreeSet::new();
        let (mut listed, mut count, mut last) = (String::new(), 0, String::new());
        let mut more = false;
        for (key, object) in self.objects.range(prefix.clone()..) {
            if !key.starts_with(&prefix) {
                break;
            }
            let child = key[prefix.len()..].split_once('/');
            let parent = child.filter(|_| query.contains_key("delimiter"));
            let parent = parent.map(|(child, _)| format!("{prefix}{child}/"));
            if *key <= after
                || parent
                    .as_ref()
                    .is_some_and(|parent| after.starts_with(parent))
            {
                continue;
            }
            if parent
                .as_ref()
                .is_some_and(|parent| parents.contains(parent))
            {
                last.clone_from(key);
                continue;
            }
            if count == most {
                more = true;
                break;
            }
            count += 1;
            last.clone_from(key);
            if let Some(parent) = parent {
                parents.insert(parent);
                continue;
            }
            let modified = chrono::DateTime::<chrono::Utc>::from(object.modified).to_rfc3339();
            let (etag, size) = (object.etag, object.body.len());
            let key = escaped(key);
            listed += &format!(
                "<Contents><Key>{key}</Key><LastModified>{modified}</LastModified>\
                 <ETag>\"{etag}\"</ETag><Size>{size}</Size></Contents>"
            );
        }
        for parent in parents {
            let parent = escaped(&parent);
            listed += &format!("<CommonPrefixes><Prefix>{parent}</Prefix></CommonPrefixes>");
        }
        let next = match more {
            true => format!(
                "<NextContinuationToken>{}</NextContinuationToken>",
                escaped(&last)
            ),
            false => String::new(),
        };
        xml(format!(
            "<ListBucketResult><IsTruncated>{more}</IsTruncated>{next}{listed}</ListBucketResult>"
        ))
    }
}
