//! A bucket in memory over the S3 protocol, which counts what each request was
//! for and can be slow in one place.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct Object {
    body: Vec<u8>,
    etag: u64,
    modified: SystemTime,
}

/// How long a request waits for its answer, by its method and its key.
type Delay = Box<dyn Fn(&str, &str) -> Duration + Send>;

#[derive(Default)]
struct State {
    objects: BTreeMap<String, Object>,
    next_etag: u64,
    counts: BTreeMap<String, usize>,
    delay: Option<Delay>,
}

#[derive(Clone)]
pub struct Bucket {
    pub endpoint: String,
    state: Arc<Mutex<State>>,
}

impl Bucket {
    /// Serve the objects that a deployment wrote to a local store.
    pub fn serve(database: &Path) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let mut state = State {
            next_etag: 1,
            ..State::default()
        };
        for (key, body) in stored(database) {
            state.put(key, body);
        }
        let state = Arc::new(Mutex::new(state));
        let shared = state.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let state = shared.clone();
                std::thread::spawn(move || {
                    let _ = answer(&state, stream);
                });
            }
        });
        Self { endpoint, state }
    }

    /// Take over what another deployment changed in the local store.
    pub fn load(&self, database: &Path) {
        let mut state = self.state.lock().unwrap();
        for (key, body) in stored(database) {
            let same = (state.objects.get(&key)).is_some_and(|object| object.body == body);
            if !same && !key.contains("wake/") {
                state.put(key, body);
            }
        }
    }

    pub fn env(&self) -> [(&str, &str); 4] {
        [
            ("S3_ENDPOINT", &self.endpoint),
            ("AWS_REGION", "us-east-1"),
            ("AWS_ACCESS_KEY_ID", "id"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
        ]
    }

    /// The requests so far, by method and by what the key is for.
    pub fn counts(&self) -> BTreeMap<String, usize> {
        self.state.lock().unwrap().counts.clone()
    }

    /// An object that nothing has written for a day.
    #[allow(dead_code)]
    pub fn put_old(&self, key: String, body: Vec<u8>) {
        let mut state = self.state.lock().unwrap();
        state.put(key.clone(), body);
        let object = state.objects.get_mut(&key).unwrap();
        object.modified -= Duration::from_secs(24 * 3600);
    }

    /// The body of an object.
    #[allow(dead_code)]
    pub fn body(&self, key: &str) -> Option<Vec<u8>> {
        let state = self.state.lock().unwrap();
        state.objects.get(key).map(|object| object.body.clone())
    }

    pub fn slow_down(&self, delay: impl Fn(&str, &str) -> Duration + Send + 'static) {
        self.state.lock().unwrap().delay = Some(Box::new(delay));
    }
}

fn stored(database: &Path) -> Vec<(String, Vec<u8>)> {
    let db = rusqlite::Connection::open(database).unwrap();
    let mut rows = db.prepare("SELECT key, body FROM objects").unwrap();
    let rows = rows.query_map([], |row| Ok((row.get(0)?, row.get(1)?)));
    rows.unwrap().map(Result::unwrap).collect()
}

impl State {
    fn put(&mut self, key: String, body: Vec<u8>) -> u64 {
        let etag = self.next_etag;
        self.next_etag += 1;
        let modified = SystemTime::now();
        let object = Object {
            body,
            etag,
            modified,
        };
        self.objects.insert(key, object);
        etag
    }
}

fn purpose(key: &str) -> &'static str {
    let names = [
        ("wake/entries", "wake entry"),
        ("wake/retired", "wake retired"),
        ("wake/", "waker role"),
        ("own.json", "owner"),
        ("/ltx/", "database"),
        ("nodes/", "node"),
        ("log/", "log"),
    ];
    let found = names.iter().find(|(part, _)| key.contains(part));
    found.map_or("other", |(_, name)| name)
}

fn answer(state: &Mutex<State>, stream: TcpStream) -> std::io::Result<()> {
    let mut stream = BufReader::new(stream);
    let mut first = String::new();
    stream.read_line(&mut first)?;
    let mut headers = BTreeMap::new();
    loop {
        let mut line = String::new();
        stream.read_line(&mut line)?;
        let Some((name, value)) = line.trim_end().split_once(": ") else {
            break;
        };
        headers.insert(name.to_ascii_lowercase(), value.to_owned());
    }
    let length = (headers.get("content-length")).map_or(0, |length| length.parse().unwrap());
    let mut body = vec![0; length];
    stream.read_exact(&mut body)?;

    let mut words = first.split(' ');
    let (method, target) = (words.next().unwrap(), words.next().unwrap_or("/"));
    let url = reqwest::Url::parse(&format!("http://s3{target}")).unwrap();
    let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
    let path = percent_encoding::percent_decode_str(url.path()).decode_utf8_lossy();
    let key = path
        .trim_start_matches("/celld-dev")
        .trim_start_matches('/');
    let lists = query.contains_key("list-type");
    let (verb, about) = match lists {
        true => ("LIST", query.get("prefix").map_or("", String::as_str)),
        false => (method, key),
    };
    let delay = {
        let mut state = state.lock().unwrap();
        let count = format!("{verb} {}", purpose(about));
        *state.counts.entry(count).or_default() += 1;
        (state.delay.as_ref()).map_or(Duration::ZERO, |delay| delay(verb, about))
    };
    std::thread::sleep(delay);

    let (status, extra, answer) = {
        let mut state = state.lock().unwrap();
        match method {
            "GET" if lists => ("200 OK", String::new(), list(&state, &query)),
            "GET" | "HEAD" => read(&state, key, headers.get("range")),
            "PUT" if !target.contains('?') => write(&mut state, key, &headers, body),
            "DELETE" => {
                state.objects.remove(key);
                ("204 No Content", String::new(), Vec::new())
            }
            _ => ("501 Not Implemented", String::new(), Vec::new()),
        }
    };
    let length = answer.len();
    let head = format!("HTTP/1.1 {status}\r\nContent-Length: {length}\r\nConnection: close\r\n");
    let stream = stream.get_mut();
    stream.write_all(format!("{head}{extra}\r\n").as_bytes())?;
    if method != "HEAD" {
        stream.write_all(&answer)?;
    }
    Ok(())
}

type Answer = (&'static str, String, Vec<u8>);

fn read(state: &State, key: &str, range: Option<&String>) -> Answer {
    let Some(object) = state.objects.get(key) else {
        return ("404 Not Found", String::new(), Vec::new());
    };
    let modified = httpdate::fmt_http_date(object.modified);
    let head = format!("ETag: \"{}\"\r\nLast-Modified: {modified}\r\n", object.etag);
    let Some(range) = range else {
        return ("200 OK", head, object.body.clone());
    };
    let (from, to) = range["bytes=".len()..].split_once('-').unwrap();
    let size = object.body.len();
    let (from, end) = match (from.parse::<usize>(), to.parse::<usize>()) {
        (Ok(from), Ok(to)) => (from, size.min(to + 1)),
        (Ok(from), Err(_)) => (from, size),
        (Err(_), last) => (size.saturating_sub(last.unwrap()), size),
    };
    let head = format!("{head}Content-Range: bytes {from}-{}/{size}\r\n", end - 1);
    ("206 Partial Content", head, object.body[from..end].to_vec())
}

fn write(
    state: &mut State,
    key: &str,
    headers: &BTreeMap<String, String>,
    body: Vec<u8>,
) -> Answer {
    let current = state.objects.get(key).map(|object| object.etag.to_string());
    let matches = headers.get("if-match").map(|etag| etag.trim_matches('"'));
    let creates = headers.contains_key("if-none-match");
    if (creates && current.is_some()) || (matches.is_some() && current.as_deref() != matches) {
        return ("412 Precondition Failed", String::new(), Vec::new());
    }
    let etag = state.put(key.to_owned(), body);
    ("200 OK", format!("ETag: \"{etag}\"\r\n"), Vec::new())
}

fn list(state: &State, query: &BTreeMap<String, String>) -> Vec<u8> {
    let prefix = query.get("prefix").cloned().unwrap_or_default();
    let after = query.get("start-after").cloned().unwrap_or_default();
    let mut parents = BTreeSet::new();
    let mut listed = String::new();
    for (key, object) in state.objects.range(prefix.clone()..) {
        if !key.starts_with(&prefix) {
            break;
        }
        if *key <= after {
            continue;
        }
        if query.contains_key("delimiter") {
            if let Some((child, _)) = key[prefix.len()..].split_once('/') {
                parents.insert(format!("{prefix}{child}/"));
                continue;
            }
        }
        let since = object.modified.duration_since(UNIX_EPOCH).unwrap();
        let modified = chrono::DateTime::<chrono::Utc>::from(UNIX_EPOCH + since).to_rfc3339();
        listed += &format!(
            "<Contents><Key>{key}</Key><LastModified>{modified}</LastModified>\
             <ETag>\"{}\"</ETag><Size>{}</Size></Contents>",
            object.etag,
            object.body.len()
        );
    }
    for parent in parents {
        listed += &format!("<CommonPrefixes><Prefix>{parent}</Prefix></CommonPrefixes>");
    }
    format!("<ListBucketResult><IsTruncated>false</IsTruncated>{listed}</ListBucketResult>")
        .into_bytes()
}
