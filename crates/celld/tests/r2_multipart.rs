// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods, dead_code)]

//! Uploads to R2 in parts, where each step is a request of its own and any node of the
//! fleet can get it, as in the example of the Cloudflare documentation.

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use celld::deploy;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};

#[path = "support/s3_of_database.rs"]
mod s3;

use s3::{Fault, S3};

const CONFIG: &str = r#"{
  "name":"files", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "r2_buckets":[{"binding":"FILES","bucket_name":"files"},{"binding":"OTHERS","bucket_name":"others"}]
}"#;

const WORKER: &str = r#"
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const [, step, key] = url.pathname.split("/");
    if (!key) return new Response("ok");
    const id = url.searchParams.get("id");
    if (url.searchParams.has("others")) env = { FILES: env.OTHERS };
    try {
      if (step === "begin") {
        const upload = await env.FILES.createMultipartUpload(key, {
          httpMetadata: { contentType: "text/plain" },
          customMetadata: { Name: "ä" },
        });
        return new Response(upload.uploadId);
      }
      if (step === "part") {
        const upload = env.FILES.resumeMultipartUpload(key, id);
        return Response.json(await upload.uploadPart(Number(url.searchParams.get("n")), request.body));
      }
      if (step === "complete") {
        const upload = env.FILES.resumeMultipartUpload(key, id);
        const { size, customMetadata, httpMetadata } = await upload.complete(await request.json());
        return Response.json([size, customMetadata, httpMetadata.contentType]);
      }
      if (step === "abort") {
        await env.FILES.resumeMultipartUpload(key, id).abort();
        return new Response("aborted");
      }
      if (step === "delete") return new Response(await env.FILES.delete(key));
      if (step === "put") return Response.json((await env.FILES.put(key, request.body)).size);
      if (step === "whole") return Response.json((await env.FILES.put(key, await request.arrayBuffer())).size);
      return new Response((await env.FILES.get(key))?.body);
    } catch (error) {
      return new Response(String(error.message), { status: 409 });
    }
  },
};
"#;

/// The deploy library runs in this process and takes one host runtime.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    celld::asyncrt::set_host_handle(runtime.handle().clone());
    runtime
});

fn run(test: impl std::future::Future<Output = ()>) {
    RUNTIME
        .block_on(async { tokio::time::timeout(Duration::from_secs(400), test).await })
        .expect("the test timed out");
}

fn build(root: &Path) -> deploy::Built {
    deploy::build(&deploy::Options {
        config: Some(root.to_owned()),
        bucket: None,
        endpoint: None,
        region: None,
        dry_run: false,
        json: false,
        vars: deploy::VarOverrides::None,
        local_images: true,
        no_activate: false,
    })
    .unwrap()
}

async fn deploy(root: &Path) -> S3 {
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
    std::fs::write(root.join("index.js"), WORKER).unwrap();
    let s3 = S3::serve().await;
    let bucket = s3.open();
    let built = build(root);
    celld::wake_format::ensure_ready(&bucket).await.unwrap();
    deploy::write(&bucket, &built).await.unwrap();
    s3
}

struct Node {
    child: Child,
    address: String,
    internal: String,
    log: Arc<Mutex<String>>,
    client: reqwest::Client,
}

fn capture(output: impl AsyncRead + Send + Unpin + 'static, log: Arc<Mutex<String>>) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(output).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            *log.lock().unwrap() += &(line + "\n");
        }
    });
}

impl Node {
    async fn start(root: &Path, s3: &S3, name: &str, env: &[(&str, &str)]) -> Self {
        // The store of `celld dev` is a file, and takes no credentials.
        let dev = env
            .iter()
            .any(|(name, _)| *name == "CELLD_INTERNAL_DEV_STORE");
        let bucket = if dev { "celld-dev" } else { s3::BUCKET };
        let store = if dev { Vec::new() } else { s3.env().to_vec() };
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", bucket])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            .env("RUST_LOG", "info")
            // Pressure on the test machine must not move an object.
            .env("CELLD_MAX_RSS_MB", "0")
            .envs(store)
            .envs(env.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let log = Arc::new(Mutex::new(String::new()));
        capture(child.stdout.take().unwrap(), log.clone());
        capture(child.stderr.take().unwrap(), log.clone());
        let (address, internal) = loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let log = log.lock().unwrap();
            let after = |prefix| {
                let line = log.lines().find_map(|line| line.strip_prefix(prefix))?;
                Some(line.split_whitespace().next()?.to_owned())
            };
            if let (Some(address), Some(internal)) = (
                after("celld listening on "),
                after("celld internal listening on "),
            ) {
                break (address, internal);
            }
            assert!(child.try_wait().unwrap().is_none(), "{log}");
        };
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(90));
        let node = Self {
            child,
            address,
            internal,
            log,
            client: client.build().unwrap(),
        };
        let started = Instant::now();
        while node.get("/.well-known/celld/health").await.0 != 200 {
            assert!(started.elapsed().as_secs() < 60, "{}", node.log());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        node
    }

    fn log(&self) -> String {
        self.log.lock().unwrap().clone()
    }

    fn logged(&self, text: &str) -> usize {
        self.log.lock().unwrap().matches(text).count()
    }

    async fn logs(&self, text: &str) {
        let started = Instant::now();
        while self.logged(text) == 0 {
            assert!(
                started.elapsed().as_secs() < 60,
                "no {text}: {}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn get(&self, path: &str) -> (u16, String) {
        let url = format!("http://{}{path}", self.address);
        match self.client.get(url).send().await {
            Ok(reply) => (
                reply.status().as_u16(),
                reply.text().await.unwrap_or_default(),
            ),
            Err(error) => (0, format!("{error:?}")),
        }
    }

    async fn post(&self, path: &str, body: Vec<u8>) -> (u16, String) {
        let url = format!("http://{}{path}", self.address);
        let reply = self.client.post(url).body(body).send().await.unwrap();
        (reply.status().as_u16(), reply.text().await.unwrap())
    }

    async fn complete(&self, id: &str, parts: &str) -> (u16, String) {
        self.post(&format!("/complete/one?id={id}"), parts.into())
            .await
    }

    async fn part(&self, id: &str, n: u32, fill: u8) -> (u16, String) {
        let body = vec![fill; 5 << 20];
        self.post(&format!("/part/one?id={id}&n={n}"), body).await
    }
}

/// What the object is made of: each letter once for a run of it.
fn runs(body: &str) -> String {
    let mut runs: Vec<char> = body.chars().collect();
    runs.dedup();
    runs.into_iter().collect()
}

/// The answer to `complete` for a file of `size` MiB, with all that the opening gave.
fn whole(size: usize) -> (u16, String) {
    let answer = format!(r#"[{},{{"Name":"ä"}},"text/plain"]"#, size << 20);
    (200, answer)
}

fn gone(answer: &(u16, String)) {
    let text = "The specified multipart upload does not exist. (10024)";
    assert_eq!(*answer, (409, text.to_owned()));
}

/// What `uploadPart` answered, as the list for `complete`.
fn list(parts: &[&(u16, String)]) -> String {
    let parts: Vec<_> = parts.iter().map(|part| part.1.as_str()).collect();
    format!("[{}]", parts.join(","))
}

async fn two_nodes() -> (tempfile::TempDir, S3, Node, Node) {
    let root = tempfile::tempdir().unwrap();
    let s3 = deploy(root.path()).await;
    let (a, b) = tokio::join!(
        Node::start(root.path(), &s3, "a", &[]),
        Node::start(root.path(), &s3, "b", &[])
    );
    (root, s3, a, b)
}

/// Each step is a request of its own, and any node gets it: also after the death of the
/// node that opened the upload.
#[test]
fn an_upload_goes_on_on_any_node() {
    run(async {
        let (_root, s3, a, b) = two_nodes().await;
        let (_, id) = a.get("/begin/one").await;
        s3.take_calls();
        let two = b.part(&id, 2, b'b').await;
        let wrong = a.part(&id, 1, b'x').await;
        drop(a);
        let one = b.part(&id, 1, b'a').await;
        assert_eq!((one.0, two.0, wrong.0), (200, 200, 200), "{one:?} {two:?}");
        use md5::Digest as _;
        let etag = format!("{:x}", md5::Md5::digest(vec![b'a'; 5 << 20]));
        assert_eq!(one.1, format!(r#"{{"etag":"{etag}","partNumber":1}}"#));
        // The part that was replaced is not there any more.
        let old = b.complete(&id, &list(&[&wrong, &two])).await;
        let text = "One or more of the specified parts could not be found. (10025)";
        assert_eq!(old, (409, text.to_owned()));
        assert_eq!(b.complete(&id, &list(&[&two, &one])).await, whole(10));
        assert_eq!(runs(&b.get("/get/one").await.1), "ab");
        let calls: Vec<_> = s3.take_calls().into_iter().map(|call| call.op).collect();
        let calls: Vec<_> = calls.into_iter().filter(|op| *op != "LIST").collect();
        let last = &calls[calls.len() - 3..];
        assert_eq!(last, ["COMPLETE", "HEAD", "GET"], "{calls:?}");
    });
}

/// Two uploads of one key, each opened on another node, and parts that go astray.
#[test]
fn a_part_never_goes_into_the_file_of_another_upload() {
    run(async {
        let (_root, _s3, a, b) = two_nodes().await;
        let (_, first) = a.get("/begin/one").await;
        let (_, second) = b.get("/begin/one").await;
        let (x1, y1) = tokio::join!(a.part(&first, 1, b'x'), b.part(&second, 1, b'y'));
        let (x2, y2) = tokio::join!(b.part(&first, 2, b'x'), a.part(&second, 2, b'y'));
        assert_eq!(b.complete(&second, &list(&[&y1, &y2])).await, whole(10));
        assert_eq!(runs(&a.get("/get/one").await.1), "y");
        assert_eq!(b.complete(&first, &list(&[&x1, &x2])).await, whole(10));
        assert_eq!(runs(&a.get("/get/one").await.1), "x");
    });
}

/// The id comes from outside. One of another key or binding, and one that no store gave,
/// has the error of R2, and no object changes.
#[test]
fn a_foreign_id_reaches_nothing() {
    run(async {
        let (_root, s3, a, _b) = two_nodes().await;
        let (_, id) = a.get("/begin/one").await;
        let one = a.part(&id, 1, b'a').await;
        for (key, others) in [("two", ""), ("one", "&others=1")] {
            let part = format!("/part/{key}?id={id}&n=1{others}");
            gone(&a.post(&part, vec![b'x'; 9]).await);
            let complete = format!("/complete/{key}?id={id}{others}");
            gone(&a.post(&complete, list(&[&one]).into()).await);
            // To end what is not there is no error, and `one` stays open.
            let abort = format!("/abort/{key}?id={id}{others}");
            assert_eq!(a.get(&abort).await.0, 200);
        }
        let mark = id.split_once('.').unwrap().0;
        let long = "x".repeat(3000);
        // The store has to refuse this one.
        let unnamable = format!("{mark}.{}", "x".repeat(300));
        gone(&a.part(&unnamable, 1, b'x').await);
        gone(&a.complete(&unnamable, &list(&[&one])).await);
        assert_eq!(a.get(&format!("/abort/one?id={unnamable}")).await.0, 200);
        s3.take_calls();
        for bad in [
            "1",
            "",
            &format!("{mark}.a%26uploads="),
            &format!("{mark}.{long}"),
        ] {
            gone(&a.part(bad, 1, b'x').await);
            gone(&a.complete(bad, &list(&[&one])).await);
            gone(&a.get(&format!("/abort/one?id={bad}")).await);
        }
        let calls = s3.take_calls();
        assert!(
            calls.iter().all(|call| !call.key.starts_with("r2/")),
            "{calls:?}"
        );
        assert_eq!(a.complete(&id, &list(&[&one])).await, whole(5));
        assert_eq!(s3.keys("r2/").len(), 1);
    });
}

/// The answer to a completion gets lost, and the next attempt finds no upload. The file
/// is there, so the call succeeds, and so does one more. A part that comes late, and a
/// completion after somebody else wrote the key, fail.
#[test]
fn a_completion_whose_answer_was_lost_is_a_success() {
    run(async {
        let (_root, s3, a, b) = two_nodes().await;
        let (_, id) = a.get("/begin/one").await;
        let one = a.part(&id, 1, b'a').await;
        let lost = std::sync::atomic::AtomicBool::new(false);
        s3.misbehave(move |call| {
            let first =
                call.op == "COMPLETE" && !lost.swap(true, std::sync::atomic::Ordering::Relaxed);
            if first {
                Fault::Lose
            } else {
                Fault::None
            }
        });
        assert_eq!(a.complete(&id, &list(&[&one])).await, whole(5));
        let calls = s3.take_calls();
        let completes = calls.iter().filter(|call| call.op == "COMPLETE").count();
        assert_eq!(completes, 2, "the answer was not lost: {calls:?}");
        assert_eq!(b.complete(&id, &list(&[&one])).await, whole(5));
        s3.take_calls();
        for (wrong, says) in [
            (r#"[{"partNumber":1}]"#, "no etag"),
            (r#"[{"partNumber":2,"etag":"a"}]"#, "without a gap"),
        ] {
            let answer = b.complete(&id, wrong).await;
            assert!(answer.0 == 409 && answer.1.contains(says), "{answer:?}");
        }
        let calls = s3.take_calls();
        assert!(
            calls.iter().all(|call| !call.key.starts_with("r2/")),
            "{calls:?}"
        );
        gone(&b.part(&id, 2, b'x').await);
        assert_eq!(b.get(&format!("/abort/one?id={id}")).await.0, 200);
        assert_eq!(runs(&b.get("/get/one").await.1), "a");
        assert_eq!(b.post("/put/one", vec![b'z'; 9]).await.0, 200);
        gone(&b.complete(&id, &list(&[&one])).await);
        assert_eq!(b.get("/get/one").await.1, "z".repeat(9));
    });
}

/// Only the last part can be below 5 MiB. The upload stays open for a better one.
#[test]
fn a_small_part_in_the_middle_is_refused() {
    run(async {
        let (_root, s3, a, b) = two_nodes().await;
        let (_, id) = a.get("/begin/one").await;
        let small = a
            .post(&format!("/part/one?id={id}&n=1"), vec![b'x'; 9])
            .await;
        let last = b
            .post(&format!("/part/one?id={id}&n=2"), vec![b'b'; 1 << 20])
            .await;
        let refused = b.complete(&id, &list(&[&small, &last])).await;
        let text = "Your proposed upload is smaller than the minimum allowed object size. (10011)";
        assert_eq!(refused, (409, text.to_owned()));
        assert!(s3.keys("r2/").is_empty());
        let one = b.part(&id, 1, b'a').await;
        assert_eq!(a.complete(&id, &list(&[&one, &last])).await, whole(6));
    });
}

/// What a store says to a second completion while it is at work on the first.
const DONE: &str =
    "<CompleteMultipartUploadResult><ETag>\"9\"</ETag></CompleteMultipartUploadResult>";

/// The first completion comes late by `time`, and `then` is the answer to every other one.
fn first_is_late(s3: &S3, time: Duration, then: Fault) {
    let first = std::sync::atomic::AtomicBool::new(true);
    s3.misbehave(move |call| match call.op {
        "COMPLETE" if first.swap(false, std::sync::atomic::Ordering::SeqCst) => Fault::Late(time),
        "COMPLETE" => then,
        _ => Fault::None,
    });
}

fn completions(s3: &S3) -> usize {
    let calls = s3.take_calls();
    calls.iter().filter(|call| call.op == "COMPLETE").count()
}

/// The store needs longer than every other request may take. One request does it: none goes
/// beside it, neither from celld nor for a caller that asks again meanwhile.
#[test]
fn a_store_that_is_slow_to_put_the_parts_together_is_waited_for() {
    run(async {
        let (_root, s3, a, _b) = two_nodes().await;
        let (_, id) = a.get("/begin/one").await;
        let parts = list(&[&a.part(&id, 1, b'a').await]);
        s3.take_calls();
        first_is_late(&s3, Duration::from_secs(17), Fault::Say(DONE));
        let again = async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let other = r#"[{"partNumber":1,"etag":"other"}]"#;
            let other = a.complete(&id, other).await;
            assert!(other.1.contains("another list"), "{other:?}");
            a.complete(&id, &parts).await
        };
        let (one, two) = tokio::join!(a.complete(&id, &parts), again);
        assert_eq!((one, two), (whole(5), whole(5)));
        assert_eq!(completions(&s3), 1);

        // A body without an upload of the application goes up in parts, too.
        first_is_late(&s3, Duration::from_secs(17), Fault::Say(DONE));
        let put = a.post("/put/one", vec![b'p'; 12 << 20]).await;
        assert_eq!(put, (200, (12 << 20).to_string()));
        assert_eq!(completions(&s3), 1);
        assert_eq!(runs(&a.get("/get/one").await.1), "p");
    });
}

/// The time is over before the store is ready. The error says what is true, and the call
/// can be made again: before the object is there, and after.
#[test]
fn a_completion_without_an_answer_can_be_asked_for_again() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let s3 = deploy(root.path()).await;
        let env = [("CELLD_BUCKET_COMPLETE_TIMEOUT_SECS", "2")];
        let a = Node::start(root.path(), &s3, "a", &env).await;
        let (_, id) = a.get("/begin/one").await;
        let parts = list(&[&a.part(&id, 1, b'a').await]);
        s3.take_calls();
        first_is_late(&s3, Duration::from_secs(6), Fault::Deny("NoSuchUpload"));
        for asked in 1..=2 {
            let open = a.complete(&id, &parts).await;
            assert_eq!(open.0, 409, "{open:?}");
            assert!(open.1.contains("may still be putting"), "{asked}: {open:?}");
            assert!(!open.1.contains("deleted"), "{open:?}");
        }
        assert_eq!(completions(&s3), 2);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(a.complete(&id, &parts).await, whole(5));
        assert_eq!(completions(&s3), 0, "the object was there");

        // An upload that somebody ended is no open question.
        s3.behave();
        let (_, id) = a.get("/begin/one").await;
        let parts = list(&[&a.part(&id, 1, b'a').await]);
        assert_eq!(a.get(&format!("/abort/one?id={id}")).await.0, 200);
        gone(&a.complete(&id, &parts).await);
    });
}

/// A completion that runs for minutes does not keep a node that stops: its request ends with
/// the others. The store goes on, and any node finds the object later.
#[test]
fn a_stop_does_not_wait_for_a_slow_completion() {
    run(async {
        let (_root, s3, mut a, b) = two_nodes().await;
        let (_, id) = a.get("/begin/one").await;
        let parts = list(&[&a.part(&id, 1, b'a').await]);
        first_is_late(&s3, Duration::from_secs(50), Fault::Deny("NoSuchUpload"));
        let url = format!("http://{}/complete/one?id={id}", a.address);
        let asked = a.client.post(url).body(parts.clone()).send();
        let asked = tokio::spawn(asked);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let started = Instant::now();
        let pid = a.child.id().unwrap().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(kill.unwrap().success());
        a.child.wait().await.unwrap();
        let took = started.elapsed();
        eprintln!("the stop took {took:?}");
        // It waited a second before the signal, and has 15 as every request to the bucket.
        assert!(took < Duration::from_secs(20), "{took:?}");
        let open = asked.await.unwrap().unwrap().text().await.unwrap();
        assert!(open.contains("may still be putting"), "{open}");
        tokio::time::sleep(Duration::from_secs(50).saturating_sub(started.elapsed())).await;
        assert_eq!(b.complete(&id, &parts).await, whole(5));
    });
}

/// S3 can answer 200 and mean an error.
#[test]
fn an_answer_that_says_nothing_good_is_an_error() {
    run(async {
        let (_root, s3, a, _b) = two_nodes().await;
        let (_, id) = a.get("/begin/one").await;
        let one = a.part(&id, 1, b'a').await;
        s3.misbehave(|call| match call.op {
            "COMPLETE" => Fault::Say("<Error><Code>AccessDenied</Code></Error>"),
            "BEGIN" if call.key.ends_with("empty") => Fault::Say(
                "<InitiateMultipartUploadResult><UploadId></UploadId></InitiateMultipartUploadResult>",
            ),
            "BEGIN" => Fault::Say("<InitiateMultipartUploadResult></InitiateMultipartUploadResult>"),
            _ => Fault::None,
        });
        let refused = a.complete(&id, &list(&[&one])).await;
        assert_eq!(refused.0, 409);
        assert!(refused.1.contains("AccessDenied"), "{refused:?}");
        assert!(s3.keys("r2/").is_empty());
        for key in ["empty", "none"] {
            let opened = a.get(&format!("/begin/{key}")).await;
            assert_eq!(opened.0, 409, "{opened:?}");
        }
        a.logs("r2_upload_without_an_id").await;
        s3.behave();
        assert_eq!(a.complete(&id, &list(&[&one])).await, whole(5));
    });
}

/// An abort beside a completion: the file is whole, or there is none and the call fails.
#[test]
fn an_abort_beside_a_completion_leaves_no_half_file() {
    run(async {
        let (_root, s3, a, b) = two_nodes().await;
        for round in 0..20 {
            let (_, id) = a.get("/begin/one").await;
            let parts = tokio::join!(a.part(&id, 1, b'a'), b.part(&id, 2, b'b'));
            let parts = list(&[&parts.0, &parts.1]);
            let abort = format!("/abort/one?id={id}");
            let (done, aborted) = tokio::join!(a.complete(&id, &parts), async {
                tokio::time::sleep(Duration::from_millis(round / 2)).await;
                b.get(&abort).await
            });
            assert_eq!(aborted.0, 200, "{aborted:?}");
            if done.0 == 200 {
                assert_eq!(done, whole(10));
                assert_eq!(runs(&a.get("/get/one").await.1), "ab");
            } else {
                gone(&done);
                assert!(s3.keys("r2/").is_empty());
            }
            a.get("/delete/one").await;
        }
    });
}

/// `celld dev` keeps its objects in a file, and an upload there goes on in the same way.
#[test]
fn an_upload_goes_on_over_the_store_of_celld_dev() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let s3 = deploy(root.path()).await;
        let file = root.path().join("objects.sqlite3");
        let store = celld::dev::open_local_bucket(&file).unwrap();
        celld::wake_format::ensure_ready(&store).await.unwrap();
        deploy::write(&store, &build(root.path())).await.unwrap();
        let env = [("CELLD_INTERNAL_DEV_STORE", file.to_str().unwrap())];
        let a = Node::start(root.path(), &s3, "a", &env).await;
        let (_, id) = a.get("/begin/one").await;
        let two = a.part(&id, 2, b'b').await;
        let wrong = a.part(&id, 1, b'x').await;
        drop(a);
        let b = Node::start(root.path(), &s3, "b", &env).await;
        let one = b.part(&id, 1, b'a').await;
        assert_eq!(b.complete(&id, &list(&[&wrong, &two])).await.0, 409);
        gone(
            &b.post(&format!("/part/two?id={id}&n=1"), vec![b'x'; 9])
                .await,
        );
        assert_eq!(b.complete(&id, &list(&[&one, &two])).await, whole(10));
        assert_eq!(runs(&b.get("/get/one").await.1), "ab");
        gone(&b.part(&id, 3, b'x').await);
        let (_, id) = b.get("/begin/one").await;
        assert_eq!(b.get(&format!("/abort/one?id={id}")).await.0, 200);
        gone(&b.part(&id, 1, b'x').await);
    });
}
