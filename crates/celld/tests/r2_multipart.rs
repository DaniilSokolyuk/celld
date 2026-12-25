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

use s3::S3;

const CONFIG: &str = r#"{
  "name":"files", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "r2_buckets":[{"binding":"FILES","bucket_name":"files"}]
}"#;

const WORKER: &str = r#"
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const [, step, key] = url.pathname.split("/");
    if (!key) return new Response("ok");
    const id = url.searchParams.get("id");
    try {
      if (step === "begin") return new Response((await env.FILES.createMultipartUpload(key)).uploadId);
      if (step === "part") {
        const upload = env.FILES.resumeMultipartUpload(key, id);
        return Response.json(await upload.uploadPart(Number(url.searchParams.get("n")), request.body));
      }
      if (step === "complete") {
        const upload = env.FILES.resumeMultipartUpload(key, id);
        return Response.json((await upload.complete(await request.json())).size);
      }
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

async fn deploy(root: &Path) -> S3 {
    std::fs::write(root.join("wrangler.json"), CONFIG).unwrap();
    std::fs::write(root.join("index.js"), WORKER).unwrap();
    let s3 = S3::serve().await;
    let bucket = s3.open();
    let built = deploy::build(&deploy::Options {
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
    .unwrap();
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
        let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root)
            .args(["--no-control-plane", "--bucket", s3::BUCKET])
            .args(["--listen", "127.0.0.1:0"])
            .env_clear()
            .env("CELLD_WATCH", root.join(name))
            .env("CELLD_NODE", name)
            .env("RUST_LOG", "info")
            // Pressure on the test machine must not move an object.
            .env("CELLD_MAX_RSS_MB", "0")
            .envs(s3.env())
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

const LIST: &str = r#"[{"partNumber":1,"etag":""},{"partNumber":2,"etag":""}]"#;

/// Two uploads of one key, each opened on another node. A part of the first one that
/// comes to the node of the second is refused: that node does not know the upload.
#[test]
fn a_part_never_goes_into_the_file_of_another_upload() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let s3 = deploy(root.path()).await;
        let (a, b) = tokio::join!(
            Node::start(root.path(), &s3, "a", &[]),
            Node::start(root.path(), &s3, "b", &[])
        );
        let (_, first) = a.get("/begin/one").await;
        let (_, second) = b.get("/begin/one").await;
        assert_eq!(a.part(&first, 1, b'x').await.0, 200);
        assert_eq!(b.part(&second, 1, b'y').await.0, 200);
        let astray = b.part(&first, 2, b'x').await;
        assert_eq!(b.part(&second, 2, b'y').await.0, 200, "{astray:?}");
        let done = b
            .post(&format!("/complete/one?id={second}"), LIST.into())
            .await;
        assert_eq!(done, (200, (10 << 20).to_string()));
        assert_eq!(runs(&b.get("/get/one").await.1), "y", "{astray:?}");
        assert_eq!(astray.0, 409, "{astray:?}");
    });
}

/// The next process of a node does not take an id of the last one for its own.
#[test]
fn an_id_from_before_a_restart_is_unknown() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let s3 = deploy(root.path()).await;
        let node = Node::start(root.path(), &s3, "a", &[]).await;
        let (_, old) = node.get("/begin/one").await;
        drop(node);
        let node = Node::start(root.path(), &s3, "a", &[]).await;
        let (_, new) = node.get("/begin/one").await;
        let astray = node.part(&old, 1, b'x').await;
        assert_eq!(astray.0, 409, "{astray:?}");
        assert_eq!(node.part(&new, 1, b'y').await.0, 200);
    });
}
