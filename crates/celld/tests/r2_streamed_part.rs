// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives real node processes outside the execution domain.
#![allow(clippy::disallowed_methods, dead_code)]

//! Parts of an R2 upload that come as a stream: what they cost in memory, and what is
//! left of one that breaks off.

use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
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
      if (step === "breaks" || step === "hangs") {
        let left = Number(url.searchParams.get("chunks"));
        const stream = new ReadableStream({
          pull(controller) {
            if (left-- > 0) controller.enqueue(new Uint8Array(1 << 20).fill(120));
            else if (step === "breaks") controller.error(new Error("the body broke off"));
            else {
              console.log("the body hangs");
              return new Promise(() => {});
            }
          },
        });
        const upload = env.FILES.resumeMultipartUpload(key, id);
        return Response.json(await upload.uploadPart(Number(url.searchParams.get("n")), stream));
      }
      if (step === "chunks") {
        const under = new Uint8Array([9, 1, 2, 3, 4, 9]).buffer;
        const chunk = {
          buffer: () => new Uint8Array([1, 2, 3, 4]).buffer,
          view: () => new DataView(under, 1, 4),
          words: () => new Uint16Array([0x0201, 0x0403]),
          bytes: () => new Uint8Array(under, 1, 4),
          text: () => "text",
          number: () => 7,
          nothing: () => null,
          object: () => ({ byteLength: 4 }),
        }[url.searchParams.get("kind")];
        let cancelled = "no cancel";
        const stream = new ReadableStream({
          start(controller) {
            controller.enqueue(new Uint8Array([0]));
            const given = chunk();
            controller.enqueue(given);
            controller.enqueue(new Uint8Array(0));
            if (url.searchParams.has("end")) controller.close();
          },
          cancel(reason) { cancelled = String(reason); },
        }, { highWaterMark: 9 });
        try {
          if (id) await env.FILES.resumeMultipartUpload(key, id).uploadPart(1, stream);
          else await env.FILES.put(key, stream);
          return new Response("stored");
        } catch (error) {
          return new Response(`${error.name}: ${error.message}, ${cancelled}`, { status: 409 });
        }
      }
      if (step === "complete") {
        const upload = env.FILES.resumeMultipartUpload(key, id);
        return Response.json((await upload.complete(await request.json())).size);
      }
      if (step === "delete") return new Response(await env.FILES.delete(key));
      if (step === "put") return Response.json((await env.FILES.put(key, request.body)).size);
      if (step === "whole") return Response.json((await env.FILES.put(key, await request.arrayBuffer())).size);
      if (step === "bytes") {
        const object = await env.FILES.get(key);
        return Response.json(object && Array.from(await object.bytes()));
      }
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

    async fn state(&self) -> serde_json::Value {
        let url = format!("http://{}/state", self.internal);
        let state = self.client.get(url).send().await.unwrap().text().await;
        serde_json::from_str(&state.unwrap()).unwrap()
    }

    /// What Rust code holds, in MiB.
    async fn allocated(&self) -> u64 {
        self.state().await["allocator"]["allocated_bytes"]
            .as_u64()
            .unwrap()
            >> 20
    }

    /// By how many MiB the node grows at most while it answers this request.
    async fn growth(&self, path: &str, body: Vec<u8>) -> u64 {
        let pid = self.child.id().unwrap();
        let before = rss(pid);
        let done = Arc::new(AtomicBool::new(false));
        let watch = std::thread::spawn({
            let done = done.clone();
            move || {
                let mut peak = before;
                let mut looks = 0;
                while !done.load(Ordering::Relaxed) {
                    peak = peak.max(rss(pid));
                    looks += 1;
                    std::thread::sleep(Duration::from_millis(1));
                }
                (peak, looks)
            }
        });
        let answer = self.post(path, body).await;
        done.store(true, Ordering::Relaxed);
        let (peak, looks) = watch.join().unwrap();
        assert_eq!(answer.0, 200, "{answer:?}");
        assert!(looks > 10, "only {looks} looks at the memory");
        peak - before
    }
}

/// The resident memory of a process in MiB, from the system: a busy node answers late. Not
/// from `ps`: on a busy machine only a few of them ran within one request.
#[cfg(target_os = "macos")]
fn rss(pid: u32) -> u64 {
    // SAFETY: the kernel writes at most `size` bytes into the plain integers of `info`.
    let mut info: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of_val(&info) as libc::c_int;
    let into = std::ptr::from_mut(&mut info).cast();
    let read = unsafe { libc::proc_pidinfo(pid as _, libc::PROC_PIDTASKINFO, 0, into, size) };
    assert_eq!(read, size, "{}", std::io::Error::last_os_error());
    info.pti_resident_size >> 20
}

#[cfg(not(target_os = "macos"))]
fn rss(pid: u32) -> u64 {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    let line = status.lines().find_map(|line| line.strip_prefix("VmRSS:"));
    let kib = line.unwrap().trim_end_matches("kB").trim();
    kib.parse::<u64>().unwrap() / 1024
}

/// A part that a stream brings is in memory once, and not also in the isolate, first in
/// its chunks and then joined. The same bytes as one buffer are the measure.
#[test]
fn a_streamed_part_is_not_collected_in_the_isolate() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let s3 = deploy(root.path()).await;
        let mut growth = Vec::new();
        for way in ["whole", "part"] {
            let node = Node::start(root.path(), &s3, way, &[]).await;
            assert_eq!(node.post("/put/warm", vec![b'w'; 1 << 20]).await.0, 200);
            let (_, id) = node.get("/begin/one").await;
            let path = format!("/{way}/one?id={id}&n=1");
            growth.push(node.growth(&path, vec![b'x'; 64 << 20]).await);
        }
        assert!(
            growth[1] * 4 < growth[0] * 3,
            "MiB as one buffer and as a stream: {growth:?}"
        );
    });
}

/// A part whose stream breaks off is not in the upload, and the same number can come again.
#[test]
fn a_part_that_breaks_off_is_not_in_the_upload() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let s3 = deploy(root.path()).await;
        let node = Node::start(root.path(), &s3, "a", &[]).await;
        let (_, id) = node.get("/begin/one").await;
        s3.take_calls();
        let broken = node.get(&format!("/breaks/one?id={id}&n=1&chunks=6")).await;
        assert_eq!(broken, (409, "the body broke off".into()));
        let calls = s3.take_calls();
        assert!(calls.iter().all(|call| call.op != "PART"), "{calls:?}");
        let again = node
            .post(&format!("/part/one?id={id}&n=1"), vec![b'y'; 3 << 20])
            .await;
        assert_eq!(again.0, 200, "{again:?}");
        let list = r#"[{"partNumber":1,"etag":""}]"#;
        let done = node
            .post(&format!("/complete/one?id={id}"), list.into())
            .await;
        assert_eq!(done, (200, (3 << 20).to_string()));
        let (_, body) = node.get("/get/one").await;
        assert!(body.bytes().all(|byte| byte == b'y'));
    });
}

/// The chunks of a part go with the event that took them in, when its client leaves.
#[test]
fn a_part_whose_event_ends_does_not_stay_in_memory() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let s3 = deploy(root.path()).await;
        let node = Node::start(root.path(), &s3, "a", &[]).await;
        let (_, id) = node.get("/begin/one").await;
        let before = node.allocated().await;
        let path = format!("/hangs/one?id={id}&n=1&chunks=64");
        celld::asyncrt::select! {
            answer = node.get(&path) => panic!("{answer:?}"),
            () = node.logs("the body hangs") => {}
        }
        let started = Instant::now();
        let mut left = node.allocated().await;
        while left > before + 16 {
            assert!(
                started.elapsed().as_secs() < 30,
                "{before} MiB, then {left}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
            left = node.allocated().await;
        }
    });
}

/// A chunk of a body is an `ArrayBuffer` or any view, and exactly its own bytes count.
/// Anything else ends the write with the error of workerd, and nothing is stored.
#[test]
fn every_chunk_is_stored_or_the_write_fails() {
    run(async {
        let root = tempfile::tempdir().unwrap();
        let s3 = deploy(root.path()).await;
        let node = Node::start(root.path(), &s3, "a", &[]).await;
        let mut wrong = Vec::new();
        for kind in ["buffer", "view", "words", "bytes"] {
            let put = node.get(&format!("/chunks/put?kind={kind}&end=1")).await;
            let (_, id) = node.get("/begin/one").await;
            let part = node
                .get(&format!("/chunks/one?id={id}&kind={kind}&end=1"))
                .await;
            let list = r#"[{"partNumber":1,"etag":""}]"#;
            node.post(&format!("/complete/one?id={id}"), list.into())
                .await;
            for (way, answer, key) in [("put", put, "put"), ("part", part, "one")] {
                let stored = node.get(&format!("/bytes/{key}")).await.1;
                if answer != (200, "stored".into()) || stored != "[0,1,2,3,4]" {
                    wrong.push(format!("{way} of {kind}: {answer:?} {stored}"));
                }
            }
            node.get("/delete/put").await;
            node.get("/delete/one").await;
        }
        s3.take_calls();
        let error = "TypeError: This ReadableStream did not return bytes.";
        for kind in ["text", "number", "nothing", "object"] {
            let (_, id) = node.get("/begin/one").await;
            for (way, path) in [
                ("put", format!("/chunks/put?kind={kind}")),
                ("part", format!("/chunks/one?id={id}&kind={kind}")),
            ] {
                // The stream stays open, so a write that goes on would hang.
                let answer = tokio::time::timeout(Duration::from_secs(20), node.get(&path)).await;
                let refused = (409, format!("{error}, {error}"));
                if answer.as_ref().ok() != Some(&refused) {
                    wrong.push(format!("{way} of {kind}: {answer:?}"));
                }
            }
        }
        let calls = s3.take_calls();
        let stored = |op: &str| matches!(op, "PUT" | "PART" | "COMPLETE");
        let stored = calls
            .iter()
            .filter(|call| stored(call.op) && call.key.starts_with("r2/"));
        assert_eq!(stored.count(), 0, "{calls:?}");
        assert!(wrong.is_empty(), "{wrong:#?}");
    });
}
