// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! An isolate asks V8 to look at the memory of the node when it makes a buffer. V8 forgets
//! that if the turn ends before the next stack check, and the isolate must not go on as if
//! somebody still looked.

mod support;

use std::time::Duration;

use support::Dev;

const CONFIG: &str = r#"{
  "name":"lost", "main":"index.js", "no_bundle":true, "compatibility_date":"2026-01-01"
}"#;

const WORKER: &str = r#"
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
const kept = [];
// The last thing in a turn is a small buffer, each in its own way.
const small = () => { kept[0] = new ArrayBuffer(4096); };
const ends = {
  none: () => {},
  timer: () => { setTimeout(() => { kept.push(new ArrayBuffer(4096)); }, 20); },
  bare: () => { setTimeout(small, 20); },
  later: (ctx) => { ctx.waitUntil((async () => { await wait(20); small(); })()); },
  loose: () => { (async () => { await wait(20); small(); })(); },
  abort: () => {
    const controller = new AbortController();
    controller.signal.onabort = small;
    setTimeout(() => controller.abort(), 20);
  },
  answer: () => {},
};
export default {
  async fetch(request, env, ctx) {
    const { pathname, searchParams } = new URL(request.url);
    if (pathname === "/end") {
      const by = searchParams.get("by");
      ends[by](ctx);
      await wait(by === "answer" ? 0 : 60);
      const answer = new Response("ended");
      if (by === "answer") small();
      return answer;
    }
    if (pathname === "/loop") {
      const all = [];
      for (let n = 0; n < 400 * 16; n++) all.push(new Uint8Array(65536).fill(1));
      return new Response(`kept ${all.length / 16} MiB`);
    }
    return new Response("ok");
  },
};
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_look_that_v8_forgets_is_taken_at_the_end_of_the_turn() {
    for by in ["none", "timer", "bare", "later", "loose", "abort", "answer"] {
        // So little that the node is short from the beginning.
        let dev = Dev::start(CONFIG, WORKER, &[("CELLD_MEMORY_LIMIT_MB", "170")]).await;
        let ended = dev.get(&format!("/end?by={by}")).await;
        assert_eq!(ended, (200, "ended".into()), "{by}\n{}", dev.log());
        tokio::time::sleep(Duration::from_millis(100)).await;
        let (status, body) = dev.get("/loop").await;
        assert_eq!(status, 503, "{by}: {body}\n{}", dev.log());
        assert_eq!(dev.get("/").await, (200, "ok".into()), "{by}");
        assert!(dev.log().contains("isolate_ended_for_the_node"), "{by}");
    }
}
