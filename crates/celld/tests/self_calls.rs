// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A Worker calls itself through a service binding. Eight calls inside each other are the
//! limit, and calls at the same time do not count for each other.

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"self", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "services":[{"binding":"SELF","service":"self"}]
}"#;

const WORKER: &str = r#"
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const many = Number(url.searchParams.get("many") ?? 1);
    const deep = Number(url.searchParams.get("deep") ?? 0);
    if (deep === 0) return new Response("end");
    try {
      const calls = Array.from({ length: many }, async () => {
        // The depth has to outlast a wait.
        await sleep(5);
        return (await env.SELF.fetch(`http://self/?deep=${deep - 1}`)).text();
      });
      return new Response((await Promise.all(calls)).join());
    } catch (error) {
      return new Response(`${error.name}: ${error.message}`);
    }
  },
};"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_calls_inside_each_other_count_for_the_limit() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let ends = |count: usize| (200, vec!["end"; count].join(","));
    for (path, expected) in [
        ("/?deep=1&many=50", ends(50)),
        ("/?deep=8&many=20", ends(20)),
        ("/?deep=8", ends(1)),
    ] {
        assert_eq!(dev.get(path).await, expected, "{path}\n{}", dev.log());
    }
    let refused = "Error: Service binding recursion limit exceeded (8)";
    for path in ["/?deep=9", "/?deep=1000"] {
        assert_eq!(dev.get(path).await, (200, refused.to_owned()), "{path}");
    }
}
