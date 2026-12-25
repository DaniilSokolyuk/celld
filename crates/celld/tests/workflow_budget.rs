//! The steps of a Workflow run in the alarm of its object, and only their own
//! timeouts limit them, as on Cloudflare
//! (<https://developers.cloudflare.com/workflows/reference/limits/>).

// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::time::{Duration, Instant};

use support::Dev;

const CONFIG: &str = r#"{
  "name":"flows", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "workflows":[{"binding":"FLOW","name":"flow","class_name":"Flow"}]
}"#;

const WORKER: &str = r#"
import { WorkflowEntrypoint } from "cloudflare:workers";

const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class Flow extends WorkflowEntrypoint {
  async run(event, step) {
    const mode = event.payload;
    const starts = [];
    if (mode === "long") {
      starts.push(await step.do("long", async ({ attempt }) => {
        console.log("start long");
        await pause(7000);
        return attempt;
      }));
    } else if (mode === "many") {
      for (let n = 0; n < 9; n++) {
        starts.push(await step.do("short " + n, async ({ attempt }) => {
          console.log("start short " + n);
          await pause(1000);
          return attempt;
        }));
      }
    } else {
      const config = { timeout: 1000, retries: { limit: 1, delay: 500 } };
      await step.do("hangs", config, async () => {
        console.log("start hangs");
        await new Promise(() => {});
      });
    }
    return starts.join();
  }
}

export default {
  async fetch(request, env) {
    const id = new URL(request.url).pathname.slice(1);
    if (request.url.endsWith("?create")) await env.FLOW.create({ id, params: id });
    return Response.json(await (await env.FLOW.get(id)).status());
  },
};
"#;

async fn ends(dev: &Dev, id: &str) -> String {
    let started = Instant::now();
    loop {
        let (code, status) = dev.get(&format!("/{id}")).await;
        assert_eq!(code, 200, "{status}");
        if status.contains("complete") || status.contains("errored") {
            return status;
        }
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "{id}: {status}\n{}",
            dev.log()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// One step that is longer than the budget of a handler, many that are longer
/// together, and one that its own timeout ends. The budget once cut the first
/// two, and the instance then waited for ever for the run that was cut.
#[tokio::test]
async fn only_the_timeout_of_a_step_ends_it() {
    let dev = Dev::start(CONFIG, WORKER, &[("CELLD_HANDLER_BUDGET_S", "4")]).await;
    for id in ["long", "many", "hangs"] {
        let (code, body) = dev.get(&format!("/{id}?create")).await;
        assert_eq!(code, 200, "{body}");
    }
    let (long, many, hangs) =
        tokio::join!(ends(&dev, "long"), ends(&dev, "many"), ends(&dev, "hangs"));
    assert!(long.contains(r#""output":"1""#), "{long}");
    assert!(many.contains(r#""output":"1,1,1,1,1,1,1,1,1""#), "{many}");
    assert!(
        hangs.contains("timed out after 1000 ms (attempt 2)"),
        "{hangs}"
    );
    let log = dev.log();
    let starts = |step: &str| log.matches(&format!("start {step}")).count();
    assert_eq!(
        (starts("long"), starts("short"), starts("hangs")),
        (1, 9, 2),
        "{log}"
    );
}
