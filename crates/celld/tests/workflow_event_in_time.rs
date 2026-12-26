// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The tests drive a real `celld dev` process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `step.waitForEvent()` takes an event that came before its deadline, also when the
//! Workflow looks for it later.

mod support;

use support::Dev;

const CONFIG: &str = r#"{
  "name":"events", "main":"index.js", "no_bundle":true, "compatibility_date":"2026-01-01",
  "workflows":[{"name":"wait","binding":"WAIT","class_name":"Wait"}]
}"#;

const WORKER: &str = r#"
import { WorkflowEntrypoint } from "cloudflare:workers";
export class Wait extends WorkflowEntrypoint {
  async run(event, step) {
    const waits = step.waitForEvent("wait", { type: "go", timeout: 3000 })
      .then((event) => event.payload, (error) => `error: ${error.message}`);
    // Nothing of this instance is looked at again before this step ends.
    const busy = step.do("busy", () => new Promise((done) => setTimeout(() => done("done"), 6000)));
    const [first] = await Promise.all([waits, busy]);
    const next = await step.waitForEvent("next", { type: "go", timeout: 3000 })
      .then((event) => event.payload, () => "nothing");
    return [first.startsWith("error: ") ? "timed out" : first, next].join(", ");
  }
}
export default {
  async fetch(request, { WAIT }) {
    const { pathname } = new URL(request.url);
    const [, id, what] = pathname.split("/");
    if (what === "create") { await WAIT.create({ id }); return new Response("ok"); }
    if (what === "send") await (await WAIT.get(id)).sendEvent({ type: "go", payload: "event" });
    if (what === "status") return Response.json(await (await WAIT.get(id)).status());
    return new Response("ok");
  },
};
"#;

#[tokio::test]
async fn an_event_before_the_deadline_is_taken_after_it() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let ok = (200, "ok".to_string());
    let started = std::time::Instant::now();
    for id in ["early", "late"] {
        assert_eq!(dev.get(&format!("/{id}/create")).await, ok);
    }
    tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
    assert_eq!(dev.get("/early/send").await, ok);
    // The deadline is counted from after the creation.
    assert!(started.elapsed().as_millis() < 3000, "the machine is slow");
    // Both deadlines are over, and both instances are still busy.
    tokio::time::sleep(std::time::Duration::from_millis(3500)).await;
    assert_eq!(dev.get("/late/send").await, ok);
    // The first wait takes no event that came too late, and leaves it for the next one.
    for (id, expected) in [("early", "event, nothing"), ("late", "timed out, event")] {
        let status = finished(&dev, id).await;
        assert_eq!(status["output"], expected, "{id}: {status}");
    }
}

async fn finished(dev: &Dev, id: &str) -> serde_json::Value {
    for _ in 0..80 {
        let (_, status) = dev.get(&format!("/{id}/status")).await;
        let status: serde_json::Value = serde_json::from_str(&status).unwrap();
        if ["complete", "errored"].contains(&status["status"].as_str().unwrap()) {
            return status;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!("the Workflow does not end\n{}", dev.log());
}
