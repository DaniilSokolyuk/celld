// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! A body has the Content-Type of its kind, as in workerd, and bytes have none, also when
//! they go from one isolate to another.

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"types", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "worker_loaders":[{"binding":"LOADER"}],
  "durable_objects":{"bindings":[{"name":"CELL","class_name":"Cell"}]},
  "services":[{"binding":"SELF","service":"types","entrypoint":"Peer","props":{"a":1}}],
  "migrations":[{"tag":"v1","new_sqlite_classes":["Cell"]}]
}"#;

const WORKER: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
// Says what it got, and answers with the kind of body that the path names.
const answer = (request) => {
  const body = { "/text": "text", "/bytes": new TextEncoder().encode("text") }[new URL(request.url).pathname];
  return new Response(body, { headers: { "x-got": request.headers.get("content-type") ?? "none" } });
};
export class Cell extends DurableObject { fetch(request) { return answer(request); } }
export class Peer extends WorkerEntrypoint { fetch(request) { return answer(request); } }
const CHILD = `export default { fetch(request) { return (${answer})(request); } };`;
const TEXT = "text/plain;charset=UTF-8";
const type = (message) =>
  (message.headers.get("content-type") ?? "none").replace(/boundary=.*/, "boundary=B");
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname !== "/check") return answer(request);
    const form = new FormData();
    form.set("a", "b");
    const kinds = [
      ["string", "text", TEXT], ["empty", "", TEXT], ["number", 5, TEXT], ["object", {}, TEXT],
      ["params", new URLSearchParams("a=b"), "application/x-www-form-urlencoded;charset=UTF-8"],
      ["form", form, "multipart/form-data; boundary=B"],
      ["blob", new Blob(["x"], { type: "a/b" }), "a/b"], ["bare blob", new Blob(["x"]), "none"],
      ["buffer", new ArrayBuffer(2), "none"], ["bytes", new Uint8Array(2), "none"],
      ["null", null, "none"],
    ];
    const targets = {
      network: { fetch: (_, init) => fetch(url.origin + "/", init) },
      object: env.CELL.getByName("a"),
      service: env.SELF,
      loaded: env.LOADER.get("a", () => ({
        compatibilityDate: "2026-01-01", mainModule: "m.js", modules: { "m.js": CHILD },
      })).getEntrypoint(),
    };
    const wrong = [];
    const check = (name, got, expected) => {
      if (got !== expected) wrong.push(`${name}: ${got}, not ${expected}`);
    };
    for (const [name, body, expected] of kinds) {
      const init = { method: "POST", body };
      check(`Request of ${name}`, type(new Request("http://x/", init)), expected);
      check(`Response of ${name}`, type(new Response(body)), expected);
      const own = { ...init, headers: { "Content-Type": "own/type" } };
      check(`own type of ${name}`, type(new Request("http://x/", own)), "own/type");
      for (const [target, stub] of Object.entries(targets)) {
        const got = (await stub.fetch("http://x/", init)).headers.get("x-got");
        check(`${name} to ${target}`, got.replace(/boundary=.*/, "boundary=B"), expected);
      }
    }
    for (const [target, stub] of Object.entries(targets)) {
      if (target === "network") continue;
      check(`text from ${target}`, type(await stub.fetch("http://x/text")), TEXT);
      const bytes = await stub.fetch("http://x/bytes");
      check(`bytes from ${target}`, type(bytes), "none");
      check(`the bytes from ${target}`, await bytes.text(), "text");
    }
    const removed = new Request("http://x/", { method: "POST", body: "text" });
    removed.headers.delete("content-type");
    check("removed", (await targets.object.fetch(removed)).headers.get("x-got"), "none");
    return Response.json(wrong);
  },
};"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_has_the_type_of_its_kind() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    assert_eq!(dev.get("/check").await, (200, "[]".into()));

    // What a client sent and gets has the headers of its sender.
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for (path, got) in [("text", Some("text/plain;charset=UTF-8")), ("bytes", None)] {
        let request = client.post(format!("{}/{path}", dev.url));
        let answer = request.body(&b"words"[..]).send().await.unwrap();
        let headers = answer.headers();
        assert_eq!(headers["x-got"], "none", "{path}");
        let kind = headers
            .get("content-type")
            .map(|kind| kind.to_str().unwrap());
        assert_eq!(kind, got, "{path}");
    }
}
