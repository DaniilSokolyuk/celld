// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! Each module of a loaded Worker gets the names that it imports from a
//! builtin, whatever the main module takes from there (denoland/celld#304).

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"loader", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01",
  "worker_loaders":[{"binding":"LOADER"}]
}"#;

const WORKER: &str = r#"
const modules = {
  "main.js": `
    import { WorkerEntrypoint } from "cloudflare:workers";
    import { join } from "node:path";
    import { names } from "./names.js";
    import { all } from "./all.js";
    import { posix } from "./other.js";
    export default class extends WorkerEntrypoint {
      fetch() { return Response.json({ ...names(WorkerEntrypoint), all, posix, join: join("a", "b") }); }
    }`,
  "names.js": `
    import { RpcTarget, waitUntil, env, WorkerEntrypoint } from "cloudflare:workers";
    export const names = (main) => ({
      RpcTarget: typeof RpcTarget, waitUntil: typeof waitUntil, env: env.NAME,
      same: main === WorkerEntrypoint,
    });`,
  "all.js": `
    import * as all_ from "cloudflare:workers";
    export const all = ["DurableObject", "RpcTarget", "env"].every((name) => name in all_);`,
  "other.js": `
    import path, { basename } from "node:path";
    export const posix = path.basename === basename && basename("a/b");`,
};
export default {
  async fetch(request, env) {
    const only = new URL(request.url).searchParams.get("without");
    const used = { ...modules };
    if (only) {
      delete used[only];
      used["main.js"] = used["main.js"]
        .replace('import { all } from "./all.js";', "const all = true;");
    }
    const worker = env.LOADER.load({
      compatibilityDate: "2026-01-01", mainModule: "main.js", modules: used,
      env: { NAME: "loaded" },
    });
    try {
      return await worker.getEntrypoint().fetch(request);
    } catch (error) {
      return new Response(String(error), { status: 500 });
    }
  },
};
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sibling_module_gets_the_names_it_imports() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    // Without a namespace import, only the names of the modules are there.
    for path in ["/?without=all.js", "/"] {
        let (status, body) = dev.get(path).await;
        assert_eq!(status, 200, "{path}: {body}");
        let answer: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            answer,
            serde_json::json!({
                "RpcTarget": "function", "waitUntil": "function", "env": "loaded",
                "same": true, "all": true, "posix": "b", "join": "a/b",
            }),
            "{path}"
        );
    }
}
