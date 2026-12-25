// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box test, not node code, so the execution boundary's injected clock,
// filesystem and async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! What `celld deploy` takes from a Wrangler config, and what it refuses.

use serde_json::{json, Value};

/// Build a Worker `b` with one Durable Object binding, extended by `more`.
fn build(more: Value) -> anyhow::Result<celld::deploy::Built> {
    let project = tempfile::tempdir().unwrap();
    let mut binding = json!({ "name": "COUNTER", "class_name": "Counter" });
    let fields = more.as_object().unwrap().clone();
    binding.as_object_mut().unwrap().extend(fields);
    let config = json!({
        "name": "b",
        "main": "worker.js",
        "no_bundle": true,
        "durable_objects": { "bindings": [binding] },
    });
    std::fs::write(project.path().join("wrangler.json"), config.to_string()).unwrap();
    let worker = "export class Counter {}\nexport default {};\n";
    std::fs::write(project.path().join("worker.js"), worker).unwrap();
    celld::deploy::build(&celld::deploy::Options {
        config: Some(project.path().to_path_buf()),
        bucket: None,
        endpoint: None,
        region: None,
        dry_run: false,
        json: false,
        vars: celld::deploy::VarOverrides::None,
        local_images: true,
        no_activate: false,
    })
}

/// The class of another script would count as one of this script, and the node
/// would give the binding the wrong objects or not start at all.
#[test]
fn a_binding_to_the_class_of_another_script_is_refused() {
    let refusal = |more: Value| format!("{:#}", build(more).err().expect("a refusal"));
    let error = refusal(json!({ "script_name": "a" }));
    for part in ["COUNTER", "`script_name`", "\"a\""] {
        assert!(error.contains(part), "{error}");
    }
    let error = refusal(json!({ "script_name": 7 }));
    assert!(error.contains("must be a string"), "{error}");
    let error = refusal(json!({ "script_name": "b", "environment": "staging" }));
    assert!(error.contains("`environment`"), "{error}");
}

/// Wrangler takes the script's own name too: it is the same as no name.
#[test]
fn a_binding_that_names_its_own_script_is_local() {
    let plain = build(json!({})).unwrap();
    let named = build(json!({ "script_name": "b" })).unwrap();
    assert_eq!(named.version, plain.version);
}
