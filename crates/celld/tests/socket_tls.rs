// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// The test drives a real node process with an operator-supplied trust bundle.
#![allow(clippy::disallowed_methods)]

use std::process::Command;

#[test]
fn invalid_extra_ca_bundle_stops_startup() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("roots.pem");
    for bundle in [
        None,
        Some("not a PEM bundle"),
        Some("-----BEGIN CERTIFICATE-----\nYWJj\n-----END CERTIFICATE-----\n"),
    ] {
        if let Some(contents) = bundle {
            std::fs::write(&path, contents).unwrap();
        }
        let output = Command::new(env!("CARGO_BIN_EXE_celld"))
            .current_dir(root.path())
            .args(["--no-control-plane", "--listen", "127.0.0.1:0"])
            .env_clear()
            // Bound the failure case even if the node ignores the CA setting.
            .env("CELLD_TEST_SCRIPT_PATH", root.path().join("missing.js"))
            .env("CELLD_EXTRA_CA_CERTS", &path)
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success());
        assert!(error.contains("CELLD_EXTRA_CA_CERTS"), "{error}");
        assert!(error.contains("roots.pem"), "{error}");
    }
}
