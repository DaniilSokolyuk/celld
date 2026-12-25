// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

// A black-box runner: it boots the binary and polls TCP with wall-clock
// deadlines, outside the node's injected clock and filesystem.
#![allow(clippy::disallowed_methods)]

//! A path that ends with a slash names a directory's page, as on Cloudflare:
//! `/docs/` is `docs/index.html`, and `/docs` redirects there.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

// Each test binary uses its own part of the harness.
#[allow(dead_code)]
mod support;

use support::Dev;

fn get(port: u16, path: &str) -> std::io::Result<String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    Ok(response)
}

async fn start(html_handling: &str) -> (Dev, u16) {
    let project = tempfile::tempdir().expect("project dir");
    let config = format!(
        r#"{{"name": "site", "assets": {{"directory": "public",
            "html_handling": "{html_handling}", "not_found_handling": "404-page"}}}}"#
    );
    for (file, text) in [
        ("wrangler.jsonc", config.as_str()),
        ("public/index.html", "home"),
        ("public/about.html", "about"),
        ("public/docs/index.html", "docs"),
        ("public/both.html", "the page both"),
        ("public/both/index.html", "the directory both"),
        ("public/404.html", "nothing here"),
        ("public/_headers", "/docs/\n  X-Page: docs\n"),
        (
            "public/_redirects",
            "/old/ /docs/ 301\n/go/* /:splat\n/was* /:splat\n/two/:a/:b /:a/:b?of=:b\n\
             /away/* https://example.com/:splat\n/at* //example.com/:splat\n/page* /:splat 200\n",
        ),
    ] {
        let path = project.path().join(file);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("create a directory");
        std::fs::write(path, text).expect("write a file");
    }
    let dev = Dev::start_in(project, &[]).await;
    let port = dev.port;
    (dev, port)
}

/// The status, the redirect's target, and the page.
fn answer(port: u16, path: &str) -> (String, String, String) {
    let response = get(port, path).expect("an answer");
    let (head, body) = response.split_once("\r\n\r\n").expect("a head");
    let status = head.split(' ').nth(1).expect("a status").to_string();
    let location = head
        .lines()
        .find_map(|line| line.strip_prefix("location: "))
        .unwrap_or_default();
    (status, location.to_string(), body.to_string())
}

#[tokio::test]
async fn a_trailing_slash_names_a_directory_page() {
    let page = |status: &str, body: &str| (status.to_string(), String::new(), body.to_string());
    let moved = |to: &str| ("307".to_string(), to.to_string(), String::new());

    let (_dev, port) = start("auto-trailing-slash").await;
    assert_eq!(answer(port, "/docs"), moved("/docs/"));
    assert_eq!(answer(port, "/docs/"), page("200", "docs"));
    assert_eq!(answer(port, "/docs/index.html"), moved("/docs/"));
    assert_eq!(answer(port, "/about/"), moved("/about"));
    assert_eq!(answer(port, "/about"), page("200", "about"));
    for path in ["/about.html", "/about/index", "/about/index.html"] {
        assert_eq!(answer(port, path), moved("/about"), "{path}");
    }
    for path in ["/docs.html", "/docs/index"] {
        assert_eq!(answer(port, path), moved("/docs/"), "{path}");
    }
    assert_eq!(answer(port, "/no/such/"), page("404", "nothing here"));
    assert_eq!(answer(port, "/no.html"), page("404", "nothing here"));
    assert_eq!(answer(port, "/index"), moved("/"));
    let docs = get(port, "/docs/").expect("the page");
    assert!(docs.contains("x-page: docs"), "{docs}");
    let old = answer(port, "/old/");
    assert_eq!((old.0.as_str(), old.1.as_str()), ("301", "/docs/"));
    // An empty segment is still nobody's path.
    for path in ["//docs/", "/docs//", "/docs/../docs/"] {
        assert_eq!(answer(port, path).0, "404", "{path}");
    }

    let (_dev, port) = start("force-trailing-slash").await;
    assert_eq!(answer(port, "/about"), moved("/about/"));
    assert_eq!(answer(port, "/about/"), page("200", "about"));
    assert_eq!(answer(port, "/docs/"), page("200", "docs"));
    for path in ["/docs", "/docs.html", "/docs/index", "/docs/index.html"] {
        assert_eq!(answer(port, path), moved("/docs/"), "{path}");
    }

    let (_dev, port) = start("drop-trailing-slash").await;
    assert_eq!(answer(port, "/docs/"), moved("/docs"));
    assert_eq!(answer(port, "/docs"), page("200", "docs"));
    assert_eq!(answer(port, "/about/"), moved("/about"));
    assert_eq!(answer(port, "/docs.html"), moved("/docs"));

    let (_dev, port) = start("none").await;
    assert_eq!(answer(port, "/about.html"), page("200", "about"));
    assert_eq!(answer(port, "/docs/index.html"), page("200", "docs"));
    for path in ["/about", "/about/", "/docs", "/docs/", "/docs.html"] {
        assert_eq!(answer(port, path), page("404", "nothing here"), "{path}");
    }
}

/// Two pages can have one address in a mode. The other then keeps its own name:
/// a redirect would show the wrong page, and nothing would show the right one.
#[tokio::test]
async fn a_page_without_an_address_keeps_its_name() {
    let page = |body: &str| ("200".to_string(), String::new(), body.to_string());
    let moved = |to: &str| ("307".to_string(), to.to_string(), String::new());

    let (_dev, port) = start("force-trailing-slash").await;
    assert_eq!(answer(port, "/both/"), page("the directory both"));
    assert_eq!(answer(port, "/both.html"), page("the page both"));
    assert_eq!(answer(port, "/both"), moved("/both/"));

    let (_dev, port) = start("drop-trailing-slash").await;
    assert_eq!(answer(port, "/both"), page("the page both"));
    assert_eq!(answer(port, "/both/index.html"), page("the directory both"));
    assert_eq!(answer(port, "/both/"), moved("/both"));
}

/// A browser drops a tab from a URL and takes two slashes at the begin for a host.
/// So a part of the path that a rule puts into its target must stay a part of a path.
#[tokio::test]
async fn a_rule_does_not_send_a_visitor_to_another_site() {
    let (_dev, port) = start("auto-trailing-slash").await;
    let to = |path: &str| {
        let (status, location, _) = answer(port, path);
        assert_eq!(status, "302", "{path}");
        location
    };
    let site = url::Url::parse("http://site.example/").expect("a URL");
    for path in [
        "/go/%09/evil.example",
        "/go/%09%09/evil.example",
        "/go/%0A/evil.example",
        "/go/%0D/evil.example",
        "/was/evil.example",
        "/was/%09/evil.example",
        "/two/%09/evil.example",
    ] {
        let location = to(path);
        let target = site.join(&location).expect("a target");
        assert_eq!(target.host_str(), site.host_str(), "{path} -> {location:?}");
    }
    assert_eq!(to("/was/evil.example"), "/evil.example");
    // What a character means in a URL does not change on the way.
    assert_eq!(
        to("/go/a/b%3Fc%23d%25e%20%C5%99"),
        "/a/b%3Fc%23d%25e%20%C5%99"
    );
    assert_eq!(to("/two/a/b"), "/a/b?of=b");
    // The site of the rule stays, and its slashes too.
    assert_eq!(to("/away/a%09b"), "https://example.com/a%09b");
    assert_eq!(to("/at/a"), "//example.com//a");
    let page = ("200".to_string(), String::new(), "about".to_string());
    assert_eq!(answer(port, "/page/about"), page);
}
