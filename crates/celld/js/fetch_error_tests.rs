// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `fetch_request_error` on errors that a real client returns.
//! `tests/egress_proxy.rs` covers the common failures through a whole node.

// The tests drive a client outside the execution domain.
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;

use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::{fetch_request_error, RedirectSubrequestLimit};

const CERTIFICATE: &[u8] = include_bytes!("../tests/fixtures/egress-proxy/cert.pem");
const KEY: &[u8] = include_bytes!("../tests/fixtures/egress-proxy/key.pem");

async fn failure(client: reqwest::ClientBuilder, url: &str) -> String {
    let error = client.build().unwrap().get(url).send().await.unwrap_err();
    fetch_request_error(&error)
}

async fn listen() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    (listener, port)
}

fn proxied(scheme: &str, host: &str, port: u16) -> reqwest::ClientBuilder {
    let url = format!("{scheme}://user:p%40ss-w0rd@{host}:{port}");
    reqwest::Client::builder().proxy(reqwest::Proxy::all(url).unwrap())
}

/// Fail to follow a redirect, with `reason` from the redirect policy.
async fn redirect_failure<E>(reason: fn() -> E) -> String
where
    E: Into<Box<dyn std::error::Error + Send + Sync>> + 'static,
{
    let (listener, port) = listen().await;
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _ = stream.read(&mut [0; 4096]).await.unwrap();
        let answer = b"HTTP/1.1 302 Found\r\nLocation: /next\r\nContent-Length: 0\r\n\r\n";
        stream.write_all(answer).await.unwrap();
    });
    let policy = reqwest::redirect::Policy::custom(move |attempt| attempt.error(reason()));
    let client = reqwest::Client::builder().no_proxy().redirect(policy);
    failure(client, &format!("http://127.0.0.1:{port}/"))
        .await
        .replace(&port.to_string(), "PORT")
}

#[tokio::test]
async fn the_redirect_limit_keeps_its_own_text() {
    let limit = || RedirectSubrequestLimit("over the limit".into());
    assert_eq!(redirect_failure(limit).await, "over the limit");
}

#[tokio::test]
async fn a_cause_is_added_once() {
    let top = "fetch: error following redirect for url (http://127.0.0.1:PORT/)";
    assert_eq!(
        redirect_failure(|| "too many hops").await,
        format!("{top}: too many hops")
    );
    // The message already says this.
    assert_eq!(redirect_failure(|| "following redirect").await, top);

    // An error without a source is its own root.
    let response = axum::http::Response::builder()
        .status(500)
        .body("")
        .unwrap();
    let error = reqwest::Response::from(response)
        .error_for_status()
        .unwrap_err();
    assert!(std::error::Error::source(&error).is_none());
    assert_eq!(fetch_request_error(&error), format!("fetch: {error}"));
}

#[tokio::test]
async fn http2_debug_data_from_a_proxy_is_not_shown() {
    let (listener, port) = listen().await;
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let debug = b"user:p@ss-w0rd";
        // Empty SETTINGS, then GOAWAY with ENHANCE_YOUR_CALM.
        let mut frames = vec![0, 0, 0, 4, 0, 0, 0, 0, 0];
        frames.extend([0, 0, 8 + debug.len() as u8, 7, 0, 0, 0, 0, 0]);
        frames.extend([0, 0, 0, 0, 0, 0, 0, 11]);
        frames.extend(debug);
        stream.write_all(&frames).await.unwrap();
        // Reading to the end keeps a reset from overtaking the frames.
        let _ = stream.read_to_end(&mut Vec::new()).await;
    });
    let client = proxied("http", "127.0.0.1", port).http2_prior_knowledge();
    assert_eq!(
        failure(client, "http://a.test/").await,
        "fetch: error sending request for url (http://a.test/): http2 error"
    );
}

#[tokio::test]
async fn a_certificate_error_does_not_name_the_proxy() {
    let certificate = CertificateDer::from_pem_slice(CERTIFICATE).unwrap();
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate],
            PrivateKeyDer::from_pem_slice(KEY).unwrap(),
        )
        .unwrap();
    let (listener, port) = listen().await;
    tokio::spawn(async move {
        let tls = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        while let Ok((stream, _)) = listener.accept().await {
            let _ = tls.accept(stream).await;
        }
    });
    for url in ["http://a.test/", "https://a.test/"] {
        // The certificate is for `tls.test` only.
        let client = proxied("https", "localhost", port)
            .add_root_certificate(reqwest::Certificate::from_pem(CERTIFICATE).unwrap());
        assert_eq!(
            failure(client, url).await,
            format!(
                "fetch: error sending request for url ({url}): \
                 invalid peer certificate: NotValidForName"
            )
        );
    }
}
