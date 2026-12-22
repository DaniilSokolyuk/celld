// Modified by Zed Industries: operator-provided CA certificates for outbound sockets.
//! Outbound TCP host ops for `cloudflare:sockets` `connect()`.
//!
//! A socket is a split tokio stream in a process-global registry: the
//! read and write halves live behind separate async mutexes so a
//! pending read never blocks a write. `startTls()` takes both halves
//! back, reunites them, runs the rustls handshake, and registers the
//! upgraded stream under a new id — the old id is gone, which is what
//! makes the old Socket's streams fail instead of leaking plaintext.
//!
//! Every op is an `asyncrt` promise. The ops do their own tokio I/O
//! instead of going through a connector task: unlike an outbound
//! WebSocket, a TCP socket never outlives the event that created it
//! (the request context frees it at retirement), so nothing has to
//! survive the request driver.

use super::*;
use rustls::pki_types::{pem::PemObject, CertificateDer};
use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::Weak;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;

trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

type Duplex = Box<dyn Stream>;
type ReadHalf = tokio::io::ReadHalf<Duplex>;
type WriteHalf = tokio::io::WriteHalf<Duplex>;

struct TcpSocket {
    read: Arc<tokio::sync::Mutex<Option<ReadHalf>>>,
    write: Arc<tokio::sync::Mutex<Option<WriteHalf>>>,
}

fn registry() -> &'static Mutex<HashMap<u64, TcpSocket>> {
    static SOCKETS: OnceLock<Mutex<HashMap<u64, TcpSocket>>> = OnceLock::new();
    SOCKETS.get_or_init(Default::default)
}

fn next_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// Drop one socket's registry entry, which closes the connection. The
/// request context calls this for every socket the event opened, so an
/// abandoned socket cannot outlive its event. Idempotent.
pub(super) fn free(id: u64) {
    registry().lock().unwrap().remove(&id);
}

/// The event that owns a socket, held from before the socket opens.
struct Owner(Weak<IoContext>);

impl Owner {
    fn claim(id: u64) -> Self {
        let context = current_context();
        context.tcp_sockets.lock().unwrap().push(id);
        Self(Arc::downgrade(&context))
    }

    /// Register the open stream, unless the event ended first. The event frees
    /// its sockets once, so a later entry would hold the connection open for
    /// the life of the process.
    fn insert(&self, id: u64, stream: Duplex) -> Result<(), String> {
        let ended = || "the event ended before the socket opened".to_string();
        let context = self.0.upgrade().ok_or_else(ended)?;
        // Held across the insert, so `close_sockets` runs before or after it.
        let sockets = context.tcp_sockets.lock().unwrap();
        if !sockets.contains(&id) {
            return Err(ended());
        }
        insert(id, stream);
        Ok(())
    }
}

fn insert(id: u64, stream: Duplex) {
    let (read, write) = tokio::io::split(stream);
    registry().lock().unwrap().insert(
        id,
        TcpSocket {
            read: Arc::new(tokio::sync::Mutex::new(Some(read))),
            write: Arc::new(tokio::sync::Mutex::new(Some(write))),
        },
    );
}

#[cfg(celld_internal_tests)]
fn test_root() -> &'static Mutex<Option<Vec<u8>>> {
    static ROOT: OnceLock<Mutex<Option<Vec<u8>>>> = OnceLock::new();
    ROOT.get_or_init(Default::default)
}

/// Trust one extra DER root for outbound TLS, so test servers with
/// self-signed certificates verify. No compatibility guarantee.
#[cfg(celld_internal_tests)]
#[doc(hidden)]
pub fn test_extra_tls_root(der: Vec<u8>) {
    *test_root().lock().unwrap() = Some(der);
}

/// Load the operator's trust bundle before accepting Worker requests.
pub fn init_socket_tls() -> anyhow::Result<()> {
    tls_connector().map_err(anyhow::Error::msg)?;
    Ok(())
}

fn tls_connector() -> Result<tokio_rustls::TlsConnector, String> {
    #[cfg(celld_internal_tests)]
    if let Some(der) = test_root().lock().unwrap().clone() {
        return build_tls_connector(Some(der)).map_err(|error| format!("{error:#}"));
    }
    static CONNECTOR: OnceLock<Result<tokio_rustls::TlsConnector, String>> = OnceLock::new();
    CONNECTOR
        .get_or_init(|| build_tls_connector(None).map_err(|error| format!("{error:#}")))
        .clone()
}

fn build_tls_connector(extra_root: Option<Vec<u8>>) -> anyhow::Result<tokio_rustls::TlsConnector> {
    // Keep public TLS working on hosts without a system certificate store.
    let mut roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    if let Some(path) = std::env::var_os("CELLD_EXTRA_CA_CERTS") {
        let path = std::path::Path::new(&path);
        let context = || format!("loading CELLD_EXTRA_CA_CERTS from {}", path.display());
        let certificates = CertificateDer::pem_file_iter(path).with_context(context)?;
        let before = roots.len();
        for certificate in certificates {
            roots
                .add(certificate.with_context(context)?)
                .with_context(context)?;
        }
        anyhow::ensure!(roots.len() > before, "{}: no certificates found", context());
    }
    if let Some(der) = extra_root {
        roots.add(CertificateDer::from(der))?;
    }
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(tokio_rustls::TlsConnector::from(Arc::new(config)))
}

async fn handshake(stream: Duplex, host: String) -> Result<Duplex, String> {
    let name = rustls::pki_types::ServerName::try_from(host)
        .map_err(|error| format!("invalid TLS server name: {error}"))?;
    let tls = tls_connector()?
        .connect(name, stream)
        .await
        .map_err(|error| format!("TLS handshake failed: {error}"))?;
    Ok(Box::new(tls))
}

#[derive(serde::Deserialize)]
struct ConnectArgs {
    hostname: String,
    port: u16,
    secure: bool,
    #[serde(default)]
    expected_host: Option<String>,
}

pub(super) fn op_tcp_connect(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    match &actor_runtime_state(scope).egress {
        EgressPolicy::Allow => {}
        EgressPolicy::Deny => {
            return loader_throw(
                scope,
                "This worker is not permitted to access the internet via global functions.",
            );
        }
        // A Fetcher is still an authority boundary for sockets. celld's
        // service protocol has no bidirectional CONNECT tunnel, so refusing is
        // required: a direct TcpStream here would silently bypass the broker.
        EgressPolicy::Broker(_) => {
            return loader_throw(
                scope,
                "A globalOutbound Fetcher cannot broker connect() in celld.",
            );
        }
    }
    let raw = args.get(0).to_rust_string_lossy(scope);
    let request: ConnectArgs = match serde_json::from_str(&raw) {
        Ok(request) => request,
        Err(error) => return loader_throw(scope, &format!("connect(): {error}")),
    };
    // The id exists before the connection does, so the request context
    // can own the socket even if the event ends mid-connect.
    let id = next_id();
    let owner = Owner::claim(id);
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Tcp);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let socket = crate::outbound::Socket::Connect;
        let connection = crate::outbound::connect(&request.hostname, request.port, socket)
            .await
            .map_err(|error| {
                format!(
                    "connection to {}:{} failed: {error}",
                    request.hostname, request.port
                )
            })?;
        let stream = connection.stream;
        let remote = if connection.proxied {
            None
        } else {
            stream.peer_addr().map(|a| a.to_string()).ok()
        };
        let local = stream.local_addr().map(|a| a.to_string()).ok();
        let mut stream: Duplex = Box::new(stream);
        if request.secure {
            let host = request.expected_host.unwrap_or(request.hostname);
            stream = handshake(stream, host).await?;
        }
        owner.insert(id, stream)?;
        Ok::<String, String>(
            serde_json::json!({
                "id": id,
                "remoteAddress": remote,
                "localAddress": local,
            })
            .to_string(),
        )
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_tcp_read(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let half = registry().lock().unwrap().get(&id).map(|s| s.read.clone());
    let async_id = asyncrt::enqueue(async move {
        let half = half.ok_or("socket is closed")?;
        let mut guard = half.lock().await;
        let read = guard.as_mut().ok_or("socket is closed")?;
        let mut buffer = vec![0u8; 16 * 1024];
        let n = read
            .read(&mut buffer)
            .await
            .map_err(|error| format!("read failed: {error}"))?;
        buffer.truncate(n);
        Ok::<Vec<u8>, String>(buffer)
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_tcp_write(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let Some(bytes) = view_bytes(args.get(1)) else {
        return loader_throw(scope, "socket write needs bytes");
    };
    let half = registry().lock().unwrap().get(&id).map(|s| s.write.clone());
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Tcp);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let half = half.ok_or("socket is closed")?;
        let mut guard = half.lock().await;
        let write = guard.as_mut().ok_or("socket is closed")?;
        write
            .write_all(&bytes)
            .await
            .map_err(|error| format!("write failed: {error}"))?;
        write
            .flush()
            .await
            .map_err(|error| format!("flush failed: {error}"))?;
        Ok::<String, String>(String::new())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_tcp_shutdown(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let half = registry().lock().unwrap().get(&id).map(|s| s.write.clone());
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Tcp);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let half = half.ok_or("socket is closed")?;
        let mut guard = half.lock().await;
        let write = guard.as_mut().ok_or("socket is closed")?;
        write
            .shutdown()
            .await
            .map_err(|error| format!("shutdown failed: {error}"))?;
        Ok::<String, String>(String::new())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_tcp_close(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    free(id);
}

#[derive(serde::Deserialize)]
struct StartTlsArgs {
    id: u64,
    host: String,
}

pub(super) fn op_tcp_starttls(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let raw = args.get(0).to_rust_string_lossy(scope);
    let request: StartTlsArgs = match serde_json::from_str(&raw) {
        Ok(request) => request,
        Err(error) => return loader_throw(scope, &format!("startTls(): {error}")),
    };
    let new_id = next_id();
    let owner = Owner::claim(new_id);
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Tcp);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        // The plaintext socket remains registered while the gate waits so the
        // event cleanup can close it. Consume it only when the TLS handshake can
        // start, and make every later operation on the old id fail.
        let taken = registry().lock().unwrap().remove(&request.id);
        let socket = taken.ok_or("socket is closed")?;
        let read = socket.read.lock().await.take().ok_or("socket is closed")?;
        let write = socket.write.lock().await.take().ok_or("socket is closed")?;
        let stream = read.unsplit(write);
        let stream = handshake(stream, request.host).await?;
        owner.insert(new_id, stream)?;
        Ok::<String, String>(serde_json::json!({ "id": new_id }).to_string())
    });
    rv.set(promise_for(scope, async_id));
}
