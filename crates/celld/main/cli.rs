// Modified by Zed Industries: pin the node-session id in the data dir (ported from ryuzcorp/cello, upstream #249); staged activation (ported from ryuzcorp/cello).
// Modified by Zed Industries: document structured Worker console logs.
// Modified by Zed Industries: document additional TCP trust roots.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The command line: what the process was asked to do, and the help text
//! that documents it.
//!
//! Parsing answers one question — which `Action` to take — and refuses
//! anything ambiguous rather than guessing. The help text is the public
//! description of the configuration surface and remains stable across builds.
pub(crate) struct Settings {
    pub(crate) control_plane: bool,
    pub(crate) bucket: Option<String>,
    pub(crate) load_deployment: bool,
    pub(crate) endpoint: Option<String>,
    pub(crate) region: String,
    pub(crate) listen: celld::startup::Listen,
    pub(crate) internal_listen: celld::startup::Listen,
    pub(crate) advertise: Option<String>,
    pub(crate) unsafe_public_advertise: bool,
    /// Whether forwarded scheme and host headers can set `request.url`.
    /// This option is off unless a trusted proxy replaces both headers.
    pub(crate) trust_forwarded_headers: bool,
    /// Set only by the `celld dev` supervisor for its child node. No fleet
    /// flag or public environment variable selects the local backend.
    pub(crate) dev_store: Option<std::path::PathBuf>,
}

pub(crate) enum Action {
    Run(Settings),
    Diagnose {
        settings: Settings,
        peers: Vec<String>,
        /// Skip the write probe, for an operator who diagnoses with a
        /// credential that cannot write.
        read_only: bool,
        /// Print one JSON object per check instead of a text verdict line.
        json: bool,
    },
    Deploy(Vec<String>),
    Activate(Vec<String>),
    Discard(Vec<String>),
    Dev(Vec<String>),
    Cell(Vec<String>),
    Node(Vec<String>),
    D1(Vec<String>),
    Kv(Vec<String>),
    Losses(Vec<String>),
    Queue(Vec<String>),
    R2(Vec<String>),
    Connect(Vec<String>),
    Credentials(Vec<String>),
    Token(Vec<String>),
    Disconnect(Vec<String>),
    Help,
    Version,
}

impl Action {
    /// Whether this invocation's stdout carries data rather than a log stream.
    ///
    /// A node's stdout *is* its log, and Docker and journald read it. A CLI
    /// subcommand's stdout is its answer: `celld kv get KEY > value` must write
    /// the value and nothing else, and `celld d1 execute` prints JSON a script
    /// parses. Sharing one stream between the two prefixes an operator's data
    /// with whatever the process happened to warn about at startup, which is
    /// how this was found -- an allocator warning landed in front of a value.
    pub(crate) fn stdout_is_data(&self) -> bool {
        !matches!(
            self,
            Self::Run(_) | Self::Dev(_) | Self::Help | Self::Version
        )
    }
}

pub(crate) fn action_from_process() -> anyhow::Result<Action> {
    let mut arguments = std::env::args().skip(1).collect::<Vec<_>>();
    if let Some(action) = arguments.first().map(String::as_str) {
        let arguments = arguments[1..].to_vec();
        match action {
            "deploy" => return Ok(Action::Deploy(arguments)),
            "activate" => return Ok(Action::Activate(arguments)),
            "discard" => return Ok(Action::Discard(arguments)),
            "dev" => return Ok(Action::Dev(arguments)),
            "cell" => return Ok(Action::Cell(arguments)),
            "node" => return Ok(Action::Node(arguments)),
            "d1" => return Ok(Action::D1(arguments)),
            "losses" => return Ok(Action::Losses(arguments)),
            "kv" => return Ok(Action::Kv(arguments)),
            "queue" => return Ok(Action::Queue(arguments)),
            "r2" => return Ok(Action::R2(arguments)),
            "connect" => return Ok(Action::Connect(arguments)),
            "credentials" => return Ok(Action::Credentials(arguments)),
            "token" => return Ok(Action::Token(arguments)),
            "disconnect" => return Ok(Action::Disconnect(arguments)),
            _ => {}
        }
    }
    let diagnose = arguments.first().is_some_and(|value| value == "diagnose");
    if diagnose {
        arguments.remove(0);
    }
    if matches!(
        arguments.first().map(String::as_str),
        Some("--help" | "-h" | "help")
    ) {
        return Ok(Action::Help);
    }
    if matches!(
        arguments.first().map(String::as_str),
        Some("--version" | "-V" | "version")
    ) {
        return Ok(Action::Version);
    }
    let env = |name: &str| {
        std::env::var(name)
            .ok()
            .filter(|value| !value.trim().is_empty())
    };
    let celld_bucket = env("CELLD_BUCKET");
    let fixture_bucket = env("CELLD_TEST_BUCKET");
    let control_plane = celld::env_vars::flag("CELLD_CLOUD", false)?;
    let configured_listen = env("CELLD_ADDR");
    let configured_internal_listen = env("CELLD_INTERNAL_ADDR");
    let configured_advertise = env("CELLD_ADVERTISE");
    if !diagnose
        && arguments.is_empty()
        && !control_plane
        && celld_bucket.is_none()
        && fixture_bucket.is_none()
        && configured_listen.is_none()
        && configured_internal_listen.is_none()
        && configured_advertise.is_none()
    {
        return Ok(Action::Help);
    }
    let mut listen_configured = configured_listen.is_some();
    let mut internal_listen_configured = configured_internal_listen.is_some();
    let mut peers = Vec::new();
    let mut read_only = false;
    let mut json = false;
    let mut settings = Settings {
        control_plane,
        bucket: fixture_bucket.or_else(|| celld_bucket.clone()),
        load_deployment: celld_bucket.is_some(),
        endpoint: env("S3_ENDPOINT"),
        region: env("AWS_REGION")
            .or_else(|| env("AWS_DEFAULT_REGION"))
            .unwrap_or_else(|| "us-east-1".to_string()),
        // This placeholder is resolved after command-line mode flags. An
        // explicit environment or CLI address always wins; otherwise managed
        // mode selects the first free demo port and standalone uses 8080,
        // matching celld's listener contract.
        listen: configured_listen
            .map(celld::startup::Listen::Explicit)
            .unwrap_or(celld::startup::Listen::AutoLoopback),
        internal_listen: configured_internal_listen
            .map(celld::startup::Listen::Explicit)
            .unwrap_or(celld::startup::Listen::LoopbackEphemeral),
        advertise: configured_advertise,
        unsafe_public_advertise: celld::env_vars::flag("CELLD_UNSAFE_PUBLIC_ADVERTISE", false)?,
        trust_forwarded_headers: celld::env_vars::flag("CELLD_TRUST_FORWARDED_HEADERS", false)?,
        dev_store: if diagnose {
            None
        } else {
            std::env::var_os("CELLD_INTERNAL_DEV_STORE").map(std::path::PathBuf::from)
        },
    };
    let mut args = arguments.into_iter();
    while let Some(argument) = args.next() {
        match argument.as_str() {
            "--control-plane" => settings.control_plane = true,
            "--bucket" => {
                let bucket = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--bucket requires a value"))?;
                settings.bucket = Some(bucket);
                settings.load_deployment = true;
            }
            "--endpoint" => {
                settings.endpoint = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--endpoint requires a value"))?,
                );
            }
            "--region" => {
                settings.region = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--region requires a value"))?;
            }
            "--listen" => {
                settings.listen = celld::startup::Listen::Explicit(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--listen requires a value"))?,
                );
                listen_configured = true;
            }
            "--internal-listen" => {
                settings.internal_listen = celld::startup::Listen::Explicit(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--internal-listen requires a value"))?,
                );
                internal_listen_configured = true;
            }
            "--advertise" => {
                settings.advertise = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--advertise requires a value"))?,
                );
            }
            "--unsafe-public-advertise" => settings.unsafe_public_advertise = true,
            "--trust-forwarded-headers" => settings.trust_forwarded_headers = true,
            "--peer" if diagnose => {
                let peer = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--peer requires a node-session ID"))?;
                celld::startup::validate_peer_id(&peer)?;
                peers.push(peer);
            }
            "--read-only" if diagnose => read_only = true,
            "--json" if diagnose => json = true,
            "--no-control-plane" => settings.control_plane = false,
            other => {
                anyhow::bail!("unknown command or option: {other}; run `celld --help` for usage")
            }
        }
    }
    if !listen_configured {
        settings.listen = if settings.control_plane {
            celld::startup::Listen::AutoLoopback
        } else {
            celld::startup::Listen::Explicit("127.0.0.1:8080".to_string())
        };
    }
    let public_listener_is_non_loopback = match &settings.listen {
        celld::startup::Listen::Explicit(address) => address
            .parse::<std::net::SocketAddr>()
            .is_ok_and(|address| !address.ip().is_loopback()),
        _ => false,
    };
    if listen_configured && public_listener_is_non_loopback && !internal_listen_configured {
        anyhow::bail!(
            "a non-loopback --listen or CELLD_ADDR requires an explicit --internal-listen or \
             CELLD_INTERNAL_ADDR; celld does not reuse the public Worker listener for peers"
        );
    }
    if settings.advertise.is_some() && !internal_listen_configured {
        anyhow::bail!(
            "--advertise or CELLD_ADVERTISE requires an explicit --internal-listen or \
             CELLD_INTERNAL_ADDR; the default internal listener uses a random loopback port"
        );
    }
    if settings.dev_store.is_some() {
        anyhow::ensure!(
            !settings.control_plane
                && settings.bucket.as_deref() == Some("celld-dev")
                && settings.endpoint.is_none()
                && settings.advertise.is_none(),
            "the internal development store requires the celld dev node configuration"
        );
    }
    Ok(if diagnose {
        Action::Diagnose {
            settings,
            peers,
            read_only,
            json,
        }
    } else {
        Action::Run(settings)
    })
}

pub(crate) fn print_help() -> anyhow::Result<()> {
    celld::cli_output::Output::new(celld::cli_output::Format::Text).help(&help_text())
}

fn help_text() -> String {
    format!(
        r#"celld — self-hosted, distributed Durable Objects

USAGE:
  celld --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
  celld deploy [PROJECT] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
  celld activate SCRIPT=VERSION... --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
  celld discard SCRIPT=VERSION... --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
  celld dev [PROJECT] [--host IP] [--port PORT] [--logs]
  celld cell list [CLASS] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
  celld cell gc --dry-run [CLASS] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
  celld cell history SCOPE [--timestamp TIME] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
  celld cell file SCOPE [--bookmark BOOKMARK | --timestamp TIME] --output FILE --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
  celld cell restore SCOPE --bookmark BOOKMARK --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
  celld node disk NAME --bucket [s3://|gs://|az://]NAME[/PREFIX]
  celld d1 migrations apply DATABASE [PROJECT] --bucket [s3://|gs://|az://]NAME[/PREFIX]
  celld d1 execute DATABASE --command SQL [PROJECT] --bucket [s3://|gs://|az://]NAME[/PREFIX]
  celld kv get|put|delete|list|info NAMESPACE --bucket [s3://|gs://|az://]NAME[/PREFIX]
  celld losses [--all] [--json] --bucket [s3://|gs://|az://]NAME[/PREFIX]
  celld queue info|peek|purge|pause|resume|redrive QUEUE --bucket [s3://|gs://|az://]NAME[/PREFIX]
  celld r2 get|head|put|delete|list BUCKET [KEY] --bucket [s3://|gs://|az://]NAME[/PREFIX]
  celld diagnose --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS] [--peer NODE_ID]...

Production install: celld --bucket s3://NAME [OPTIONS]
                    celld --bucket gs://NAME [OPTIONS]

OPTIONS:
  --bucket [s3://|gs://|az://]NAME[/PREFIX]
                         Fleet bucket; s3:// (or no scheme) uses the standard
                         AWS credential chain, gs:// selects Google Cloud
                         Storage via Application Default Credentials, az://
                         names an Azure Blob Storage container and takes its
                         account from AZURE_STORAGE_ACCOUNT_NAME (celld
                         rejects --endpoint and ignores --region for both). A
                         PREFIX puts every object under it, so several fleets
                         can share one bucket
  --endpoint URL         Optional S3-compatible endpoint
  --region REGION        Storage region (default: AWS_REGION or us-east-1)
  --listen IP:PORT       Public Worker listener (default: 127.0.0.1:8080;
                         a non-loopback address requires --internal-listen)
  --internal-listen IP:PORT
                         Peer and unauthenticated operator listener
                         (default: 127.0.0.1:0)
  --advertise ADDR:PORT  Address peers can reach: IP:PORT or HOST:PORT
                         (requires --internal-listen or CELLD_INTERNAL_ADDR)
  --peer NODE_ID         Diagnose one node with a signed direct probe; repeatable
  --json                 Print one JSON object per diagnostic check
  --read-only            Skip the bucket write probe. celld diagnose otherwise
                         tests the conditional write, which writes and deletes a
                         small object under the probe/ prefix
  --unsafe-public-advertise
                         Permit a literal public IP in --advertise. The flag does
                         not resolve hostnames or restrict --internal-listen.
                         Peer traffic has no built-in TLS, and operator routes
                         permit unauthenticated work, eviction, state inspection,
                         and shutdown
  --trust-forwarded-headers
                         Let X-Forwarded-Host and X-Forwarded-Proto set the
                         scheme and host in request.url. Set this option only
                         when a trusted proxy replaces both headers
  -h, --help             Show this help
  -V, --version          Show the celld version

ENVIRONMENT:
  Boolean variables accept only `0` or `1`; invalid values stop startup.
  CELLD_BUCKET                    Fleet bucket and prefix; same as --bucket
  S3_ENDPOINT                     S3-compatible endpoint; same as --endpoint
  AWS_REGION, AWS_DEFAULT_REGION  Storage region (default: us-east-1)
  AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN
                                  Explicit credentials in the standard AWS chain
  CELLD_ADDR                      Public Worker listener; same as --listen
  CELLD_INTERNAL_ADDR             Peer and operator listener; same as --internal-listen
  CELLD_ADVERTISE                 Peer-reachable address; same as --advertise
  CELLD_DATA_TOKEN_FILE           File with the token of /data/ on the internal
                                  listener (default: no such paths)
  CELLD_DATA_IMPORT_IDLE_S        How long an import waits for the next piece of
                                  its file (default: 60)
  CELLD_DATA_IMPORT_TIMEOUT_S     How long an import into D1 may take
                                  (default: 3600)
  CELLD_DATA_READ_TIMEOUT_S       How long one read under /data/ may take
                                  (default: 3600)
  CELLD_DATA_READ_WAL_MB          How much a WAL may grow beside one read under
                                  /data/ (default: 512)
  CELLD_LEAVE_HOLD_S              How long a node that has left (/leave) stays
                                  closed when nobody stops it (default: 60)
  CELLD_DATA_SERVICES_MEMORY_MB   Memory of all large requests to /data/kv and
                                  /data/r2 together (default: 64)
  CELLD_DATA_SERVICES_WAIT_MS     How long such a request waits for memory, and
                                  how long its body may pause (default: 30000)
  CELLD_UNSAFE_PUBLIC_ADVERTISE   `1` permits a literal public IP in
                                  CELLD_ADVERTISE; it does not resolve hostnames
                                  or restrict CELLD_INTERNAL_ADDR
  CELLD_TRUST_FORWARDED_HEADERS   `1` trusts X-Forwarded-Host and
                                  X-Forwarded-Proto
  CELLD_EXTRA_CA_CERTS            PEM file of additional trusted CAs for
                                  outbound Worker TCP sockets
  CELLD_NODE                      Node-session ID (default: generated and
                                  pinned to node-id in the data dir, reused
                                  across restarts on the same data dir; the
                                  PID-scoped default temp dir mints a new id
                                  every boot, so set CELLD_WATCH to a
                                  persistent directory to keep the id)
  CELLD_WATCH                     Local SQLite/replication working directory
  CELLD_ESBUILD                   Override esbuild executable path
  CELLD_ACTIVATIONS               Concurrent cold activations
  CELLD_RELEASES                  Concurrent handoffs of a stopping node (default: 128)
  CELLD_DEPLOY_POLL_S             How often a node looks for a deployment (default: 30)
  CELLD_DEPLOY_MAX_AGE_S          Seconds before a resident object has to take a new
                                  deployment (default: 60; 0: at once)
  CELLD_ASSET_CACHE_DIR           Downloaded static-asset cache directory
  CELLD_ASSET_CACHE_BYTES         Asset cache limit

TUNING:
  CELLD_TTL_MS                    Node lease lifetime (default: 10000)
  CELLD_OPERATION_DEADLINE_MS     Non-restore operation deadline (default: 15000)
  CELLD_SHUTDOWN_TOTAL_MS         Complete process stop bound (default: {shutdown_total_ms})
                                  Internal shutdown waits scale with this bound
  CELLD_BUCKET_WAIT_S             Wait at start for a bucket that gives no
                                  answer, instead of an exit (default: 0)
  CELLD_READY_FLEET_GATE_MS       First-readiness wait for fleet capacity
                                  (default: 120000; 0 disables)
  CELLD_REBALANCE_INTERVAL_MS     Ownership balancing sample interval
                                  (default: 5000; 0 disables)
  CELLD_PLACEMENT_WEIGHT          Relative ownership share (default: the
                                  CPU count)
  CELLD_IDLE_EVICT_S              Idle-cell eviction age (disabled unless set)
  CELLD_PENDING_IO_HOLD_S         How long work after an answer (a timer, fetch or
                                  waitUntil) keeps its object from the idle
                                  eviction, from the start of each operation
                                  (default: 900; 0: not at all)
  CELLD_RECOVERY_RETRY_MS         Dead-owner recovery retry backoff (default: 1000)
  CELLD_RECOVERY_RETRIES          Recovery retries before a request fails (default: 240)
  CELLD_FOLLOWER_GRACE_S          Longer wait for a silent follower of a dead node
                                  before its writes are given up (default: three
                                  lease lifetimes, at least 20 s)
  CELLD_LOSS_NAMES_MS             How long the cells of a dead node wait until each one
                                  that can have lost rows has its case (default: 5000)
  CELLD_LOSS_UNAVAILABLE_MS       How long a cell fails to open before that is a case
                                  (default: 120000)
  CELLD_LOSS_KEEP_RESOLVED_DAYS   When a resolved case is deleted (default: 7)
  CELLD_RECOVERY_SCRATCH_MB       Disk for the recoveries of dead nodes (default: 2048;
                                  0 uses none; 512 MiB always stay free)
  CELLD_LOCAL_CACHE_MAX_BYTES     Hibernated SQLite cache limit (default: 2 GiB; 0: no limit)
  CELLD_MAX_RESIDENT_CELLS        Resident-cell hard cap, enforced at admission
  CELLD_MAX_CELL_REQUESTS         Concurrent fetches per cell (default: 64)
  CELLD_MAX_REQUESTS              Events per script outside Durable Objects
                                  (default: no limit)
  CELLD_ADMISSION_WAIT_MS         Wait for a place under CELLD_MAX_REQUESTS
                                  (default: 1000; 0 refuses at once)
  CELLD_MAX_STATELESS_ISOLATES    Isolates per script for these events (default: the
                                  CPU count)
  CELLD_D1_ISOLATES               Isolates for D1 databases before two share one
                                  (default: for an eighth of the memory, at most 64)
  CELLD_MAX_OUTBOUND_WEBSOCKETS   Open outbound WebSockets per object (default: 32)
  CELLD_MEMORY_WAIT_MS            How long a body or a large value waits for memory
                                  that others have (default: 30000)
  CELLD_REQUEST_BODY_BUDGET_MB    What the bodies below 1 MiB of public requests in
                                  work may hold (default: 1/64 of the memory; 0 for
                                  no limit on any body)
  CELLD_TEE_BUFFER_MB             What may wait for the slower half of a body after
                                  clone() or tee() (default: 1/16 of the memory,
                                  at most 128)
  CELLD_MAX_REQUEST_BODY_BYTES    Ingress request body limit (default: 1 GiB)
  CELLD_UPLOAD_GRACE_MS           Read an upload that nobody reads for so long after
                                  the answer (default: 1000; 0 closes at once)
  CELLD_MAX_ASSET_FILE_BYTES      Per-file asset limit (default: 25 MiB)
  CELLD_MAX_DYNAMIC_WORKER_CODE_BYTES  Loaded module total (default: 64 MiB)
  CELLD_MAX_LOADED_WORKERS        Dynamic Workers loaded at once (default: 256)
  CELLD_PRESSURE_OWNERSHIP        release to rebalance, sticky to cache locally
  CELLD_MAX_RSS_MB                Active-memory shed threshold (default: 80%; 0 disables)
  CELLD_SQLITE_CACHE_MAX_MB       Page caches of all databases together
                                  (default: what is free; 0: no limit)
  CELLD_ALARM_RESIDENT_MS         An alarm within this time keeps its object in
                                  memory (default: 3600000; 0: it can sleep)
  CELLD_WAKER_TICK_MS             Orphan-alarm scan interval
  CELLD_BUFFER_GARBAGE_MB         ArrayBuffers of all isolates that may be dead
                                  before one collects (default: a quarter of the
                                  memory that is left before the node sheds, 8 to 256)
  CELLD_V8_HEAP_LIMIT_MB          Per-isolate V8 heap limit
  CELLD_FETCH_TIMEOUT_S           Outbound fetch: the wait for the response, and
                                  for more of its body (default: 120)
  CELLD_FETCH_WRITE_TIMEOUT_S     Outbound fetch on Linux: how long the server may
                                  take no data (default: 30; 0 for no limit)
  CELLD_DNS_CACHE_S               How long the addresses of a host name are used
                                  without a new question to the DNS (default: 5;
                                  0: only for those who ask at the same time)
  CELLD_HANDLER_BUDGET_S          Time for an answer, and for JavaScript without a
                                  pause (default: 300)
  CELLD_SQL_STATEMENT_TIMEOUT_MS  Time limit of one SQL statement of an application
                                  (default and maximum: the handler budget)
  CELLD_SQL_LAST_STATEMENT_MS     When the handlers of a stopping node have had their
                                  time: that of a statement that begins then, and of
                                  JavaScript without a pause (default: 1000)
  CELLD_TOKIO_THREADS             Tokio runtime worker threads
  CELLD_DURABILITY                `fleet` acks when every follower holds the
                                  write on disk, or when the bucket upload
                                  wins, and uploads behind either way; needs
                                  2+ nodes, else every ack waits for the
                                  bucket and writes are much slower
                                  (default: `fleet`; `bucket` always waits)
  CELLD_LOG_PIPELINE              Fleet log rounds in flight (default: 4)
  CELLD_LOG_HEDGE_MS              Duplicate a slow log append (default: adaptive; 0 disables)
  CELLD_LOG_DIRECT_MB             Transactions that only the bucket proves, from this size
                                  on (default: 4; 0: none beside a follower)
  CELLD_LOG_EARLY_FLUSH_MS        Wait for a silent follower before a write also goes
                                  to the bucket (default: adaptive; 0 disables)
  CELLD_LOG_EARLY_FLUSH_MAX_KB    Log appends above this do not do so (default: 1024)
  CELLD_LOG_FLUSH_MS              Fleet durability: how often a node uploads the new
                                  rows of its objects together (default: 2000; 0:
                                  each object by itself, without a pause)
  CELLD_LOG_BUNDLE_CELL_MS        How long that upload waits for one object that is slow
                                  (default: 250; 0: as long as it takes)
  CELLD_LOG_BUNDLE_MAX_MS         How long it waits for all of them (default: 1000;
                                  0: as long as it takes)
  CELLD_LTX_TRUNCATE_PAGES        WAL pages before a checkpoint (default: 128; 0: 1000 pages, as for Queues)
  CELLD_LTX_RETENTION_SECS        Grace in seconds before an owner deletes superseded epochs (default: unset, no deletion)
  CELLD_LTX_BACKGROUND_SYNC_MS    How long a write that no answer waits for may be on
                                  one node alone (default: 1000)
  CELLD_BUCKET_COMPLETE_TIMEOUT_SECS  How long the bucket may put an object together
                                  that was uploaded in parts (default: 300)
  CELLD_LTX_DURABILITY_TIMEOUT_SECS  How long a durability proof may stand still
                                  (default: 10)
  CELLD_LTX_COMPACTION            Merge small uploads for a faster takeover
                                  (default: 1; 0: off)
  CELLD_LTX_COMPACTION_MIN_TXIDS  Transactions that queue such a merge (default: 256)
  CELLD_LTX_POINT_SECS            The most seconds of writes that one merge joins (default: 0, no limit)
  CELLD_LTX_COMPACTION_MIN_MB     MiB that queue such a merge (default: 32, at most 64)
  CELLD_LTX_COMPACTIONS           Concurrent merges per node (default: 2)
  CELLD_LTX_PAGED                 Open a large database before it is downloaded
                                  (default: 1; 0: off)
  CELLD_LTX_PAGED_MIN_MB          Size from which this is done (default: 512; 0: always)
  CELLD_LTX_HYDRATE_MBPS          Rate of its download meanwhile, in MiB/s (default:
                                  16; 0: none)
  CELLD_LTX_PAGED_MEMORY_MB       Memory for its pages while the disk is almost full
                                  (default: 16; 0: none)
  CELLD_CONSOLE_JSON              Worker console as JSON lines (1) or text (0, default)
  CELLD_REQUEST_ID_HEADER         With CELLD_CONSOLE_JSON: the request header whose
                                  value goes into the lines of that request
                                  (default: none)
  RUST_LOG                        Runtime log filter (default: info)

Documentation: https://celld.dev/docs"#,
        shutdown_total_ms = celld::env_vars::DEFAULT_SHUTDOWN_TOTAL_MS,
    )
}

#[cfg(test)]
mod tests {
    /// docs/README.md sends its reader to `celld -h` for the full list.
    #[test]
    #[allow(clippy::disallowed_methods)] // A file of the repository, not of a node.
    fn the_help_has_each_setting_of_the_readme() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/README.md");
        let readme = std::fs::read_to_string(path).unwrap();
        let (settings, _) = readme.split_once("These settings are removed").unwrap();
        let help = super::help_text();
        let in_help: Vec<&str> = help.split_whitespace().collect();
        let rows = settings
            .lines()
            .filter(|line| line.starts_with("| `CELLD_"));
        let names: Vec<&str> = rows.filter_map(|row| row.split('`').nth(1)).collect();
        assert!(names.len() > 50, "{names:?}");
        let missing: Vec<_> = names
            .iter()
            .filter(|name| !in_help.contains(name))
            .collect();
        assert!(missing.is_empty(), "add these to `help_text`: {missing:?}");
    }
}
