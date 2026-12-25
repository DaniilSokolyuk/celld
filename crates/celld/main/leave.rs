// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/leave` on the internal listener: this node closes its door, ends what it began,
//! gives its cells away, and brings everything to the bucket. Then the caller hears
//! that the node can go with its disk, until a time that it is told. Without a stop
//! until then the node opens again.
//!
//! The serving loop goes on meanwhile and carries the connections, so this is a task
//! that sends the messages of a stop and waits. The order of its steps has a twin: the
//! stop in `async_main` ("Stop public admission immediately"). A step that changes in
//! one of them changes in the other.
//!
//! A stop takes over from where this stands ([`stop`]).

use std::sync::atomic::AtomicBool;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use celld::node_log::{FollowerStore, LastCopies, NodeLogManager};
use tokio::time::Instant;

use super::*;

const LOOK_AGAIN: Duration = Duration::from_millis(50);

pub(crate) struct Node {
    pub app: AppHandle,
    pub name: String,
    pub log: Option<Arc<NodeLogManager>>,
    pub follower: Option<Arc<FollowerStore>>,
    pub token_wait: Duration,
    /// How long a call takes at most if it does not say.
    pub within: Duration,
}

static NODE: OnceLock<Node> = OnceLock::new();
static STOPS: AtomicBool = AtomicBool::new(false);
/// What a leave waits for.
static WAITS_FOR: Mutex<String> = Mutex::new(String::new());
/// Who changes where the node stands holds this.
static SEAT: tokio::sync::Mutex<Option<Task>> = tokio::sync::Mutex::const_new(None);
static STANDS: std::sync::LazyLock<watch::Sender<Stands>> =
    std::sync::LazyLock::new(|| watch::Sender::new(Stands::Open(None)));

struct Task {
    wish: watch::Sender<Wish>,
    run: tokio::task::JoinHandle<()>,
}

/// What the callers want of the task.
#[derive(Clone)]
struct Wish {
    /// Every node leaves, so none takes the cells of another.
    all: bool,
    stays: bool,
    /// Until when the "yes" is good.
    until: Option<Instant>,
}

#[derive(Clone, PartialEq)]
enum Stands {
    /// With the reason why the last call did not end with "yes".
    Open(Option<String>),
    Leaving,
    Left(Instant),
    Stopping,
}

pub(crate) fn install(node: Node) -> anyhow::Result<()> {
    hold()?;
    let _ = NODE.set(node);
    Ok(())
}

/// How long a "yes" is good.
fn hold() -> anyhow::Result<Duration> {
    let seconds = celld::env_vars::positive_or("CELLD_LEAVE_HOLD_S", 60)?;
    Ok(Duration::from_secs(seconds))
}

/// The process stops: end the task where it stands. It opens no door after this.
pub(crate) async fn stop() {
    STOPS.store(true, Ordering::SeqCst);
    let mut seat = SEAT.lock().await;
    if let Some(task) = seat.take() {
        task.run.abort();
        let _ = task.run.await;
    }
    STANDS.send_replace(Stands::Stopping);
}

/// Run the wake scans, which end when the node leaves, and again when it stays.
pub(crate) async fn scans<F: std::future::Future<Output = ()>>(
    draining: Arc<AtomicBool>,
    run: impl Fn() -> F,
) {
    loop {
        run().await;
        while draining.load(Ordering::SeqCst) || STOPS.load(Ordering::SeqCst) {
            if STOPS.load(Ordering::SeqCst) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

pub(crate) async fn handle(request: Request<Incoming>, _app: AppHandle) -> HttpReply {
    if let Err(refusal) = opened(&request) {
        return *refusal;
    }
    let Some(node) = NODE.get() else {
        return answer(STANDS.borrow().clone());
    };
    match *request.method() {
        hyper::Method::GET => answer(STANDS.borrow().clone()),
        hyper::Method::POST => match options(request.uri().query().unwrap_or(""), node.within) {
            Ok((all, within)) => leave(node, all, within).await,
            Err(error) => refuse(StatusCode::BAD_REQUEST, State::NotRun, error),
        },
        hyper::Method::DELETE => stay().await,
        _ => response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
    }
}

fn options(query: &str, within: Duration) -> Result<(bool, Duration), String> {
    let (mut all, mut within) = (false, within);
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        match (&*key, &*value) {
            ("nodes", "one") => all = false,
            ("nodes", "all") => all = true,
            ("within_ms", ms) => {
                let ms = ms.parse().ok().filter(|ms| (1..=3_600_000).contains(ms));
                within = Duration::from_millis(ms.ok_or("within_ms is 1 to 3600000")?);
            }
            _ => return Err(format!("unknown option: {key}={value}")),
        }
    }
    Ok((all, within))
}

fn answer(stands: Stands) -> HttpReply {
    let (status, body) = match stands {
        Stands::Open(None) => (StatusCode::OK, serde_json::json!({ "state": "open" })),
        Stands::Open(Some(error)) => (
            StatusCode::OK,
            serde_json::json!({ "state": "open", "error": error }),
        ),
        Stands::Leaving => {
            let waits_for = &*WAITS_FOR.lock().unwrap();
            let body = serde_json::json!({ "state": "leaving", "waits_for": waits_for });
            (StatusCode::OK, body)
        }
        Stands::Left(until) => {
            let hold_ms = until.saturating_duration_since(Instant::now()).as_millis() as u64;
            let until_ms = celld::ownership_store::now_ms() + hold_ms;
            let body = serde_json::json!({
                "state": "left", "until_ms": until_ms, "hold_ms": hold_ms,
            });
            (StatusCode::OK, body)
        }
        Stands::Stopping => (
            StatusCode::CONFLICT,
            serde_json::json!({
                "state": "stopping",
                "error": "too late: the process was told to stop, and its door stays closed",
            }),
        ),
    };
    response(status, body.to_string())
}

/// Join the leave that runs, or begin one, and wait for its end. It goes on when the
/// caller goes away.
async fn leave(node: &'static Node, all: bool, within: Duration) -> HttpReply {
    let mut stands = STANDS.subscribe();
    {
        let mut seat = SEAT.lock().await;
        let now = stands.borrow_and_update().clone();
        match (now, &*seat) {
            (Stands::Stopping, _) => return answer(Stands::Stopping),
            (Stands::Leaving, Some(task)) => {
                task.wish.send_modify(|wish| wish.all |= all);
            }
            (Stands::Left(_), Some(task)) => {
                let until = Instant::now() + hold().expect("validated at the start");
                task.wish.send_modify(|wish| wish.until = Some(until));
                STANDS.send_replace(Stands::Left(until));
                return answer(Stands::Left(until));
            }
            _ => {
                let (wish, wishes) = watch::channel(Wish {
                    all,
                    stays: false,
                    until: None,
                });
                STANDS.send_replace(Stands::Leaving);
                let run = tokio::spawn(run(node, wishes, Instant::now() + within));
                *seat = Some(Task { wish, run });
            }
        }
    }
    let ended = stands.wait_for(|stands| *stands != Stands::Leaving).await;
    let ended = ended.expect("the state is never dropped").clone();
    answer(ended)
}

/// Take the leave back, and wait until the door is open.
async fn stay() -> HttpReply {
    let mut stands = STANDS.subscribe();
    if let Some(task) = &*SEAT.lock().await {
        task.wish.send_modify(|wish| wish.stays = true);
    }
    let ended = stands.wait_for(|stands| matches!(stands, Stands::Open(_) | Stands::Stopping));
    let ended = ended.await.expect("the state is never dropped").clone();
    answer(ended)
}

async fn run(node: &'static Node, mut wishes: watch::Receiver<Wish>, deadline: Instant) {
    let mut asked = wishes.clone();
    let ended = celld::asyncrt::select! {
        ended = steps(node, wishes.clone(), deadline) => ended,
        _ = asked.wait_for(|wish| wish.stays) => Err("it was taken back".to_string()),
        _ = tokio::time::sleep_until(deadline) => {
            Err(format!("the time is over: {}", WAITS_FOR.lock().unwrap()))
        }
    };
    let error = match ended {
        Ok(()) => {
            tracing::info!(event = "node_left", "the node can go with its disk");
            hold_the_door(&mut wishes).await;
            None
        }
        Err(error) => Some(error),
    };
    // A stop that comes now waits for the seat, and ends this task before it opens.
    let mut seat = SEAT.lock().await;
    if let Some(log) = &node.log {
        log.follow_again();
    }
    if let Some(store) = &node.follower {
        store.follow_nobody(false);
    }
    let app = &node.app;
    // The core hears it first, so the first request finds a node that serves.
    let _ = app.tx.send(Message::Stay);
    app.handlers_until_mono_ms.store(u64::MAX, Ordering::SeqCst);
    app.draining.store(false, Ordering::SeqCst);
    tracing::info!(event = "node_stays", error, "the door is open again");
    STANDS.send_replace(Stands::Open(error));
    *seat = None;
}

/// The "yes" is said. Wait until it is over, or taken back.
async fn hold_the_door(wishes: &mut watch::Receiver<Wish>) {
    let until = Instant::now() + hold().expect("validated at the start");
    STANDS.send_replace(Stands::Left(until));
    loop {
        let wish = wishes.borrow_and_update().clone();
        let until = wish.until.unwrap_or(until);
        if wish.stays || Instant::now() >= until {
            return;
        }
        celld::asyncrt::select! {
            _ = tokio::time::sleep_until(until) => {}
            _ = wishes.changed() => {}
        }
    }
}

/// See the head of this file for the twin of this order.
async fn steps(
    node: &Node,
    mut wishes: watch::Receiver<Wish>,
    deadline: Instant,
) -> Result<(), String> {
    let app = &node.app;
    let ownership = API.get().map(|api| api.ownership.clone());
    *WAITS_FOR.lock().unwrap() = "an alarm runs".into();
    // The door, and what the lease says.
    app.draining.store(true, Ordering::SeqCst);
    let _ = app.tx.send(Message::Leaving);
    // The handlers have as large a share of the time as in a stop.
    let within = deadline.saturating_duration_since(Instant::now());
    let handlers = deadline - within * 3 / 8;
    let handlers_ms = (within * 5 / 8).as_millis() as u64;
    let handlers_until_mono_ms = celld::asyncrt::mono_ms().saturating_add(handlers_ms);
    app.handlers_until_mono_ms
        .store(handlers_until_mono_ms, Ordering::SeqCst);
    let _ = app.tx.send(Message::HoldAlarms {
        unwaited_classes: (app.runtime.as_ref())
            .map(|runtime| runtime.generation().container_classes())
            .unwrap_or_default(),
        handlers_until_mono_ms,
    });
    // The other nodes hear from the first moment on that this one leaves.
    let copies = LastCopies::default();
    let keeper = async {
        match (&node.log, &node.follower) {
            (Some(log), Some(store)) => {
                let kept = log.clone().keep_last_copies(store.clone(), copies.clone());
                kept.await;
            }
            _ => std::future::pending().await,
        }
    };
    let order = async {
        while Instant::now() < handlers && app.drain_status().await.running_alarms > 0 {
            tokio::time::sleep(LOOK_AGAIN).await;
        }
        *WAITS_FOR.lock().unwrap() = "another node hands its cells off".into();
        let mut hold = None;
        let all = wishes.borrow().all;
        if let Some(ownership) = ownership.as_ref().filter(|_| !all) {
            let wait = node.token_wait.min(within / 4);
            celld::asyncrt::select! {
                token = claim_token(ownership, &node.name, wait) => {
                    if let celld::drain_token::Outcome::Acquired(token) = token {
                        hold = Some(token);
                    }
                }
                _ = wishes.wait_for(|wish| wish.all) => {}
            }
        }
        let _ = app.tx.send(Message::ReleaseAll);
        loop {
            let status = app.drain_status().await;
            let requests = app.public_in_flight();
            // What `waitUntil` still does has the time of a handler.
            let background = Instant::now() < handlers && idle::events(app) > 0;
            if no_cell_is_left(&status) && requests == 0 && !background {
                break;
            }
            *WAITS_FOR.lock().unwrap() = format!(
                "{} cells and {requests} requests are still here",
                status.occupied + status.releasing + status.adopting
            );
            if let (Some(held), Some(ownership)) = (hold.as_mut(), &ownership) {
                let now_ms = celld::ownership_store::now_ms();
                if celld::drain_token::renew_due(held, now_ms) {
                    let bucket = ownership.bucket_client();
                    if !celld::drain_token::renew(&bucket, &node.name, held).await {
                        hold = None;
                    }
                }
            }
            tokio::time::sleep(LOOK_AGAIN).await;
        }
        if let (Some(hold), Some(ownership)) = (hold, &ownership) {
            let bucket = ownership.bucket_client();
            celld::drain_token::release(&bucket, &node.name, hold).await;
        }
        if let Some(ownership) = ownership.filter(|_| !wishes.borrow().all) {
            // Nobody else knows yet that the alarms of these cells are nobody's.
            celld::wake::tell_a_peer(&ownership, &app.peer_http, &app.peer_auth, &node.name).await;
        }
        let Some(log) = &node.log else { return };
        *WAITS_FOR.lock().unwrap() = "the bucket lacks rows of this node".into();
        while !matches!(log.needs_no_follower().await, Ok(true)) {
            tokio::time::sleep(LOOK_AGAIN).await;
        }
        let Some(store) = &node.follower else { return };
        loop {
            let open = copies.lock().unwrap().clone();
            if open.as_ref().is_some_and(|open| open.is_empty()) {
                // A leader can choose this node until it is refused, so the look that
                // counts comes after that.
                store.follow_nobody(true);
                if log
                    .last_copies(store)
                    .await
                    .is_ok_and(|open| open.is_empty())
                {
                    return;
                }
                store.follow_nobody(false);
            }
            *WAITS_FOR.lock().unwrap() = match open {
                Some(open) => format!("this node has the last copy of the logs {open:?}"),
                None => "the disk of this node does not answer".into(),
            };
            tokio::time::sleep(LOOK_AGAIN).await;
        }
    };
    celld::asyncrt::select! {
        () = order => Ok(()),
        () = keeper => unreachable!("it looks until it is dropped"),
    }
}

/// Every cell of a node that leaves is gone.
pub(crate) fn no_cell_is_left(status: &celld::actor::DrainStatus) -> bool {
    status.occupied == 0
        && status.activating == 0
        && status.quiescing == 0
        && status.evicting == 0
        && status.releasing == 0
        && status.adopting == 0
}

async fn claim_token(
    ownership: &Arc<BucketOwnership>,
    node: &str,
    wait: Duration,
) -> celld::drain_token::Outcome {
    if wait.is_zero() {
        return celld::drain_token::Outcome::Disabled;
    }
    claim(
        &ownership.bucket_client(),
        Some(ownership.clone()),
        node,
        wait,
    )
    .await
}

/// Claim the drain token, with what the other nodes restore before this one hands
/// anything off.
pub(crate) async fn claim(
    bucket: &celld::bucket::Bucket,
    ownership: Option<Arc<BucketOwnership>>,
    node: &str,
    wait: Duration,
) -> celld::drain_token::Outcome {
    let now_ms = celld::ownership_store::now_ms();
    let restoration_baseline = match ownership {
        Some(ownership) => match ownership.read_capacity_peers().await {
            Ok(peers) => {
                let mut baseline = peers
                    .into_iter()
                    .filter(|peer| peer.expires_ms > now_ms)
                    .map(|peer| celld_logic::drain::RestorationBaseline {
                        node: peer.node,
                        restoring: peer.restoring,
                    })
                    .collect::<Vec<_>>();
                baseline.sort_by(|left, right| left.node.cmp(&right.node));
                baseline
            }
            Err(error) => {
                tracing::warn!(
                    event = "drain_restoration_baseline_unavailable",
                    %error,
                    "the donor could not snapshot the pre-drain restore baseline"
                );
                Vec::new()
            }
        },
        None => Vec::new(),
    };
    tracing::info!(
        event = "drain_restoration_baseline",
        nodes = restoration_baseline.len(),
        maximum = restoration_baseline
            .iter()
            .map(|baseline| baseline.restoring)
            .max()
            .unwrap_or(0),
        "captured the pre-drain restore baseline"
    );
    celld::drain_token::acquire(bucket, node, wait, restoration_baseline).await
}
