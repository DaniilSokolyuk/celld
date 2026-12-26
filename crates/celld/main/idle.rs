// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `/idle` on the internal listener: does this node work, and when does the application
//! have to run again.
//!
//! A control plane asks every few seconds. The answer comes from the memory of this node
//! and changes nothing for the application. It says nothing about the disk.

use std::sync::Mutex;
use std::time::Duration;

use super::*;

/// For how long the alarms of the other nodes are not looked for again.
const WAKE_AGE: Duration = Duration::from_secs(30);

/// Since when this node has worked without a pause.
static WORKS_SINCE: Mutex<Option<u64>> = Mutex::new(None);
static NEXT_WAKE: tokio::sync::Mutex<Option<NextWake>> = tokio::sync::Mutex::const_new(None);

struct NextWake {
    at_ms: Option<i64>,
    asked: tokio::time::Instant,
    /// How many alarms this node had published before.
    published: u64,
}

struct Work {
    requests: usize,
    sockets: usize,
    timers: usize,
}

/// The events that run in the isolates of this node.
pub(crate) fn events(app: &AppHandle) -> usize {
    app.runtime.as_ref().map_or(0, |runtime| {
        let leaving = runtime.draining_generations();
        let leaving: usize = leaving.iter().map(|generation| generation.requests()).sum();
        leaving + runtime.generation().requests()
    })
}

impl Work {
    fn now(app: &AppHandle) -> Self {
        let events = events(app);
        Self {
            // A request that another node answers has no event here.
            requests: events.max(app.public_in_flight()) + Call::all(),
            sockets: celld::ws_registry::regular_websockets(),
            timers: celld::js::armed_timers(),
        }
    }

    fn is_some(&self) -> bool {
        self.requests + self.sockets + self.timers > 0
    }

    /// Since when there has been some, by a look each second.
    fn note(&self) -> Option<u64> {
        let mut since = WORKS_SINCE.lock().unwrap();
        *since = match self.is_some() {
            true => since.or(Some(celld::ownership_store::now_ms())),
            false => None,
        };
        *since
    }
}

/// Look each second whether the node works, if the paths are open.
pub(crate) fn watch(app: &AppHandle) {
    if API.get().is_none() {
        return;
    }
    let app = app.clone();
    tokio::spawn(async move {
        loop {
            Work::now(&app).note();
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
}

pub(crate) async fn handle(request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let api = match opened(request.headers()) {
        Ok(api) => api,
        Err(refusal) => return *refusal,
    };
    let work = Work::now(&app);
    let since = work.note();
    let mut body = serde_json::json!({
        "work": {
            "requests": work.requests,
            "sockets": work.sockets,
            "timers": work.timers,
            "since_ms": since,
        },
    });
    // A node that works is not stopped, so nobody pays for the look.
    if !work.is_some() {
        match next_wake(api).await {
            Ok(at_ms) => body["next_wake_ms"] = at_ms.into(),
            Err(error) => body["next_wake_error"] = format!("{error:#}").into(),
        }
    }
    response(StatusCode::OK, body.to_string())
}

async fn next_wake(api: &Api) -> anyhow::Result<Option<i64>> {
    // One look at a time. An alarm of this node that is set meanwhile is not in it.
    let mut known = NEXT_WAKE.lock().await;
    let published = celld::wake::published();
    if let Some(known) = &*known {
        if known.published == published && known.asked.elapsed() < WAKE_AGE {
            return Ok(known.at_ms);
        }
    }
    let at_ms = celld::wake::next_wake_ms(&api.ownership.bucket_client()).await?;
    *known = Some(NextWake {
        at_ms,
        asked: tokio::time::Instant::now(),
        published,
    });
    Ok(at_ms)
}
