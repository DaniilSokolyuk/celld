// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! One question for a name at a time.
//!
//! reqwest and Tokio ask `getaddrinfo` for each new connection and keep nothing. Each
//! question holds a thread of Tokio's one blocking pool until it has an answer, and one
//! that gets lost has none for five seconds. Hundreds of `fetch()` at once then took
//! all the threads, and the bucket and the lease of the node stood in line behind them.
//!
//! Here all who want a name wait for the one question that is out, and its answer is
//! kept for a few seconds. A connection that fails drops the answer that it used, so
//! the next one asks anew: a name can stand for several pods, and they change.
//!
//! The node and the application ask apart, on threads that are not Tokio's. The
//! application can have [`APPLICATION_THREADS`]. The node asks for few names, so each
//! question of it has a thread. When the DNS does not help, the node goes on with the
//! last addresses that a connection reached. An address of a peer proves nothing about
//! who is there: a request to a peer is signed for one node, and any other refuses it.
//!
//! The question itself stays with `getaddrinfo`, so `/etc/hosts`, search domains and
//! `ndots` mean here what they mean for every other program on the machine.

// It serves the clients below the execution boundary, on threads of its own.
#![allow(clippy::disallowed_methods)]

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::{Arc, Condvar, LazyLock, Mutex, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use rand::seq::SliceRandom;
use tokio::net::TcpStream;
use tokio::sync::watch;

/// How long an answer is used without a new question.
const KEPT: Duration = Duration::from_secs(5);
/// The names of the application that can be asked for at the same time.
const APPLICATION_THREADS: usize = 64;
/// How long the node waits for a new answer when it has addresses that worked.
const PATIENCE: Duration = Duration::from_millis(250);
/// The log names a host of the node whose first answer takes longer than this.
const SAY_AFTER: Duration = Duration::from_secs(1);
const MOST_NAMES: usize = 1024;
/// `getaddrinfo` needs some of it. The default of a thread is 2 MiB.
const STACK: usize = 256 << 10;
const IDLE_THREAD: Duration = Duration::from_secs(5);

type Lookup = dyn Fn(&str) -> io::Result<Vec<SocketAddr>> + Send + Sync;

/// What one question gave. Each has its own allocation, so a connection that fails
/// drops the answer that it used and not a newer one.
type Answer = Arc<Vec<SocketAddr>>;

/// `io::Error` cannot be cloned, and all who wait get the same one.
#[derive(Clone, Debug)]
struct Refused(io::ErrorKind, Arc<str>);

impl Refused {
    fn error(&self) -> io::Error {
        io::Error::new(self.0, self.1.to_string())
    }
}

type Heard = Option<Result<Answer, Refused>>;

struct Question {
    since: Instant,
    heard: watch::Sender<Heard>,
}

#[derive(Default)]
struct Known {
    answer: Option<(Answer, Instant)>,
    question: Option<Question>,
    /// The last addresses to which a connection of the node came about.
    worked: Option<Answer>,
    /// The log has said that the DNS does not help with this name.
    said: bool,
}

/// The names that one side asks for: the node, or the application.
pub(crate) struct Names {
    me: Weak<Names>,
    lookup: Box<Lookup>,
    kept: Duration,
    of_node: bool,
    known: Mutex<HashMap<String, Known>>,
    threads: Threads,
}

fn kept() -> Duration {
    crate::env_vars::optional::<u64>("CELLD_DNS_CACHE_S")
        .expect("validated CELLD_DNS_CACHE_S")
        .map_or(KEPT, Duration::from_secs)
}

/// The bucket, the peers and the collector of the telemetry.
static NODE: LazyLock<Arc<Names>> =
    LazyLock::new(|| Names::new(true, usize::MAX, kept(), Box::new(ask)));
/// `fetch()`, `connect()` and the WebSockets that a Worker opens.
static APPLICATION: LazyLock<Arc<Names>> =
    LazyLock::new(|| Names::new(false, APPLICATION_THREADS, kept(), Box::new(ask)));

fn ask(host: &str) -> io::Result<Vec<SocketAddr>> {
    Ok((host, 0).to_socket_addrs()?.collect())
}

/// Resolve the names of a client of the node here.
pub fn of_node(client: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    install(client, &NODE)
}

/// Resolve the names of a client that the application uses here.
pub(crate) fn of_application(client: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    install(client, &APPLICATION)
}

fn install(client: reqwest::ClientBuilder, names: &Arc<Names>) -> reqwest::ClientBuilder {
    client
        .dns_resolver(Arc::new(Resolver(names.clone())))
        .connector_layer(Watch(names.clone()))
}

/// Open a TCP connection for the application.
pub(crate) async fn connect(host: &str, port: u16) -> io::Result<TcpStream> {
    APPLICATION.connect(host, port).await
}

impl Names {
    fn new(of_node: bool, threads: usize, kept: Duration, lookup: Box<Lookup>) -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            lookup,
            kept,
            of_node,
            known: Mutex::default(),
            threads: Threads::new(threads),
        })
    }

    async fn addresses(&self, host: &str) -> io::Result<Answer> {
        // As in the DNS, `S3.example` and `s3.example` are one name.
        let host = host.to_ascii_lowercase();
        let (mut heard, since, worked) = {
            let mut known = self.known.lock().expect("names poisoned");
            if known.len() >= MOST_NAMES && !known.contains_key(&host) {
                self.make_room(&mut known);
            }
            let name = known.entry(host.clone()).or_default();
            if let Some((answer, at)) = &name.answer {
                if at.elapsed() < self.kept {
                    return Ok(answer.clone());
                }
            }
            let question = match &name.question {
                Some(question) => question,
                None => {
                    if let Err(error) = self.begin(&host) {
                        return name.worked.clone().ok_or(error);
                    }
                    name.question.insert(Question {
                        since: Instant::now(),
                        heard: watch::Sender::new(None),
                    })
                }
            };
            let (heard, since) = (question.heard.subscribe(), question.since);
            (heard, since, name.worked.clone())
        };
        let mut answer = std::pin::pin!(async {
            let heard = heard.wait_for(Option::is_some).await;
            let heard = heard.map_err(|_| io::Error::other("the question for a name was lost"))?;
            let heard = heard.as_ref().expect("waited for an answer");
            heard.as_ref().map(Answer::clone).map_err(Refused::error)
        });
        if !self.of_node {
            return answer.await;
        }
        let patience = if worked.is_some() {
            PATIENCE
        } else {
            SAY_AFTER
        };
        let until = tokio::time::Instant::from_std(since + patience);
        let first = tokio::time::timeout_at(until, &mut answer).await;
        let Some(worked) = worked else {
            return match first {
                Ok(answer) => answer,
                Err(_) => {
                    self.say(&host, "no answer yet", None);
                    answer.await
                }
            };
        };
        let why = match first {
            Ok(Ok(answer)) => return Ok(answer),
            Ok(Err(refused)) => refused.to_string(),
            Err(_) => "no answer yet".to_string(),
        };
        self.say(&host, &why, Some(&worked));
        Ok(worked)
    }

    fn begin(&self, host: &str) -> io::Result<()> {
        let (names, host) = (self.me.clone(), host.to_string());
        self.threads.run(Box::new(move || {
            if let Some(names) = names.upgrade() {
                names.ask(&host);
            }
        }))
    }

    /// On a thread of its own.
    fn ask(&self, host: &str) {
        {
            // Under the lock, so nobody can join the question while it is given up.
            let mut known = self.known.lock().expect("names poisoned");
            let Some(name) = known.get_mut(host) else {
                return;
            };
            let given_up = name.question.as_ref();
            if given_up.is_some_and(|question| question.heard.is_closed()) {
                name.question = None;
                return;
            }
        }
        let heard = (self.lookup)(host)
            .map(Arc::new)
            .map_err(|error| Refused(error.kind(), error.to_string().into()));
        let mut known = self.known.lock().expect("names poisoned");
        let Some(name) = known.get_mut(host) else {
            return;
        };
        if let Ok(answer) = &heard {
            name.answer = Some((answer.clone(), Instant::now()));
            name.said = false;
        }
        if let Some(question) = name.question.take() {
            question.heard.send_replace(Some(heard));
        }
    }

    /// Once for each time that the DNS stops to help.
    fn say(&self, host: &str, why: &str, worked: Option<&Answer>) {
        let mut known = self.known.lock().expect("names poisoned");
        let Some(name) = known.get_mut(host) else {
            return;
        };
        if !std::mem::replace(&mut name.said, true) {
            drop(known);
            tracing::warn!(
                event = "name_not_resolved",
                host,
                why,
                goes_on_with = ?worked,
                "the DNS does not give the addresses of a host that the node needs"
            );
        }
    }

    /// Forget the oldest answers. What the node can fall back on stays.
    fn make_room(&self, known: &mut HashMap<String, Known>) {
        known.retain(|_, name| {
            let fresh = |(_, at): &(Answer, Instant)| at.elapsed() < self.kept;
            name.question.is_some()
                || name.worked.is_some()
                || name.answer.as_ref().is_some_and(fresh)
        });
        if known.len() >= MOST_NAMES {
            known.retain(|_, name| name.question.is_some() || name.worked.is_some());
        }
    }

    fn reached(&self, used: &Used) {
        if !self.of_node {
            return;
        }
        let mut known = self.known.lock().expect("names poisoned");
        if let Some(name) = known.get_mut(&used.host) {
            name.worked = Some(used.answer.clone());
        }
    }

    fn failed(&self, used: &Used) {
        let mut known = self.known.lock().expect("names poisoned");
        let Some(name) = known.get_mut(&used.host) else {
            return;
        };
        if (name.answer.as_ref()).is_some_and(|(answer, _)| Arc::ptr_eq(answer, &used.answer)) {
            name.answer = None;
        }
    }

    async fn connect(self: &Arc<Self>, host: &str, port: u16) -> io::Result<TcpStream> {
        if let Ok(address) = host.parse::<IpAddr>() {
            return TcpStream::connect((address, port)).await;
        }
        let used = Used {
            host: host.to_ascii_lowercase(),
            answer: self.addresses(host).await?,
        };
        let addresses: Vec<_> = used
            .answer
            .iter()
            .map(|address| SocketAddr::new(address.ip(), port))
            .collect();
        let mut attempt = Attempt::new(self.clone());
        *attempt.used.lock().expect("name of a connection poisoned") = Some(used);
        let stream = TcpStream::connect(&addresses[..]).await?;
        attempt.reached();
        Ok(stream)
    }
}

/// The addresses with which a connection was tried.
struct Used {
    host: String,
    answer: Answer,
}

/// One connection on its way. One that nobody waits for any more counts as failed: the
/// limit of a client for its connections drops them so.
struct Attempt {
    names: Arc<Names>,
    used: Arc<Mutex<Option<Used>>>,
}

impl Attempt {
    fn new(names: Arc<Names>) -> Self {
        Self {
            names,
            used: Arc::default(),
        }
    }

    fn reached(&mut self) {
        let used = self
            .used
            .lock()
            .expect("name of a connection poisoned")
            .take();
        if let Some(used) = used {
            self.names.reached(&used);
        }
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        let used = self
            .used
            .lock()
            .expect("name of a connection poisoned")
            .take();
        if let Some(used) = used {
            self.names.failed(&used);
        }
    }
}

tokio::task_local! {
    /// Where the resolver leaves what it gave to the connection of this task.
    static CONNECTION: Arc<Mutex<Option<Used>>>;
}

struct Resolver(Arc<Names>);

impl reqwest::dns::Resolve for Resolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let names = self.0.clone();
        Box::pin(async move {
            let host = name.as_str();
            let answer = names.addresses(host).await?;
            let mut addresses = answer.to_vec();
            if names.of_node {
                // The pods of one name share the load.
                addresses.shuffle(&mut rand::thread_rng());
            }
            let _ = CONNECTION.try_with(|connection| {
                let host = host.to_ascii_lowercase();
                let mut used = connection.lock().expect("name of a connection poisoned");
                *used = Some(Used { host, answer });
            });
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// Tells [`Names`] how each connection of a client ended.
#[derive(Clone)]
struct Watch(Arc<Names>);

impl<S> tower_layer::Layer<S> for Watch {
    type Service = Watched<S>;

    fn layer(&self, connector: S) -> Watched<S> {
        Watched {
            names: self.0.clone(),
            connector,
        }
    }
}

#[derive(Clone)]
struct Watched<S> {
    names: Arc<Names>,
    connector: S,
}

impl<S, R> tower_service::Service<R> for Watched<S>
where
    S: tower_service::Service<R>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<S::Response, S::Error>> + Send>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.connector.poll_ready(context)
    }

    fn call(&mut self, target: R) -> Self::Future {
        let mut attempt = Attempt::new(self.names.clone());
        let connecting = CONNECTION.scope(attempt.used.clone(), self.connector.call(target));
        Box::pin(async move {
            let connection = connecting.await?;
            attempt.reached();
            Ok(connection)
        })
    }
}

type Job = Box<dyn FnOnce() + Send>;

/// Threads for questions. They come when they are needed and go when they are idle.
struct Threads {
    most: usize,
    shared: Arc<(Mutex<Work>, Condvar)>,
}

#[derive(Default)]
struct Work {
    jobs: VecDeque<Job>,
    threads: usize,
    idle: usize,
}

impl Threads {
    fn new(most: usize) -> Self {
        Self {
            most,
            shared: Arc::default(),
        }
    }

    fn run(&self, job: Job) -> io::Result<()> {
        let mut work = self.shared.0.lock().expect("name threads poisoned");
        work.jobs.push_back(job);
        if work.idle >= work.jobs.len() {
            self.shared.1.notify_one();
            return Ok(());
        }
        if work.threads >= self.most {
            return Ok(());
        }
        work.threads += 1;
        let shared = self.shared.clone();
        let thread = std::thread::Builder::new()
            .name("names".to_string())
            .stack_size(STACK)
            .spawn(move || serve(&shared));
        if let Err(error) = thread {
            work.threads -= 1;
            // The job waits for a thread that is there. Without any, nobody would come.
            if work.threads == 0 {
                work.jobs.clear();
                return Err(error);
            }
        }
        Ok(())
    }
}

fn serve(shared: &(Mutex<Work>, Condvar)) {
    let mut work = shared.0.lock().expect("name threads poisoned");
    loop {
        if let Some(job) = work.jobs.pop_front() {
            drop(work);
            job();
            work = shared.0.lock().expect("name threads poisoned");
            continue;
        }
        work.idle += 1;
        let (waited, _) = shared
            .1
            .wait_timeout_while(work, IDLE_THREAD, |work| work.jobs.is_empty())
            .expect("name threads poisoned");
        work = waited;
        work.idle -= 1;
        if work.jobs.is_empty() {
            work.threads -= 1;
            return;
        }
    }
}

#[cfg(test)]
#[path = "names_tests.rs"]
mod tests;
