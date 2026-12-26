// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The questions are those of the test: each of them is counted, and it answers when the
//! test wants it to.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::TcpListener;

const HERE: &str = "127.0.0.1:0";

/// A DNS that can be silent.
#[derive(Default)]
struct Dns {
    asked: AtomicUsize,
    silent: Mutex<bool>,
    speaks: Condvar,
    addresses: Mutex<Vec<SocketAddr>>,
}

impl Dns {
    fn new() -> Arc<Self> {
        let dns = Self::default();
        *dns.addresses.lock().unwrap() = vec![HERE.parse().unwrap()];
        Arc::new(dns)
    }

    fn lookup(self: &Arc<Self>) -> Box<Lookup> {
        let dns = self.clone();
        Box::new(move |_| {
            dns.asked.fetch_add(1, Ordering::SeqCst);
            let silent = dns.silent.lock().unwrap();
            drop(dns.speaks.wait_while(silent, |silent| *silent).unwrap());
            let addresses = dns.addresses.lock().unwrap().clone();
            match addresses.is_empty() {
                true => Err(io::Error::other("no such name")),
                false => Ok(addresses),
            }
        })
    }

    fn silence(&self, silent: bool) {
        *self.silent.lock().unwrap() = silent;
        self.speaks.notify_all();
    }

    fn asked(&self) -> usize {
        self.asked.load(Ordering::SeqCst)
    }

    async fn asked_at_least(&self, times: usize) {
        for _ in 0..500 {
            if self.asked() >= times {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{} questions, not {times}", self.asked());
    }
}

fn application(dns: &Arc<Dns>, kept: Duration) -> Arc<Names> {
    Names::new(false, APPLICATION_THREADS, kept, dns.lookup())
}

fn node(dns: &Arc<Dns>, kept: Duration) -> Arc<Names> {
    Names::new(true, usize::MAX, kept, dns.lookup())
}

fn used(host: &str, answer: Answer) -> Used {
    let host = host.to_string();
    Used { host, answer }
}

#[tokio::test]
async fn four_hundred_who_want_a_name_share_one_question() {
    let dns = Dns::new();
    dns.silence(true);
    for kept in [KEPT, Duration::ZERO] {
        let names = application(&dns, kept);
        let before = dns.asked();
        dns.silence(true);
        let mut all = tokio::task::JoinSet::new();
        for number in 0..400 {
            let names = names.clone();
            let host = if number % 2 == 0 {
                "A.example"
            } else {
                "a.example"
            };
            all.spawn(async move { names.addresses(host).await.unwrap() });
        }
        dns.asked_at_least(before + 1).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        dns.silence(false);
        while let Some(answer) = all.join_next().await {
            assert_eq!(*answer.unwrap(), [HERE.parse().unwrap()]);
        }
        assert_eq!(dns.asked(), before + 1);
        names.addresses("a.example").await.unwrap();
        let asks_again = usize::from(kept.is_zero());
        assert_eq!(dns.asked(), before + 1 + asks_again);
    }
}

#[tokio::test]
async fn an_error_goes_to_all_who_wait_and_is_not_kept() {
    let dns = Dns::new();
    dns.addresses.lock().unwrap().clear();
    let names = application(&dns, KEPT);
    // The answer comes when both wait for it. One that comes after it asks again.
    dns.silence(true);
    let speaks = async {
        dns.asked_at_least(1).await;
        dns.silence(false);
    };
    let ask = || names.addresses("a.example");
    let (one, two, ()) = tokio::join!(ask(), ask(), speaks);
    assert_eq!(one.unwrap_err().to_string(), "no such name");
    assert_eq!(two.unwrap_err().to_string(), "no such name");
    assert_eq!(dns.asked(), 1);
    *dns.addresses.lock().unwrap() = vec![HERE.parse().unwrap()];
    names.addresses("a.example").await.unwrap();
    assert_eq!(dns.asked(), 2);
}

/// The pods behind a name change. Many connections to one old address fail together, and
/// that is one new question.
#[tokio::test]
async fn a_failed_connection_asks_anew_and_goes_through_all_addresses() {
    let dns = Dns::new();
    let gone = TcpListener::bind(HERE).await.unwrap();
    let port = gone.local_addr().unwrap().port();
    drop(gone);
    let names = application(&dns, Duration::from_secs(600));
    for _ in 0..5 {
        names.connect("a.example", port).await.err().unwrap();
    }
    assert_eq!(dns.asked(), 5);
    let old = names.addresses("a.example").await.unwrap();
    assert_eq!(dns.asked(), 6);
    names.failed(&used("a.example", old.clone()));
    names.addresses("a.example").await.unwrap();
    for _ in 0..400 {
        names.failed(&used("a.example", old.clone()));
    }
    names.addresses("a.example").await.unwrap();
    assert_eq!(dns.asked(), 7);

    // Nobody listens at the first address of two.
    let there = TcpListener::bind(HERE).await.unwrap();
    let port = there.local_addr().unwrap().port();
    *dns.addresses.lock().unwrap() = vec!["[::1]:0".parse().unwrap(), HERE.parse().unwrap()];
    names.connect("b.example", port).await.unwrap();
    names.connect("b.example", port).await.unwrap();
    assert_eq!(dns.asked(), 8);
}

/// The same through a client of reqwest, whose connections the hooks see.
#[tokio::test]
async fn a_client_tells_which_of_its_connections_failed() {
    let dns = Dns::new();
    let names = node(&dns, Duration::from_secs(600));
    let client = || install(reqwest::Client::builder().no_proxy(), &names);
    let client = client()
        .connect_timeout(Duration::from_millis(500))
        .pool_max_idle_per_host(0)
        .build()
        .unwrap();
    let server = TcpListener::bind(HERE).await.unwrap();
    let port = server.local_addr().unwrap().port();
    let app = axum::Router::new().fallback(|| async { "here" });
    tokio::spawn(async move { axum::serve(server, app).await });
    let url = format!("http://a.example:{port}/");
    for _ in 0..3 {
        client.get(&url).send().await.unwrap();
    }
    assert_eq!(dns.asked(), 1);
    // A port that takes no connection, and a listener whose queue is full.
    let refuses = format!("http://a.example:{}/", free_port().await);
    client.get(&refuses).send().await.err().unwrap();
    client.get(&url).send().await.unwrap();
    assert_eq!(dns.asked(), 2);
    // The limit for a connection drops it, and that is a failure too.
    *dns.addresses.lock().unwrap() = vec!["192.0.2.1:0".parse().unwrap()];
    names.known.lock().unwrap().clear();
    client.get(&url).send().await.err().unwrap();
    client.get(&url).send().await.err().unwrap();
    assert_eq!(dns.asked(), 4);
}

async fn free_port() -> u16 {
    let listener = TcpListener::bind(HERE).await.unwrap();
    listener.local_addr().unwrap().port()
}

#[tokio::test]
async fn the_node_goes_on_with_the_addresses_that_worked() {
    let dns = Dns::new();
    let names = node(&dns, Duration::ZERO);
    let old = names.addresses("s3.example").await.unwrap();
    names.reached(&used("s3.example", old.clone()));

    // Silent: those who ask later do not wait again for the same question.
    dns.silence(true);
    let began = Instant::now();
    for _ in 0..20 {
        assert_eq!(names.addresses("s3.example").await.unwrap(), old);
    }
    let took = began.elapsed();
    assert!(took >= PATIENCE && took < PATIENCE * 3, "{took:?}");
    assert_eq!(dns.asked(), 2);
    dns.silence(false);
    // The question that was out has an old beginning, and nobody waits for it.
    while names.known.lock().unwrap()["s3.example"].question.is_some() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // "No such name" says it at once.
    dns.addresses.lock().unwrap().clear();
    names.addresses("s3.example").await.unwrap();
    let began = Instant::now();
    assert_eq!(names.addresses("s3.example").await.unwrap(), old);
    assert!(began.elapsed() < PATIENCE);

    // A new address is used as soon as the DNS gives one.
    let new: SocketAddr = "127.0.0.2:0".parse().unwrap();
    *dns.addresses.lock().unwrap() = vec![new];
    names.addresses("s3.example").await.unwrap();
    assert_eq!(*names.addresses("s3.example").await.unwrap(), [new]);
}

#[tokio::test]
async fn the_application_does_not_take_the_threads_of_the_node() {
    let (dead, dns) = (Dns::new(), Dns::new());
    dead.silence(true);
    let application = application(&dead, KEPT);
    let mut all = tokio::task::JoinSet::new();
    for number in 0..APPLICATION_THREADS + 10 {
        let names = application.clone();
        all.spawn(async move { names.addresses(&format!("{number}.example")).await });
    }
    dead.asked_at_least(APPLICATION_THREADS).await;
    let node = node(&dns, KEPT);
    let began = Instant::now();
    node.addresses("s3.example").await.unwrap();
    tokio::task::spawn_blocking(|| ()).await.unwrap();
    assert!(began.elapsed() < Duration::from_secs(1));
    assert_eq!(dead.asked(), APPLICATION_THREADS);
    // Nobody waits for the last names any more, so nobody asks for them.
    all.shutdown().await;
    dead.silence(false);
    application.addresses("last.example").await.unwrap();
    assert_eq!(dead.asked(), APPLICATION_THREADS + 1);
}

#[tokio::test]
async fn names_do_not_pile_up() {
    let dns = Dns::new();
    let names = application(&dns, KEPT);
    for number in 0..MOST_NAMES + 50 {
        let host = format!("{number}.example");
        names.addresses(&host).await.unwrap();
    }
    assert!(names.known.lock().unwrap().len() <= MOST_NAMES);
}

/// S3 names give the addresses of several pods. The time for a connection is divided
/// among them, so one that is silent leaves enough for the next.
#[tokio::test]
async fn a_silent_address_among_several_does_not_stop_the_bucket() {
    let dns = Dns::new();
    let silent = "192.0.2.1:0".parse().unwrap();
    *dns.addresses.lock().unwrap() = vec![silent, HERE.parse().unwrap()];
    let names = node(&dns, KEPT);
    let server = TcpListener::bind(HERE).await.unwrap();
    let url = format!("http://s3.example:{}/", server.local_addr().unwrap().port());
    let app = axum::Router::new().fallback(|| async { "here" });
    tokio::spawn(async move { axum::serve(server, app).await });
    let client = install(reqwest::Client::builder().no_proxy(), &names)
        .connect_timeout(Duration::from_secs(3))
        .pool_max_idle_per_host(0)
        .build()
        .unwrap();
    // The order is another one each time, so both come first in some of them.
    let mut all = tokio::task::JoinSet::new();
    for _ in 0..12 {
        let (client, url) = (client.clone(), url.clone());
        all.spawn(async move { client.get(url).send().await.unwrap() });
    }
    while let Some(answer) = all.join_next().await {
        answer.unwrap();
    }
    assert_eq!(dns.asked(), 1);
}
