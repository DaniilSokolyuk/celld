//! The body of a client's request, and whether its connection can take another one.
//!
//! A connection goes on only after the whole body of a request has been read. When the
//! application answers without that, hyper throws away what has come by then, and closes
//! the connection if that was not all. It says so in the answer only if the body was given
//! up before the head of the answer went out. When that came a moment later, the client
//! could send its next request into a connection that ends, and got nothing for it.
//!
//! workerd has the same gap and says why (`HttpServer::Connection` in kj/compat/http.c++:
//! "we didn't send `Connection: close`, so the client may expect that it can send another
//! request"). So the node looks before it answers: it reads the rest of a small body, and
//! says `connection: close` when there is more. While the application still holds the body,
//! nobody knows, and the answer does not wait: then the node reads the rest later.

use super::*;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

/// How much of a body that nobody reads the node takes, so that the connection goes on.
/// It is `canceledUploadGraceBytes` of workerd's HTTP server.
const REST_BYTES: usize = 64 << 10;
/// The connection reads the body on the same task as the answer waits, one part in each
/// turn. After so many turns with nothing new, the rest has not come yet.
const TURNS: usize = 3;

/// How long an answer waits for the application to let go of the body or to ask for it.
/// Most have done one of the two by then, when the event ends with the answer. It delays
/// only the answer to a body that is larger than the rest above, or has not come.
const LETS_GO_WITHIN: Duration = Duration::from_millis(2);
#[derive(Default)]
struct Upload {
    /// `None` after its end, or when the node has given it up.
    body: Option<Incoming>,
    ended: bool,
    /// Read for the answer while the application still holds the body.
    ahead: VecDeque<Result<Frame<Bytes>, hyper::Error>>,
    read: usize,
    /// The client waits for `100 Continue`, which hyper sends when somebody reads.
    expects: bool,
    /// Somebody reads the body for the application, or did.
    asked: bool,
    /// The application has dropped the body.
    dropped: bool,
    /// The answer went out before the end of the body, and did not say that the
    /// connection ends.
    goes_on: bool,
    /// Tells of a stop of the node.
    stop: Option<watch::Receiver<bool>>,
    reader: Option<Waker>,
    answer: Option<Waker>,
}

impl Upload {
    fn is_read(&self) -> bool {
        self.asked && !self.dropped
    }

    fn poll_body(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        let Some(body) = self.body.as_mut() else {
            return Poll::Ready(None);
        };
        let frame = std::task::ready!(Pin::new(&mut *body).poll_frame(cx));
        self.ended = frame.is_none() || matches!(frame, Some(Ok(_))) && body.is_end_stream();
        if self.ended || matches!(frame, Some(Err(_))) {
            self.body = None;
        }
        Poll::Ready(frame)
    }

    /// Ready when the body has ended, or when the node takes no more of it.
    fn poll_rest(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        while self.body.is_some() && !self.expects {
            if self.read > REST_BYTES {
                if self.dropped {
                    self.body = None;
                }
                break;
            }
            let Some(frame) = std::task::ready!(self.poll_body(cx)) else {
                break;
            };
            if let Ok(Some(data)) = frame.as_ref().map(Frame::data_ref) {
                self.read += data.len();
            }
            if !self.dropped {
                self.ahead.push_back(frame);
            }
        }
        Poll::Ready(())
    }
}

/// The body as the application gets it.
pub(super) struct ClientBody(Arc<Mutex<Upload>>);

impl From<Incoming> for ClientBody {
    fn from(body: Incoming) -> Self {
        let ended = body.is_end_stream();
        Self(Arc::new(Mutex::new(Upload {
            body: (!ended).then_some(body),
            ended,
            ..Upload::default()
        })))
    }
}

impl hyper::body::Body for ClientBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        let mut upload = self.0.lock().unwrap();
        upload.expects = false;
        upload.asked = true;
        if let Some(answer) = upload.answer.take() {
            answer.wake();
        }
        if let Some(frame) = upload.ahead.pop_front() {
            return Poll::Ready(Some(frame));
        }
        let frame = upload.poll_body(cx);
        if frame.is_pending() {
            upload.reader = Some(cx.waker().clone());
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        let upload = self.0.lock().unwrap();
        upload.ahead.is_empty() && upload.body.as_ref().is_none_or(Incoming::is_end_stream)
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        let upload = self.0.lock().unwrap();
        let rest = upload.body.as_ref().map(Incoming::size_hint);
        let frames = upload.ahead.iter().flatten().filter_map(Frame::data_ref);
        let ahead: u64 = frames.map(|data| data.len() as u64).sum();
        let mut hint = hyper::body::SizeHint::new();
        hint.set_lower(ahead + rest.as_ref().map_or(0, |rest| rest.lower()));
        if let Some(upper) = rest.map_or(Some(0), |rest| rest.upper()) {
            hint.set_upper(ahead + upper);
        }
        hint
    }
}

impl Drop for ClientBody {
    fn drop(&mut self) {
        let mut upload = self.0.lock().unwrap();
        upload.dropped = true;
        upload.ahead.clear();
        if upload.goes_on {
            if let (Some(body), Some(stop)) = (upload.body.take(), upload.stop.take()) {
                tokio::spawn(throw_away(body, stop));
            }
        }
        if let Some(answer) = upload.answer.take() {
            answer.wake();
        }
    }
}

/// The answer of `handle` to a request, which says when it is the last of its connection.
pub(super) async fn answer<F>(
    request: Request<Incoming>,
    stop: watch::Receiver<bool>,
    handle: impl FnOnce(Request<ClientBody>) -> F,
) -> Result<HttpReply, Infallible>
where
    F: std::future::Future<Output = Result<HttpReply, Infallible>>,
{
    let expects = request.headers().contains_key(hyper::header::EXPECT);
    let request = request.map(ClientBody::from);
    let upload = request.body().0.clone();
    {
        let mut upload = upload.lock().unwrap();
        (upload.expects, upload.stop) = (expects, Some(stop));
    }
    let mut handler = std::pin::pin!(handle(request));
    let mut answer = std::future::poll_fn(|cx| {
        if let Poll::Ready(answer) = handler.as_mut().poll(cx) {
            return Poll::Ready(answer);
        }
        let mut upload = upload.lock().unwrap();
        if upload.dropped {
            // Read on now: hyper sees that a client has gone only behind the body.
            let _ = upload.poll_rest(cx);
        } else if !upload.ended {
            upload.answer = Some(cx.waker().clone());
        }
        Poll::Pending
    })
    .await?;
    if answer.status() == StatusCode::SWITCHING_PROTOCOLS || upload.lock().unwrap().ended {
        return Ok(answer);
    }
    // The answer itself can be made of the body, which nobody asks for before the answer
    // goes out. So its first part is asked for here.
    if hyper::body::Body::size_hint(answer.body())
        .exact()
        .is_none()
    {
        answer = begin(answer).await;
    }
    if !ends(&upload).await {
        answer.headers_mut().insert(
            hyper::header::CONNECTION,
            hyper::header::HeaderValue::from_static("close"),
        );
    }
    Ok(answer)
}

/// Asks for the first part of the answer, and does not wait for it.
async fn begin(answer: HttpReply) -> HttpReply {
    let (head, mut body) = answer.into_parts();
    let first = std::future::poll_fn(|cx| Poll::Ready(Pin::new(&mut body).poll_frame(cx))).await;
    let body = match first {
        Poll::Pending => body,
        // It is not asked again after its end.
        Poll::Ready(None) => http_body_util::Empty::new()
            .map_err(|never| match never {})
            .boxed_unsync(),
        Poll::Ready(Some(first)) => {
            let first = futures_util::stream::iter([first]);
            StreamBody::new(first.chain(http_body_util::BodyStream::new(body))).boxed_unsync()
        }
    };
    Response::from_parts(head, body)
}

/// Whether the connection can take another request: the body has ended, or its rest is
/// here and small. A body that the application still holds counts as well: it can answer
/// first and read on, and a client that is told of the close can stop sending when it has
/// the answer. When the application lets go of it later, the node reads the rest.
async fn ends(upload: &Mutex<Upload>) -> bool {
    let (mut read, mut turns) = (0, 0);
    let ended = std::future::poll_fn(|cx| {
        let mut upload = upload.lock().unwrap();
        if upload.is_read() {
            // It can still be given up in the middle.
            upload.goes_on = true;
            return Poll::Ready(true);
        }
        let rest = upload.poll_rest(cx);
        if upload.read > read {
            (read, turns) = (upload.read, 0);
        }
        turns += 1;
        if rest.is_pending() && turns <= TURNS {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        // Somebody can have begun to read meanwhile. The body knows one waker, and until
        // now that was the one of this task.
        if let Some(reader) = upload.reader.take() {
            reader.wake();
        }
        Poll::Ready(upload.ended)
    })
    .await;
    if ended {
        return true;
    }
    #[cfg(test)]
    tests::WAITS.with(|waits| waits.set(waits.get() + 1));
    let known = std::future::poll_fn(|cx| {
        let mut upload = upload.lock().unwrap();
        // The client holds the body back, and after the answer nobody asks it to send it.
        if upload.dropped || upload.asked || upload.expects {
            return Poll::Ready(());
        }
        upload.answer = Some(cx.waker().clone());
        Poll::Pending
    });
    let _ = tokio::time::timeout(LETS_GO_WITHIN, known).await;
    let mut upload = upload.lock().unwrap();
    upload.goes_on = !upload.dropped && !upload.expects;
    upload.goes_on
}

/// Read the rest of a body and throw it away, because the answer has not said that the
/// connection ends. After [`UPLOAD_GRACE`] the connection ends all the same, as nginx ends
/// one after `lingering_time`: a client that sends without an end, or hardly sends, keeps no
/// node at work for nothing. Nor does a stop wait for it.
async fn throw_away(mut body: Incoming, mut stop: watch::Receiver<bool>) {
    let rest = async { while let Some(Ok(_)) = body.frame().await {} };
    celld::asyncrt::select! {
        _ = tokio::time::timeout(*UPLOAD_GRACE, rest) => {}
        _ = stop.changed() => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};

    /// What the application does with a body: nothing, or hold it, or read it.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Does {
        LetsGo,
        HoldsFor(Duration),
        /// Read one part before the answer, and hold the rest.
        BeginsAndHoldsFor(Duration),
        Reads,
    }

    /// A connection whose requests are answered so, and what tells it of a stop.
    fn connection(does: Does) -> (DuplexStream, watch::Sender<bool>) {
        let (near, far) = tokio::io::duplex(1 << 20);
        let (stop, stops) = watch::channel(false);
        let service = service_fn(move |request| {
            let stops = stops.clone();
            answer(
                request,
                stops,
                move |request: Request<ClientBody>| async move {
                    let mut body = request.into_body();
                    match does {
                        Does::LetsGo => drop(body),
                        Does::HoldsFor(time) | Does::BeginsAndHoldsFor(time) => {
                            if matches!(does, Does::BeginsAndHoldsFor(_)) {
                                body.frame().await.unwrap().unwrap();
                            }
                            tokio::spawn(async move {
                                tokio::time::sleep(time).await;
                                drop(body);
                            });
                        }
                        Does::Reads => while let Some(Ok(_)) = body.frame().await {},
                    }
                    Ok(response(StatusCode::OK, "answered"))
                },
            )
        });
        tokio::spawn(async move {
            let builder = http1::Builder::new();
            let _ = builder.serve_connection(TokioIo::new(far), service).await;
        });
        (near, stop)
    }

    /// Send a request with `sent` bytes of its body, and give the head of the answer.
    async fn ask(client: &mut DuplexStream, length: usize, sent: usize) -> String {
        let head = format!("POST / HTTP/1.1\r\nhost: x\r\ncontent-length: {length}\r\n\r\n");
        client.write_all(head.as_bytes()).await.unwrap();
        client.write_all(&vec![7; sent]).await.unwrap();
        let mut answer = Vec::new();
        while !answer.ends_with(b"answered") {
            answer.push(client.read_u8().await.expect("no answer"));
        }
        String::from_utf8(answer).unwrap()
    }

    thread_local! {
        /// How many answers of this test have waited, each test has a thread of its own.
        pub(super) static WAITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    const HOLDS: Duration = Duration::from_millis(100);

    /// Until the node ends the connection.
    async fn ends_after(client: &mut DuplexStream) -> Duration {
        let begun = tokio::time::Instant::now();
        assert_eq!(client.read_to_end(&mut Vec::new()).await.unwrap(), 0);
        begun.elapsed()
    }

    #[tokio::test]
    async fn an_ordinary_request_does_not_wait() {
        for does in [Does::LetsGo, Does::HoldsFor(HOLDS), Does::Reads] {
            for length in [0, 1, 1000, REST_BYTES, 1 << 20] {
                if length > REST_BYTES && does != Does::Reads {
                    continue;
                }
                let (mut client, _stop) = connection(does);
                for _ in 0..3 {
                    let head = ask(&mut client, length, length).await;
                    let closes = head.contains("connection: close");
                    assert!(!closes, "{does:?} {length}: {head}");
                }
                assert_eq!(WAITS.get(), 0, "{does:?} {length}");
            }
        }
        // One that is let go has nothing to wait for either.
        let (mut client, _stop) = connection(Does::LetsGo);
        let head = ask(&mut client, 1 << 20, 500_000).await;
        assert!(head.contains("connection: close"), "{head}");
    }

    #[tokio::test]
    async fn the_rest_of_a_held_body_is_thrown_away() {
        for (does, waits) in [
            (Does::HoldsFor(HOLDS), 1),
            (Does::BeginsAndHoldsFor(HOLDS), 0),
        ] {
            let (mut client, _stop) = connection(does);
            for turn in 1..=2 {
                WAITS.set(0);
                let head = ask(&mut client, 3 << 20, 500_000).await;
                assert!(
                    !head.contains("connection: close"),
                    "{does:?} {turn}: {head}"
                );
                assert_eq!(WAITS.get(), waits, "{does:?}");
                let rest = vec![7; (3 << 20) - 500_000];
                client.write_all(&rest).await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn a_client_that_stands_still_does_not_keep_the_connection() {
        let (mut client, _stop) = connection(Does::HoldsFor(HOLDS));
        ask(&mut client, 3 << 20, 500_000).await;
        let ended = ends_after(&mut client).await;
        assert!(
            ended >= *UPLOAD_GRACE && ended < 10 * *UPLOAD_GRACE,
            "{ended:?}"
        );
    }

    #[tokio::test]
    async fn a_client_that_sends_a_byte_now_and_then_does_not_either() {
        let (mut client, _stop) = connection(Does::HoldsFor(HOLDS));
        ask(&mut client, 3 << 20, 500_000).await;
        let begun = tokio::time::Instant::now();
        while client.write_all(b"x").await.is_ok() {
            assert!(begun.elapsed() < 10 * *UPLOAD_GRACE, "it reads on");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(begun.elapsed() >= *UPLOAD_GRACE, "{:?}", begun.elapsed());
    }

    #[tokio::test]
    async fn a_stop_ends_the_reading() {
        let (mut client, stop) = connection(Does::HoldsFor(Duration::from_millis(10)));
        ask(&mut client, 3 << 20, 500_000).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        stop.send(true).unwrap();
        assert!(ends_after(&mut client).await < *UPLOAD_GRACE / 2);
    }
}
