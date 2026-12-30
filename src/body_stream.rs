//! Request bodies handed to the handler as they arrive.
//!
//! By default a request body is read whole, under
//! [`Application::with_max_body_size`](crate::Application::with_max_body_size),
//! before middleware, guards or the handler run. That is the right shape for a
//! JSON document and the wrong one for a multi-gigabyte upload, whose size
//! becomes the process's memory use — for a caller nobody has authenticated
//! yet. Requests picked by
//! [`Application::with_streamed_bodies`](crate::Application::with_streamed_bodies)
//! are dispatched from their head alone instead, and the handler pulls the
//! body through a [`BodyStream`].

use crate::application::BodyReadPolicy;
use crate::{Error, HttpRequest, Method};
use bytes::Bytes;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

/// One thing the transport tells a [`BodyStream`].
enum Item {
    Chunk(Bytes),
    /// The body arrived whole. Sent explicitly, so that a channel closed for
    /// any other reason cannot be taken for a complete body.
    End,
    Failed(Error),
}

/// How far a [`BodyStream`] has got.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Progress {
    Reading,
    Ended,
    Failed,
}

/// A request body, read from the connection as the handler asks for it.
///
/// Taken from a request with [`HttpRequest::take_body_stream`]. Nothing is read
/// from the connection until the first [`chunk`](Self::chunk) call, so a
/// handler that authenticates first refuses an unwelcome upload without
/// receiving it, and a client that sent `Expect: 100-continue` is only told to
/// go ahead once the handler wants the body. After that, reading is held back
/// to the handler's pace: a couple of chunks are in memory at once, plus, on
/// HTTP/2 and HTTP/3, whatever the protocol's flow-control window lets the
/// client send ahead. Neither grows with the size of the body.
///
/// The stream works only while its request is being handled. Once the handler
/// has returned, `chunk` on a stream it left behind (in a spawned task, say)
/// answers an error.
pub struct BodyStream {
    items: mpsc::Receiver<Item>,
    /// Tells the transport to begin; taken by the first `chunk`.
    start: Option<oneshot::Sender<()>>,
    progress: Progress,
}

impl std::fmt::Debug for BodyStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BodyStream")
            .field("progress", &self.progress)
            .finish_non_exhaustive()
    }
}

impl BodyStream {
    /// The next piece of the body, or `None` once all of it has arrived.
    ///
    /// `None` means the body is complete. Everything else that ends it early
    /// is an error, so a truncated upload cannot be mistaken for a whole one.
    ///
    /// # Errors
    ///
    /// - [`Error::PayloadTooLarge`]: more than the configured maximum arrived.
    /// - [`Error::RequestTimeout`]: the client broke the [`BodyReadPolicy`].
    ///   Time the handler spends between calls does not count against it.
    /// - [`Error::BadRequest`]: the connection failed, the framing was
    ///   malformed, or the length disagrees with the declared one; also every
    ///   call after an error, and any call after the handler has returned.
    pub async fn chunk(&mut self) -> Result<Option<Bytes>, Error> {
        match self.progress {
            Progress::Reading => {}
            Progress::Ended => return Ok(None),
            Progress::Failed => return Err(incomplete()),
        }
        if let Some(start) = self.start.take() {
            // A transport that is gone shows up as a closed channel below.
            let _ = start.send(());
        }
        match self.items.recv().await {
            Some(Item::Chunk(chunk)) => Ok(Some(chunk)),
            Some(Item::End) => {
                self.progress = Progress::Ended;
                Ok(None)
            }
            Some(Item::Failed(err)) => {
                self.progress = Progress::Failed;
                Err(err)
            }
            None => {
                self.progress = Progress::Failed;
                Err(incomplete())
            }
        }
    }
}

pub(crate) fn incomplete() -> Error {
    Error::BadRequest("request body ended before it was complete".to_string())
}

/// The request extension a [`BodyStream`] travels in. Clones of a request
/// share it, so whichever asks first gets the stream.
struct Slot(Mutex<Option<BodyStream>>);

impl HttpRequest {
    /// Take this request's body as a stream.
    ///
    /// `Some` only for a request picked by
    /// [`Application::with_streamed_bodies`](crate::Application::with_streamed_bodies),
    /// and only once: clones of a request share one stream. For every other
    /// request the body is in [`body`](Self::body) already.
    pub fn take_body_stream(&self) -> Option<BodyStream> {
        self.extension::<Slot>()?
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }
}

type Select = dyn Fn(&Method, &str) -> bool + Send + Sync;

/// Which requests are streamed, and how large such a body may be.
#[derive(Clone)]
pub(crate) struct StreamedBodies {
    pub(crate) cap: usize,
    select: Arc<Select>,
}

impl StreamedBodies {
    pub(crate) fn new(
        cap: usize,
        select: impl Fn(&Method, &str) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            cap,
            select: Arc::new(select),
        }
    }

    /// The cap for a request, or `None` when it is not a streamed one.
    pub(crate) fn cap_for(&self, method: &Method, path: &str) -> Option<usize> {
        (self.select)(method, path).then_some(self.cap)
    }
}

/// The transport's end of a [`BodyStream`].
pub(crate) struct Feeder {
    items: mpsc::Sender<Item>,
    start: oneshot::Receiver<()>,
}

/// Put a [`BodyStream`] on `req`, returning the end that feeds it.
pub(crate) fn attach(req: &mut HttpRequest) -> Feeder {
    // One chunk in the channel and one being read: enough to overlap reading
    // the socket with the handler's work, and no more.
    let (items_tx, items_rx) = mpsc::channel(1);
    let (start_tx, start_rx) = oneshot::channel();
    req.insert_extension(Slot(Mutex::new(Some(BodyStream {
        items: items_rx,
        start: Some(start_tx),
        progress: Progress::Reading,
    }))));
    Feeder {
        items: items_tx,
        start: start_rx,
    }
}

impl Feeder {
    /// Run `handler` to completion, feeding its [`BodyStream`] from `poll_next`
    /// for as long as it keeps reading.
    ///
    /// Both run in the caller's task: `armature-h1`'s body is not `Send`, so it
    /// cannot be read from a spawned one. Whatever the handler left unread is
    /// the transport's to deal with, as for any response sent early.
    pub(crate) async fn drive<E, T>(
        self,
        handler: impl Future<Output = T>,
        poll_next: impl FnMut(&mut Context<'_>) -> Poll<Option<Result<Bytes, E>>>,
        cap: usize,
        policy: BodyReadPolicy,
        declared: Option<usize>,
        describe: impl Fn(&E) -> Error,
    ) -> T {
        let mut handler = std::pin::pin!(handler);
        tokio::select! {
            biased;
            out = &mut handler => return out,
            () = self.feed(poll_next, cap, policy, declared, describe) => {}
        }
        handler.await
    }

    async fn feed<E>(
        self,
        mut poll_next: impl FnMut(&mut Context<'_>) -> Poll<Option<Result<Bytes, E>>>,
        cap: usize,
        policy: BodyReadPolicy,
        declared: Option<usize>,
        describe: impl Fn(&E) -> Error,
    ) {
        if self.start.await.is_err() {
            return;
        }
        let mut total = 0usize;
        // Time spent waiting for the client alone. A handler slower than the
        // client must not make the client look too slow.
        let mut waited = Duration::ZERO;
        loop {
            let Ok(slot) = self.items.reserve().await else {
                return;
            };
            let Some(wait) = policy.next_wait(waited, total) else {
                slot.send(Item::Failed(too_slow()));
                return;
            };
            let asked = tokio::time::Instant::now();
            let next = tokio::time::timeout(wait, std::future::poll_fn(&mut poll_next)).await;
            waited = waited.saturating_add(asked.elapsed());
            match next {
                Err(_) => {
                    slot.send(Item::Failed(too_slow()));
                    return;
                }
                Ok(None) => {
                    let whole = declared.is_none_or(|declared| declared == total);
                    slot.send(if whole {
                        Item::End
                    } else {
                        Item::Failed(incomplete())
                    });
                    return;
                }
                Ok(Some(Err(err))) => {
                    slot.send(Item::Failed(describe(&err)));
                    return;
                }
                Ok(Some(Ok(chunk))) => {
                    total = total.saturating_add(chunk.len());
                    if total > cap {
                        slot.send(Item::Failed(too_large(cap)));
                        return;
                    }
                    if !chunk.is_empty() {
                        slot.send(Item::Chunk(chunk));
                    }
                }
            }
        }
    }
}

pub(crate) fn too_large(cap: usize) -> Error {
    Error::PayloadTooLarge(format!("request body exceeds the {cap} byte limit"))
}

fn too_slow() -> Error {
    Error::RequestTimeout("request body was not received in time".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn policy(idle_ms: u64, min_bytes_per_sec: u64) -> BodyReadPolicy {
        BodyReadPolicy {
            idle_timeout: Duration::from_millis(idle_ms),
            min_bytes_per_sec,
        }
    }

    /// `parts`, counting how many have been read.
    fn source(
        parts: Vec<&'static [u8]>,
        reads: Arc<AtomicUsize>,
    ) -> impl FnMut(&mut Context<'_>) -> Poll<Option<Result<Bytes, std::io::Error>>> {
        let mut parts = parts.into_iter();
        move |_| {
            reads.fetch_add(1, Ordering::SeqCst);
            Poll::Ready(parts.next().map(|part| Ok(Bytes::from_static(part))))
        }
    }

    async fn collect(mut stream: BodyStream) -> Result<Vec<u8>, Error> {
        let mut out = Vec::new();
        while let Some(chunk) = stream.chunk().await? {
            out.extend_from_slice(&chunk);
        }
        // The end is sticky rather than a wait on a closed channel.
        assert!(stream.chunk().await?.is_none());
        Ok(out)
    }

    #[tokio::test]
    async fn nothing_is_read_until_the_handler_asks() {
        let mut req = HttpRequest::new("POST", "/");
        let feeder = attach(&mut req);
        let reads = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&reads);
        let handler = async move {
            let stream = req.take_body_stream().expect("streamed");
            tokio::time::sleep(Duration::from_millis(20)).await;
            let before = seen.load(Ordering::SeqCst);
            (before, collect(stream).await.expect("complete"))
        };
        let (before, body) = feeder
            .drive(
                handler,
                source(vec![b"ab", b"", b"c"], reads),
                10,
                policy(1000, 0),
                Some(3),
                |_| incomplete(),
            )
            .await;
        assert_eq!(before, 0, "the body was read before the handler wanted it");
        assert_eq!(body, b"abc");
    }

    #[tokio::test]
    async fn reading_keeps_to_the_handlers_pace() {
        let mut req = HttpRequest::new("POST", "/");
        let feeder = attach(&mut req);
        let reads = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&reads);
        let handler = async move {
            let mut stream = req.take_body_stream().expect("streamed");
            stream.chunk().await.expect("first chunk");
            tokio::time::sleep(Duration::from_millis(20)).await;
            seen.load(Ordering::SeqCst)
        };
        let ahead = feeder
            .drive(
                handler,
                source(vec![b"x"; 100], reads),
                1000,
                policy(1000, 0),
                None,
                |_| incomplete(),
            )
            .await;
        assert!(
            ahead <= 3,
            "{ahead} chunks were read for a handler that took 1"
        );
    }

    /// A handler that takes far longer than the idle timeout between chunks
    /// says nothing about the client.
    #[tokio::test]
    async fn a_slow_handler_does_not_time_the_client_out() {
        let mut req = HttpRequest::new("POST", "/");
        let feeder = attach(&mut req);
        let handler = async move {
            let mut stream = req.take_body_stream().expect("streamed");
            let mut chunks = 0;
            while stream.chunk().await?.is_some() {
                chunks += 1;
                tokio::time::sleep(Duration::from_millis(60)).await;
            }
            Ok::<_, Error>(chunks)
        };
        let reads = Arc::new(AtomicUsize::new(0));
        let chunks = feeder
            .drive(
                handler,
                source(vec![b"x"; 5], reads),
                1000,
                policy(50, 1000),
                None,
                |_| incomplete(),
            )
            .await
            .expect("the client kept up");
        assert_eq!(chunks, 5);
    }

    #[tokio::test]
    async fn a_body_shorter_than_declared_is_an_error() {
        let mut req = HttpRequest::new("POST", "/");
        let feeder = attach(&mut req);
        let stream = req.take_body_stream().expect("streamed");
        let reads = Arc::new(AtomicUsize::new(0));
        let out = feeder
            .drive(
                collect(stream),
                source(vec![b"ab"], reads),
                10,
                policy(1000, 0),
                Some(3),
                |_| incomplete(),
            )
            .await;
        assert!(matches!(out, Err(Error::BadRequest(_))), "{out:?}");
    }

    #[tokio::test]
    async fn a_stream_outliving_its_request_errors_instead_of_ending() {
        let mut req = HttpRequest::new("POST", "/");
        let feeder = attach(&mut req);
        let mut stream = req.take_body_stream().expect("streamed");
        drop(feeder);
        assert!(stream.chunk().await.is_err());
        assert!(stream.chunk().await.is_err(), "the failure is sticky");
    }

    #[test]
    fn a_stream_is_taken_once_across_clones() {
        let mut req = HttpRequest::new("POST", "/");
        assert!(req.take_body_stream().is_none(), "not a streamed request");
        let _feeder = attach(&mut req);
        let clone = req.clone();
        assert!(clone.take_body_stream().is_some());
        assert!(req.take_body_stream().is_none());
    }
}
