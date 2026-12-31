//! Accept loop of the HTTP listener.
//!
//! `axum::serve` has neither a connection limit nor timeouts, so silent
//! clients could use up the file descriptors that the RTMP listeners in the
//! same process need. This loop bounds how many HTTP connections are open at
//! once and how long each of them may stay without making progress.

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{ConnectInfo, Request};
use hyper::body::{Frame, Incoming, SizeHint};
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::{Instant, Sleep};
use tower_service::Service;

/// Limits for the connections of one HTTP listener.
#[derive(Debug, Clone, Copy)]
pub struct HttpConnectionLimits {
    /// Connections open at the same time; further ones wait in the backlog.
    pub max_connections: usize,
    /// Time to receive a complete request head. Also closes connections that
    /// stay idle between two requests.
    pub header_timeout: Duration,
    /// Time to receive a complete request body.
    pub body_timeout: Duration,
    /// Time without any progress while sending a response.
    pub write_stall_timeout: Duration,
}

impl HttpConnectionLimits {
    /// The configured limit, but at most half of the file descriptors the
    /// process may open, so RTMP, SQLite and media outputs keep the rest.
    pub fn new(max_connections: usize) -> Self {
        let max_connections = match open_file_limit() {
            Some(limit) => max_connections.min(limit / 2),
            None => max_connections,
        };
        HttpConnectionLimits {
            max_connections: max_connections.max(1),
            header_timeout: Duration::from_secs(30),
            body_timeout: Duration::from_secs(30),
            write_stall_timeout: Duration::from_secs(30),
        }
    }
}

#[cfg(unix)]
fn open_file_limit() -> Option<usize> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a valid, writable rlimit for the whole call.
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) };
    (rc == 0).then(|| usize::try_from(limit.rlim_cur).unwrap_or(usize::MAX))
}

#[cfg(not(unix))]
fn open_file_limit() -> Option<usize> {
    None
}

/// Serve `app` until `shutdown` resolves, then finish the open requests.
pub async fn serve(
    listener: TcpListener,
    app: Router,
    limits: HttpConnectionLimits,
    shutdown: impl Future<Output = ()>,
) {
    let slots = Arc::new(Semaphore::new(limits.max_connections));
    let graceful = GracefulShutdown::new();
    let mut last_full_warning: Option<Instant> = None;
    tokio::pin!(shutdown);

    loop {
        if slots.available_permits() == 0
            && last_full_warning.is_none_or(|at| at.elapsed() >= Duration::from_secs(60))
        {
            last_full_warning = Some(Instant::now());
            crate::log_warn!(
                "HTTP: all {} connections are in use; new ones wait",
                limits.max_connections
            );
        }
        let next = async {
            let slot = Arc::clone(&slots).acquire_owned().await;
            (slot, listener.accept().await)
        };
        let (slot, accepted) = tokio::select! {
            () = &mut shutdown => break,
            next = next => next,
        };
        let (stream, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(e) => {
                // A connection that died in the backlog is the client's
                // problem; anything else (such as no free descriptors) would
                // repeat at once, so wait before the next attempt.
                if !matches!(
                    e.kind(),
                    io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::ConnectionRefused
                ) {
                    crate::log_warn!("HTTP: accept failed: {e}");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                continue;
            }
        };

        let app = app.clone();
        let service = service_fn(move |request: Request<Incoming>| {
            let mut app = app.clone();
            let mut request =
                request.map(|body| Body::new(DeadlineBody::new(body, limits.body_timeout)));
            request.extensions_mut().insert(ConnectInfo(peer));
            async move {
                // A `Router` is always ready.
                Ok::<_, Infallible>(match app.call(request).await {
                    Ok(response) => response,
                    Err(never) => match never {},
                })
            }
        });
        let connection = hyper::server::conn::http1::Builder::new()
            .timer(TokioTimer::new())
            .header_read_timeout(limits.header_timeout)
            .serve_connection(
                TokioIo::new(StallGuard::new(stream, limits.write_stall_timeout)),
                service,
            );
        let connection = graceful.watch(connection);
        tokio::spawn(async move {
            // Errors here are disconnects and timeouts of single clients.
            let _ = connection.await;
            drop(slot);
        });
    }

    drop(listener);
    graceful.shutdown().await;
}

/// Request body that fails once its deadline has passed.
struct DeadlineBody {
    inner: Incoming,
    timeout: Duration,
    deadline: Option<Pin<Box<Sleep>>>,
}

impl DeadlineBody {
    fn new(inner: Incoming, timeout: Duration) -> Self {
        DeadlineBody {
            inner,
            timeout,
            deadline: None,
        }
    }
}

impl HttpBody for DeadlineBody {
    type Data = Bytes;
    type Error = axum::BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if let Poll::Ready(frame) = Pin::new(&mut self.inner).poll_frame(cx) {
            return Poll::Ready(frame.map(|frame| frame.map_err(Into::into)));
        }
        let timeout = self.timeout;
        let deadline = self
            .deadline
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));
        ready!(deadline.as_mut().poll(cx));
        Poll::Ready(Some(Err("request body timed out".into())))
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Socket whose writes fail after `timeout` without progress. Reads are not
/// limited here: while a slow handler runs, a waiting client sends nothing.
struct StallGuard {
    stream: TcpStream,
    timeout: Duration,
    stalled: Option<Pin<Box<Sleep>>>,
}

impl StallGuard {
    fn new(stream: TcpStream, timeout: Duration) -> Self {
        StallGuard {
            stream,
            timeout,
            stalled: None,
        }
    }

    fn check<T>(
        &mut self,
        cx: &mut Context<'_>,
        result: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if result.is_ready() {
            self.stalled = None;
            return result;
        }
        let timeout = self.timeout;
        let stalled = self
            .stalled
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));
        ready!(stalled.as_mut().poll(cx));
        Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
    }
}

impl AsyncRead for StallGuard {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for StallGuard {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.check(cx, result)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        self.check(cx, result)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::{get, post};
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::oneshot;

    fn short_limits(max_connections: usize) -> HttpConnectionLimits {
        HttpConnectionLimits {
            max_connections,
            header_timeout: Duration::from_millis(300),
            body_timeout: Duration::from_millis(300),
            write_stall_timeout: Duration::from_millis(300),
        }
    }

    async fn start(
        limits: HttpConnectionLimits,
    ) -> (SocketAddr, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
        let app =
            Router::new()
                .route(
                    "/peer",
                    get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move {
                        peer.ip().to_string()
                    }),
                )
                .route("/echo", post(|body: Bytes| async move { body }))
                .route(
                    "/slow",
                    get(|| async {
                        tokio::time::sleep(Duration::from_millis(900)).await;
                        "done"
                    }),
                )
                .route("/big", get(|| async { vec![b'x'; 64 * 1024 * 1024] }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = oneshot::channel::<()>();
        let task = tokio::spawn(serve(listener, app, limits, async {
            let _ = rx.await;
        }));
        (addr, tx, task)
    }

    async fn exchange(addr: SocketAddr, request: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut answer))
            .await
            .expect("server must end the connection")
            .unwrap();
        String::from_utf8_lossy(&answer).into_owned()
    }

    const PEER: &str = "GET /peer HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";

    #[tokio::test]
    async fn serves_requests_with_the_peer_address() {
        let (addr, _tx, _task) = start(short_limits(4)).await;
        let answer = exchange(addr, PEER).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        assert!(answer.ends_with("127.0.0.1"), "{answer}");
    }

    #[tokio::test]
    async fn silent_and_partial_connections_free_their_slots() {
        let (addr, _tx, _task) = start(short_limits(2)).await;
        let _silent = TcpStream::connect(addr).await.unwrap();
        let mut partial = TcpStream::connect(addr).await.unwrap();
        partial.write_all(b"GET /peer HT").await.unwrap();
        // Both slots are taken; the request is served once they time out.
        assert!(exchange(addr, PEER).await.starts_with("HTTP/1.1 200"));
    }

    #[tokio::test]
    async fn idle_keep_alive_connections_are_closed() {
        let (addr, _tx, _task) = start(short_limits(1)).await;
        let answer = exchange(addr, "GET /peer HTTP/1.1\r\nHost: x\r\n\r\n").await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    }

    #[tokio::test]
    async fn an_incomplete_request_body_times_out() {
        let (addr, _tx, _task) = start(short_limits(1)).await;
        let request = "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabc";
        let answer = exchange(addr, request).await;
        assert!(answer.starts_with("HTTP/1.1 400"), "{answer}");
    }

    #[tokio::test]
    async fn a_client_that_stops_reading_is_dropped() {
        let (addr, _tx, _task) = start(short_limits(1)).await;
        let mut stuck = TcpStream::connect(addr).await.unwrap();
        stuck
            .write_all(b"GET /big HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        assert!(exchange(addr, PEER).await.starts_with("HTTP/1.1 200"));
    }

    #[tokio::test]
    async fn a_slow_handler_outlives_the_timeouts_and_a_shutdown() {
        let (addr, tx, task) = start(short_limits(1)).await;
        let request =
            tokio::spawn(
                async move { exchange(addr, "GET /slow HTTP/1.1\r\nHost: x\r\n\r\n").await },
            );
        tokio::time::sleep(Duration::from_millis(200)).await;
        tx.send(()).unwrap();
        assert!(request.await.unwrap().ends_with("done"));
        task.await.unwrap();
    }

    #[test]
    fn the_limit_leaves_file_descriptors_for_rtmp() {
        assert_eq!(HttpConnectionLimits::new(0).max_connections, 1);
        let limits = HttpConnectionLimits::new(usize::MAX);
        if let Some(open_files) = open_file_limit() {
            assert_eq!(limits.max_connections, (open_files / 2).max(1));
        }
    }
}
