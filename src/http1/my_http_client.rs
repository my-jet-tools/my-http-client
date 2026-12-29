use std::sync::{atomic::AtomicU64, Arc};

use http_body_util::BodyExt;
use tokio::time::Instant;

use crate::{MyHttpClientConnector, MyHttpClientError};

use super::{HttpAwaiterTask, HttpTask, MyHttpClientDisconnection, MyHttpRequest, MyHttpResponse};

use super::shared_dial::SharedDial;
use super::MyHttpClientInner;

/// How many times a request which has not been sent yet may find its connection gone. A server
/// which hangs up on every connection must not keep the client dialing for ever
pub const MAX_RECONNECTS: usize = 4;

lazy_static::lazy_static! {
    pub static ref CONNECTION_ID: Arc<AtomicU64> = {
        Arc::new(AtomicU64::new(0))
    };
}

pub struct MyHttpClient<
    TStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Sync + 'static,
    TConnector: MyHttpClientConnector<TStream> + Send + Sync + 'static,
> {
    inner: Arc<MyHttpClientInner<TStream>>,
    // Behind an Arc for the shared dial: it borrows nothing from the client
    connector: Arc<TConnector>,
    send_to_socket_timeout: std::time::Duration,
    connect_timeout: std::time::Duration,
    read_from_stream_timeout: std::time::Duration,
    // tokio::sync::Mutex by design: held for the whole streamed request, which is an
    // await point per chunk, so parking_lot does not fit
    streaming_lock: tokio::sync::Mutex<()>,
    shared_dial: SharedDial,
}

impl<
        TStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Sync + 'static,
        TConnector: MyHttpClientConnector<TStream> + Send + Sync + 'static,
    > MyHttpClient<TStream, TConnector>
{
    pub fn new(connector: TConnector) -> Self {
        let inner = Arc::new(MyHttpClientInner::new(
            connector.get_remote_endpoint().get_host_port().to_string(),
            None,
        ));

        Self {
            inner,
            connector: Arc::new(connector),
            send_to_socket_timeout: std::time::Duration::from_secs(30),
            connect_timeout: std::time::Duration::from_secs(5),
            read_from_stream_timeout: std::time::Duration::from_secs(120),
            streaming_lock: tokio::sync::Mutex::new(()),
            shared_dial: SharedDial::default(),
        }
    }

    pub fn new_with_metrics(
        connector: TConnector,
        metrics: Arc<dyn super::MyHttpClientMetrics + Send + Sync + 'static>,
    ) -> Self {
        let inner = Arc::new(MyHttpClientInner::new(
            connector.get_remote_endpoint().get_host_port().to_string(),
            Some(metrics),
        ));

        Self {
            inner,
            connector: Arc::new(connector),
            send_to_socket_timeout: std::time::Duration::from_secs(30),
            connect_timeout: std::time::Duration::from_secs(5),
            read_from_stream_timeout: std::time::Duration::from_secs(120),
            streaming_lock: tokio::sync::Mutex::new(()),
            shared_dial: SharedDial::default(),
        }
    }

    pub fn set_connect_timeout(&mut self, connect_timeout: std::time::Duration) {
        self.connect_timeout = connect_timeout;
    }

    /// Per-read inactivity timeout used by the read loop. For long-lived
    /// streaming bodies with no keepalive (e.g. MCP SSE) set this large so an
    /// idle-but-healthy stream is not torn down. Must be set before `connect()`.
    pub fn set_read_from_stream_timeout(&mut self, read_from_stream_timeout: std::time::Duration) {
        self.read_from_stream_timeout = read_from_stream_timeout;
    }

    pub async fn connect(&self) -> Result<(), MyHttpClientError> {
        self.start_dial().await
    }

    /// A dial which borrows nothing from the client, so that it can be shared - see
    /// [`SharedDial`]
    fn start_dial(
        &self,
    ) -> impl std::future::Future<Output = Result<(), MyHttpClientError>> + Send + 'static {
        Self::dial(
            self.inner.clone(),
            self.connector.clone(),
            self.connect_timeout,
            self.send_to_socket_timeout,
            self.read_from_stream_timeout,
        )
    }

    async fn dial(
        inner: Arc<MyHttpClientInner<TStream>>,
        connector: Arc<TConnector>,
        connect_timeout: std::time::Duration,
        send_to_socket_timeout: std::time::Duration,
        read_from_stream_timeout: std::time::Duration,
    ) -> Result<(), MyHttpClientError> {
        let connect_feature = connector.connect();

        let Ok(connect_result) = tokio::time::timeout(connect_timeout, connect_feature).await
        else {
            return Err(MyHttpClientError::CanNotConnectToRemoteHost(format!(
                "Can not connect to remote endpoint: '{}' Timeout: {:?}",
                connector.get_remote_endpoint().get_host_port().as_str(),
                connect_timeout
            )));
        };

        let receiver = {
            let mut state = inner.state.lock().await;
            if state.1.is_none() {
                let (sender, receiver) = tokio::sync::mpsc::channel(1024);
                state.1 = Some(sender);
                Some(receiver)
            } else {
                None
            }
        };

        if let Some(receiver) = receiver {
            let inner_cloned = inner.clone();
            tokio::spawn(async move {
                if let Some(metrics) = &inner_cloned.metrics {
                    metrics.write_thread_start(&inner_cloned.name);
                }

                let _ = tokio::spawn(super::write_loop::write_loop(
                    inner_cloned.clone(),
                    receiver,
                ))
                .await;

                if let Some(metrics) = &inner_cloned.metrics {
                    metrics.write_thread_stop(&inner_cloned.name);
                }
            });
        }

        let stream = connect_result?;
        let current_connection_id = CONNECTION_ID.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

        let (reader, writer) = tokio::io::split(stream);

        let progress = inner
            .new_connection(current_connection_id, writer, send_to_socket_timeout)
            .await?;

        let debug = connector.is_debug();

        tokio::spawn(async move {
            let inner_cloned = inner.clone();

            if let Some(metrics) = &inner_cloned.metrics {
                metrics.read_thread_start(&inner.name);
            }
            let err = tokio::spawn(async move {
                let resp = super::read_loop::read_loop(
                    reader,
                    current_connection_id,
                    inner_cloned.clone(),
                    progress,
                    read_from_stream_timeout,
                )
                .await;

                if let Err(err) = &resp {
                    if let Some(invalid_payload_reason) = err.as_invalid_payload() {
                        let task = inner_cloned.pop_request(current_connection_id, false);

                        if let Some(mut task) = task {
                            // The caller may be gone: a request which timed out stays
                            // in the queue. Failing to tell them must not keep the
                            // connection from being dropped below
                            let _ = task.try_set_error(MyHttpClientError::CanNotExecuteRequest(
                                invalid_payload_reason.to_string(),
                            ));
                        }
                    }

                    inner_cloned.disconnect(current_connection_id).await;
                }

                resp
            })
            .await;

            match err {
                Ok(ok) => {
                    if let Err(err) = ok {
                        if debug {
                            println!("Read loop exited with error: {:?}", err);
                        }
                    }

                    // Read loop exited cleanly. This happens when the awaiter was abandoned
                    // (caller timeout) — the write half is still Connected, so without this
                    // the connection becomes a zombie: future sends are written to a socket
                    // nobody reads. read_loop_stopped transitions to Disconnected (a
                    // retryable error), so the next send reconnects instead. It no-ops on a
                    // WS upgrade or a stale connection_id.
                    inner.read_loop_stopped(current_connection_id).await;
                }
                Err(err) => {
                    if let Some(mut task) = inner.pop_request(current_connection_id, false) {
                        // The caller may be gone - see the same call above
                        let _ = task.try_set_error(MyHttpClientError::CanNotExecuteRequest(
                            "Request is panicked".to_string(),
                        ));
                    }
                    inner.disconnect(current_connection_id).await;
                    if debug {
                        println!("Read loop exited with error: {:?}", err);
                    }
                }
            }

            if let Some(metrics) = &inner.metrics {
                metrics.read_thread_stop(&inner.name);
            }
        });

        Ok(())
    }

    /// Dials a connection in place of the one which is gone. All the requests of that connection
    /// come here at the same time, and they share the dial with its result - see [`SharedDial`]
    async fn reconnect(&self) -> Result<(), MyHttpClientError> {
        self.shared_dial
            .wait(|| {
                let inner = self.inner.clone();
                let dial = self.start_dial();

                async move {
                    // The dial which was over right before this one may have got a connection
                    if inner.is_connected().await {
                        return Ok(());
                    }

                    dial.await
                }
            })
            .await
    }

    /// Sends the request through the connection there is, or through a new one.
    ///
    /// A connection which is gone is found out in two ways. The request has not been written to
    /// it - then it goes through a new one, whatever it is. Or the request is written and no
    /// response comes - then nobody knows what the server has done of it, and it is sent once
    /// more only if both hold:
    ///
    /// * its method is idempotent: a `POST` is an error for its caller, not a second order;
    /// * the connection has brought a response before: the server closes an idle connection when
    ///   it wants to, right when a request is on its way as well. A server which hangs up on a
    ///   connection of its first request does it because of the request, and would do it again
    async fn send_payload(
        &self,
        request: &MyHttpRequest,
        request_timeout: std::time::Duration,
    ) -> Result<(HttpTask<TStream>, u64, Option<Instant>), MyHttpClientError> {
        // Starts when the request is given to a connection first. The second attempt, the dial
        // before it and the body of the response are all within the same time
        let mut started = None;
        let mut reconnects = 0;
        let mut is_repeated = false;

        loop {
            match self.inner.send(request).await {
                Ok(sent) => {
                    let deadline =
                        *started.get_or_insert_with(|| Instant::now().checked_add(request_timeout));

                    let Some(result) = until(deadline, sent.awaiter.get_result()).await else {
                        return Err(MyHttpClientError::RequestTimeout(request_timeout));
                    };

                    match result {
                        Ok(response) => return Ok((response, sent.connection_id, deadline)),
                        Err(err) if !err.is_retryable() => return Err(err),
                        Err(_) => {
                            if sent.progress.is_written(sent.request_no) {
                                if is_repeated
                                    || !request.get_method().is_idempotent()
                                    || !sent.progress.has_answered()
                                {
                                    return Err(MyHttpClientError::CanNotExecuteRequest(
                                        "The connection is closed before the response has come"
                                            .to_string(),
                                    ));
                                }

                                is_repeated = true;
                            }
                        }
                    }
                }
                Err(err) if !err.is_retryable() => return Err(err),
                Err(_) => {}
            }

            if reconnects >= MAX_RECONNECTS {
                return Err(MyHttpClientError::Disconnected);
            }

            reconnects += 1;

            match until(started.flatten(), self.reconnect()).await {
                Some(result) => result?,
                None => return Err(MyHttpClientError::RequestTimeout(request_timeout)),
            }
        }
    }

    /// Sends a request whose body is produced as a stream - a [`crate::RequestBodyStream`]
    /// fed by a channel, a proxied `hyper::body::Incoming`, anything implementing
    /// `hyper::body::Body`. The head has to be built by [`MyHttpRequest::new_streamed`],
    /// which leaves the framing of the payload to this call.
    ///
    /// `content_size` is that framing:
    ///
    /// * `Some(size)` - the size is known upfront. The request goes out with
    ///   `Content-Length: size` and the pieces of the payload are written as they are.
    ///   The producer has to deliver exactly that many bytes: fewer leaves the upstream
    ///   waiting for the rest, more would be read as the beginning of the next request,
    ///   so both are refused and the connection is dropped.
    /// * `None` - the size is not known. The request goes out with
    ///   `Transfer-Encoding: chunked` and every piece is framed as a chunk.
    ///
    /// The connection writes nothing but this body until it is over, so the requests
    /// issued meanwhile wait for their turn - that is how HTTP/1.1 works, a request can
    /// not be squeezed into the middle of another one's body. A slow producer holds the
    /// whole connection, so a long upload deserves a connection of its own.
    ///
    /// Unlike [`Self::do_request`] this call is a single shot: the payload is consumed
    /// while it is being sent and there is nothing left to replay, so the request is
    /// never retried once its head has reached the wire. `request_timeout` covers the
    /// whole call - the upload included.
    ///
    /// The server may answer before the end of the payload and close the connection. The
    /// answer is the result then, and the rest of the payload is not sent.
    pub async fn do_streamed_request<TBody>(
        &self,
        req: &MyHttpRequest,
        body: TBody,
        content_size: Option<usize>,
        request_timeout: std::time::Duration,
    ) -> Result<MyHttpResponse<TStream>, MyHttpClientError>
    where
        TBody: hyper::body::Body<Data = bytes::Bytes> + Send + Sync + 'static,
        TBody::Error: std::fmt::Display,
    {
        // The framing header is written by the client out of `content_size`; a head which
        // carries one already would end up with two, and a request with both a
        // content-length and a transfer-encoding is not a valid HTTP message
        if super::headers_contains(&req.headers, super::CONTENT_LENGTH_HEADER_NAME)
            || super::headers_contains(&req.headers, super::TRANSFER_ENCODING_HEADER_NAME)
        {
            return Err(MyHttpClientError::CanNotExecuteRequest(
                "A streamed request must be built by MyHttpRequest::new_streamed and must carry neither a content-length nor a transfer-encoding header"
                    .to_string(),
            ));
        }

        // Serializes the streamed requests of this client: the body owns the wire from
        // the head to the last byte of the payload, a second one would cut into it
        let _streaming_lock = self.streaming_lock.lock().await;

        // Nothing is consumed until the head reaches the wire - neither the head, which
        // is borrowed, nor the body, which is not polled yet - so reconnecting and
        // starting over is safe here and only here
        let mut reconnects = 0;
        let (awaiter, connection_id) = loop {
            match self.inner.start_streamed_request(req, content_size).await {
                Ok(result) => break result,
                Err(err) => {
                    if !err.is_retryable() || reconnects >= MAX_RECONNECTS {
                        return Err(err);
                    }

                    reconnects += 1;
                    self.reconnect().await?;
                }
            }
        };

        let deadline = Instant::now().checked_add(request_timeout);

        let result = tokio::time::timeout(
            request_timeout,
            self.stream_body(body, connection_id, content_size, awaiter),
        )
        .await;

        let task = match result {
            Ok(result) => result?,
            Err(_) => {
                // The body is written only half way through: the upstream is still
                // waiting for the rest of the chunks and the connection is unusable
                self.inner.abort_streamed_request(connection_id).await;
                return Err(MyHttpClientError::RequestTimeout(request_timeout));
            }
        };

        self.get_response(task, connection_id, deadline, request_timeout)
            .await
    }

    async fn stream_body<TBody>(
        &self,
        body: TBody,
        connection_id: u64,
        content_size: Option<usize>,
        awaiter: HttpAwaiterTask<TStream>,
    ) -> Result<HttpTask<TStream>, MyHttpClientError>
    where
        TBody: hyper::body::Body<Data = bytes::Bytes> + Send + Sync + 'static,
        TBody::Error: std::fmt::Display,
    {
        let mut body = std::pin::pin!(body);
        let mut published = 0;

        loop {
            let frame = body.as_mut().frame().await;

            let frame = match frame {
                Some(Ok(frame)) => frame,
                Some(Err(err)) => {
                    // The producing side gave up half way through the payload
                    self.inner.abort_streamed_request(connection_id).await;
                    return Err(MyHttpClientError::CanNotExecuteRequest(format!(
                        "Can not read the body of the request: {}",
                        err
                    )));
                }
                None => break,
            };

            // Trailers are dropped: they would need a `trailer` header announced upfront
            let Ok(chunk) = frame.into_data() else {
                continue;
            };

            // With a content-length the announced amount of bytes is what the upstream
            // reads as the body; the bytes past it would be read as the next request
            if let Some(content_size) = content_size {
                if published + chunk.len() > content_size {
                    self.inner.abort_streamed_request(connection_id).await;
                    return Err(MyHttpClientError::CanNotExecuteRequest(format!(
                        "The body is bigger than the announced content-length {}",
                        content_size
                    )));
                }
            }

            if let Err(err) = self
                .inner
                .publish_chunk(connection_id, &chunk, content_size)
                .await
            {
                return early_response_or(awaiter, err).await;
            }

            published += chunk.len();
        }

        if let Some(content_size) = content_size {
            if published != content_size {
                // The upstream is still waiting for the rest of the body
                self.inner.abort_streamed_request(connection_id).await;
                return Err(MyHttpClientError::CanNotExecuteRequest(format!(
                    "The body is {} bytes while the announced content-length is {}",
                    published, content_size
                )));
            }
        }

        if let Err(err) = self
            .inner
            .finish_streamed_request(connection_id, content_size)
            .await
        {
            return early_response_or(awaiter, err).await;
        }

        awaiter.get_result().await
    }

    /// `deadline` is when the request runs out of the `request_timeout` it was sent
    /// with: the body of the response is not read yet, and reading it into memory as a
    /// whole is a part of the same request
    async fn get_response(
        &self,
        task: HttpTask<TStream>,
        connection_id: u64,
        deadline: Option<Instant>,
        request_timeout: std::time::Duration,
    ) -> Result<MyHttpResponse<TStream>, MyHttpClientError> {
        match task {
            HttpTask::Response(mut response) => {
                response
                    .body_mut()
                    .set_request_deadline(deadline, request_timeout);

                Ok(MyHttpResponse::Response(response))
            }
            HttpTask::WebsocketUpgrade {
                response,
                read_part,
                leftover,
            } => {
                let write_part = self.inner.upgrade_to_websocket(connection_id).await?;

                let stream = TConnector::reunite(read_part, write_part);
                Ok(MyHttpResponse::WebSocketUpgrade {
                    stream,
                    response,
                    leftover,
                    disconnection: Arc::new(MyHttpClientDisconnection::new(
                        self.inner.clone(),
                        connection_id,
                    )),
                })
            }
        }
    }

    /// Sends a request and gives its response. What happens when the connection is lost on the
    /// way is the same for every caller: a request nobody has seen yet goes through a new
    /// connection, and one which was written and got no response is sent once more only when it
    /// is safe - an idempotent method, on a connection which has brought a response before.
    /// Otherwise it is `CanNotExecuteRequest`, and the caller decides
    pub async fn do_request(
        &self,
        req: &MyHttpRequest,
        request_timeout: std::time::Duration,
    ) -> Result<MyHttpResponse<TStream>, MyHttpClientError> {
        let response = self.send_payload(req, request_timeout).await;

        let (task, connection_id, deadline) = match response {
            Ok(task) => task,
            Err(err) => {
                return Err(err);
            }
        };

        self.get_response(task, connection_id, deadline, request_timeout)
            .await
    }
}

/// What a streamed request ends with when its body can not be written any more: `err` is why.
///
/// The server may have answered without waiting for the whole of the body - it is too big, say -
/// and closed the connection. The caller needs that answer then, and not the news that the
/// connection is gone
async fn early_response_or<TStream: tokio::io::AsyncRead + Send + Sync + 'static>(
    awaiter: HttpAwaiterTask<TStream>,
    err: MyHttpClientError,
) -> Result<HttpTask<TStream>, MyHttpClientError> {
    // The connection serves somebody else's web socket, and nobody is going to answer
    if err.is_web_socket_upgraded() {
        return Err(err);
    }

    // The connection is gone, so there is a result by now: a response, or the loss of it
    awaiter.get_result().await.map_err(|_| err)
}

/// The result of the future, or `None` when the deadline comes first. No deadline is one which is
/// too far for the clock
async fn until<TResult>(
    deadline: Option<Instant>,
    future: impl std::future::Future<Output = TResult>,
) -> Option<TResult> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, future).await.ok(),
        None => Some(future.await),
    }
}

impl<
        TStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Sync + 'static,
        TConnector: MyHttpClientConnector<TStream> + Send + Sync + 'static,
    > Drop for MyHttpClient<TStream, TConnector>
{
    fn drop(&mut self) {
        // Drop may run outside a tokio runtime (e.g. during shutdown); tokio::spawn
        // would panic there, and a panic while unwinding aborts the process
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let inner = self.inner.clone();
            handle.spawn(async move {
                inner.dispose().await;
            });
        }
    }
}

impl<
        TStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + Sync + 'static,
        TConnector: MyHttpClientConnector<TStream> + Send + Sync + 'static,
    > From<TConnector> for MyHttpClient<TStream, TConnector>
{
    fn from(value: TConnector) -> Self {
        Self::new(value)
    }
}
