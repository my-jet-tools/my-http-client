use std::sync::Arc;

use tokio::io::WriteHalf;

use super::ConnectionProgress;

pub struct MyHttpClientConnectionContext<
    TStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Sync + 'static,
> {
    pub write_stream: Option<WriteHalf<TStream>>,
    pub queue_to_deliver: Option<Vec<u8>>,
    pub send_to_socket_timeout: std::time::Duration,
    /// A streamed request owns the wire from its head to the terminating chunk: while it
    /// is `true` nothing else may be written, or the bytes of another request would cut
    /// into the middle of the body. The requests queued meanwhile stay in
    /// `queue_to_deliver` and go out as soon as the body is over
    pub streaming_request: bool,
    pub progress: Arc<ConnectionProgress>,
}

impl<TStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Sync + 'static>
    MyHttpClientConnectionContext<TStream>
{
    /// Whether one more request may be given to the connection. Not when it ends behind the
    /// response it has brought: the request would be lost in it.
    ///
    /// While a streamed body is being written it may be given all the same. It waits for the
    /// wire then, and a new connection in place of this one would cut that body off. It is
    /// turned away as soon as the body is over
    pub fn takes_requests(&self) -> bool {
        self.streaming_request || !self.progress.is_closing()
    }
}

pub struct WebSocketContextModel {
    pub name: Arc<String>,
}

impl WebSocketContextModel {
    pub fn new(name: Arc<String>) -> Self {
        Self { name }
    }
}
