use std::sync::Arc;

use super::{ConnectionProgress, HttpAwaiterTask};

/// A request which is given to a connection
pub struct SentRequest<TStream: tokio::io::AsyncRead + Send + Sync + 'static> {
    pub awaiter: HttpAwaiterTask<TStream>,
    pub connection_id: u64,
    pub progress: Arc<ConnectionProgress>,
    /// Which one of the requests of the connection it is
    pub request_no: u64,
}
