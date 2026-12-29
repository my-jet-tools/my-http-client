use std::future::Future;
use std::sync::Arc;

use futures::future::{BoxFuture, FutureExt, Shared, TryFutureExt, WeakShared};
use parking_lot::Mutex;

use crate::MyHttpClientError;

type Dial = BoxFuture<'static, Result<(), Arc<MyHttpClientError>>>;

/// The dial which is in progress. All the requests which have no connection wait for the same
/// one, and what becomes of it is the result of them all.
///
/// With a dial for each of them, a new connection would take the place of the one before it, with
/// the request which is sent through it already. And with one dial after another, a request to a
/// host which does not answer would wait for the failures of all the requests before it.
///
/// The dial does not belong to the request which has started it. That one may run out of its time
/// or be dropped, and the rest go on with the very same dial. It is given up when nobody waits for
/// it any more
#[derive(Default)]
pub struct SharedDial {
    in_progress: Mutex<Option<WeakShared<Dial>>>,
}

impl SharedDial {
    /// Waits for the dial which is in progress, or for the one `start` gives when there is none
    pub async fn wait<TDial>(&self, start: impl FnOnce() -> TDial) -> Result<(), MyHttpClientError>
    where
        TDial: Future<Output = Result<(), MyHttpClientError>> + Send + 'static,
    {
        let dial = self.get_or_start(start);

        dial.await.map_err(|err| err.duplicate())
    }

    fn get_or_start<TDial>(&self, start: impl FnOnce() -> TDial) -> Shared<Dial>
    where
        TDial: Future<Output = Result<(), MyHttpClientError>> + Send + 'static,
    {
        let mut in_progress = self.in_progress.lock();

        if let Some(dial) = in_progress.as_ref().and_then(|dial| dial.upgrade()) {
            // One which is over is about the past: whoever comes now needs a new one
            if dial.peek().is_none() {
                return dial;
            }
        }

        let dial = start().map_err(Arc::new).boxed().shared();
        *in_progress = dial.downgrade();

        dial
    }
}
