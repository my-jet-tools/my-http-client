use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// How far the requests of one connection got. The callers which wait for their responses share
/// it: once the connection is lost, it tells what may be done about their requests.
#[derive(Default)]
pub struct ConnectionProgress {
    /// How many requests were given to the connection
    queued: AtomicU64,
    /// How many of them - the first ones, the order is kept - were given to the socket
    written: AtomicU64,
    /// The connection has brought a response
    answered: AtomicBool,
    /// The connection ends behind the response it has brought
    closing: AtomicBool,
}

impl ConnectionProgress {
    /// The number of the request which is given to the connection now
    pub fn queue_request(&self) -> u64 {
        self.queued.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Everything which is queued so far goes to the socket
    pub fn write_queued(&self) {
        self.written
            .store(self.queued.load(Ordering::Relaxed), Ordering::Release);
    }

    pub fn set_answered(&self) {
        self.answered.store(true, Ordering::Release);
    }

    /// Whether the server may have seen anything of the request
    pub fn is_written(&self, request_no: u64) -> bool {
        self.written.load(Ordering::Acquire) >= request_no
    }

    pub fn has_answered(&self) -> bool {
        self.answered.load(Ordering::Acquire)
    }

    /// The response which is handed over now is the last one of the connection: whatever is
    /// written into it from now on is lost
    pub fn set_closing(&self) {
        self.closing.store(true, Ordering::Release);
    }

    pub fn is_closing(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }
}
