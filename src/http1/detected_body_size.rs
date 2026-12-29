/// What a header of a response says of where its body ends
pub enum DetectedBodySize {
    Unknown,
    Known(usize),
    Chunked,
    /// A `Transfer-Encoding` other than `chunked`: this client does not take it off, so it can not
    /// tell where the body ends
    OtherEncoding,
    #[cfg(feature = "with-websocket")]
    WebSocketUpgrade,
}

impl DetectedBodySize {
    pub fn is_unknown(&self) -> bool {
        matches!(self, DetectedBodySize::Unknown)
    }
}
