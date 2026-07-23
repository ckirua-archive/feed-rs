//! Re-export shared bounded HTTP helpers with venue env defaults.
pub use feed_clickhouse::{
    preview_error_body, read_bounded_bytes, read_bounded_text, BoundedBodyError,
    DEFAULT_HTTP_ERROR_BODY_PREVIEW_BYTES, DEFAULT_HTTP_MAX_RESPONSE_BYTES,
};

pub fn http_max_response_bytes() -> usize {
    feed_clickhouse::http_max_response_bytes_from_env("DERIBIT_HTTP_MAX_RESPONSE_BYTES")
}
