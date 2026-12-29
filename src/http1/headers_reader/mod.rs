use tokio::io::ReadHalf;

use super::*;

mod parse_http_response_first_line;
pub use parse_http_response_first_line::*;
mod parse_http_header;
pub use parse_http_header::*;

pub async fn read_headers<TStream: tokio::io::AsyncRead>(
    read_stream: &mut ReadHalf<TStream>,
    tcp_buffer: &mut TcpBuffer,
    read_timeout: Duration,
    print_input_http_stream: bool,
    request_method: Option<http::Method>,
) -> Result<ResponseHead, HttpParseError> {
    let (status_code, version) = super::read_with_timeout::read_until_crlf(
        read_stream,
        tcp_buffer,
        read_timeout,
        parse_http_response_first_line,
        print_input_http_stream,
    )
    .await?;

    let mut builder = http::response::Builder::new()
        .status(status_code)
        .version(version);

    let mut detected_body_size = DetectedBodySize::Unknown;
    let mut body_end_is_ambiguous = false;
    #[cfg(feature = "with-websocket")]
    let mut is_upgraded_to_websocket = false;
    let mut headers_count: usize = 0;

    loop {
        let result = match tcp_buffer.read_until_crlf() {
            Some(line) => {
                if line.is_empty() {
                    break;
                }
                headers_count += 1;
                if headers_count > super::MAX_RESPONSE_HEADERS_COUNT {
                    return Err(HttpParseError::invalid_payload(format!(
                        "Response has more than {} headers",
                        super::MAX_RESPONSE_HEADERS_COUNT
                    )));
                }
                parse_http_header(builder, line)?
            }
            None => {
                super::read_with_timeout::read_to_buffer(
                    read_stream,
                    tcp_buffer,
                    read_timeout,
                    print_input_http_stream,
                )
                .await?;
                continue;
            }
        };

        builder = result.0;

        match result.1 {
            DetectedBodySize::Unknown => {}
            #[cfg(feature = "with-websocket")]
            DetectedBodySize::WebSocketUpgrade => is_upgraded_to_websocket = true,
            body_size => {
                body_end_is_ambiguous |= !agree(&detected_body_size, &body_size);
                detected_body_size = body_size;
            }
        }
    }

    // A 101 comes before the body-length precedence: it is a 1xx status, but unlike a
    // real interim response it switches the protocol away from HTTP, so it must never be
    // skipped as a bodyless message. And nothing but a 101 switches it: a refused upgrade
    // carries `Upgrade: websocket` as well (426, RFC 9110 §15.5.22), and what the caller
    // sends after an ordinary answer must not go to the upstream as a websocket.
    if status_code == http::StatusCode::SWITCHING_PROTOCOLS {
        #[cfg(feature = "with-websocket")]
        if is_upgraded_to_websocket {
            return Ok(ResponseHead::WebSocketUpgrade(
                WebSocketUpgradeBuilder::new(builder),
            ));
        }

        // Not handed over as a websocket: an upgrade to another protocol
        // (`Upgrade: h2c`), or any 101 when the crate is built without the
        // `with-websocket` feature. Read past as an interim response it would
        // hang the read loop until the read timeout waiting for a >= 200 answer
        // that the switched connection will never send.
        return Ok(ResponseHead::SwitchedProtocols { builder });
    }

    let server_closes = server_closes_after(version, builder.headers_ref());

    // RFC 9112 §6.3 body-length precedence.
    let body_expected = response_has_body(request_method.as_ref(), status_code);

    match detected_body_size {
        // A non-101 1xx is an interim response, not the final one. It must
        // be skipped without completing the request (RFC 9110 §15.2); the read
        // loop keeps reading for the real >= 200 response. Checked before the
        // bodyless arm below so a 1xx is *skipped* rather than *delivered empty*.
        _ if status_code.is_informational() => Ok(ResponseHead::Interim),
        // HEAD / 204 / 304 / a 2xx to CONNECT never carry a body, regardless of
        // any Content-Length or Transfer-Encoding header.
        _ if !body_expected => Ok(ResponseHead::LengthBased {
            builder,
            body_size: 0,
            server_closes,
        }),
        // Whichever of the two ends is taken, the server may have meant the other one: what is left
        // of the body would be read as the next response, the one to somebody else's request
        _ if body_end_is_ambiguous => Err(HttpParseError::invalid_payload(
            "Content-Length and Transfer-Encoding do not tell where the body of the response ends",
        )),
        DetectedBodySize::Chunked => Ok(ResponseHead::Chunked {
            builder,
            server_closes,
        }),
        DetectedBodySize::Known(body_size) => Ok(ResponseHead::LengthBased {
            builder,
            body_size,
            server_closes,
        }),
        // No length signal on a response that is allowed to have a body: the
        // body is delimited by connection close (read until EOF).
        _ => Ok(ResponseHead::UntilClose { builder }),
    }
}

/// Whether two headers of one response say the same of where its body ends. A length may be told
/// twice, `chunked` may not (RFC 9112 §7.1)
fn agree(told_before: &DetectedBodySize, told_now: &DetectedBodySize) -> bool {
    match (told_before, told_now) {
        (_, DetectedBodySize::OtherEncoding) => false,
        (DetectedBodySize::Unknown, _) => true,
        (DetectedBodySize::Known(before), DetectedBodySize::Known(now)) => before == now,
        _ => false,
    }
}

/// Determines whether a response is allowed to carry a message body, per the
/// RFC 9112 §6.3 precedence rules that depend on the request method and the
/// response status code.
fn response_has_body(request_method: Option<&http::Method>, status: http::StatusCode) -> bool {
    // 1xx (informational), 204 (No Content) and 304 (Not Modified) never carry
    // a body, whatever headers say.
    if status.is_informational()
        || status == http::StatusCode::NO_CONTENT
        || status == http::StatusCode::NOT_MODIFIED
    {
        return false;
    }

    if let Some(method) = request_method {
        // A response to HEAD is identical to the GET response but with no body.
        if *method == http::Method::HEAD {
            return false;
        }

        // A 2xx response to CONNECT establishes a tunnel; no body follows.
        if *method == http::Method::CONNECT && status.is_success() {
            return false;
        }
    }

    true
}

/// Whether the server closes the connection behind the response (RFC 9112 §9.3): it says so in
/// `Connection`, or it speaks HTTP/1.0 and does not say that it keeps it.
fn server_closes_after(version: http::Version, headers: Option<&http::HeaderMap>) -> bool {
    let says = |option: &str| {
        headers.is_some_and(|headers| {
            headers
                .get_all(http::header::CONNECTION)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .flat_map(|value| value.split(','))
                .any(|itm| itm.trim().eq_ignore_ascii_case(option))
        })
    };

    says("close") || (version == http::Version::HTTP_10 && !says("keep-alive"))
}
