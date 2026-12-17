use std::convert::Infallible;
use std::pin::pin;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE, HeaderName, HeaderValue};
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::stream::{self, Stream, StreamExt};
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval_at};
use tokio_util::sync::CancellationToken;

/// Default interval between SSE `: keepalive` comments for proxy/GFE idle safety.
pub const DEFAULT_SSE_KEEPALIVE: Duration = Duration::from_secs(15);

/// Wraps an upstream SSE `Event` stream with periodic `: keepalive` heartbeats,
/// graceful shutdown cancellation, and proxy-safe response headers.
pub fn sse_response<S>(
    stream: S,
    shutdown_token: CancellationToken,
    keepalive_interval: Duration,
) -> Response
where
    S: Stream<Item = Result<Event, Infallible>> + Send + 'static,
{
    let out_stream = interleave_keepalive(stream, shutdown_token, keepalive_interval, || {
        Event::default().comment("keepalive")
    });

    let mut response = Sse::new(out_stream).into_response();
    attach_sse_proxy_headers(&mut response);
    response
}

/// Wraps a raw upstream SSE `Bytes` stream without JSON re-marshaling, injecting
/// periodic `: keepalive\n\n` heartbeats, graceful shutdown cancellation, and
/// proxy-safe response headers.
pub fn raw_sse_response<S, E>(
    stream: S,
    shutdown_token: CancellationToken,
    keepalive_interval: Duration,
) -> Response
where
    S: Stream<Item = Result<Bytes, E>> + Send + 'static,
    E: Into<Box<dyn std::error::Error + Send + Sync>> + Send + 'static,
{
    let out_stream = interleave_keepalive(stream, shutdown_token, keepalive_interval, || {
        Bytes::from_static(b": keepalive\n\n")
    });

    let mut response = Response::new(Body::from_stream(out_stream));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
    attach_sse_proxy_headers(&mut response);
    response
}

fn attach_sse_proxy_headers(response: &mut Response) {
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response.headers_mut().insert(
        HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
}

fn interleave_keepalive<S, T, E, F>(
    stream: S,
    shutdown_token: CancellationToken,
    keepalive_interval: Duration,
    make_keepalive: F,
) -> impl Stream<Item = Result<T, E>> + Send + 'static
where
    S: Stream<Item = Result<T, E>> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
    F: Fn() -> T + Send + 'static,
{
    let period = if keepalive_interval.is_zero() {
        DEFAULT_SSE_KEEPALIVE
    } else {
        keepalive_interval
    };

    let (tx, rx) = mpsc::channel::<Result<T, E>>(32);

    tokio::spawn(async move {
        let mut stream = pin!(stream);
        let mut ticker = interval_at(Instant::now() + period, period);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                biased;
                _ = shutdown_token.cancelled() => {
                    break;
                }
                _ = tx.closed() => {
                    break;
                }
                maybe_item = stream.next() => {
                    match maybe_item {
                        Some(item) => {
                            tokio::select! {
                                biased;
                                _ = shutdown_token.cancelled() => break,
                                res = tx.send(item) => {
                                    if res.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        None => break,
                    }
                }
                _ = ticker.tick() => {
                    match tx.try_send(Ok(make_keepalive())) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {}
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                    }
                }
            }
        }
    });

    stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    })
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt;

    use super::*;

    #[tokio::test]
    async fn sse_sets_proxy_headers_and_forwards_events() {
        let token = CancellationToken::new();
        let upstream = stream::iter([Ok(Event::default().data("hello"))]);

        let response = sse_response(upstream, token, DEFAULT_SSE_KEEPALIVE);
        assert_eq!(response.headers().get(CACHE_CONTROL).unwrap(), "no-cache");
        assert_eq!(response.headers().get("x-accel-buffering").unwrap(), "no");

        let body = response.into_body().collect().await.unwrap().to_bytes();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(text.contains("data: hello"));
    }

    #[tokio::test(start_paused = true)]
    async fn sse_emits_keepalive_and_stops_on_shutdown() {
        let token = CancellationToken::new();
        let upstream = stream::pending::<Result<Event, Infallible>>();

        let response = sse_response(upstream, token.clone(), DEFAULT_SSE_KEEPALIVE);
        let mut body = response.into_body();

        let frame = body.frame().await.unwrap().unwrap();
        let data = frame.into_data().unwrap();
        assert_eq!(data.as_ref(), b": keepalive\n\n");

        token.cancel();
        assert!(body.frame().await.is_none());
    }

    #[tokio::test]
    async fn raw_sse_sets_proxy_headers_and_forwards_bytes() {
        let token = CancellationToken::new();
        let upstream = stream::iter([Ok::<Bytes, Infallible>(Bytes::from_static(
            b"data: {\"ok\":true}\n\n",
        ))]);

        let response = raw_sse_response(upstream, token, DEFAULT_SSE_KEEPALIVE);
        assert_eq!(
            response.headers().get(CONTENT_TYPE).unwrap(),
            "text/event-stream"
        );
        assert_eq!(response.headers().get(CACHE_CONTROL).unwrap(), "no-cache");
        assert_eq!(response.headers().get("x-accel-buffering").unwrap(), "no");

        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body.as_ref(), b"data: {\"ok\":true}\n\n");
    }

    #[tokio::test(start_paused = true)]
    async fn raw_sse_emits_keepalive_and_stops_on_shutdown() {
        let token = CancellationToken::new();
        let upstream = stream::pending::<Result<Bytes, Infallible>>();

        let response = raw_sse_response(upstream, token.clone(), DEFAULT_SSE_KEEPALIVE);
        let mut body = response.into_body();

        let frame = body.frame().await.unwrap().unwrap();
        let data = frame.into_data().unwrap();
        assert_eq!(data.as_ref(), b": keepalive\n\n");

        token.cancel();
        assert!(body.frame().await.is_none());
    }
}
