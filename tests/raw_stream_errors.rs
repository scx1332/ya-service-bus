//! An error of a raw stream handler reaches the caller as the last item of
//! the reply stream. Without it, a stream that broke looks like one that
//! finished.

use futures::prelude::*;
use futures::stream::{self, LocalBoxStream};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use ya_service_bus::{typed as bus, untyped, Error, Handle, ResponseChunk, RpcStreamMessage};

type Reply = Result<ResponseChunk, Error>;

fn part(text: &str) -> Reply {
    Ok(ResponseChunk::Part(text.as_bytes().to_vec()))
}

fn full(text: &str) -> Reply {
    Ok(ResponseChunk::Full(text.as_bytes().to_vec()))
}

fn failure() -> Reply {
    Err(Error::GsbFailure("transport broke".into()))
}

/// Binds a raw handler at `addr` whose streams are `replies`, the items
/// `delay` apart.
fn bind(addr: &str, replies: fn() -> Vec<Reply>, delay: Duration) -> Handle {
    untyped::subscribe(
        addr,
        |_: &str, _: &str, _: &[u8]| {
            future::err::<Vec<u8>, _>(Error::GsbBadRequest("streams only".into()))
        },
        move |_: &str, _: &str, _: &[u8]| -> LocalBoxStream<'static, Reply> {
            stream::iter(replies())
                .then(move |reply| async move {
                    tokio::time::sleep(delay).await;
                    reply
                })
                .boxed_local()
        },
    )
}

async fn call(addr: &str) -> Vec<Reply> {
    untyped::call_stream(&format!("{addr}/call"), "caller", &[])
        .collect()
        .await
}

fn texts(replies: &[Reply]) -> Vec<String> {
    replies
        .iter()
        .map(|reply| match reply {
            Ok(ResponseChunk::Part(b)) => format!("part {}", String::from_utf8_lossy(b)),
            Ok(ResponseChunk::Full(b)) => format!("full {}", String::from_utf8_lossy(b)),
            Err(e) => format!("error {e}"),
        })
        .collect()
}

#[actix_rt::test]
async fn finished_stream_is_unchanged() {
    let _bound = bind(
        "/local/raw-stream/ok",
        || vec![part("one"), full("two")],
        Duration::ZERO,
    );
    let replies = call("/local/raw-stream/ok").await;
    assert_eq!(texts(&replies), ["part one", "full two"]);
}

#[actix_rt::test]
async fn immediate_error_reaches_the_caller() {
    let _bound = bind("/local/raw-stream/now", || vec![failure()], Duration::ZERO);
    let replies = call("/local/raw-stream/now").await;
    assert_eq!(replies.len(), 1, "{:?}", texts(&replies));
    assert!(
        matches!(&replies[0], Err(Error::GsbFailure(m)) if m == "transport broke"),
        "{:?}",
        texts(&replies)
    );
}

#[actix_rt::test]
async fn error_after_an_event_reaches_the_caller() {
    let _bound = bind(
        "/local/raw-stream/late",
        || vec![part("one"), failure()],
        Duration::from_millis(50),
    );
    let replies = call("/local/raw-stream/late").await;
    assert_eq!(replies.len(), 2, "{:?}", texts(&replies));
    assert_eq!(texts(&replies[..1]), ["part one"]);
    assert!(
        matches!(&replies[1], Err(Error::GsbFailure(_))),
        "{:?}",
        texts(&replies)
    );
}

#[actix_rt::test]
async fn nothing_follows_the_error() {
    let _bound = bind(
        "/local/raw-stream/after",
        || vec![failure(), part("late"), full("later")],
        Duration::ZERO,
    );
    let replies = call("/local/raw-stream/after").await;
    assert_eq!(replies.len(), 1, "{:?}", texts(&replies));
    assert!(replies[0].is_err());
}

#[derive(Serialize, Deserialize)]
struct Events {}

impl RpcStreamMessage for Events {
    const ID: &'static str = "Events";
    type Item = String;
    type Error = ();
}

/// The same through a typed call, which is how a service reads the stream
/// of a remote node from its net.
#[actix_rt::test]
async fn typed_caller_sees_the_error() {
    fn replies() -> Vec<Reply> {
        let event = ya_service_bus::serialization::to_vec(&Ok::<String, ()>("one".into())).unwrap();
        vec![Ok(ResponseChunk::Part(event)), failure()]
    }
    let _bound = bind("/local/raw-stream/typed", replies, Duration::ZERO);

    let items: Vec<Result<Result<String, ()>, Error>> = bus::service("/local/raw-stream/typed")
        .call_streaming(Events {})
        .collect()
        .await;
    assert_eq!(items.len(), 2);
    assert!(matches!(&items[0], Ok(Ok(text)) if text == "one"));
    assert!(matches!(&items[1], Err(Error::GsbFailure(_))));
}
