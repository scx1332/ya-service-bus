//! A caller that drops the reply stream of a raw stream handler ends the
//! handler's stream, also while that stream is silent. Without it, the
//! output stream of a finished command would stay open for as long as its
//! service lives.

use futures::prelude::*;
use futures::stream::{self, LocalBoxStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use ya_service_bus::{untyped, Error, ResponseChunk};

type Reply = Result<ResponseChunk, Error>;

/// Sets its flag when the stream that holds it is dropped.
struct Dropped(Arc<AtomicBool>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[actix_rt::test]
async fn silent_stream_ends_when_the_caller_leaves() {
    let dropped = Arc::new(AtomicBool::new(false));
    let flag = dropped.clone();
    let _bound = untyped::subscribe(
        "/local/raw-stream/silent",
        |_: &str, _: &str, _: &[u8]| {
            future::err::<Vec<u8>, _>(Error::GsbBadRequest("streams only".into()))
        },
        move |_: &str, _: &str, _: &[u8]| -> LocalBoxStream<'static, Reply> {
            let guard = Dropped(flag.clone());
            // One event, then nothing, for ever.
            stream::once(future::ready(Ok(ResponseChunk::Part(b"first".to_vec()))))
                .chain(stream::pending())
                .inspect(move |_| {
                    let _ = &guard;
                })
                .boxed_local()
        },
    );

    let mut replies = untyped::call_stream("/local/raw-stream/silent/call", "caller", &[]);
    let first = replies.next().await.expect("no first event");
    assert!(matches!(first, Ok(ResponseChunk::Part(b)) if b == b"first"));

    // While the caller listens, the silent stream stays.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(!dropped.load(Ordering::SeqCst), "dropped under a caller");

    drop(replies);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(
        dropped.load(Ordering::SeqCst),
        "the handler's stream outlived its caller"
    );
}
