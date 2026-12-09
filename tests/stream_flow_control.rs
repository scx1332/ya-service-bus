//! Flow control of streaming replies (`docs/flow-control.md`): a stream
//! whose reader is slow or stopped waits at its handler with a bounded
//! amount of data on the way, for as long as it takes, and nothing else on
//! its connections waits for it. Each of the three parties (the handler's
//! client, the router, the caller's client) is first tested alone against a
//! raw protocol peer, then all together.
#![cfg(unix)]

mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::prelude::*;
use tokio::time::{sleep, timeout};

use ya_sb_proto::codec::GsbMessage;
use ya_sb_proto::{flow, CallReplyCode, CallReplyType};
use ya_sb_router::RouterConfig;
use ya_service_bus::{Error, ResponseChunk};

use common::*;

const QUIET: Duration = Duration::from_millis(300);
const WINDOW: usize = flow::DEFAULT_WINDOW as usize;

async fn expect_credit(raw: &mut Raw, request_id: &str) -> u32 {
    match next_msg(raw).await {
        GsbMessage::CallCredit(c) if c.request_id == request_id => c.credit,
        m => panic!("instead of credit: {}", describe(&m)),
    }
}

async fn expect_cancel(raw: &mut Raw, request_id: &str) {
    match next_msg(raw).await {
        GsbMessage::CallCancel(c) if c.request_id == request_id => (),
        m => panic!("instead of a cancel: {}", describe(&m)),
    }
}

async fn expect_pong(raw: &mut Raw) {
    raw.send(GsbMessage::Ping(Default::default()))
        .await
        .unwrap();
    match next_msg(raw).await {
        GsbMessage::Pong(_) => (),
        m => panic!("instead of a pong: {}", describe(&m)),
    }
}

// ---------------------------------------------------------------------
// The handler's client, with the test in place of the router.
// ---------------------------------------------------------------------

/// A handler under flow control is asked for a reply only while it has
/// credit: with nobody granting more, 125 MiB of replies stay where they
/// are made instead of in the handler's connection.
#[actix_rt::test]
async fn a_handler_sends_only_what_it_has_credit_for() {
    const N: usize = 2000; // 125 MiB
    let produced = Arc::new(AtomicUsize::new(0));
    let (_handler, mut router) =
        handler_and_its_router(flow::CAPABILITY, stream_or_echo(N, &produced)).await;

    // Credit for a bit less than 4 replies: the 4th still goes, as there is
    // some credit left for it.
    let request = call_with_credit("s1", "/h/stream", Vec::new(), 4 * CHUNK_COST as u32 - 100);
    router.send(request).await.unwrap();
    for i in 0..4 {
        let reply = expect_raw_part(&mut router, "s1", i).await;
        assert!(!reply.flow_control, "the flag is the router's to set");
    }
    expect_silence(&mut router, QUIET).await;
    assert_eq!(produced.load(Ordering::SeqCst), 4);

    // The 4th reply took the credit 100 below zero.
    router.send(credit("s1", 100)).await.unwrap();
    expect_silence(&mut router, QUIET).await;
    router.send(credit("s1", 1)).await.unwrap();
    expect_raw_part(&mut router, "s1", 4).await;
    expect_silence(&mut router, QUIET).await;
    assert_eq!(produced.load(Ordering::SeqCst), 5);

    // Credit for an unknown call changes nothing.
    router.send(credit("s2", 1 << 30)).await.unwrap();
    expect_silence(&mut router, QUIET).await;

    // From here on one reply for each grant of its cost.
    for i in 5..N {
        router.send(credit("s1", CHUNK_COST as u32)).await.unwrap();
        expect_raw_part(&mut router, "s1", i).await;
    }
    // The end of the stream is a reply too.
    expect_silence(&mut router, QUIET).await;
    router.send(credit("s1", CHUNK_COST as u32)).await.unwrap();
    expect_raw_end(&mut router, "s1").await;
    assert_eq!(produced.load(Ordering::SeqCst), N);
}

/// Replies without data take credit too, so a window bounds their number.
#[actix_rt::test]
async fn empty_replies_are_not_free() {
    let empty = |_: &str, _: Vec<u8>| -> Replies {
        stream::repeat_with(|| Ok(ResponseChunk::Part(Vec::new())))
            .take(1000)
            .boxed_local()
    };
    let (_handler, mut router) = handler_and_its_router(flow::CAPABILITY, empty).await;

    let request = call_with_credit("s1", "/h", Vec::new(), 10 * flow::REPLY_OVERHEAD);
    router.send(request).await.unwrap();
    for _ in 0..10 {
        match next_msg(&mut router).await {
            GsbMessage::CallReply(r) if r.data.is_empty() && r.reply_type == 1 => (),
            m => panic!("{}", describe(&m)),
        }
    }
    expect_silence(&mut router, QUIET).await;
}

/// A call that does not ask for flow control, or comes from a router that
/// did not announce it, is served as it always was: all at once.
#[actix_rt::test]
async fn a_handler_not_asked_for_flow_control_streams_as_before() {
    const N: usize = 100;
    for (capabilities, credit) in [(flow::CAPABILITY, 0), (0, 1000)] {
        let produced = Arc::new(AtomicUsize::new(0));
        let (_handler, mut router) =
            handler_and_its_router(capabilities, stream_or_echo(N, &produced)).await;
        // Lets the client read the router's hello.
        expect_pong(&mut router).await;

        let request = call_with_credit("s1", "/h/stream", Vec::new(), credit);
        router.send(request).await.unwrap();
        sleep(QUIET).await;
        assert_eq!(produced.load(Ordering::SeqCst), N);
        expect_raw_stream(&mut router, "s1", N).await;
    }
}

/// `CallCancel` drops the handler's reply stream: that is how a handler
/// learns that nobody reads it any more.
#[actix_rt::test]
async fn a_cancelled_call_stops_its_handler() {
    const N: usize = 2000;
    let produced = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let (counter, flag) = (produced.clone(), dropped.clone());
    let serve = move |addr: &str, data: Vec<u8>| -> Replies {
        if !addr.ends_with("/stream") {
            return echo(data);
        }
        let guard = DropFlag(flag.clone());
        producer(N, counter.clone())
            .inspect(move |_| {
                let _ = &guard;
            })
            .boxed_local()
    };
    let (_handler, mut router) = handler_and_its_router(flow::CAPABILITY, serve).await;

    let request = call_with_credit("s1", "/h/stream", Vec::new(), 3 * CHUNK_COST as u32);
    router.send(request).await.unwrap();
    for i in 0..3 {
        expect_raw_part(&mut router, "s1", i).await;
    }
    assert!(!dropped.load(Ordering::SeqCst));
    router.send(cancel("s2")).await.unwrap();
    router.send(cancel("s1")).await.unwrap();
    // Credit that comes after the cancel finds no call.
    router.send(credit("s1", 1 << 30)).await.unwrap();
    expect_silence(&mut router, QUIET).await;
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(produced.load(Ordering::SeqCst), 3);

    // The connection is as good as before.
    router
        .send(call("c1", "/h/echo", vec![1, 2, 3]))
        .await
        .unwrap();
    match next_msg(&mut router).await {
        GsbMessage::CallReply(r) if r.request_id == "c1" && r.data == vec![1, 2, 3] => (),
        m => panic!("{}", describe(&m)),
    }
}

// ---------------------------------------------------------------------
// The router, with the test in place of both clients.
// ---------------------------------------------------------------------

/// The router passes the caller's credit to the handler, marks the replies
/// of the stream for the caller, and leaves other calls alone.
#[actix_rt::test]
async fn the_router_passes_credit_and_marks_the_replies() {
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let mut handler = raw_connect(&path, "handler").await;
    raw_register(&mut handler, "/h").await;
    let mut caller = raw_connect(&path, "caller").await;

    let request = call_with_credit("s1", "/h/stream", Vec::new(), 2 * CHUNK_COST as u32);
    caller.send(request).await.unwrap();
    assert_eq!(
        expect_call(&mut handler).await.credit,
        2 * CHUNK_COST as u32
    );
    for i in 0..2 {
        let part = reply("s1", CallReplyType::Partial, chunk(i));
        handler.send(part).await.unwrap();
        assert!(expect_raw_part(&mut caller, "s1", i).await.flow_control);
    }
    caller.send(credit("s1", 12345)).await.unwrap();
    assert_eq!(expect_credit(&mut handler, "s1").await, 12345);
    // Not this caller's call, or no call at all: not passed on.
    caller.send(credit("nothing", 1)).await.unwrap();
    caller.send(cancel("nothing")).await.unwrap();

    // A call with a single reply, next to the stream.
    caller.send(call("c1", "/h/echo", vec![7])).await.unwrap();
    let request = expect_call(&mut handler).await;
    assert_eq!((request.request_id.as_str(), request.credit), ("c1", 0));
    // A handler cannot mark its replies itself.
    handler
        .send(counted_reply("c1", CallReplyType::Full, vec![7]))
        .await
        .unwrap();
    match next_msg(&mut caller).await {
        GsbMessage::CallReply(r) if r.request_id == "c1" => assert!(!r.flow_control),
        m => panic!("{}", describe(&m)),
    }

    let end = reply("s1", CallReplyType::Full, Vec::new());
    handler.send(end).await.unwrap();
    assert!(expect_raw_end(&mut caller, "s1").await.flow_control);
    // The stream is over: its credit goes nowhere.
    caller.send(credit("s1", 1)).await.unwrap();
    expect_silence(&mut handler, QUIET).await;
}

/// A handler that sends more than it has credit for loses the stream: the
/// router passes on what the credit covers, then an error, and tells the
/// handler to stop. It does not queue the rest.
#[actix_rt::test]
async fn the_router_ends_a_stream_whose_handler_ignores_its_credit() {
    const N: usize = 500; // 31 MiB
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let mut handler = raw_connect(&path, "handler").await;
    raw_register(&mut handler, "/h").await;
    let mut caller = raw_connect(&path, "caller").await;

    let request = call_with_credit("s1", "/h/stream", Vec::new(), 4 * CHUNK_COST as u32 - 100);
    caller.send(request).await.unwrap();
    expect_call(&mut handler).await;
    for i in 0..N {
        let part = reply("s1", CallReplyType::Partial, chunk(i));
        handler.send(part).await.unwrap();
    }
    for i in 0..4 {
        expect_raw_part(&mut caller, "s1", i).await;
    }
    match next_msg(&mut caller).await {
        GsbMessage::CallReply(r) => {
            assert_eq!(r.request_id, "s1");
            assert_eq!(r.code, CallReplyCode::ServiceFailure as i32);
            assert_eq!(r.reply_type, CallReplyType::Full as i32);
            assert!(String::from_utf8_lossy(&r.data).contains("flow control"));
        }
        m => panic!("{}", describe(&m)),
    }
    expect_cancel(&mut handler, "s1").await;
    expect_silence(&mut caller, QUIET).await;

    // Only the stream is lost.
    caller.send(call("c1", "/h/echo", vec![7])).await.unwrap();
    assert_eq!(expect_call(&mut handler).await.request_id, "c1");
}

/// A handler that did not announce flow control gets requests without
/// credit, and none of the messages it could not parse.
#[actix_rt::test]
async fn the_router_keeps_flow_control_from_a_handler_without_it() {
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let mut handler = raw_connect_as(&path, "handler", 0).await;
    raw_register(&mut handler, "/h").await;
    let mut caller = raw_connect(&path, "caller").await;

    let request = call_with_credit("s1", "/h/stream", Vec::new(), CHUNK_COST as u32);
    caller.send(request).await.unwrap();
    assert_eq!(expect_call(&mut handler).await.credit, 0);
    // No credit to keep to: all of this goes through, unmarked.
    for i in 0..50 {
        let part = reply("s1", CallReplyType::Partial, chunk(i));
        handler.send(part).await.unwrap();
        assert!(!expect_raw_part(&mut caller, "s1", i).await.flow_control);
    }
    caller.send(credit("s1", 1000)).await.unwrap();
    caller.send(cancel("s1")).await.unwrap();
    expect_silence(&mut handler, QUIET).await;
    // Neither when the caller goes away.
    drop(caller);
    expect_silence(&mut handler, QUIET).await;
}

/// Credit from a caller that did not announce flow control is not taken:
/// its stream goes as it always did.
#[actix_rt::test]
async fn the_router_takes_no_credit_from_a_caller_without_flow_control() {
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let mut handler = raw_connect(&path, "handler").await;
    raw_register(&mut handler, "/h").await;
    let mut caller = raw_connect_as(&path, "caller", 0).await;

    let request = call_with_credit("s1", "/h/stream", Vec::new(), CHUNK_COST as u32);
    caller.send(request).await.unwrap();
    assert_eq!(expect_call(&mut handler).await.credit, 0);
    for i in 0..50 {
        let part = reply("s1", CallReplyType::Partial, chunk(i));
        handler.send(part).await.unwrap();
        assert!(!expect_raw_part(&mut caller, "s1", i).await.flow_control);
    }
    caller.send(credit("s1", 1000)).await.unwrap();
    caller.send(cancel("s1")).await.unwrap();
    drop(caller);
    expect_silence(&mut handler, QUIET).await;
}

/// When the caller of a stream under flow control goes away, the handler
/// is told to stop.
#[actix_rt::test]
async fn the_router_cancels_the_streams_of_a_caller_that_is_gone() {
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let mut handler = raw_connect(&path, "handler").await;
    raw_register(&mut handler, "/h").await;
    let mut caller = raw_connect(&path, "caller").await;

    let request = call_with_credit("s1", "/h/stream", Vec::new(), CHUNK_COST as u32);
    caller.send(request).await.unwrap();
    expect_call(&mut handler).await;
    drop(caller);
    expect_cancel(&mut handler, "s1").await;

    // And on request: the stream then is over for the router.
    let mut caller = raw_connect(&path, "caller").await;
    let request = call_with_credit("s2", "/h/stream", Vec::new(), CHUNK_COST as u32);
    caller.send(request).await.unwrap();
    expect_call(&mut handler).await;
    caller.send(cancel("s2")).await.unwrap();
    expect_cancel(&mut handler, "s2").await;
    let part = reply("s2", CallReplyType::Partial, chunk(0));
    handler.send(part).await.unwrap();
    expect_silence(&mut caller, QUIET).await;
}

/// The credit of a handler stays within the largest window, whatever its
/// caller says.
#[actix_rt::test]
async fn the_router_bounds_the_credit_of_a_handler() {
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let mut handler = raw_connect(&path, "handler").await;
    raw_register(&mut handler, "/h").await;
    let mut caller = raw_connect(&path, "caller").await;

    let request = call_with_credit("s1", "/h/stream", Vec::new(), u32::MAX);
    caller.send(request).await.unwrap();
    assert_eq!(expect_call(&mut handler).await.credit, flow::MAX_WINDOW);
    caller.send(credit("s1", u32::MAX)).await.unwrap();
    expect_silence(&mut handler, QUIET).await;

    // What the handler used may be granted again, no more.
    let part = reply("s1", CallReplyType::Partial, chunk(0));
    handler.send(part).await.unwrap();
    expect_raw_part(&mut caller, "s1", 0).await;
    caller.send(credit("s1", u32::MAX)).await.unwrap();
    assert_eq!(expect_credit(&mut handler, "s1").await, CHUNK_COST as u32);
}

/// Credit for a handler whose connection is congested waits in the router
/// as one message per stream, however many the caller sent.
#[actix_rt::test]
async fn the_router_merges_credit_for_a_congested_handler() {
    const FILL: usize = 40;
    const GRANTS: usize = 3000;
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let mut handler = raw_connect(&path, "handler").await;
    raw_register(&mut handler, "/h").await;
    let mut caller = raw_connect(&path, "caller").await;

    let request = call_with_credit("s1", "/h/stream", Vec::new(), 1000);
    caller.send(request).await.unwrap();
    expect_call(&mut handler).await;
    let part = reply("s1", CallReplyType::Partial, chunk(0));
    handler.send(part).await.unwrap();
    expect_raw_part(&mut caller, "s1", 0).await;

    // 2.5 MiB of calls congest the connection of the handler, which does
    // not read for now.
    let filler = raw_connect(&path, "filler").await;
    let (mut fill, _filler_replies) = filler.split();
    let fill = actix_rt::spawn(async move {
        for i in 0..FILL {
            let request = call(&format!("fill-{}", i), "/h/fill", chunk(i));
            fill.send(request).await.unwrap();
        }
        fill
    });
    sleep(QUIET).await;
    for _ in 0..GRANTS {
        caller.send(credit("s1", 1)).await.unwrap();
    }
    sleep(QUIET).await;

    let (mut calls, mut grants, mut granted) = (0, 0, 0);
    while calls < FILL || granted < GRANTS {
        match next_msg(&mut handler).await {
            GsbMessage::CallRequest(_) => calls += 1,
            GsbMessage::CallCredit(c) => {
                assert_eq!(c.request_id, "s1");
                grants += 1;
                granted += c.credit as usize;
            }
            m => panic!("handler got {}", describe(&m)),
        }
    }
    assert_eq!(granted, GRANTS);
    assert!(grants <= 20, "{} credit messages", grants);
    drop(fill.await.unwrap());
}

/// Calls that wait in the router for a congested connection are all
/// delivered once it drains, not only the first `high_buffer_mark` of them.
#[actix_rt::test]
async fn calls_held_for_a_congested_connection_are_all_delivered() {
    const FILL: usize = 30;
    const CALLERS: usize = 40;
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let mut handler = raw_connect(&path, "handler").await;
    raw_register(&mut handler, "/h").await;

    // 2 MiB of calls congest the connection of the handler, which does not
    // read yet. They are sent and their replies read in the background, as
    // the router holds the filler back too.
    let filler = raw_connect(&path, "filler").await;
    let (mut fill, filler_replies) = filler.split();
    let fill = actix_rt::spawn(async move {
        for i in 0..FILL {
            let request = call(&format!("fill-{}", i), "/h/fill", chunk(i));
            fill.send(request).await.unwrap();
        }
        fill
    });
    let filler_replies = actix_rt::spawn(filler_replies.take(FILL).count());
    sleep(QUIET).await;

    // Each of these calls waits in the router for the congested connection.
    let mut calls = Vec::new();
    for i in 0..CALLERS {
        let caller = caller(&path).await;
        calls.push(actix_rt::spawn(async move {
            caller
                .call("test", format!("/h/call/{}", i), vec![i as u8], false)
                .await
        }));
    }
    sleep(Duration::from_millis(500)).await;

    let mut seen = 0;
    while seen < FILL + CALLERS {
        match next_msg(&mut handler).await {
            GsbMessage::CallRequest(r) => {
                let answer = reply(&r.request_id, CallReplyType::Full, r.data[..1].to_vec());
                handler.send(answer).await.unwrap();
                seen += 1;
            }
            m => panic!("handler got {}", describe(&m)),
        }
    }
    for (i, call) in calls.into_iter().enumerate() {
        assert_eq!(call.await.unwrap().unwrap(), vec![i as u8]);
    }
    assert_eq!(filler_replies.await.unwrap(), FILL);
    drop(fill.await.unwrap());
}

/// A stream whose handler disconnects ends with an error at the caller.
#[actix_rt::test]
async fn a_stream_whose_handler_disconnects_ends_with_an_error() {
    for capabilities in [flow::CAPABILITY, 0] {
        let (_dir, path) = start_router(RouterConfig::default()).await;
        let mut handler = raw_connect_as(&path, "handler", capabilities).await;
        raw_register(&mut handler, "/h").await;
        let caller = caller(&path).await;

        let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
        let request_id = expect_call(&mut handler).await.request_id;
        for i in 0..3 {
            let part = reply(&request_id, CallReplyType::Partial, chunk(i));
            handler.send(part).await.unwrap();
        }
        drop(handler);
        let error = expect_error_after(&mut replies, 0..3).await;
        assert!(error.to_string().contains("lost connection"), "{}", error);
        // A call with a single reply that waits for the handler, too.
        let mut handler = raw_connect_as(&path, "handler", capabilities).await;
        raw_register(&mut handler, "/h").await;
        let call = caller.call("test", "/h/echo", vec![1], false);
        let (reply, ()) = future::join(call, async {
            expect_call(&mut handler).await;
            drop(handler);
        })
        .await;
        assert!(matches!(reply, Err(Error::GsbFailure(_))), "{:?}", reply);
    }
}

/// The error of a lost handler reaches a reader that left its handler
/// without credit, after the replies that came before.
#[actix_rt::test]
async fn a_stopped_reader_learns_that_its_handler_is_gone() {
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let mut handler = raw_connect(&path, "handler").await;
    raw_register(&mut handler, "/h").await;
    let caller = caller(&path).await;

    let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
    let request = expect_call(&mut handler).await;
    // All that the credit allows, with a reader that reads nothing.
    let mut left = request.credit as i64;
    let mut sent = 0;
    loop {
        while left > 0 {
            let part = reply(&request.request_id, CallReplyType::Partial, chunk(sent));
            handler.send(part).await.unwrap();
            left -= CHUNK_COST as i64;
            sent += 1;
        }
        match next_msg_in(&mut handler, QUIET).await {
            Some(GsbMessage::CallCredit(c)) => left += c.credit as i64,
            Some(m) => panic!("{}", describe(&m)),
            None => break,
        }
    }
    drop(handler);
    sleep(QUIET).await;
    let error = expect_error_after(&mut replies, 0..sent).await;
    assert!(error.to_string().contains("lost connection"), "{}", error);
    assert!(timeout(WAIT, replies.next()).await.unwrap().is_none());
}

// ---------------------------------------------------------------------
// The caller's client, with the test in place of the router.
// ---------------------------------------------------------------------

/// The caller's client asks for a window of credit and grants again what
/// its reader took. With a reader that takes nothing, a handler that keeps
/// to its credit comes to a stop, while the connection goes on reading and
/// answers pings; and once the reader reads, it gets everything.
#[actix_rt::test]
async fn a_caller_grants_what_its_reader_takes() {
    const N: usize = 600;
    let (caller, mut router) = caller_and_its_router(flow::CAPABILITY).await;

    let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
    let request = expect_call(&mut router).await;
    assert_eq!(request.credit as usize, WINDOW);
    let id = request.request_id;

    // The test sends as a handler under flow control would.
    let mut left = WINDOW as i64;
    let mut granted = 0;
    let mut sent = 0;
    loop {
        while left > 0 {
            let part = counted_reply(&id, CallReplyType::Partial, chunk(sent));
            router.send(part).await.unwrap();
            left -= CHUNK_COST as i64;
            sent += 1;
        }
        match next_msg_in(&mut router, QUIET).await {
            Some(GsbMessage::CallCredit(c)) if c.request_id == id => {
                left += c.credit as i64;
                granted += c.credit as usize;
            }
            Some(m) => panic!("{}", describe(&m)),
            None => break,
        }
    }
    // The window, and what the reader's channel took without being read:
    // 17 replies, of which 16 made two grants of half a window.
    assert_eq!(granted, 16 * CHUNK_COST);
    assert_eq!(sent, chunks_on(WINDOW + granted));
    assert!(sent <= held_by_a_stopped_reader(16));
    expect_pong(&mut router).await;

    let read = async {
        expect_parts(&mut replies, 0..N).await;
        expect_end(&mut replies).await;
    };
    let send = async {
        while sent < N + 1 {
            while left > 0 && sent < N + 1 {
                let message = match sent < N {
                    true => counted_reply(&id, CallReplyType::Partial, chunk(sent)),
                    false => counted_reply(&id, CallReplyType::Full, Vec::new()),
                };
                router.send(message).await.unwrap();
                left -= CHUNK_COST as i64;
                sent += 1;
            }
            if sent < N + 1 {
                // A grant is worth its message: half a window at least.
                let credit = expect_credit(&mut router, &id).await as usize;
                assert!(credit >= WINDOW / 2, "credit of {}", credit);
                left += credit as i64;
                granted += credit;
            }
        }
        // Credit that was on its way when the stream ended, but no cancel.
        while let Some(m) = next_msg_in(&mut router, QUIET).await {
            match m {
                GsbMessage::CallCredit(c) if c.request_id == id => granted += c.credit as usize,
                m => panic!("{}", describe(&m)),
            }
        }
        granted
    };
    let ((), granted) = future::join(read, send).await;
    // No more was granted than the reader took.
    assert!(granted <= N * CHUNK_COST, "{} granted", granted);
}

/// Replies beyond the credit do not pile up in the caller's client: it ends
/// the stream with an error and tells the other side to stop.
#[actix_rt::test]
async fn a_caller_ends_a_stream_that_ignores_its_credit() {
    const N: usize = 300; // 19 MiB
    let (caller, mut router) = caller_and_its_router(flow::CAPABILITY).await;

    let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
    let id = expect_call(&mut router).await.request_id;
    for i in 0..N {
        let part = counted_reply(&id, CallReplyType::Partial, chunk(i));
        router.send(part).await.unwrap();
    }
    // Credit for what the reader's channel took, then the cancel.
    loop {
        match next_msg(&mut router).await {
            GsbMessage::CallCredit(c) if c.request_id == id => (),
            GsbMessage::CallCancel(c) if c.request_id == id => break,
            m => panic!("{}", describe(&m)),
        }
    }
    expect_silence(&mut router, QUIET).await;

    // The reader gets what was within the credit, in order, then the error.
    let mut taken = 0;
    let error = loop {
        match timeout(WAIT, replies.next()).await.unwrap() {
            Some(Ok(ResponseChunk::Part(data))) => {
                assert_eq!(index(&data), taken);
                taken += 1;
            }
            Some(Err(e)) => break e,
            _ => panic!("the stream ended without an error after {}", taken),
        }
    };
    assert!(error.to_string().contains("flow control"), "{}", error);
    assert!(taken >= chunks_on(WINDOW), "{} taken", taken);
    assert!(taken <= chunks_on(WINDOW) + 16 + 1, "{} taken", taken);
    assert!(timeout(WAIT, replies.next()).await.unwrap().is_none());

    // Only the stream is lost.
    let call = caller.call("test", "/h/echo", vec![5], false);
    let answer = async {
        let request = expect_call(&mut router).await;
        let answer = reply(&request.request_id, CallReplyType::Full, request.data);
        router.send(answer).await.unwrap();
    };
    assert_eq!(future::join(call, answer).await.0.unwrap(), vec![5]);
}

/// A reader that drops its stream makes the caller's client cancel the call
/// with its next reply at the latest, or at once if replies wait for it.
#[actix_rt::test]
async fn a_caller_cancels_a_stream_its_reader_dropped() {
    let (caller, mut router) = caller_and_its_router(flow::CAPABILITY).await;

    // Dropped with nothing waiting: the next reply finds no reader.
    let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
    let id = expect_call(&mut router).await.request_id;
    for i in 0..3 {
        let part = counted_reply(&id, CallReplyType::Partial, chunk(i));
        router.send(part).await.unwrap();
    }
    expect_parts(&mut replies, 0..3).await;
    drop(replies);
    expect_silence(&mut router, QUIET).await;
    let part = counted_reply(&id, CallReplyType::Partial, chunk(3));
    router.send(part).await.unwrap();
    expect_cancel(&mut router, &id).await;

    // Dropped with replies waiting for it: cancelled right away.
    let replies = caller.call_streaming("test", "/h/stream", Vec::new());
    let id = expect_call(&mut router).await.request_id;
    for i in 0..20 {
        let part = counted_reply(&id, CallReplyType::Partial, chunk(i));
        router.send(part).await.unwrap();
    }
    while let Some(m) = next_msg_in(&mut router, QUIET).await {
        assert!(matches!(m, GsbMessage::CallCredit(_)), "{}", describe(&m));
    }
    drop(replies);
    expect_cancel(&mut router, &id).await;

    // A stream that ended is not cancelled.
    let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
    let id = expect_call(&mut router).await.request_id;
    let end = counted_reply(&id, CallReplyType::Full, Vec::new());
    router.send(end).await.unwrap();
    expect_end(&mut replies).await;
    drop(replies);
    expect_silence(&mut router, QUIET).await;
}

/// A stream ends with an error when the caller's own bus connection breaks,
/// after all the replies that came before.
#[actix_rt::test]
async fn a_stream_whose_bus_connection_breaks_ends_with_an_error() {
    // 3 replies fit the reader's channel, 30 also wait in the stream's queue.
    for (capabilities, sent) in [(flow::CAPABILITY, 3), (flow::CAPABILITY, 30), (0, 3)] {
        let (caller, mut router) = caller_and_its_router(capabilities).await;

        let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
        let request_id = expect_call(&mut router).await.request_id;
        for i in 0..sent {
            let part = counted_reply(&request_id, CallReplyType::Partial, chunk(i));
            router.send(part).await.unwrap();
        }
        sleep(QUIET).await;
        drop(router);
        let error = expect_error_after(&mut replies, 0..sent).await;
        assert!(error.to_string().contains("lost"), "{}", error);
        assert!(timeout(WAIT, replies.next()).await.unwrap().is_none());
    }
}

/// A stream that came whole is not spoilt by the loss of the connection
/// while its reader still has replies to take.
#[actix_rt::test]
async fn a_complete_stream_survives_the_loss_of_the_connection() {
    let (caller, mut router) = caller_and_its_router(flow::CAPABILITY).await;

    let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
    let request_id = expect_call(&mut router).await.request_id;
    // Within the window, and more than the reader's channel holds.
    for i in 0..chunks_on(WINDOW) + 10 {
        let part = counted_reply(&request_id, CallReplyType::Partial, chunk(i));
        router.send(part).await.unwrap();
    }
    let end = counted_reply(&request_id, CallReplyType::Full, Vec::new());
    router.send(end).await.unwrap();
    sleep(QUIET).await;
    drop(router);
    sleep(QUIET).await;
    expect_parts(&mut replies, 0..chunks_on(WINDOW) + 10).await;
    expect_end(&mut replies).await;
}

/// Without the router's word for it there is no flow control: the caller's
/// client asks for none after a hello without the capability, takes
/// unmarked replies as it always did, and sends nothing an old router or
/// handler could not parse.
#[actix_rt::test]
async fn a_caller_without_flow_control_sends_nothing_new() {
    // (router's capabilities, replies marked)
    for (capabilities, marked) in [(0, false), (0, true), (flow::CAPABILITY, false)] {
        let (caller, mut router) = caller_and_its_router(capabilities).await;
        expect_pong(&mut router).await;

        let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
        let request = expect_call(&mut router).await;
        let asked = capabilities != 0;
        assert_eq!(request.credit != 0, asked);
        let id = request.request_id;
        // More than a window. Without flow control the connection reads
        // as fast as its reader does.
        let send = async {
            for i in 0..40 {
                let part = match marked {
                    true => counted_reply(&id, CallReplyType::Partial, chunk(i)),
                    false => reply(&id, CallReplyType::Partial, chunk(i)),
                };
                router.send(part).await.unwrap();
            }
        };
        future::join(send, expect_parts(&mut replies, 0..40)).await;
        drop(replies);
        let part = reply(&id, CallReplyType::Partial, chunk(40));
        router.send(part).await.unwrap();
        expect_silence(&mut router, QUIET).await;
        expect_pong(&mut router).await;
    }
}

// ---------------------------------------------------------------------
// All together: client library, router, client library.
// ---------------------------------------------------------------------

/// With a reader that stops, a handler of 125 MiB of replies makes about a
/// window of them and waits. The pause is three times the router's ping
/// timeout: no connection is lost over it, and the reader then gets the
/// whole stream.
#[actix_rt::test]
async fn a_stopped_reader_holds_its_handler_back_and_loses_nothing() {
    const N: usize = 2000; // 125 MiB
    let (_dir, path) = start_router(impatient()).await;
    let produced = Arc::new(AtomicUsize::new(0));
    let handler = serve(&path, "/h", stream_or_echo(N, &produced)).await;
    let caller = caller(&path).await;

    let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
    expect_parts(&mut replies, 0..10).await;
    sleep(Duration::from_secs(6)).await;
    let made = produced.load(Ordering::SeqCst);
    assert!(
        made <= 10 + held_by_a_stopped_reader(16),
        "{} of {} replies made while nobody read them",
        made,
        N
    );
    expect_parts(&mut replies, 10..N).await;
    expect_end(&mut replies).await;

    assert!(caller.connected() && handler.connected());
    let echoed = caller.call("test", "/h/echo", vec![7], false).await;
    assert_eq!(echoed.unwrap(), vec![7]);
    let mut again = caller.call_streaming("test", "/h/stream", Vec::new());
    expect_parts(&mut again, 0..N).await;
    expect_end(&mut again).await;
}

/// A handler that could make its replies at once is never far ahead of a
/// slow reader: about a window, whatever the length of the stream.
#[actix_rt::test]
async fn a_slow_reader_keeps_its_handler_close() {
    const N: usize = 1500; // 94 MiB
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let produced = Arc::new(AtomicUsize::new(0));
    let _handler = serve(&path, "/h", stream_or_echo(N, &produced)).await;
    let caller = caller(&path).await;

    let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
    let mut ahead = 0;
    for i in 0..N {
        expect_parts(&mut replies, i..i + 1).await;
        ahead = ahead.max(produced.load(Ordering::SeqCst) - (i + 1));
        sleep(Duration::from_millis(2)).await;
    }
    expect_end(&mut replies).await;
    assert!(ahead <= held_by_a_stopped_reader(16), "{} ahead", ahead);
    // Not one by one either.
    assert!(ahead >= chunks_on(WINDOW) / 2, "{} ahead", ahead);
}

/// The same with the router as it comes (it gives up on a connection that
/// is silent for 20 s) and a reader that stops for 45 s.
#[actix_rt::test]
async fn a_reader_stopped_for_45_s_gets_the_whole_stream() {
    const N: usize = 300;
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let produced = Arc::new(AtomicUsize::new(0));
    let handler = serve(&path, "/h", stream_or_echo(N, &produced)).await;
    let caller = caller(&path).await;

    let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
    expect_parts(&mut replies, 0..1).await;
    sleep(Duration::from_secs(45)).await;
    assert!(produced.load(Ordering::SeqCst) <= 1 + held_by_a_stopped_reader(16));
    assert!(caller.connected() && handler.connected());
    expect_parts(&mut replies, 1..N).await;
    expect_end(&mut replies).await;
}

/// Next to a stream nobody reads, calls and another stream between the same
/// two connections go at their usual speed.
#[actix_rt::test]
async fn calls_and_streams_next_to_a_stalled_stream_are_not_held_up() {
    const N: usize = 2000;
    const SECOND: usize = 500; // 31 MiB
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let produced = Arc::new(AtomicUsize::new(0));
    let _handler = serve(&path, "/h", stream_or_echo(N, &produced)).await;
    let caller = caller(&path).await;

    let mut stalled = caller.call_streaming("test", "/h/stream", Vec::new());
    expect_parts(&mut stalled, 0..1).await;
    settled(&produced, QUIET).await;

    let mut worst = Duration::ZERO;
    for i in 0..50u8 {
        let start = Instant::now();
        let echoed = timeout(WAIT, caller.call("test", "/h/echo", vec![i], false)).await;
        assert_eq!(echoed.expect("call stuck").unwrap(), vec![i]);
        worst = worst.max(start.elapsed());
    }
    assert!(worst < Duration::from_secs(2), "a call took {:?}", worst);

    let before = produced.load(Ordering::SeqCst);
    let start = Instant::now();
    let mut second = caller.call_streaming("test", "/h/stream", Vec::new());
    for i in 0..SECOND {
        expect_parts(&mut second, i..i + 1).await;
    }
    let took = start.elapsed();
    assert!(took < WAIT, "{} replies took {:?}", SECOND, took);
    drop(second);

    // The stalled stream did not move meanwhile, and is all there.
    settled(&produced, QUIET).await;
    let second_made = produced.load(Ordering::SeqCst) - before;
    assert!(second_made <= SECOND + held_by_a_stopped_reader(16));
    expect_parts(&mut stalled, 1..N).await;
    expect_end(&mut stalled).await;
}

/// An exe-unit serves its output stream and reports its usage to yagna on
/// the same connection; yagna reads the stream and takes the reports on its
/// own. While the reader of the stream is stopped, for four times the ping
/// timeout, the reports keep their pace.
#[actix_rt::test]
async fn reports_from_the_connection_of_a_stalled_stream_keep_their_pace() {
    const N: usize = 2000;
    const PAUSE: Duration = Duration::from_secs(8);
    let (_dir, path) = start_router(impatient()).await;
    let produced = Arc::new(AtomicUsize::new(0));
    let exe_unit = serve(&path, "/exe", stream_or_echo(N, &produced)).await;
    let reports = Arc::new(Mutex::new(Vec::new()));
    let seen = reports.clone();
    let yagna = serve(&path, "/activity", move |_, data| {
        seen.lock().unwrap().push(Instant::now());
        echo(data)
    })
    .await;

    let mut replies = yagna.call_streaming("yagna", "/exe/stream", Vec::new());
    expect_parts(&mut replies, 0..1).await;
    let start = Instant::now();
    let mut failed = 0;
    while start.elapsed() < PAUSE {
        let report = exe_unit.call("exe", "/activity/usage", vec![1], false);
        match timeout(Duration::from_secs(2), report).await {
            Ok(Ok(_)) => (),
            _ => failed += 1,
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(failed, 0, "reports failed");
    let reports = reports.lock().unwrap().clone();
    let gap = reports.windows(2).map(|w| w[1] - w[0]).max().unwrap();
    assert!(reports.len() > 30, "{} reports", reports.len());
    assert!(gap < Duration::from_secs(2), "{:?} without a report", gap);

    assert!(produced.load(Ordering::SeqCst) <= 1 + held_by_a_stopped_reader(16));
    assert!(yagna.connected() && exe_unit.connected());
    expect_parts(&mut replies, 1..N).await;
    expect_end(&mut replies).await;
}

/// A reader that drops its stream stops the handler, soon and for good.
#[actix_rt::test]
async fn a_dropped_stream_stops_its_handler() {
    const N: usize = 2000;
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let produced = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let (counter, flag) = (produced.clone(), dropped.clone());
    let _handler = serve(&path, "/h", move |addr, data| {
        if !addr.ends_with("/stream") {
            return echo(data);
        }
        let guard = DropFlag(flag.clone());
        producer(N, counter.clone())
            .inspect(move |_| {
                let _ = &guard;
            })
            .boxed_local()
    })
    .await;
    let caller = caller(&path).await;

    let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
    expect_parts(&mut replies, 0..2).await;
    drop(replies);
    let deadline = Instant::now() + WAIT;
    while !dropped.load(Ordering::SeqCst) {
        assert!(Instant::now() < deadline, "the handler was not stopped");
        sleep(Duration::from_millis(20)).await;
    }
    let made = produced.load(Ordering::SeqCst);
    assert!(
        made <= 2 + 2 * held_by_a_stopped_reader(16),
        "{} made",
        made
    );
    for i in 0..5u8 {
        let echoed = timeout(WAIT, caller.call("test", "/h/echo", vec![i], false)).await;
        assert_eq!(echoed.expect("call stuck").unwrap(), vec![i]);
    }

    // So does a caller whose connection is lost.
    dropped.store(false, Ordering::SeqCst);
    produced.store(0, Ordering::SeqCst);
    let mut raw = raw_connect(&path, "caller").await;
    let request = call_with_credit("s1", "/h/stream", Vec::new(), flow::DEFAULT_WINDOW);
    raw.send(request).await.unwrap();
    expect_raw_part(&mut raw, "s1", 0).await;
    drop(raw);
    let deadline = Instant::now() + WAIT;
    while !dropped.load(Ordering::SeqCst) {
        assert!(Instant::now() < deadline, "the handler was not stopped");
        sleep(Duration::from_millis(20)).await;
    }
    assert!(produced.load(Ordering::SeqCst) <= chunks_on(WINDOW));
}

/// 60 streams at once, between 3 handlers and 2 callers, with replies of
/// 8 B to 200 KiB and readers of different speeds: every stream arrives
/// whole and in order.
#[actix_rt::test]
async fn many_streams_at_once_arrive_whole_and_in_order() {
    const STREAMS: usize = 60;
    const SIZES: [usize; 6] = [8, 100, 1024, 20_000, CHUNK, 200_000];
    fn count(stream: usize) -> usize {
        50 + 3 * stream
    }
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let mut handlers = Vec::new();
    for h in 0..3 {
        let service = format!("/h{}", h);
        let reply = |_: &str, data: Vec<u8>| -> Replies {
            let stream = index(&data);
            let size = SIZES[stream % SIZES.len()];
            stream::iter(0..count(stream))
                .map(move |i| Ok(ResponseChunk::Part(sized_chunk(i, size))))
                .boxed_local()
        };
        handlers.push(serve(&path, &service, reply).await);
    }
    let callers = [caller(&path).await, caller(&path).await];

    let read = (0..STREAMS).map(|stream| {
        let address = format!("/h{}/stream", stream % 3);
        let body = (stream as u64).to_be_bytes().to_vec();
        let mut replies = callers[stream % 2].call_streaming("test", address, body);
        async move {
            let size = SIZES[stream % SIZES.len()];
            for i in 0..count(stream) {
                match timeout(WAIT, replies.next()).await {
                    Ok(Some(Ok(ResponseChunk::Part(data)))) => {
                        assert_eq!((index(&data), data.len()), (i, size), "stream {}", stream);
                        assert!(data[8..].iter().all(|b| *b == (i % 251) as u8));
                    }
                    _ => panic!("stream {} broke at {}", stream, i),
                }
                // Every third reader is slow, every fourth stops for a while.
                if stream % 3 == 0 && i % 10 == 0 {
                    sleep(Duration::from_millis(5)).await;
                }
                if stream % 4 == 0 && i == 30 {
                    sleep(Duration::from_secs(1)).await;
                }
            }
            expect_end(&mut replies).await;
        }
    });
    future::join_all(read).await;
    assert!(handlers.iter().all(|h| h.connected()) && callers.iter().all(|c| c.connected()));
}

/// A reply larger than the window goes through, one at a time, and an error
/// of the handler arrives after the replies before it.
#[actix_rt::test]
async fn large_replies_and_errors_under_flow_control() {
    const SIZE: usize = 3 * 1024 * 1024;
    let (_dir, path) = start_router(RouterConfig::default()).await;
    let _handler = serve(&path, "/h", |_, _| -> Replies {
        stream::iter(0..6)
            .map(|i| match i {
                5 => Err(Error::GsbFailure("out of replies".into())),
                i => Ok(ResponseChunk::Part(sized_chunk(i, SIZE))),
            })
            .boxed_local()
    })
    .await;
    let caller = caller(&path).await;

    let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
    for i in 0..5 {
        match timeout(WAIT, replies.next()).await {
            Ok(Some(Ok(ResponseChunk::Part(data)))) => {
                assert_eq!((index(&data), data.len()), (i, SIZE))
            }
            _ => panic!("no reply {}", i),
        }
        sleep(Duration::from_millis(50)).await;
    }
    match timeout(WAIT, replies.next()).await {
        Ok(Some(Err(e))) => assert!(e.to_string().contains("out of replies"), "{}", e),
        _ => panic!("no error at the end"),
    }
    assert!(timeout(WAIT, replies.next()).await.unwrap().is_none());
}
