//! Helpers for tests that run a router and talk to it through the client
//! library or as a raw protocol peer.
#![allow(dead_code)]

use std::convert::TryInto;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::prelude::*;
use futures::stream::LocalBoxStream;
use tokio::net::UnixStream;
use tokio::time::timeout;
use tokio_util::codec::Framed;

use ya_sb_proto::codec::{GsbMessage, GsbMessageCodec};
use ya_sb_proto::{
    flow, CallCancel, CallCredit, CallReply, CallReplyType, CallRequest, Hello, RegisterRequest,
};
use ya_sb_router::{InstanceConfig, RouterConfig};
use ya_service_bus::connection::{
    self, CallRequestHandler, ClientInfo, ConnectionRef, LocalRouterHandler, UnixTransport,
};
use ya_service_bus::{Error, ResponseChunk};

pub type Raw = Framed<UnixStream, GsbMessageCodec>;
pub type Replies = LocalBoxStream<'static, Result<ResponseChunk, Error>>;

pub const CHUNK: usize = 64 * 1024;
pub const WAIT: Duration = Duration::from_secs(10);

/// What a reply of `CHUNK` bytes takes off the credit of its stream.
pub const CHUNK_COST: usize = CHUNK + flow::REPLY_OVERHEAD as usize;

/// How many replies of `CHUNK` bytes a handler sends on `credit`: it sends
/// while it has any credit left.
pub fn chunks_on(credit: usize) -> usize {
    credit.div_ceil(CHUNK_COST)
}

/// The most replies of `CHUNK` bytes a handler makes for a reader that
/// reads nothing, with the default window: what the window gives it credit
/// for, and what the reader's channel takes without being read (`slots`
/// and one more), which is granted again.
pub fn held_by_a_stopped_reader(slots: usize) -> usize {
    chunks_on(flow::DEFAULT_WINDOW as usize + (slots + 1) * CHUNK_COST)
}

/// A reply of `size` bytes (8 at least) that starts with its index.
pub fn sized_chunk(i: usize, size: usize) -> Vec<u8> {
    let mut data = vec![(i % 251) as u8; size];
    data[..8].copy_from_slice(&(i as u64).to_be_bytes());
    data
}

/// A reply of `CHUNK` bytes that starts with its index.
pub fn chunk(i: usize) -> Vec<u8> {
    sized_chunk(i, CHUNK)
}

pub fn index(data: &[u8]) -> usize {
    u64::from_be_bytes(data[..8].try_into().unwrap()) as usize
}

/// `n` partial replies as fast as they are taken, counting them in `produced`.
pub fn producer(n: usize, produced: Arc<AtomicUsize>) -> Replies {
    stream::iter(0..n)
        .map(move |i| {
            produced.fetch_add(1, Ordering::SeqCst);
            Ok(ResponseChunk::Part(chunk(i)))
        })
        .boxed_local()
}

pub fn echo(data: Vec<u8>) -> Replies {
    stream::once(future::ok(ResponseChunk::Full(data))).boxed_local()
}

pub async fn start_router(config: RouterConfig) -> (tempfile::TempDir, PathBuf) {
    let _ = env_logger::builder().is_test(true).try_init();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gsb.sock");
    let server = InstanceConfig::new(config).bind_unix(&path).await.unwrap();
    actix_rt::spawn(server);
    (dir, path)
}

/// A router that takes a connection without traffic for dead after 2 s.
pub fn impatient() -> RouterConfig {
    let mut config = RouterConfig::default();
    config.ping_timeout = Duration::from_secs(2);
    config.ping_interval = Duration::from_millis(500);
    config
}

/// A client library connection that serves `service` with `reply`, which
/// gets the address and the body of a call.
pub async fn serve(
    path: &Path,
    service: &str,
    mut reply: impl FnMut(&str, Vec<u8>) -> Replies + Unpin + 'static,
) -> ConnectionRef<UnixTransport, impl CallRequestHandler + Unpin + 'static> {
    let transport = connection::unix(path).await.unwrap();
    let handler =
        move |_id: String, _caller: String, addr: String, data: Vec<u8>| reply(&addr, data);
    let connection =
        connection::connect_with_handler(ClientInfo::new("handler"), transport, handler);
    connection.bind(service).await.unwrap();
    connection
}

/// A handler for `serve`: `n` replies of `CHUNK` bytes to a call of
/// `.../stream`, counted in `produced`; any other call gets its body back.
pub fn stream_or_echo(
    n: usize,
    produced: &Arc<AtomicUsize>,
) -> impl FnMut(&str, Vec<u8>) -> Replies + Unpin + 'static {
    let produced = produced.clone();
    move |addr: &str, data: Vec<u8>| match addr.ends_with("/stream") {
        true => producer(n, produced.clone()),
        false => echo(data),
    }
}

/// Sets its flag when dropped.
pub struct DropFlag(pub Arc<std::sync::atomic::AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// A client library connection that only calls.
pub async fn caller(path: &Path) -> ConnectionRef<UnixTransport, LocalRouterHandler> {
    let transport = connection::unix(path).await.unwrap();
    connection::connect(ClientInfo::new("caller"), transport)
}

pub fn hello(name: &str, capabilities: u32) -> GsbMessage {
    GsbMessage::Hello(Hello {
        name: name.into(),
        version: "0.0.0".into(),
        instance_id: uuid::Uuid::new_v4().as_bytes().to_vec(),
        capabilities,
    })
}

/// A raw protocol connection to the router, greeted, with flow control.
pub async fn raw_connect(path: &Path, name: &str) -> Raw {
    raw_connect_as(path, name, flow::CAPABILITY).await
}

/// A raw protocol connection to the router, greeted.
pub async fn raw_connect_as(path: &Path, name: &str, capabilities: u32) -> Raw {
    let mut raw = Framed::new(
        UnixStream::connect(path).await.unwrap(),
        GsbMessageCodec::default(),
    );
    raw.send(hello(name, capabilities)).await.unwrap();
    match raw.next().await {
        Some(Ok(GsbMessage::Hello(_))) => raw,
        _ => panic!("no hello from the router"),
    }
}

/// The two ends of a connection: one to make a client library connection
/// of, the other for the test to play the router with (see `greet`).
pub fn pair() -> (UnixTransport, Raw) {
    let _ = env_logger::builder().is_test(true).try_init();
    let (library_end, test_end) = UnixStream::pair().unwrap();
    (
        Framed::new(library_end, GsbMessageCodec::default()),
        Framed::new(test_end, GsbMessageCodec::default()),
    )
}

/// The router's part of the greeting: reads the client's hello and says
/// its own, with `capabilities`.
pub async fn greet(router: &mut Raw, capabilities: u32) {
    match router.next().await {
        Some(Ok(GsbMessage::Hello(_))) => (),
        _ => panic!("no hello from the client"),
    }
    router.send(hello("router", capabilities)).await.unwrap();
}

/// A client library connection that serves calls with `reply`, and the
/// test's end of it, to play the router with.
pub async fn handler_and_its_router(
    capabilities: u32,
    mut reply: impl FnMut(&str, Vec<u8>) -> Replies + Unpin + 'static,
) -> (
    ConnectionRef<UnixTransport, impl CallRequestHandler + Unpin + 'static>,
    Raw,
) {
    let (transport, mut router) = pair();
    let handler =
        move |_id: String, _caller: String, addr: String, data: Vec<u8>| reply(&addr, data);
    let connection =
        connection::connect_with_handler(ClientInfo::new("handler"), transport, handler);
    greet(&mut router, capabilities).await;
    (connection, router)
}

/// A client library connection that only calls, and the test's end of it,
/// to play the router with.
pub async fn caller_and_its_router(
    capabilities: u32,
) -> (ConnectionRef<UnixTransport, LocalRouterHandler>, Raw) {
    let (transport, mut router) = pair();
    let connection = connection::connect(ClientInfo::new("caller"), transport);
    greet(&mut router, capabilities).await;
    (connection, router)
}

pub async fn raw_register(raw: &mut Raw, service: &str) {
    raw.send(GsbMessage::RegisterRequest(RegisterRequest {
        service_id: service.into(),
    }))
    .await
    .unwrap();
    match next_msg(raw).await {
        GsbMessage::RegisterReply(r) if r.code == 0 => (),
        m => panic!("register: {}", describe(&m)),
    }
}

/// A call that does not ask for flow control.
pub fn call(request_id: &str, address: &str, data: Vec<u8>) -> GsbMessage {
    call_with_credit(request_id, address, data, 0)
}

pub fn call_with_credit(request_id: &str, address: &str, data: Vec<u8>, credit: u32) -> GsbMessage {
    GsbMessage::CallRequest(CallRequest {
        request_id: request_id.into(),
        caller: "test".into(),
        address: address.into(),
        data,
        no_reply: false,
        credit,
    })
}

pub fn reply(request_id: &str, reply_type: CallReplyType, data: Vec<u8>) -> GsbMessage {
    let mut reply = CallReply {
        request_id: request_id.into(),
        data,
        ..Default::default()
    };
    reply.set_reply_type(reply_type);
    GsbMessage::CallReply(reply)
}

/// A reply as a router sends it for a stream under flow control.
pub fn counted_reply(request_id: &str, reply_type: CallReplyType, data: Vec<u8>) -> GsbMessage {
    match reply(request_id, reply_type, data) {
        GsbMessage::CallReply(mut reply) => {
            reply.flow_control = true;
            GsbMessage::CallReply(reply)
        }
        _ => unreachable!(),
    }
}

pub fn credit(request_id: &str, credit: u32) -> GsbMessage {
    GsbMessage::CallCredit(CallCredit {
        request_id: request_id.into(),
        credit,
    })
}

pub fn cancel(request_id: &str) -> GsbMessage {
    GsbMessage::CallCancel(CallCancel {
        request_id: request_id.into(),
    })
}

pub fn describe(m: &GsbMessage) -> String {
    match m {
        GsbMessage::CallRequest(r) => format!(
            "call request {} to {} credit {}",
            r.request_id, r.address, r.credit
        ),
        GsbMessage::CallReply(r) => format!(
            "call reply {} code {} type {} flow control {} ({} bytes)",
            r.request_id,
            r.code,
            r.reply_type,
            r.flow_control,
            r.data.len()
        ),
        m => format!("{:?}", m),
    }
}

/// The next message from the peer; pings are answered on the way.
pub async fn next_msg(raw: &mut Raw) -> GsbMessage {
    match next_msg_in(raw, WAIT).await {
        Some(m) => m,
        None => panic!("nothing from the peer in {:?}", WAIT),
    }
}

/// The next message from the peer, if one comes in `time`; pings are
/// answered on the way.
pub async fn next_msg_in(raw: &mut Raw, time: Duration) -> Option<GsbMessage> {
    let deadline = tokio::time::Instant::now() + time;
    loop {
        match tokio::time::timeout_at(deadline, raw.next()).await {
            Ok(Some(Ok(GsbMessage::Ping(_)))) => raw.send(GsbMessage::pong()).await.unwrap(),
            Ok(Some(Ok(m))) => return Some(m),
            Ok(Some(Err(e))) => panic!("protocol error: {}", e),
            Ok(None) => panic!("connection closed"),
            Err(_) => return None,
        }
    }
}

/// The next call request from the peer.
pub async fn expect_call(raw: &mut Raw) -> CallRequest {
    match next_msg(raw).await {
        GsbMessage::CallRequest(r) => r,
        m => panic!("instead of a call request: {}", describe(&m)),
    }
}

/// Partial reply `i` of `CHUNK` bytes to `request_id`.
pub async fn expect_raw_part(raw: &mut Raw, request_id: &str, i: usize) -> CallReply {
    match next_msg(raw).await {
        GsbMessage::CallReply(r)
            if r.request_id == request_id
                && r.code == 0
                && r.reply_type == CallReplyType::Partial as i32
                && r.data.len() == CHUNK
                && index(&r.data) == i =>
        {
            r
        }
        m => panic!("instead of reply {}: {}", i, describe(&m)),
    }
}

/// The end of the stream of replies to `request_id`.
pub async fn expect_raw_end(raw: &mut Raw, request_id: &str) -> CallReply {
    match next_msg(raw).await {
        GsbMessage::CallReply(r)
            if r.request_id == request_id
                && r.code == 0
                && r.reply_type == CallReplyType::Full as i32
                && r.data.is_empty() =>
        {
            r
        }
        m => panic!("instead of the end of the stream: {}", describe(&m)),
    }
}

/// `n` partial replies to `request_id` in order, then the end of the stream.
pub async fn expect_raw_stream(raw: &mut Raw, request_id: &str, n: usize) {
    for i in 0..n {
        expect_raw_part(raw, request_id, i).await;
    }
    expect_raw_end(raw, request_id).await;
}

/// Nothing but pings comes from the peer for `time`.
pub async fn expect_silence(raw: &mut Raw, time: Duration) {
    if let Some(m) = next_msg_in(raw, time).await {
        panic!("unexpected: {}", describe(&m));
    }
}

/// The partial replies with indexes `range`, in order.
pub async fn expect_parts<S>(replies: &mut S, range: Range<usize>)
where
    S: Stream<Item = Result<ResponseChunk, Error>> + Unpin,
{
    for i in range {
        match timeout(WAIT, replies.next()).await {
            Ok(Some(Ok(ResponseChunk::Part(data)))) => assert_eq!(index(&data), i),
            Ok(Some(Ok(ResponseChunk::Full(_)))) => panic!("stream ended at {}", i),
            Ok(Some(Err(e))) => panic!("error at {}: {}", i, e),
            Ok(None) => panic!("stream closed at {}", i),
            Err(_) => panic!("no reply {} in {:?}", i, WAIT),
        }
    }
}

/// The end of stream marker, after which the stream closes.
pub async fn expect_end<S>(replies: &mut S)
where
    S: Stream<Item = Result<ResponseChunk, Error>> + Unpin,
{
    match timeout(WAIT, replies.next()).await {
        Ok(Some(Ok(ResponseChunk::Full(data)))) if data.is_empty() => {}
        Ok(Some(Ok(ResponseChunk::Part(data)))) => panic!("part {} after the end", index(&data)),
        Ok(Some(Ok(ResponseChunk::Full(_)))) => panic!("full reply with data at the end"),
        Ok(Some(Err(e))) => panic!("error at the end: {}", e),
        Ok(None) => panic!("stream closed without its end"),
        Err(_) => panic!("no end of stream in {:?}", WAIT),
    }
    assert!(timeout(WAIT, replies.next()).await.unwrap().is_none());
}

/// An error, right after the partial replies with indexes `range`.
pub async fn expect_error_after<S>(replies: &mut S, range: Range<usize>) -> Error
where
    S: Stream<Item = Result<ResponseChunk, Error>> + Unpin,
{
    expect_parts(replies, range).await;
    match timeout(WAIT, replies.next()).await {
        Ok(Some(Err(e))) => e,
        Ok(Some(Ok(ResponseChunk::Part(data)))) => {
            panic!("part {} instead of an error", index(&data))
        }
        Ok(Some(Ok(ResponseChunk::Full(_)))) => panic!("a normal end instead of an error"),
        Ok(None) => panic!("stream closed without an error"),
        Err(_) => panic!("no error in {:?}", WAIT),
    }
}

/// Waits until `counter` has not changed for `quiet`, and returns it.
pub async fn settled(counter: &AtomicUsize, quiet: Duration) -> usize {
    let mut last = counter.load(Ordering::SeqCst);
    loop {
        tokio::time::sleep(quiet).await;
        let now = counter.load(Ordering::SeqCst);
        if now == last {
            return now;
        }
        last = now;
    }
}
