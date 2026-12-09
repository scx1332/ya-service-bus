//! Flow control of streams between peers with and without it
//! (`docs/flow-control.md`): every mix of the handler's client, the router
//! and the caller's client from this tree ("new") and from the last
//! revision without flow control ("old"). The old side is the old code
//! itself, built from the `*-old` dev-dependencies, not a model of it.
//!
//! Flow control takes all three. Any other mix has to work as it always
//! did, and an old peer must never get a message it cannot parse: it would
//! close the connection.
#![cfg(unix)]

mod common;

use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::future::LocalBoxFuture;
use futures::prelude::*;
use futures::stream::LocalBoxStream;
use tokio::net::UnixStream;
use tokio::time::{sleep, timeout};
use tokio_util::bytes::BytesMut;
use tokio_util::codec::{Decoder, Encoder, Framed};

use ya_sb_proto as new_proto;
use ya_sb_proto_old as old_proto;

use common::{chunk, held_by_a_stopped_reader, index, settled, CHUNK, WAIT};

const QUIET: Duration = Duration::from_millis(300);

/// A reply of either version of the client library.
#[derive(Debug)]
enum Reply {
    Part(Vec<u8>),
    Full(Vec<u8>),
}

type Replies = LocalBoxStream<'static, Result<Reply, String>>;

/// A connection of either version of the client library.
trait Peer {
    fn connected(&self) -> bool;
    fn call(
        &self,
        address: &str,
        data: Vec<u8>,
    ) -> LocalBoxFuture<'static, Result<Vec<u8>, String>>;
    fn stream(&self, address: &str) -> Replies;
}

macro_rules! version {
    ($version:ident, $bus:ident, $router:ident) => {
        mod $version {
            use super::*;
            use $bus::connection::{
                self, CallRequestHandler, ClientInfo, ConnectionRef, UnixTransport,
            };
            use $bus::{Error, ResponseChunk};

            impl<H: CallRequestHandler + Unpin + 'static> Peer for ConnectionRef<UnixTransport, H> {
                fn connected(&self) -> bool {
                    ConnectionRef::connected(self)
                }

                fn call(
                    &self,
                    address: &str,
                    data: Vec<u8>,
                ) -> LocalBoxFuture<'static, Result<Vec<u8>, String>> {
                    ConnectionRef::call(self, "test", address.to_string(), data, false)
                        .map_err(|e| e.to_string())
                        .boxed_local()
                }

                fn stream(&self, address: &str) -> Replies {
                    ConnectionRef::call_streaming(self, "test", address.to_string(), Vec::new())
                        .map(|reply| match reply {
                            Ok(ResponseChunk::Part(data)) => Ok(Reply::Part(data)),
                            Ok(ResponseChunk::Full(data)) => Ok(Reply::Full(data)),
                            Err(e) => Err(e.to_string()),
                        })
                        .boxed_local()
                }
            }

            pub async fn router(path: &Path) {
                let config = $router::RouterConfig::default();
                let server = $router::InstanceConfig::new(config);
                actix_rt::spawn(server.bind_unix(path).await.unwrap());
            }

            /// A connection that serves `service`: `n` replies of `CHUNK`
            /// bytes to a call of `.../stream`, counted in `produced`; any
            /// other call gets its body back.
            pub async fn peer(
                path: &Path,
                service: &str,
                n: usize,
                produced: Arc<AtomicUsize>,
            ) -> Box<dyn Peer> {
                type Replies = LocalBoxStream<'static, Result<ResponseChunk, Error>>;
                let handler = move |_: String, _: String, address: String, data: Vec<u8>| {
                    let produced = produced.clone();
                    let replies: Replies = match address.ends_with("/stream") {
                        true => stream::iter(0..n)
                            .map(move |i| {
                                produced.fetch_add(1, Ordering::SeqCst);
                                Ok(ResponseChunk::Part(chunk(i)))
                            })
                            .boxed_local(),
                        false => stream::once(future::ok(ResponseChunk::Full(data))).boxed_local(),
                    };
                    replies
                };
                let transport = connection::unix(path).await.unwrap();
                let connection =
                    connection::connect_with_handler(ClientInfo::new("peer"), transport, handler);
                connection.bind(service).await.unwrap();
                Box::new(connection)
            }
        }
    };
}

version!(old, ya_service_bus_old, ya_sb_router_old);
version!(new, ya_service_bus, ya_sb_router);

#[derive(Clone, Copy, Debug, PartialEq)]
enum Version {
    Old,
    New,
}
use Version::*;

async fn router(version: Version) -> (tempfile::TempDir, std::path::PathBuf) {
    let _ = env_logger::builder().is_test(true).try_init();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gsb.sock");
    match version {
        Old => old::router(&path).await,
        New => new::router(&path).await,
    }
    (dir, path)
}

async fn peer(
    version: Version,
    path: &Path,
    service: &str,
    n: usize,
    produced: &Arc<AtomicUsize>,
) -> Box<dyn Peer> {
    match version {
        Old => old::peer(path, service, n, produced.clone()).await,
        New => new::peer(path, service, n, produced.clone()).await,
    }
}

async fn expect_parts(replies: &mut Replies, range: Range<usize>) {
    for i in range {
        match timeout(WAIT, replies.next()).await {
            Ok(Some(Ok(Reply::Part(data)))) => {
                assert_eq!((index(&data), data.len()), (i, CHUNK));
                assert!(data[8..].iter().all(|b| *b == (i % 251) as u8));
            }
            reply => panic!("instead of reply {}: {:?}", i, reply.map(|r| r.is_some())),
        }
    }
}

async fn expect_end(replies: &mut Replies) {
    match timeout(WAIT, replies.next()).await {
        Ok(Some(Ok(Reply::Full(data)))) if data.is_empty() => (),
        reply => panic!("instead of the end: {:?}", reply.map(|r| r.is_some())),
    }
    assert!(timeout(WAIT, replies.next()).await.unwrap().is_none());
}

/// One handler, one router, one caller, each old or new: calls and streams
/// work, a reader that stops or drops its stream costs no connection, and
/// the handler is held back by its reader exactly when all three are new.
async fn mix(handler_version: Version, router_version: Version, caller_version: Version) {
    const N: usize = 300; // 19 MiB
    let flow_control = [handler_version, router_version, caller_version] == [New; 3];
    let (_dir, path) = router(router_version).await;
    let produced = Arc::new(AtomicUsize::new(0));
    let handler = peer(handler_version, &path, "/h", N, &produced).await;
    let caller = peer(caller_version, &path, "/c", N, &Default::default()).await;

    // Calls with one reply, both ways.
    assert_eq!(caller.call("/h/echo", vec![1, 2]).await, Ok(vec![1, 2]));
    assert_eq!(handler.call("/c/echo", vec![3]).await, Ok(vec![3]));

    // A stream whose reader stops for a while.
    let mut replies = caller.stream("/h/stream");
    expect_parts(&mut replies, 0..3).await;
    sleep(Duration::from_secs(1)).await;
    let made = settled(&produced, QUIET).await;
    match flow_control {
        true => assert!(made <= 3 + held_by_a_stopped_reader(16), "{} made", made),
        // As it always was: nothing holds the handler back.
        false => assert_eq!(made, N),
    }
    expect_parts(&mut replies, 3..N).await;
    expect_end(&mut replies).await;
    assert_eq!(produced.swap(0, Ordering::SeqCst), N);

    // A stream dropped by its reader.
    let mut replies = caller.stream("/h/stream");
    expect_parts(&mut replies, 0..3).await;
    drop(replies);
    let made = settled(&produced, QUIET).await;
    match flow_control {
        true => assert!(
            made <= 3 + 2 * held_by_a_stopped_reader(16),
            "{} made",
            made
        ),
        // As it always was: nobody tells the handler.
        false => assert_eq!(made, N),
    }

    // Nobody lost its connection over any of that.
    assert!(handler.connected() && caller.connected());
    assert_eq!(caller.call("/h/echo", vec![4]).await, Ok(vec![4]));
    assert_eq!(handler.call("/c/echo", vec![5]).await, Ok(vec![5]));
    // Streams go on, in the other direction too.
    let mut replies = caller.stream("/h/stream");
    let mut back = handler.stream("/c/stream");
    future::join(
        async {
            expect_parts(&mut replies, 0..N).await;
            expect_end(&mut replies).await;
        },
        async {
            expect_parts(&mut back, 0..N).await;
            expect_end(&mut back).await;
        },
    )
    .await;
    assert!(handler.connected() && caller.connected());
}

macro_rules! mixes {
    ($($name:ident: $handler:ident, $router:ident, $caller:ident;)*) => {
        $(
            #[actix_rt::test]
            async fn $name() {
                mix($handler, $router, $caller).await
            }
        )*
    };
}

mixes! {
    new_handler_new_router_new_caller: New, New, New;
    new_handler_new_router_old_caller: New, New, Old;
    new_handler_old_router_new_caller: New, Old, New;
    new_handler_old_router_old_caller: New, Old, Old;
    old_handler_new_router_new_caller: Old, New, New;
    old_handler_new_router_old_caller: Old, New, Old;
    old_handler_old_router_new_caller: Old, Old, New;
    old_handler_old_router_old_caller: Old, Old, Old;
}

/// Old and new handlers and callers on one router, with a stream between
/// each pair at the same time and readers that stop for a while: each
/// stream arrives whole and in order.
async fn old_and_new_peers_on_one_router(router_version: Version) {
    const N: usize = 150;
    let (_dir, path) = router(router_version).await;
    let produced = Default::default();
    let handlers = [
        peer(Old, &path, "/h0", N, &produced).await,
        peer(New, &path, "/h1", N, &produced).await,
    ];
    let callers = [
        peer(Old, &path, "/c0", N, &produced).await,
        peer(New, &path, "/c1", N, &produced).await,
    ];

    let streams = (0..8).map(|i| {
        let mut replies = callers[i % 2].stream(&format!("/h{}/stream", i / 2 % 2));
        async move {
            expect_parts(&mut replies, 0..i + 1).await;
            sleep(Duration::from_millis(200 * i as u64)).await;
            expect_parts(&mut replies, i + 1..N).await;
            expect_end(&mut replies).await;
        }
    });
    future::join_all(streams).await;
    for peer in handlers.iter().chain(&callers) {
        assert!(peer.connected());
    }
    assert_eq!(produced.load(Ordering::SeqCst), 8 * N);
}

#[actix_rt::test]
async fn old_and_new_peers_on_a_new_router() {
    old_and_new_peers_on_one_router(New).await
}

#[actix_rt::test]
async fn old_and_new_peers_on_an_old_router() {
    old_and_new_peers_on_one_router(Old).await
}

// ---------------------------------------------------------------------
// Frame by frame: a peer that reads with the old codec, which fails on a
// message it does not know.
// ---------------------------------------------------------------------

type OldRaw = Framed<UnixStream, old_proto::codec::GsbMessageCodec>;
use old_proto::codec::GsbMessage as OldMessage;

async fn old_raw_connect(path: &Path) -> OldRaw {
    let mut raw = Framed::new(
        UnixStream::connect(path).await.unwrap(),
        old_proto::codec::GsbMessageCodec::default(),
    );
    let hello = old_proto::Hello {
        name: "old".into(),
        version: "0.0.0".into(),
        instance_id: vec![1; 16],
    };
    raw.send(OldMessage::Hello(hello)).await.unwrap();
    match raw.next().await {
        Some(Ok(OldMessage::Hello(_))) => raw,
        _ => panic!("no hello from the router"),
    }
}

/// The next message as the old codec reads it, if one comes in `time`.
/// Pings are answered on the way.
async fn old_next(raw: &mut OldRaw, time: Duration) -> Option<OldMessage> {
    let deadline = tokio::time::Instant::now() + time;
    loop {
        match tokio::time::timeout_at(deadline, raw.next()).await {
            Ok(Some(Ok(OldMessage::Ping(_)))) => raw.send(OldMessage::pong()).await.unwrap(),
            Ok(Some(Ok(message))) => return Some(message),
            Ok(Some(Err(e))) => panic!("the old codec cannot read a message: {}", e),
            Ok(None) => panic!("connection closed"),
            Err(_) => return None,
        }
    }
}

fn old_reply(request_id: &str, reply_type: old_proto::CallReplyType, data: Vec<u8>) -> OldMessage {
    OldMessage::CallReply(old_proto::CallReply {
        request_id: request_id.into(),
        code: 0,
        reply_type: reply_type as i32,
        data,
    })
}

/// A new router sends an old handler nothing but what it knows, whatever a
/// new caller does: ask for flow control, drop its stream, go away.
#[actix_rt::test]
async fn an_old_handler_gets_only_messages_it_knows() {
    const N: usize = 60; // more than three windows
    let (_dir, path) = router(New).await;
    let mut handler = old_raw_connect(&path).await;
    let register = old_proto::RegisterRequest {
        service_id: "/h".into(),
    };
    handler
        .send(OldMessage::RegisterRequest(register))
        .await
        .unwrap();
    match old_next(&mut handler, WAIT).await {
        Some(OldMessage::RegisterReply(r)) if r.code == 0 => (),
        m => panic!("register: {:?}", m),
    }

    for dropped in [false, true] {
        let caller = common::caller(&path).await;
        let mut replies = caller.call_streaming("test", "/h/stream", Vec::new());
        let request_id = match old_next(&mut handler, WAIT).await {
            Some(OldMessage::CallRequest(r)) if r.address == "/h/stream" => r.request_id,
            m => panic!("instead of the call: {:?}", m),
        };
        // An old handler sends as it likes.
        for i in 0..N {
            let part = old_reply(&request_id, old_proto::CallReplyType::Partial, chunk(i));
            handler.send(part).await.unwrap();
        }
        common::expect_parts(&mut replies, 0..N / 2).await;
        match dropped {
            true => drop(replies),
            false => {
                common::expect_parts(&mut replies, N / 2..N).await;
                let end = old_reply(&request_id, old_proto::CallReplyType::Full, Vec::new());
                handler.send(end).await.unwrap();
                common::expect_end(&mut replies).await;
            }
        }
        drop(caller);
        assert!(old_next(&mut handler, 2 * QUIET).await.is_none());
    }
}

/// An old caller gets replies it can read from a new router and a new
/// handler, and the stream as it always did: all at once.
#[actix_rt::test]
async fn an_old_caller_gets_only_messages_it_knows() {
    const N: usize = 60;
    let (_dir, path) = router(New).await;
    let produced = Arc::new(AtomicUsize::new(0));
    let handler = common::serve(&path, "/h", common::stream_or_echo(N, &produced)).await;
    let mut caller = old_raw_connect(&path).await;

    let request = old_proto::CallRequest {
        caller: "test".into(),
        address: "/h/stream".into(),
        request_id: "s1".into(),
        data: Vec::new(),
        no_reply: false,
    };
    caller.send(OldMessage::CallRequest(request)).await.unwrap();
    sleep(QUIET).await;
    assert_eq!(produced.load(Ordering::SeqCst), N);
    for i in 0..N + 1 {
        match old_next(&mut caller, WAIT).await {
            Some(OldMessage::CallReply(r)) if r.request_id == "s1" && r.code == 0 => match i {
                N => assert!(r.reply_type == 0 && r.data.is_empty()),
                i => assert!(r.reply_type == 1 && index(&r.data) == i && r.data.len() == CHUNK),
            },
            m => panic!("instead of reply {}: {:?}", i, m.is_some()),
        }
    }
    assert!(old_next(&mut caller, QUIET).await.is_none());
    assert!(handler.connected());
}

// ---------------------------------------------------------------------
// The encoding itself.
// ---------------------------------------------------------------------

fn new_frame(message: new_proto::codec::GsbMessage) -> BytesMut {
    let mut frame = BytesMut::new();
    new_proto::codec::GsbMessageCodec::default()
        .encode(message, &mut frame)
        .unwrap();
    frame
}

fn old_frame(message: OldMessage) -> BytesMut {
    let mut frame = BytesMut::new();
    old_proto::codec::GsbMessageCodec::default()
        .encode(message, &mut frame)
        .unwrap();
    frame
}

fn read_as_old(mut frame: BytesMut) -> Result<OldMessage, old_proto::codec::ProtocolError> {
    let message = old_proto::codec::GsbMessageCodec::default().decode(&mut frame)?;
    assert!(frame.is_empty());
    Ok(message.expect("a whole frame"))
}

fn read_as_new(mut frame: BytesMut) -> new_proto::codec::GsbMessage {
    let message = new_proto::codec::GsbMessageCodec::default().decode(&mut frame);
    assert!(frame.is_empty());
    message.unwrap().expect("a whole frame")
}

/// The fields added to old messages are skipped by an old peer, and read
/// as "no flow control" when an old peer left them out.
#[test]
fn the_new_fields_of_old_messages_are_optional() {
    use new_proto::codec::GsbMessage as NewMessage;

    let hello = NewMessage::Hello(new_proto::Hello {
        name: "name".into(),
        version: "1.2.3".into(),
        instance_id: vec![7; 16],
        capabilities: new_proto::flow::CAPABILITY,
    });
    match read_as_old(new_frame(hello)).unwrap() {
        OldMessage::Hello(h) => {
            assert_eq!((h.name.as_str(), h.version.as_str()), ("name", "1.2.3"));
            assert_eq!(h.instance_id, vec![7; 16]);
            // Sent on by an old peer, the capability is gone.
            let hello = read_as_new(old_frame(OldMessage::Hello(h)));
            match hello {
                NewMessage::Hello(h) => assert!(!new_proto::flow::supported(&h)),
                m => panic!("{:?}", m),
            }
        }
        m => panic!("{:?}", m),
    }

    let request = NewMessage::CallRequest(new_proto::CallRequest {
        caller: "caller".into(),
        address: "/address".into(),
        request_id: "id".into(),
        data: vec![1, 2, 3],
        no_reply: false,
        credit: u32::MAX,
    });
    match read_as_old(new_frame(request)).unwrap() {
        OldMessage::CallRequest(r) => {
            assert_eq!(
                (r.caller.as_str(), r.address.as_str()),
                ("caller", "/address")
            );
            assert_eq!(
                (r.request_id.as_str(), r.data.as_slice()),
                ("id", &[1, 2, 3][..])
            );
            match read_as_new(old_frame(OldMessage::CallRequest(r))) {
                NewMessage::CallRequest(r) => assert_eq!(r.credit, 0),
                m => panic!("{:?}", m),
            }
        }
        m => panic!("{:?}", m),
    }

    let reply = NewMessage::CallReply(new_proto::CallReply {
        request_id: "id".into(),
        code: new_proto::CallReplyCode::ServiceFailure as i32,
        reply_type: new_proto::CallReplyType::Partial as i32,
        data: vec![4, 5],
        flow_control: true,
    });
    match read_as_old(new_frame(reply)).unwrap() {
        OldMessage::CallReply(r) => {
            assert_eq!(
                (r.request_id.as_str(), r.data.as_slice()),
                ("id", &[4, 5][..])
            );
            assert_eq!(r.code, old_proto::CallReplyCode::ServiceFailure as i32);
            assert_eq!(r.reply_type, old_proto::CallReplyType::Partial as i32);
            match read_as_new(old_frame(OldMessage::CallReply(r))) {
                NewMessage::CallReply(r) => assert!(!r.flow_control),
                m => panic!("{:?}", m),
            }
        }
        m => panic!("{:?}", m),
    }
}

/// Why the new messages go only to peers that announced flow control: an
/// old peer cannot read them, and closes its connection over that.
#[test]
fn an_old_peer_cannot_read_the_new_messages() {
    use new_proto::codec::GsbMessage as NewMessage;

    let credit = NewMessage::CallCredit(new_proto::CallCredit {
        request_id: "id".into(),
        credit: 1,
    });
    let cancel = NewMessage::CallCancel(new_proto::CallCancel {
        request_id: "id".into(),
    });
    for message in [credit, cancel] {
        match read_as_old(new_frame(message)) {
            Err(old_proto::codec::ProtocolError::UnrecognizedMessageType) => (),
            other => panic!("{:?}", other.map(|_| "read")),
        }
    }
}
