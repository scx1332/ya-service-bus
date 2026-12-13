use actix::prelude::*;
use futures::{
    channel::{mpsc, oneshot},
    prelude::*,
    stream::SplitSink,
};
use semver::Version;
use std::{
    collections::{HashMap, VecDeque},
    convert::TryInto,
    pin::Pin,
    task::{Poll, Waker},
};

use ya_sb_proto::codec::{GsbMessage, ProtocolError};
use ya_sb_proto::{
    flow, BroadcastReplyCode, BroadcastRequest, CallCancel, CallCredit, CallReply, CallReplyCode,
    CallReplyType, CallRequest, RegisterReplyCode, RegisterRequest, SubscribeReplyCode,
    SubscribeRequest, UnregisterReplyCode, UnregisterRequest, UnsubscribeReplyCode,
    UnsubscribeRequest,
};
use ya_sb_util::writer::*;

use crate::local_router::router;
use crate::Error;
use crate::{ResponseChunk, RpcRawCall, RpcRawStreamCall};

fn gen_id() -> u64 {
    use rand::Rng;

    let mut rng = rand::thread_rng();

    rng.gen::<u64>() & 0x001f_ffff_ffff_ffffu64
}

#[derive(Default, Clone)]
#[non_exhaustive]
pub struct ClientInfo {
    pub name: String,
    pub version: Option<Version>,
    pub instance_id: Vec<u8>,
}

impl ClientInfo {
    pub fn new(name: impl ToString) -> Self {
        ClientInfo {
            name: name.to_string(),
            version: Some(Version::parse(env!("CARGO_PKG_VERSION")).unwrap()),
            instance_id: uuid::Uuid::new_v4().as_bytes().to_vec(),
        }
    }
}

pub trait CallRequestHandler {
    type Reply: Stream<Item = Result<ResponseChunk, Error>> + Unpin;

    fn do_call(
        &mut self,
        request_id: String,
        caller: String,
        address: String,
        data: Vec<u8>,
        no_reply: bool,
    ) -> Self::Reply;

    fn handle_event(&mut self, caller: String, topic: String, data: Vec<u8>) {
        log::warn!("unhandled gsb event from: {}, to: {}", caller, topic,);
        log::trace!(
            "unhandled gsb event data: {:?}",
            String::from_utf8_lossy(data.as_ref())
        )
    }

    fn on_disconnect(&mut self) {}
}

impl ResponseChunk {
    #[inline]
    fn reply_type(&self) -> CallReplyType {
        match self {
            ResponseChunk::Full(_) => CallReplyType::Full,
            ResponseChunk::Part(_) => CallReplyType::Partial,
        }
    }

    #[inline]
    fn into_vec(self) -> Vec<u8> {
        match self {
            ResponseChunk::Full(v) => v,
            ResponseChunk::Part(v) => v,
        }
    }
}

#[derive(Default)]
pub struct LocalRouterHandler {
    disconnect_h: Option<Box<dyn FnOnce()>>,
}

impl LocalRouterHandler {
    pub fn new<F: FnOnce() + 'static>(disconnect_fn: F) -> Self {
        Self {
            disconnect_h: Some(Box::new(disconnect_fn)),
        }
    }
}

impl CallRequestHandler for LocalRouterHandler {
    type Reply = Pin<Box<dyn futures::Stream<Item = Result<ResponseChunk, Error>>>>;

    fn do_call(
        &mut self,
        _request_id: String,
        caller: String,
        address: String,
        data: Vec<u8>,
        no_reply: bool,
    ) -> Self::Reply {
        router()
            .lock()
            .unwrap()
            .forward_bytes_local(&address, &caller, data.as_ref(), no_reply)
            .boxed_local()
    }

    fn on_disconnect(&mut self) {
        if let Some(f) = self.disconnect_h.take() {
            f()
        };
    }
}

impl<
        R: futures::Stream<Item = Result<ResponseChunk, Error>> + Unpin,
        F: FnMut(String, String, String, Vec<u8>) -> R,
    > CallRequestHandler for F
{
    type Reply = R;

    fn do_call(
        &mut self,
        request_id: String,
        caller: String,
        address: String,
        data: Vec<u8>,
        _no_reply: bool,
    ) -> Self::Reply {
        self(request_id, caller, address, data)
    }
}

impl<
        R: futures::Stream<Item = Result<ResponseChunk, Error>> + Unpin,
        F1: FnMut(String, String, String, Vec<u8>) -> R,
        F2: FnMut(String, String, Vec<u8>),
    > CallRequestHandler for (F1, F2)
{
    type Reply = R;

    fn do_call(
        &mut self,
        request_id: String,
        caller: String,
        address: String,
        data: Vec<u8>,
        _no_reply: bool,
    ) -> Self::Reply {
        (self.0)(request_id, caller, address, data)
    }

    fn handle_event(&mut self, caller: String, topic: String, data: Vec<u8>) {
        (self.1)(caller, topic, data)
    }
}

type TransportWriter<W> = SinkWrite<GsbMessage, W>;
type ReplyQueue = VecDeque<oneshot::Sender<Result<(), Error>>>;
type Reply = Result<ResponseChunk, Error>;

/// The credit a streaming call asks for (see `docs/flow-control.md`):
/// `GSB_STREAM_WINDOW` bytes, by default `flow::DEFAULT_WINDOW`. With `0`
/// the calls of this process do not ask for flow control.
fn stream_window() -> u32 {
    std::env::var("GSB_STREAM_WINDOW")
        .ok()
        .and_then(|bytes| bytes.parse().ok())
        .unwrap_or(flow::DEFAULT_WINDOW)
        .min(flow::MAX_WINDOW)
}

/// A call made on this connection that waits for its replies.
struct PendingCall {
    reply: mpsc::Sender<Reply>,
    /// Set for a streaming call.
    stream: Option<Box<InStream>>,
}

/// The caller's side of a streaming call.
struct InStream {
    /// The credit the request asked for.
    window: u32,
    /// Whether the stream is under flow control, known from its first reply.
    flow: Option<bool>,
    /// What the handler may still send, as far as this side can tell.
    left: i64,
    /// What was handed over to the reader and not granted back yet.
    consumed: i64,
    /// Replies the reader has no room for yet, each with its cost.
    queue: VecDeque<(Reply, i64)>,
    /// The last reply came (it may still wait in the queue).
    ended: bool,
}

impl InStream {
    fn new(window: u32) -> Self {
        InStream {
            window,
            flow: None,
            left: window as i64,
            consumed: 0,
            queue: Default::default(),
            ended: false,
        }
    }
}

/// The handler's side of a streaming call under flow control.
struct OutStream {
    /// What the handler may still send; it sends while this is above zero.
    credit: i64,
    /// The handler's reply stream, when it waits for credit.
    waker: Option<Waker>,
    task: SpawnHandle,
}

struct Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin,
    H: CallRequestHandler,
{
    writer: TransportWriter<W>,
    register_reply: ReplyQueue,
    unregister_reply: ReplyQueue,
    subscribe_reply: ReplyQueue,
    unsubscribe_reply: ReplyQueue,
    call_reply: HashMap<String, PendingCall>,
    broadcast_reply: ReplyQueue,
    /// Calls under flow control that the handler of this connection serves.
    served: HashMap<String, OutStream>,
    stream_window: u32,
    handler: H,
    client_info: ClientInfo,
    server_info: Option<ya_sb_proto::Hello>,
}

impl<W, H> Unpin for Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
}

fn handle_reply<Ctx: ActorContext, F: FnOnce() -> Result<(), Error>>(
    cmd_type: &str,
    queue: &mut ReplyQueue,
    ctx: &mut Ctx,
    reply_msg: F,
) {
    if let Some(r) = queue.pop_front() {
        let _ = r.send(reply_msg());
    } else {
        log::error!("unmatched {} reply", cmd_type);
        ctx.stop()
    }
}

impl<W, H> EmptyBufferHandler for Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
}

impl<W, H> Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
    fn new(client_info: ClientInfo, w: W, handler: H, ctx: &mut <Self as Actor>::Context) -> Self {
        Connection {
            writer: SinkWrite::new(w, ctx),
            register_reply: Default::default(),
            unregister_reply: Default::default(),
            subscribe_reply: Default::default(),
            unsubscribe_reply: Default::default(),
            call_reply: Default::default(),
            broadcast_reply: Default::default(),
            served: Default::default(),
            stream_window: stream_window(),
            handler,
            client_info,
            server_info: Default::default(),
        }
    }

    /// Whether the router said it supports flow control.
    fn flow_control(&self) -> bool {
        self.server_info.as_ref().is_some_and(flow::supported)
    }

    fn handle_unregister_reply(
        &mut self,
        code: UnregisterReplyCode,
        ctx: &mut <Self as Actor>::Context,
    ) {
        handle_reply(
            "unregister",
            &mut self.unregister_reply,
            ctx,
            || match code {
                UnregisterReplyCode::UnregisteredOk => Ok(()),
                UnregisterReplyCode::NotRegistered => {
                    Err(Error::GsbBadRequest("unregister".to_string()))
                }
            },
        )
    }

    fn handle_broadcast_reply(
        &mut self,
        code: BroadcastReplyCode,
        msg: String,
        ctx: &mut <Self as Actor>::Context,
    ) {
        handle_reply("broadcast", &mut self.broadcast_reply, ctx, || match code {
            BroadcastReplyCode::BroadcastOk => Ok(()),
            BroadcastReplyCode::BroadcastBadRequest => Err(Error::GsbBadRequest(msg)),
        })
    }

    fn handle_register_reply(
        &mut self,
        code: RegisterReplyCode,
        msg: String,
        ctx: &mut <Self as Actor>::Context,
    ) {
        handle_reply("register", &mut self.register_reply, ctx, || match code {
            RegisterReplyCode::RegisteredOk => Ok(()),
            RegisterReplyCode::RegisterBadRequest => {
                log::warn!("bad request: {}", msg);
                Err(Error::GsbBadRequest(msg))
            }
            RegisterReplyCode::RegisterConflict => {
                log::warn!("already registered: {}", msg);
                Err(Error::GsbAlreadyRegistered(msg))
            }
        })
    }

    fn handle_subscribe_reply(
        &mut self,
        code: SubscribeReplyCode,
        msg: String,
        ctx: &mut <Self as Actor>::Context,
    ) {
        handle_reply("subscribe", &mut self.subscribe_reply, ctx, || match code {
            SubscribeReplyCode::SubscribedOk => Ok(()),
            SubscribeReplyCode::SubscribeBadRequest => {
                log::warn!("bad request: {}", msg);
                Err(Error::GsbBadRequest(msg))
            }
        })
    }

    fn handle_unsubscribe_reply(
        &mut self,
        code: UnsubscribeReplyCode,
        ctx: &mut <Self as Actor>::Context,
    ) {
        handle_reply(
            "unsubscribe",
            &mut self.unsubscribe_reply,
            ctx,
            || match code {
                UnsubscribeReplyCode::UnsubscribedOk => Ok(()),
                UnsubscribeReplyCode::NotSubscribed => {
                    Err(Error::GsbBadRequest("unsubscribed".to_string()))
                }
            },
        )
    }

    fn handle_call_request(
        &mut self,
        request_id: String,
        caller: String,
        address: String,
        data: Vec<u8>,
        credit: u32,
        ctx: &mut <Self as Actor>::Context,
    ) {
        log::trace!(
            "handling rpc call from = {}, to = {}, request_id={}, ",
            caller,
            address,
            request_id
        );
        // Under flow control the handler's replies are taken only while the
        // caller has given credit for them.
        let flow = credit > 0 && self.flow_control();
        let served_id = flow.then(|| request_id.clone());
        let eos_request_id = request_id.clone();
        let do_call = self
            .handler
            .do_call(request_id.clone(), caller, address, data, false)
            .into_actor(self)
            .fold(false, move |_got_eos, r, act: &mut Self, _ctx| {
                let stream_id = &request_id;
                let request_id = request_id.clone();
                let (got_eos, reply) = match r {
                    Ok(data) => {
                        let code = CallReplyCode::CallReplyOk as i32;
                        let reply_type = data.reply_type() as i32;
                        (
                            reply_type == 0,
                            CallReply {
                                request_id,
                                code,
                                reply_type,
                                data: data.into_vec(),
                                ..Default::default()
                            },
                        )
                    }
                    Err(e) => {
                        let code = CallReplyCode::ServiceFailure as i32;
                        let reply_type = Default::default();
                        let data = format!("{}", e).into_bytes();
                        (
                            true,
                            CallReply {
                                request_id,
                                code,
                                reply_type,
                                data,
                                ..Default::default()
                            },
                        )
                    }
                };
                let cost = flow::cost(&reply);
                // TODO: handle write error
                let _ = act.writer.write(GsbMessage::CallReply(reply));
                let credit = match flow && !got_eos && !act.spend_credit(stream_id, cost) {
                    true => future::Either::Right(CreditReady(stream_id.clone())),
                    false => future::Either::Left(fut::ready(())),
                };
                credit.map(move |(), _act, _ctx| got_eos)
            })
            .then(move |got_eos, act, _ctx| {
                if flow {
                    let _ = act.served.remove(&eos_request_id);
                }
                if !got_eos {
                    let _ = act.writer.write(GsbMessage::CallReply(CallReply {
                        request_id: eos_request_id,
                        code: 0,
                        reply_type: 0,
                        data: Default::default(),
                        ..Default::default()
                    }));
                }
                fut::ready(())
            });
        //do_call.spawn(ctx);
        // The handler is first polled after this function returns.
        let task = ctx.spawn(do_call);
        if let Some(request_id) = served_id {
            let stream = OutStream {
                credit: credit.min(flow::MAX_WINDOW) as i64,
                waker: None,
                task,
            };
            let _ = self.served.insert(request_id, stream);
        }
    }

    /// Takes the cost of a reply off the credit of its stream. Says whether
    /// the handler may send more.
    fn spend_credit(&mut self, request_id: &str, cost: i64) -> bool {
        match self.served.get_mut(request_id) {
            Some(stream) => {
                stream.credit -= cost;
                stream.credit > 0
            }
            // Cancelled.
            None => false,
        }
    }

    fn handle_credit(&mut self, request_id: &str, credit: u32) {
        if let Some(stream) = self.served.get_mut(request_id) {
            stream.credit = (stream.credit + credit as i64).min(flow::MAX_WINDOW as i64);
            if let Some(waker) = stream.waker.take() {
                waker.wake();
            }
        }
    }

    /// The caller of a stream is gone: drops the handler's reply stream.
    fn handle_cancel(&mut self, request_id: &str, ctx: &mut <Self as Actor>::Context) {
        if let Some(stream) = self.served.remove(request_id) {
            log::debug!("call {} cancelled by its caller", request_id);
            ctx.cancel_future(stream.task);
        }
    }

    fn handle_push_request(
        &mut self,
        request_id: String,
        caller: String,
        address: String,
        data: Vec<u8>,
        ctx: &mut <Self as Actor>::Context,
    ) {
        log::trace!(
            "handling push call from = {}, to = {}, request_id={}, ",
            caller,
            address,
            request_id
        );

        self.handler
            .do_call(request_id, caller, address, data, true)
            .into_actor(self)
            .fold((), move |_, _, _, _| fut::ready(()))
            .spawn(ctx);
    }

    fn handle_reply(
        &mut self,
        reply: CallReply,
        ctx: &mut <Self as Actor>::Context,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let cost = flow::cost(&reply);
        let CallReply {
            request_id,
            code,
            reply_type,
            data,
            flow_control,
        } = reply;
        log::trace!(
            "handling reply for request_id={}, code={}, reply_type={}",
            request_id,
            code,
            reply_type
        );

        let chunk = if reply_type == CallReplyType::Partial as i32 {
            ResponseChunk::Part(data)
        } else {
            ResponseChunk::Full(data)
        };

        let is_full = chunk.is_full();
        let flow_control = flow_control && self.flow_control();

        if let Some(pending) = self.call_reply.get_mut(&request_id) {
            let code: CallReplyCode = code.try_into()?;
            let item = match code {
                CallReplyCode::CallReplyOk => Ok(chunk),
                CallReplyCode::CallReplyBadRequest => {
                    Err(Error::GsbBadRequest(String::from_utf8(chunk.into_bytes())?))
                }
                CallReplyCode::ServiceFailure => {
                    Err(Error::GsbFailure(String::from_utf8(chunk.into_bytes())?))
                }
            };
            if let Some(stream) = pending.stream.as_mut() {
                // The first reply tells if the router and the handler took
                // the stream under flow control.
                if *stream.flow.get_or_insert(flow_control && stream.window > 0) {
                    self.queue_reply(request_id, item, cost, is_full, ctx);
                    return Ok(());
                }
            }
            // TODO: check error
            let mut r = pending.reply.clone();
            ctx.wait(
                async move {
                    let s = r.send(item);
                    s.await
                        .unwrap_or_else(|e| log::warn!("undelivered reply: {}", e))
                }
                .into_actor(self),
            );
        } else {
            log::debug!("unmatched call reply");
        }

        if is_full {
            let _ = self.call_reply.remove(&request_id);
        }

        Ok(())
    }

    /// A reply of a stream under flow control goes to the reader if it has
    /// room, else to the queue of the stream; the connection reads on
    /// either way. The queue cannot grow beyond the window, as the handler
    /// gets new credit only for what the reader was given (`delivered`).
    fn queue_reply(
        &mut self,
        request_id: String,
        item: Reply,
        cost: i64,
        last: bool,
        ctx: &mut <Self as Actor>::Context,
    ) {
        let (pending, stream) = match self.call_reply.get_mut(&request_id) {
            Some(PendingCall {
                reply,
                stream: Some(stream),
            }) => (reply, stream),
            _ => return,
        };
        if stream.ended {
            return;
        }
        // An error that ends the stream needs no credit: that is how the
        // router ends a stream whose handler is gone.
        let (item, cost) = if stream.left > 0 || (last && item.is_err()) {
            stream.left -= cost;
            stream.ended = last;
            (item, cost)
        } else {
            log::warn!("call {}: more replies than credit, dropping", request_id);
            stream.ended = true;
            let _ = self.writer.write(GsbMessage::CallCancel(CallCancel {
                request_id: request_id.clone(),
            }));
            let error = "flow control: more replies than credit";
            (Err(Error::GsbFailure(error.into())), 0)
        };
        if !stream.queue.is_empty() {
            return stream.queue.push_back((item, cost));
        }
        let last = stream.ended;
        match pending.try_send(item) {
            Ok(()) => self.delivered(&request_id, cost, last),
            Err(e) if e.is_full() => {
                stream.queue.push_back((e.into_inner(), cost));
                ctx.spawn(Deliver(request_id));
            }
            Err(_) => self.reader_gone(&request_id),
        }
    }

    /// The reader of a stream under flow control was given a reply: grants
    /// the handler as much again, once that is worth a message.
    fn delivered(&mut self, request_id: &str, cost: i64, last: bool) {
        if last {
            let _ = self.call_reply.remove(request_id);
            return;
        }
        if let Some(stream) = self
            .call_reply
            .get_mut(request_id)
            .and_then(|pending| pending.stream.as_mut())
        {
            stream.consumed += cost;
            if stream.consumed >= stream.window as i64 / 2 && !stream.ended {
                let credit = stream.consumed.min(u32::MAX as i64);
                stream.consumed -= credit;
                stream.left += credit;
                let _ = self.writer.write(GsbMessage::CallCredit(CallCredit {
                    request_id: request_id.into(),
                    credit: credit as u32,
                }));
            }
        }
    }

    /// The reader dropped a stream under flow control: its handler is told
    /// to stop, unless it is done already.
    fn reader_gone(&mut self, request_id: &str) {
        let ended = match self.call_reply.remove(request_id) {
            Some(pending) => pending.stream.is_some_and(|stream| stream.ended),
            None => return,
        };
        log::debug!("call {}: reply stream dropped by its reader", request_id);
        if !ended {
            let _ = self.writer.write(GsbMessage::CallCancel(CallCancel {
                request_id: request_id.into(),
            }));
        }
    }
}

/// Done when the handler of a call under flow control has credit again.
struct CreditReady(String);

impl<W, H> ActorFuture<Connection<W, H>> for CreditReady
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
    type Output = ();

    fn poll(
        self: Pin<&mut Self>,
        act: &mut Connection<W, H>,
        _ctx: &mut Context<Connection<W, H>>,
        task: &mut std::task::Context<'_>,
    ) -> Poll<()> {
        match act.served.get_mut(&self.0) {
            Some(stream) if stream.credit > 0 => Poll::Ready(()),
            Some(stream) => {
                stream.waker = Some(task.waker().clone());
                Poll::Pending
            }
            // The call was cancelled, and this future with it.
            None => Poll::Pending,
        }
    }
}

/// Hands the queued replies of a stream under flow control over to its
/// reader as it makes room. Runs while the queue is not empty.
struct Deliver(String);

impl<W, H> ActorFuture<Connection<W, H>> for Deliver
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
    type Output = ();

    fn poll(
        self: Pin<&mut Self>,
        act: &mut Connection<W, H>,
        _ctx: &mut Context<Connection<W, H>>,
        task: &mut std::task::Context<'_>,
    ) -> Poll<()> {
        let request_id = &self.0;
        loop {
            let (reply, stream) = match act.call_reply.get_mut(request_id) {
                Some(PendingCall {
                    reply,
                    stream: Some(stream),
                }) if !stream.queue.is_empty() => (reply, stream),
                _ => return Poll::Ready(()),
            };
            match reply.poll_ready(task) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(())) => (),
                Poll::Ready(Err(_)) => {
                    act.reader_gone(request_id);
                    return Poll::Ready(());
                }
            }
            let (item, cost) = stream.queue.pop_front().unwrap();
            let last = stream.ended && stream.queue.is_empty();
            match reply.start_send(item) {
                Ok(()) => act.delivered(request_id, cost, last),
                Err(_) => {
                    act.reader_gone(request_id);
                    return Poll::Ready(());
                }
            }
        }
    }
}

impl<W, H> Actor for Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        log::info!("started connection to gsb");
        let hello: ya_sb_proto::Hello = ya_sb_proto::Hello {
            name: self.client_info.name.clone(),
            version: self
                .client_info
                .version
                .as_ref()
                .map(|v| v.to_string())
                .unwrap_or_default(),
            instance_id: self.client_info.instance_id.clone(),
            capabilities: flow::CAPABILITY,
        };

        let _ = self.writer.write(GsbMessage::Hello(hello));
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        log::info!("stopped connection to gsb");
        // A reply stream cut short ends with an error, not as if complete.
        // What already came goes to its reader first; that may take as long
        // as the reader likes, so it does not happen here.
        for (_, pending) in self.call_reply.drain() {
            let stream = match pending.stream {
                Some(stream) => stream,
                None => continue,
            };
            let mut rest: Vec<Reply> = stream.queue.into_iter().map(|(item, _)| item).collect();
            if !stream.ended {
                let lost = "connection to the service bus lost";
                rest.push(Err(Error::GsbFailure(lost.into())));
            }
            if rest.is_empty() {
                continue;
            }
            let mut reply = pending.reply;
            let _ = Arbiter::current().spawn(async move {
                for item in rest {
                    if reply.send(item).await.is_err() {
                        break;
                    }
                }
            });
        }
        self.handler.on_disconnect();
    }
}

fn register_reply_code(code: i32) -> Option<RegisterReplyCode> {
    Some(match code {
        0 => RegisterReplyCode::RegisteredOk,
        400 => RegisterReplyCode::RegisterBadRequest,
        409 => RegisterReplyCode::RegisterConflict,
        _ => return None,
    })
}

fn unregister_reply_code(code: i32) -> Option<UnregisterReplyCode> {
    Some(match code {
        0 => UnregisterReplyCode::UnregisteredOk,
        404 => UnregisterReplyCode::NotRegistered,
        _ => return None,
    })
}

fn subscribe_reply_code(code: i32) -> Option<SubscribeReplyCode> {
    Some(match code {
        0 => SubscribeReplyCode::SubscribedOk,
        400 => SubscribeReplyCode::SubscribeBadRequest,
        _ => return None,
    })
}

fn unsubscribe_reply_code(code: i32) -> Option<UnsubscribeReplyCode> {
    Some(match code {
        0 => UnsubscribeReplyCode::UnsubscribedOk,
        404 => UnsubscribeReplyCode::NotSubscribed,
        _ => return None,
    })
}

fn broadcast_reply_code(code: i32) -> Option<BroadcastReplyCode> {
    Some(match code {
        0 => BroadcastReplyCode::BroadcastOk,
        400 => BroadcastReplyCode::BroadcastBadRequest,
        _ => return None,
    })
}

impl<W, H> StreamHandler<Result<GsbMessage, ProtocolError>> for Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
    fn handle(&mut self, item: Result<GsbMessage, ProtocolError>, ctx: &mut Self::Context) {
        if let Err(e) = item.as_ref() {
            log::error!("protocol error {}", e);
            ctx.stop();
            return;
        }

        match item.unwrap() {
            GsbMessage::RegisterReply(r) => {
                if let Some(code) = register_reply_code(r.code) {
                    self.handle_register_reply(code, r.message, ctx)
                } else {
                    log::error!("invalid reply code {}", r.code);
                    ctx.stop();
                }
            }
            GsbMessage::UnregisterReply(r) => {
                if let Some(code) = unregister_reply_code(r.code) {
                    self.handle_unregister_reply(code, ctx)
                } else {
                    log::error!("invalid unregister reply code {}", r.code);
                    ctx.stop();
                }
            }
            GsbMessage::SubscribeReply(r) => {
                if let Some(code) = subscribe_reply_code(r.code) {
                    self.handle_subscribe_reply(code, r.message, ctx)
                } else {
                    log::error!("invalid reply code {}", r.code);
                    ctx.stop();
                }
            }
            GsbMessage::UnsubscribeReply(r) => {
                if let Some(code) = unsubscribe_reply_code(r.code) {
                    self.handle_unsubscribe_reply(code, ctx)
                } else {
                    log::error!("invalid unsubscribe reply code {}", r.code);
                    ctx.stop();
                }
            }
            GsbMessage::BroadcastReply(r) => {
                if let Some(code) = broadcast_reply_code(r.code) {
                    self.handle_broadcast_reply(code, r.message, ctx)
                } else {
                    log::error!("invalid broadcast reply code {}", r.code);
                    ctx.stop();
                }
            }
            GsbMessage::CallRequest(r) => {
                if r.no_reply {
                    self.handle_push_request(r.request_id, r.caller, r.address, r.data, ctx)
                } else {
                    self.handle_call_request(
                        r.request_id,
                        r.caller,
                        r.address,
                        r.data,
                        r.credit,
                        ctx,
                    )
                }
            }
            GsbMessage::CallReply(r) => {
                if let Err(e) = self.handle_reply(r, ctx) {
                    log::error!("error on call reply processing: {}", e);
                    ctx.stop();
                }
            }
            GsbMessage::CallCredit(r) => self.handle_credit(&r.request_id, r.credit),
            GsbMessage::CallCancel(r) => self.handle_cancel(&r.request_id, ctx),
            GsbMessage::BroadcastRequest(r) => {
                self.handler.handle_event(r.caller, r.topic, r.data);
            }
            GsbMessage::Ping(_) => {
                if self.writer.write(GsbMessage::pong()).is_some() {
                    log::error!("error sending pong");
                    ctx.stop();
                }
            }
            GsbMessage::Hello(h) => {
                log::debug!("connected with server: {}/{}", h.name, h.version);
                if self.server_info.is_some() {
                    log::error!("invalid packet: {:?}", h);
                    ctx.stop();
                } else {
                    self.server_info = Some(h);
                }
            }
            m => {
                log::error!("unexpected gsb message: {:?}", m);
                ctx.stop();
            }
        }
    }
}

impl<W, H> io::WriteHandler<ProtocolError> for Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
    fn error(&mut self, err: ProtocolError, _ctx: &mut Self::Context) -> Running {
        log::error!("protocol error: {}", err);
        Running::Stop
    }
}

impl<W, H> Handler<RpcRawCall> for Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
    type Result = ActorResponse<Self, Result<Vec<u8>, Error>>;

    fn handle(&mut self, msg: RpcRawCall, _ctx: &mut Self::Context) -> Self::Result {
        let request_id = format!("{}", gen_id());
        let caller = msg.caller;
        let address = msg.addr;
        let data = msg.body;
        let no_reply = msg.no_reply;

        let rx = if no_reply {
            None
        } else {
            let (tx, rx) = mpsc::channel(1);
            let pending = PendingCall {
                reply: tx,
                stream: None,
            };
            let _ = self.call_reply.insert(request_id.clone(), pending);
            Some(rx)
        };

        log::trace!("handling caller (rpc): {}, addr:{}", caller, address);
        let _r = self.writer.write(GsbMessage::CallRequest(CallRequest {
            request_id,
            caller,
            address,
            data,
            no_reply,
            ..Default::default()
        }));

        match rx {
            Some(mut rx) => {
                let fetch_response = async move {
                    match futures::StreamExt::next(&mut rx).await {
                        Some(Ok(ResponseChunk::Full(data))) => Ok(data),
                        Some(Err(e)) => Err(e),
                        Some(Ok(ResponseChunk::Part(_))) => {
                            Err(Error::GsbFailure("streaming response".to_string()))
                        }
                        None => Err(Error::GsbFailure("unexpected EOS".to_string())),
                    }
                };
                ActorResponse::r#async(fetch_response.into_actor(self))
            }
            None => ActorResponse::reply(Ok(Vec::new())),
        }
    }
}

impl<W, H> Handler<RpcRawStreamCall> for Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
    type Result = ActorResponse<Self, Result<(), Error>>;

    fn handle(&mut self, msg: RpcRawStreamCall, _ctx: &mut Self::Context) -> Self::Result {
        let request_id = format!("{}", gen_id());
        // Asks for flow control, unless the router is known not to have it.
        let credit = match &self.server_info {
            Some(hello) if !flow::supported(hello) => 0,
            _ => self.stream_window,
        };
        let pending = PendingCall {
            reply: msg.reply,
            stream: Some(Box::new(InStream::new(credit))),
        };
        let _ = self.call_reply.insert(request_id.clone(), pending);
        let caller = msg.caller;
        let address = msg.addr;
        let data = msg.body;
        log::trace!("handling caller (stream): {}, addr:{}", caller, address);
        let _r = self.writer.write(GsbMessage::CallRequest(CallRequest {
            request_id,
            caller,
            address,
            data,
            no_reply: false,
            credit,
        }));
        ActorResponse::reply(Ok(()))
    }
}

fn send_cmd_async<A: Actor, W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static>(
    writer: &mut TransportWriter<W>,
    queue: &mut VecDeque<oneshot::Sender<Result<(), Error>>>,
    msg: GsbMessage,
) -> ActorResponse<A, Result<(), Error>> {
    let (tx, rx) = oneshot::channel();
    queue.push_back(tx);

    if writer.write(msg).is_some() {
        ActorResponse::reply(Err(Error::GsbFailure("no connection".into())))
    } else {
        ActorResponse::r#async(fut::wrap_future(async move {
            rx.await.map_err(|_| Error::Cancelled)??;
            Ok(())
        }))
    }
}

struct Bind {
    addr: String,
}

impl Message for Bind {
    type Result = Result<(), Error>;
}

impl<W, H> Handler<Bind> for Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
    type Result = ActorResponse<Self, Result<(), Error>>;

    fn handle(&mut self, msg: Bind, _ctx: &mut Self::Context) -> Self::Result {
        let service_id = msg.addr;
        send_cmd_async(
            &mut self.writer,
            &mut self.register_reply,
            GsbMessage::RegisterRequest(RegisterRequest { service_id }),
        )
    }
}

struct Unbind {
    addr: String,
}

impl Message for Unbind {
    type Result = Result<(), Error>;
}

impl<W, H> Handler<Unbind> for Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
    type Result = ActorResponse<Self, Result<(), Error>>;

    fn handle(&mut self, msg: Unbind, _ctx: &mut Self::Context) -> Self::Result {
        let service_id = msg.addr;
        send_cmd_async(
            &mut self.writer,
            &mut self.unregister_reply,
            GsbMessage::UnregisterRequest(UnregisterRequest { service_id }),
        )
    }
}

struct Subscribe {
    topic: String,
}

impl Message for Subscribe {
    type Result = Result<(), Error>;
}

impl<W, H> Handler<Subscribe> for Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
    type Result = ActorResponse<Self, Result<(), Error>>;

    fn handle(&mut self, msg: Subscribe, _ctx: &mut Self::Context) -> Self::Result {
        let topic = msg.topic;
        send_cmd_async(
            &mut self.writer,
            &mut self.subscribe_reply,
            GsbMessage::SubscribeRequest(SubscribeRequest { topic }),
        )
    }
}

struct Unsubscribe {
    topic: String,
}

impl Message for Unsubscribe {
    type Result = Result<(), Error>;
}

impl<W, H> Handler<Unsubscribe> for Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
    type Result = ActorResponse<Self, Result<(), Error>>;

    fn handle(&mut self, msg: Unsubscribe, _ctx: &mut Self::Context) -> Self::Result {
        let topic = msg.topic;
        send_cmd_async(
            &mut self.writer,
            &mut self.unsubscribe_reply,
            GsbMessage::UnsubscribeRequest(UnsubscribeRequest { topic }),
        )
    }
}

pub struct BcastCall {
    pub caller: String,
    pub topic: String,
    pub body: Vec<u8>,
}

impl Message for BcastCall {
    type Result = Result<(), Error>;
}

impl<W, H> Handler<BcastCall> for Connection<W, H>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
{
    type Result = ActorResponse<Self, Result<(), Error>>;

    fn handle(&mut self, msg: BcastCall, _ctx: &mut Self::Context) -> Self::Result {
        let caller = msg.caller;
        let topic = msg.topic;
        let data = msg.body;
        send_cmd_async(
            &mut self.writer,
            &mut self.broadcast_reply,
            GsbMessage::BroadcastRequest(BroadcastRequest {
                caller,
                topic,
                data,
            }),
        )
    }
}

pub struct ConnectionRef<
    Transport: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    H: CallRequestHandler + 'static,
>(Addr<Connection<SplitSink<Transport, GsbMessage>, H>>);

impl<
        Transport: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
        H: CallRequestHandler + 'static,
    > Unpin for ConnectionRef<Transport, H>
{
}

impl<
        Transport: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
        H: CallRequestHandler + 'static,
    > Clone for ConnectionRef<Transport, H>
{
    fn clone(&self) -> Self {
        ConnectionRef(self.0.clone())
    }
}

impl<
        Transport: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
        H: CallRequestHandler + Unpin + 'static,
    > ConnectionRef<Transport, H>
{
    pub fn bind(
        &self,
        addr: impl Into<String>,
    ) -> impl Future<Output = Result<(), Error>> + 'static {
        let addr = addr.into();
        log::trace!("Binding remote service '{}'", addr);
        self.0.send(Bind { addr: addr.clone() }).then(|v| async {
            log::trace!("send bind result: {:?}", v);
            v.map_err(|e| Error::from_addr(addr, e))?
        })
    }

    pub fn unbind(
        &self,
        addr: impl Into<String>,
    ) -> impl Future<Output = Result<(), Error>> + 'static {
        let addr = addr.into();
        self.0.send(Unbind { addr: addr.clone() }).then(|v| async {
            log::trace!("send unbind result: {:?}", v);
            v.map_err(|e| Error::from_addr(addr, e))?
        })
    }

    pub fn subscribe(
        &self,
        topic: impl Into<String>,
    ) -> impl Future<Output = Result<(), Error>> + 'static {
        let topic = topic.into();
        let fut = self.0.send(Subscribe {
            topic: topic.clone(),
        });
        async move {
            fut.await
                .map_err(|e| Error::from_addr(format!("subscribing {}", topic), e))?
        }
    }

    pub fn unsubscribe(
        &self,
        topic: impl Into<String>,
    ) -> impl Future<Output = Result<(), Error>> + 'static {
        let topic = topic.into();
        let fut = self.0.send(Unsubscribe {
            topic: topic.clone(),
        });
        async move {
            fut.await
                .map_err(|e| Error::from_addr(format!("unsubscribing {}", topic), e))?
        }
    }

    pub fn broadcast(
        &self,
        caller: impl Into<String>,
        topic: impl Into<String>,
        body: Vec<u8>,
    ) -> impl Future<Output = Result<(), Error>> + 'static {
        let topic = topic.into();
        let fut = self.0.send(BcastCall {
            caller: caller.into(),
            topic: topic.clone(),
            body,
        });
        async move {
            fut.await
                .map_err(|e| Error::from_addr(format!("broadcasting {}", topic), e))?
        }
    }

    pub fn call(
        &self,
        caller: impl Into<String>,
        addr: impl Into<String>,
        body: impl Into<Vec<u8>>,
        no_reply: bool,
    ) -> impl Future<Output = Result<Vec<u8>, Error>> {
        let addr = addr.into();
        self.0
            .send(RpcRawCall {
                caller: caller.into(),
                addr: addr.clone(),
                body: body.into(),
                no_reply,
            })
            .then(|v| async { v.map_err(|e| Error::from_addr(addr, e))? })
    }

    pub fn call_streaming(
        &self,
        caller: impl Into<String>,
        addr: impl Into<String>,
        body: impl Into<Vec<u8>>,
    ) -> impl Stream<Item = Result<ResponseChunk, Error>> {
        let addr = addr.into();
        let (tx, rx) = futures::channel::mpsc::channel(16);

        let args = RpcRawStreamCall {
            caller: caller.into(),
            addr: addr.clone(),
            body: body.into(),
            reply: tx.clone(),
        };
        let connection = self.0.clone();
        let _ = Arbiter::current().spawn(async move {
            let mut tx = tx;
            match connection.send(args).await {
                Ok(Ok(())) => (),
                Ok(Err(e)) => {
                    tx.send(Err(e))
                        .await
                        .unwrap_or_else(|e| log::error!("fail: {}", e));
                }
                Err(e) => {
                    tx.send(Err(Error::from_addr(addr, e)))
                        .await
                        .unwrap_or_else(|e| log::error!("fail: {}", e));
                }
            }
        });
        rx
    }

    pub fn connected(&self) -> bool {
        self.0.connected()
    }
}

pub fn connect<Transport, H>(
    client_info: ClientInfo,
    transport: Transport,
) -> ConnectionRef<Transport, H>
where
    Transport: Sink<GsbMessage, Error = ProtocolError>
        + Stream<Item = Result<GsbMessage, ProtocolError>>
        + Unpin
        + 'static,
    H: CallRequestHandler + 'static + Default + Unpin,
{
    connect_with_handler(client_info, transport, Default::default())
}

pub fn connect_with_handler<Transport, H>(
    client_info: ClientInfo,
    transport: Transport,
    handler: H,
) -> ConnectionRef<Transport, H>
where
    Transport: Sink<GsbMessage, Error = ProtocolError>
        + Stream<Item = Result<GsbMessage, ProtocolError>>
        + Unpin
        + 'static,
    H: CallRequestHandler + 'static,
{
    let (split_sink, split_stream) = transport.split();
    ConnectionRef(Connection::create(move |ctx| {
        let _h = Connection::add_stream(split_stream, ctx);
        Connection::new(client_info, split_sink, handler, ctx)
    }))
}

pub type TcpTransport =
    tokio_util::codec::Framed<tokio::net::TcpStream, ya_sb_proto::codec::GsbMessageCodec>;

pub async fn tcp(addr: impl tokio::net::ToSocketAddrs) -> Result<TcpTransport, std::io::Error> {
    let s = tokio::net::TcpStream::connect(addr).await?;
    // Messages are written whole; Nagle would hold a small one back until the
    // previous one is acknowledged (about 40 ms with delayed ACKs).
    s.set_nodelay(true)?;
    Ok(tokio_util::codec::Framed::new(
        s,
        ya_sb_proto::codec::GsbMessageCodec::default(),
    ))
}

#[cfg(feature = "tls")]
mod tls {
    use rustls::pki_types::ServerName;
    use std::sync::Arc;
    use tokio::net::TcpStream;
    use tokio_rustls::client::TlsStream;
    use ya_sb_proto::codec::GsbMessageCodec;
    pub use ya_sb_util::tls::CertHash;
    use ya_sb_util::tls::HashVerifier;

    pub type TlsTransport = tokio_util::codec::Framed<TlsStream<TcpStream>, GsbMessageCodec>;

    pub async fn tls(
        addr: impl tokio::net::ToSocketAddrs,
        cert_hash: CertHash,
    ) -> Result<TlsTransport, std::io::Error> {
        let v = Arc::new(HashVerifier::new(cert_hash));

        let connector = tokio_rustls::TlsConnector::from(Arc::new(
            rustls::ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(v)
                .with_no_client_auth(),
        ));
        let sock = TcpStream::connect(&addr).await?;
        sock.set_nodelay(true)?;
        let io = connector
            .connect(ServerName::IpAddress(sock.peer_addr()?.ip().into()), sock)
            .await?;
        let framed = tokio_util::codec::Framed::new(io, GsbMessageCodec::default());

        Ok(framed)
    }
}

#[cfg(feature = "tls")]
pub use tls::*;

#[cfg(unix)]
mod unix {

    use super::*;
    use std::task::Poll;

    pub type UnixTransport =
        tokio_util::codec::Framed<tokio::net::UnixStream, ya_sb_proto::codec::GsbMessageCodec>;

    pub async fn unix<P>(path: P) -> Result<UnixTransport, std::io::Error>
    where
        P: AsRef<std::path::Path>,
    {
        let s = tokio::net::UnixStream::connect(path).await?;
        Ok(tokio_util::codec::Framed::new(
            s,
            ya_sb_proto::codec::GsbMessageCodec::default(),
        ))
    }

    /// This trait exists to annotate the return type of Transport::inner()
    trait ITransport:
        Sink<GsbMessage, Error = ProtocolError>
        + Stream<Item = Result<GsbMessage, ProtocolError>>
        + Unpin
        + 'static
    {
    }

    impl ITransport for TcpTransport {}
    impl ITransport for UnixTransport {}

    pub enum Transport {
        Tcp(TcpTransport),
        Unix(UnixTransport),
    }

    impl Transport {
        fn inner(self: Pin<&mut Self>) -> Pin<&mut dyn ITransport> {
            match self.get_mut() {
                Transport::Tcp(tcp_transport) => Pin::new(tcp_transport),
                Transport::Unix(unix_transport) => Pin::new(unix_transport),
            }
        }
    }

    impl Sink<GsbMessage> for Transport {
        type Error = ProtocolError;

        fn poll_ready(
            self: Pin<&mut Self>,
            cx: &mut core::task::Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.inner().poll_ready(cx)
        }

        fn start_send(self: Pin<&mut Self>, item: GsbMessage) -> Result<(), Self::Error> {
            self.inner().start_send(item)
        }

        fn poll_flush(
            self: Pin<&mut Self>,
            cx: &mut core::task::Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.inner().poll_flush(cx)
        }

        fn poll_close(
            self: Pin<&mut Self>,
            cx: &mut core::task::Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.inner().poll_close(cx)
        }
    }

    impl Stream for Transport {
        type Item = Result<GsbMessage, ProtocolError>;

        fn poll_next(
            self: Pin<&mut Self>,
            cx: &mut core::task::Context<'_>,
        ) -> Poll<Option<Self::Item>> {
            self.inner().poll_next(cx)
        }
    }

    impl Unpin for Transport {}

    pub async fn transport(addr: ya_sb_proto::GsbAddr) -> Result<Transport, std::io::Error> {
        match addr {
            ya_sb_proto::GsbAddr::Tcp(addr) => Ok(Transport::Tcp(tcp(addr).await?)),
            ya_sb_proto::GsbAddr::Unix(path) => Ok(Transport::Unix(unix(path).await?)),
        }
    }
}

#[cfg(unix)]
pub use unix::*;

#[cfg(not(unix))]
pub type Transport = TcpTransport;

#[cfg(not(unix))]
pub async fn transport(addr: ya_sb_proto::GsbAddr) -> Result<TcpTransport, std::io::Error> {
    match addr {
        ya_sb_proto::GsbAddr::Tcp(addr) => Ok(tcp(addr).await?),
        ya_sb_proto::GsbAddr::Unix(_) => panic!("Unix sockets not supported on this OS"),
    }
}
