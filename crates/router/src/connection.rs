#![allow(clippy::map_entry)]

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fmt::Debug;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use actix::prelude::io::WriteHandler;
use actix::prelude::*;
use futures::channel::oneshot;
use futures::future::LocalBoxFuture;
use futures::prelude::*;
use futures::FutureExt;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::codec::{FramedRead, FramedWrite};

use ya_sb_proto::codec::{GsbMessage, GsbMessageDecoder, GsbMessageEncoder, ProtocolError};
use ya_sb_proto::*;
use ya_sb_util::writer;
use ya_sb_util::writer::EmptyBufferHandler;

use crate::connection::reader::InputHandler;
use crate::router::{IdBytes, InstanceConfig, NodeEvent, RouterRef};

mod reader;

pub type StreamWriter<Output> = FramedWrite<Output, GsbMessageEncoder>;

pub type ReplySender = tokio::sync::mpsc::UnboundedSender<ForwardCallResponse>;

#[derive(Message)]
#[rtype("()")]
pub struct DropConnection;

#[derive(Message)]
#[rtype("Result<(), oneshot::Canceled>")]
pub struct ForwardCallResponse {
    call_reply: CallReply,
}

#[derive(Message)]
#[rtype("Result<NodeInfo, anyhow::Error>")]
pub struct GetNodeInfo;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeInfo {
    pub identities: Vec<String>,
    pub seen: String,
    pub peer: String,
    pub session_id: String,
    pub id: Option<String>,
}

#[derive(Message)]
#[rtype("Result<(), oneshot::Canceled>")]
pub struct ForwardCallRequest {
    call_request: CallRequest,
    reply_to: ReplySender,
}

/// More credit from the caller of a stream under flow control, for the
/// connection of its handler (see `docs/flow-control.md`).
#[derive(Message)]
#[rtype("()")]
pub struct ForwardCallCredit {
    request_id: String,
    credit: u32,
}

/// The caller of a stream that asked for flow control gave it up, or is gone.
#[derive(Message)]
#[rtype("()")]
pub struct ForwardCallCancel {
    request_id: String,
}

/// A call forwarded to the peer of a connection, waiting for its replies.
struct PendingCall {
    reply_to: ReplySender,
    /// Set for a stream under flow control: what the handler may still
    /// send. It may send while this is above zero.
    credit: Option<i64>,
    /// Credit not passed on to the handler yet, as its connection is congested.
    unsent_credit: u32,
}

fn failure(request_id: String, message: &str, flow_control: bool) -> CallReply {
    let mut reply = CallReply {
        request_id,
        data: message.as_bytes().to_vec(),
        flow_control,
        ..Default::default()
    };
    reply.set_code(CallReplyCode::ServiceFailure);
    reply.set_reply_type(CallReplyType::Full);
    reply
}

pub struct Connection<
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    ConnInfo: Debug + Unpin + 'static,
> {
    config: Arc<InstanceConfig>,
    default_id: Option<String>,
    instance_id: Option<IdBytes>,
    router: RouterRef<W, ConnInfo>,
    services: HashSet<String>,
    output: writer::SinkWrite<GsbMessage, W>,
    reply_map: BTreeMap<String, PendingCall>,
    reply_to: ReplySender,
    hold_queue: VecDeque<(GsbMessage, oneshot::Sender<()>)>,
    topic_map: BTreeMap<String, SpawnHandle>,
    conn_info: ConnInfo,
    last_packet: Instant,
    /// The peer supports flow control of streaming replies.
    flow_control: bool,
    /// Calls of the peer that asked for flow control, and where they went.
    streams: BTreeMap<String, Addr<Self>>,
    /// Calls in `reply_map` with credit to pass on once the output drains.
    credit_backlog: Vec<String>,
}

impl<
        W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
        ConnInfo: Debug + Unpin + 'static,
    > Actor for Connection<W, ConnInfo>
{
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        log::debug!("[{:?}] connection started", self.conn_info);
        let _ = ctx.run_interval(self.config.ping_interval(), move |act, ctx| {
            let since_last = Instant::now().duration_since(act.last_packet);
            if since_last > act.config.ping_interval() / 2 {
                if since_last > act.config.ping_timeout() {
                    log::warn!(
                        "[{:?}] no data for {:?} killing connection",
                        act.conn_info,
                        since_last
                    );
                    ctx.stop();
                    return;
                }
                log::debug!(
                    "[{:?}] no data for: {:?}, sending ping (buffer={})",
                    act.conn_info,
                    since_last,
                    act.output.buffer_len()
                );
                act.output.write(GsbMessage::Ping(Default::default()));
            }
            let dead_replies: Vec<_> = act
                .reply_map
                .iter()
                .filter_map(|(request_id, pending)| {
                    if !pending.reply_to.is_closed() {
                        None
                    } else {
                        Some(request_id.clone())
                    }
                })
                .collect();
            for request_id in dead_replies {
                let pending = act.reply_map.remove(&request_id);
                log::debug!(
                    "[{:?}] removing dead reply map for {}",
                    act.conn_info,
                    request_id
                );
                // Its caller is gone; a handler under flow control is told.
                if pending.is_some_and(|pending| pending.credit.is_some()) {
                    act.output
                        .write(GsbMessage::CallCancel(CallCancel { request_id }));
                }
            }
        });
    }

    fn stopped(&mut self, ctx: &mut Self::Context) {
        self.cleanup(ctx);
        self.fail_pending_calls();
        for (request_id, handler) in std::mem::take(&mut self.streams) {
            handler.do_send(ForwardCallCancel { request_id });
        }
    }
}

impl<W, ConnInfo> Connection<W, ConnInfo>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    ConnInfo: Debug + Unpin + 'static,
{
    fn parse_node_id(service: &str) -> Option<String> {
        let mut it = service.split('/').fuse().skip(1).peekable();
        match (it.next(), it.next()) {
            (Some("net"), Some(id)) => Some(id.to_string()),
            _ => None,
        }
    }

    fn cleanup(&mut self, ctx: &mut <Self as Actor>::Context) {
        if let Some(instance_id) = self.instance_id.take() {
            log::trace!("[{:?}] cleanup connection", self.conn_info);
            let addr = ctx.address();
            let mut router = self.router.write();
            for service_id in self.services.drain() {
                router.unregister_service(&service_id, &addr);
            }
            router.remove_connection(instance_id, &addr);
            if let Some(default_id) = self.default_id.clone() {
                let _ = router.send_node_event(NodeEvent::Lost(default_id));
            }
        }
    }

    /// Calls forwarded to this connection that will not get a reply any more
    /// end with an error at their callers, instead of waiting for good.
    fn fail_pending_calls(&mut self) {
        for (request_id, pending) in std::mem::take(&mut self.reply_map) {
            let call_reply = failure(request_id, "lost connection", pending.credit.is_some());
            let _ = pending.reply_to.send(ForwardCallResponse { call_reply });
        }
    }

    /// Ends a stream whose handler sent a reply it had no credit for.
    fn overrun(&mut self, request_id: String, reply_to: ReplySender) {
        let _ = self.reply_map.remove(&request_id);
        log::warn!(
            "[{:?}] call {}: reply without credit, ending the stream",
            self.conn_info,
            request_id
        );
        let message = "flow control: reply without credit";
        let call_reply = failure(request_id.clone(), message, true);
        let _ = reply_to.send(ForwardCallResponse { call_reply });
        self.output
            .write(GsbMessage::CallCancel(CallCancel { request_id }));
    }

    fn send_reply(&mut self, reply: impl Into<GsbMessage>, _ctx: &mut <Self as Actor>::Context) {
        self.output.write(reply.into());
        log::trace!(
            "[{:?}] reply queued. size={}",
            self.conn_info,
            self.output.buffer_len()
        )
    }

    fn handle_call_request(
        &mut self,
        mut call_request: CallRequest,
        _ctx: &mut <Self as Actor>::Context,
    ) -> impl Future<Output = Result<(), CallReply>> + 'static {
        let request_id = call_request.request_id.clone();
        // Flow control is for a caller that announced it.
        if !self.flow_control {
            call_request.credit = 0;
        }

        if let Some(dst) = { self.router.read().resolve_node(&call_request.address) } {
            if call_request.credit > 0 {
                let _ = self.streams.insert(request_id.clone(), dst.clone());
            }
            let reply_to = self.reply_to.clone();
            let msg = ForwardCallRequest {
                call_request,
                reply_to,
            };
            dst.send(msg)
                .timeout(self.config.forward_timeout())
                .map(move |r| {
                    let error = match r {
                        Ok(Ok(())) => None,
                        Ok(Err(_)) => Some("request canceled"),
                        Err(MailboxError::Closed) => Some("lost connection"),
                        Err(MailboxError::Timeout) => Some("stalled connection"),
                    };

                    if let Some(err_msg) = error {
                        let mut reply = CallReply {
                            request_id,
                            data: err_msg.as_bytes().to_vec(),
                            ..Default::default()
                        };
                        reply.set_code(CallReplyCode::ServiceFailure);
                        reply.set_reply_type(CallReplyType::Full);
                        Err(reply)
                    } else {
                        Ok(())
                    }
                })
                .left_future()
        } else {
            let mut reply = CallReply {
                request_id,
                ..Default::default()
            };
            reply.set_code(CallReplyCode::CallReplyBadRequest);
            reply.set_reply_type(CallReplyType::Full);
            reply.data = "endpoint address not found".as_bytes().to_vec();

            future::err(reply).right_future()
        }
    }

    fn handle_push_request(
        &mut self,
        call_request: CallRequest,
        _ctx: &mut <Self as Actor>::Context,
    ) -> impl Future<Output = ()> + 'static {
        match { self.router.read().resolve_node(&call_request.address) } {
            Some(dst) => {
                let reply_to = self.reply_to.clone();
                let msg = ForwardCallRequest {
                    call_request,
                    reply_to,
                };

                dst.send(msg).then(|_| future::ready(())).left_future()
            }
            None => future::ready(()).right_future(),
        }
    }

    fn handle_call_reply(
        &mut self,
        mut call_reply: CallReply,
        _ctx: &mut <Self as Actor>::Context,
    ) -> impl Future<Output = Result<(), String>> + 'static {
        // The entry of a call goes with its last reply.
        let mut ended;
        let pending = match call_reply.reply_type() {
            CallReplyType::Full => {
                ended = self.reply_map.remove(&call_reply.request_id);
                ended.as_mut()
            }
            CallReplyType::Partial => self.reply_map.get_mut(&call_reply.request_id),
        };
        let pending = match pending {
            Some(pending) => pending,
            None => {
                log::debug!("received unmatched reply {}", call_reply.request_id);
                return future::ok(());
            }
        };
        match pending.credit.as_mut() {
            Some(credit) if *credit > 0 => *credit -= flow::cost(&call_reply),
            Some(_) => {
                let reply_to = pending.reply_to.clone();
                self.overrun(call_reply.request_id, reply_to);
                return future::ok(());
            }
            None => (),
        }
        call_reply.flow_control = pending.credit.is_some();
        let request_id = call_reply.request_id.clone();
        match pending.reply_to.send(ForwardCallResponse { call_reply }) {
            Err(_) => future::err(format!("unable to send reply {}, canceled", request_id)),
            Ok(_) => future::ok(()),
        }
    }

    /// Passes credit on to the handler of a stream, unless its connection
    /// is congested: then the credit waits, as one message per stream.
    fn grant_credit(&mut self, request_id: String, credit: u32) {
        let pending = match self.reply_map.get_mut(&request_id) {
            Some(pending) => pending,
            None => return,
        };
        let credit = match pending.credit.as_mut() {
            // The handler's credit stays within the largest window.
            Some(left) => {
                let credit = (credit as i64).min(flow::MAX_WINDOW as i64 - *left).max(0);
                *left += credit;
                credit as u32
            }
            None => return,
        };
        if credit == 0 {
            return;
        }
        if pending.unsent_credit > 0 {
            pending.unsent_credit = pending.unsent_credit.saturating_add(credit);
        } else if self.output.buffer_len() < self.config.high_buffer_mark() {
            let msg = CallCredit { request_id, credit };
            self.output.write(GsbMessage::CallCredit(msg));
        } else {
            pending.unsent_credit = credit;
            self.credit_backlog.push(request_id);
        }
    }

    fn send_message(
        &mut self,
        msg: GsbMessage,
        _ctx: &mut <Self as Actor>::Context,
    ) -> LocalBoxFuture<'static, Result<(), oneshot::Canceled>> {
        if self.output.buffer_len() < self.config.high_buffer_mark() && self.hold_queue.is_empty() {
            self.output.write(msg);
            log::trace!("[{:?}] buffer {}", self.conn_info, self.output.buffer_len());
            Box::pin(future::ok(()))
        } else {
            let (tx, rx) = oneshot::channel();
            self.hold_queue.push_back((msg, tx));
            log::trace!("[{:?}] queue {}", self.conn_info, self.hold_queue.len());
            rx.boxed_local()
        }
    }
}

pub fn connection<
    Input: AsyncRead + 'static,
    Output: AsyncWrite + Unpin,
    ConnInfo: Debug + Unpin + 'static,
>(
    config: Arc<InstanceConfig>,
    router: RouterRef<StreamWriter<Output>, ConnInfo>,
    conn_info: ConnInfo,
    input: Input,
    output: Output,
) -> Addr<Connection<StreamWriter<Output>, ConnInfo>> {
    let reader = FramedRead::new(input, GsbMessageDecoder::default());
    let writer = FramedWrite::new(output, GsbMessageEncoder::default());
    Connection::create(move |ctx| {
        let output = writer::SinkWrite::new(writer, ctx);
        let (reply_to, reply_to_exec) = tokio::sync::mpsc::unbounded_channel();

        let _ = <Connection<_, _> as InputHandler<Result<GsbMessage, ProtocolError>>>::add_stream(
            reader, ctx,
        );
        let _ = <Connection<_, _> as InputHandler<ForwardCallResponse>>::add_stream(
            UnboundedReceiverStream::new(reply_to_exec),
            ctx,
        );

        Connection {
            instance_id: None,
            router,
            config,
            services: Default::default(),
            default_id: None,
            hold_queue: Default::default(),
            reply_map: Default::default(),
            reply_to,
            topic_map: Default::default(),
            conn_info,
            output,
            last_packet: Instant::now(),
            flow_control: false,
            streams: Default::default(),
            credit_backlog: Default::default(),
        }
    })
}

impl<
        W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
        ConnInfo: Debug + Unpin + 'static,
    > InputHandler<Result<GsbMessage, ProtocolError>> for Connection<W, ConnInfo>
{
    fn handle(
        &mut self,
        item: Result<GsbMessage, ProtocolError>,
        ctx: &mut Context<Self>,
    ) -> Pin<Box<dyn ActorFuture<Self, Output = ()>>> {
        self.last_packet = Instant::now();

        let msg = match item {
            Err(ProtocolError::Io(e)) if e.kind() == std::io::ErrorKind::ConnectionReset => {
                log::debug!("[{:?}] connection closed", self.conn_info);
                ctx.stop();
                return Box::pin(fut::ready(()));
            }
            Err(e) => {
                log::error!("[{:?}] protocol error {:?}", self.conn_info, e);
                ctx.stop();
                return Box::pin(fut::ready(()));
            }
            Ok(msg) => msg,
        };

        match msg {
            GsbMessage::CallRequest(call_request) => {
                if call_request.no_reply {
                    return Box::pin(self.handle_push_request(call_request, ctx).into_actor(self));
                }
                return Box::pin(
                    self.handle_call_request(call_request, ctx)
                        .into_actor(self)
                        .then(|r, act, ctx| {
                            if let Err(error_reply) = r {
                                let _ = act.streams.remove(&error_reply.request_id);
                                act.send_reply(error_reply, ctx);
                            }
                            fut::ready(())
                        }),
                );
            }
            GsbMessage::CallCredit(call_credit) => {
                if let Some(handler) = self.streams.get(&call_credit.request_id) {
                    handler.do_send(ForwardCallCredit {
                        request_id: call_credit.request_id,
                        credit: call_credit.credit,
                    });
                }
            }
            GsbMessage::CallCancel(call_cancel) => {
                if let Some(handler) = self.streams.remove(&call_cancel.request_id) {
                    handler.do_send(ForwardCallCancel {
                        request_id: call_cancel.request_id,
                    });
                }
            }
            GsbMessage::CallReply(call_reply) => {
                return Box::pin(
                    self.handle_call_reply(call_reply, ctx)
                        .into_actor(self)
                        .then(|r, act, _ctx| {
                            if let Err(msg) = r {
                                log::warn!("[{:?}] {}", act.conn_info, msg);
                            }
                            fut::ready(())
                        }),
                );
            }
            GsbMessage::RegisterRequest(register_request) => {
                let me = ctx.address();
                let service_id = register_request.service_id;
                let registered = { self.router.write().register_service(service_id.clone(), me) };
                let mut reply = RegisterReply::default();
                if registered {
                    self.services.insert(service_id.clone());

                    // Set default_id from first registered service if not already set
                    if self.default_id.is_none() {
                        if let Some(node_id) = Self::parse_node_id(&service_id) {
                            self.default_id = Some(node_id.clone());
                            let _ = self.router.read().send_node_event(NodeEvent::New(node_id));
                        }
                    }
                } else {
                    reply.set_code(RegisterReplyCode::RegisterConflict);
                }
                self.send_reply(reply, ctx);
            }
            GsbMessage::UnregisterRequest(unregister_request) => {
                let me = ctx.address();
                let service_id = unregister_request.service_id;
                let unregistered = { self.router.write().unregister_service(&service_id, &me) };
                let mut reply = UnregisterReply::default();
                if unregistered {
                    self.services.remove(&service_id);
                } else {
                    reply.set_code(UnregisterReplyCode::NotRegistered);
                }
                self.send_reply(reply, ctx);
            }
            GsbMessage::SubscribeRequest(subscribe_request) => {
                let topic_id = subscribe_request.topic;
                let mut reply = SubscribeReply::default();
                if self.topic_map.contains_key(&topic_id) {
                    reply.set_code(SubscribeReplyCode::SubscribeBadRequest);
                    reply.message = "topic already registered".to_string();
                } else {
                    let rx = self.router.write().subscribe_topic(topic_id.clone());
                    let handle = ctx.spawn(fut::wrap_stream(rx).fold(
                        (),
                        |_, request, act: &mut Self, ctx| {
                            log::trace!("[{:?}] broadcast new item", act.conn_info);
                            match request {
                                Ok(broadcast_request) => act.send_message(
                                    GsbMessage::BroadcastRequest(broadcast_request),
                                    ctx,
                                ),
                                Err(e) => {
                                    log::debug!(
                                        "[{:?}] failed to recv broadcast: {:?}",
                                        act.conn_info,
                                        e
                                    );
                                    Box::pin(future::ok(()))
                                }
                            }
                            .into_actor(act)
                            .then(|r, act, _ctx| {
                                if r.is_err() {
                                    log::warn!("[{:?}] broadcast forward dropped", act.conn_info);
                                } else {
                                    log::trace!("[{:?}] broadcast forwarded", act.conn_info);
                                }
                                fut::ready(())
                            })
                        },
                    ));
                    self.topic_map.insert(topic_id, handle);
                }
                self.send_reply(GsbMessage::SubscribeReply(SubscribeReply::default()), ctx);
            }

            GsbMessage::UnsubscribeRequest(unsubscribe_request) => {
                let mut reply = UnsubscribeReply::default();
                log::debug!(
                    "[{:?}] unsubscribe {}",
                    self.conn_info,
                    unsubscribe_request.topic
                );
                if let Some(handle) = self.topic_map.remove(&unsubscribe_request.topic) {
                    ctx.cancel_future(handle);
                } else {
                    reply.set_code(UnsubscribeReplyCode::NotSubscribed);
                }
                self.send_reply(GsbMessage::UnsubscribeReply(reply), ctx);
            }

            GsbMessage::BroadcastRequest(broadcast_request) => {
                let reply = BroadcastReply::default();
                if let Some(sender) = { self.router.read().find_topic(&broadcast_request.topic) } {
                    log::debug!(
                        "[{:?}] sending bcast to {} receivers",
                        self.conn_info,
                        sender.receiver_count()
                    );
                    let _ = sender.send(broadcast_request);
                }
                self.send_reply(GsbMessage::BroadcastReply(reply), ctx);
            }
            GsbMessage::Hello(hello_request) => {
                if self.instance_id.is_some() {
                    log::error!("[{:?}] duplicate hello send", self.conn_info);
                    ctx.stop();
                } else {
                    self.flow_control = flow::supported(&hello_request);
                    let instance_id: IdBytes = hello_request.instance_id.into();
                    self.instance_id = Some(instance_id.clone());
                    log::debug!(
                        "[{:?}] connection initialized peer {}/{}",
                        self.conn_info,
                        hello_request.name,
                        hello_request.version
                    );
                    return Box::pin(
                        self.router
                            .write()
                            .new_connection(instance_id, ctx.address())
                            .into_actor(self),
                    );
                }
            }
            GsbMessage::Ping(_) => {
                self.send_reply(GsbMessage::Ping(Default::default()), ctx);
            }
            GsbMessage::Pong(_) => {
                log::trace!("[{:?}] pong recv", self.conn_info);
            }
            m => {
                log::error!("[{:?}] unexpected gsb message: {:?}", self.conn_info, m);
                ctx.stop();
            }
        }
        Box::pin(fut::ready(()))
    }

    fn started(&mut self, _ctx: &mut Self::Context) {
        let hello = self.config.hello();
        let _ = self.output.write(GsbMessage::Hello(hello));
    }
}

impl<
        W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
        ConnInfo: Debug + Unpin + 'static,
    > Handler<DropConnection> for Connection<W, ConnInfo>
{
    type Result = ();

    fn handle(&mut self, _: DropConnection, ctx: &mut Self::Context) -> Self::Result {
        log::debug!("[{:?}] forced connection drop", self.conn_info);
        self.cleanup(ctx);
        ctx.stop();
    }
}

impl<
        W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
        ConnInfo: Debug + Unpin + 'static,
    > WriteHandler<ProtocolError> for Connection<W, ConnInfo>
{
}

impl<
        W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
        ConnInfo: Debug + Unpin + 'static,
    > EmptyBufferHandler for Connection<W, ConnInfo>
{
    fn buffer_empty(&mut self, _ctx: &mut Self::Context) {
        for request_id in std::mem::take(&mut self.credit_backlog) {
            let unsent = match self.reply_map.get_mut(&request_id) {
                Some(pending) => std::mem::take(&mut pending.unsent_credit),
                None => 0,
            };
            if unsent > 0 {
                let credit = CallCredit {
                    request_id,
                    credit: unsent,
                };
                self.output.write(GsbMessage::CallCredit(credit));
            }
        }
        if self.hold_queue.is_empty() {
            return;
        }

        log::trace!("[{:?}] empty buffer", self.conn_info);
        // Up to the mark; the rest stays queued for the next empty buffer.
        while self.output.buffer_len() < self.config.high_buffer_mark() {
            let (msg, tx) = match self.hold_queue.pop_front() {
                Some(held) => held,
                None => break,
            };
            if tx.is_canceled() {
                continue;
            }
            self.output.write(msg);
            if tx.send(()).is_err() {
                log::error!("[{:?}] failed to notify sender", self.conn_info);
            }
        }
        log::trace!(
            "[{:?}] on empty buffer, filled {}",
            self.conn_info,
            self.output.buffer_len()
        );
    }
}

impl<S, ConnInfo> InputHandler<ForwardCallResponse> for Connection<S, ConnInfo>
where
    S: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    ConnInfo: Debug + Unpin + 'static,
{
    fn handle(
        &mut self,
        msg: ForwardCallResponse,
        ctx: &mut Self::Context,
    ) -> Pin<Box<dyn ActorFuture<Self, Output = ()>>> {
        if !self.streams.is_empty() && msg.call_reply.reply_type() == CallReplyType::Full {
            let _ = self.streams.remove(&msg.call_reply.request_id);
        }
        self.send_message(GsbMessage::CallReply(msg.call_reply), ctx)
            .map(|_| ())
            .into_actor(self)
            .boxed_local()
    }
}

impl<W, ConnInfo> Handler<GetNodeInfo> for Connection<W, ConnInfo>
where
    W: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    ConnInfo: Debug + Unpin + 'static,
{
    type Result = anyhow::Result<NodeInfo>;

    fn handle(&mut self, _: GetNodeInfo, _ctx: &mut Self::Context) -> Self::Result {
        let identities = self
            .services
            .iter()
            .filter_map(|service| Self::parse_node_id(service))
            .collect::<Vec<_>>();

        let session_id = self
            .instance_id
            .as_ref()
            .map(|id| hex::encode(id))
            .unwrap_or_else(|| "unknown".to_string());

        let last_seen = self.last_packet.elapsed();

        Ok(NodeInfo {
            identities,
            seen: format!("{}.{}s", last_seen.as_secs(), last_seen.subsec_millis()),
            peer: format!("{:?}", self.conn_info),
            session_id,
            id: self.default_id.clone(),
        })
    }
}

impl<S, ConnInfo> Handler<ForwardCallRequest> for Connection<S, ConnInfo>
where
    S: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    ConnInfo: Debug + Unpin + 'static,
{
    type Result = ResponseFuture<Result<(), oneshot::Canceled>>;

    fn handle(&mut self, mut msg: ForwardCallRequest, ctx: &mut Self::Context) -> Self::Result {
        // Flow control takes a handler that knows about it; any other gets
        // the request as it always was.
        if !self.flow_control || msg.call_request.no_reply {
            msg.call_request.credit = 0;
        }
        let credit = match msg.call_request.credit.min(flow::MAX_WINDOW) {
            0 => None,
            credit => {
                msg.call_request.credit = credit;
                Some(credit as i64)
            }
        };
        let pending = PendingCall {
            reply_to: msg.reply_to,
            credit,
            unsent_credit: 0,
        };
        if !msg.call_request.no_reply
            && self
                .reply_map
                .insert(msg.call_request.request_id.clone(), pending)
                .is_some()
        {
            log::warn!(
                "[{:?}] duplicate message request id forwarded {}",
                self.conn_info,
                msg.call_request.request_id
            );
        }
        self.send_message(GsbMessage::CallRequest(msg.call_request), ctx)
    }
}

impl<S, ConnInfo> Handler<ForwardCallCredit> for Connection<S, ConnInfo>
where
    S: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    ConnInfo: Debug + Unpin + 'static,
{
    type Result = ();

    fn handle(&mut self, msg: ForwardCallCredit, _ctx: &mut Self::Context) -> Self::Result {
        self.grant_credit(msg.request_id, msg.credit)
    }
}

impl<S, ConnInfo> Handler<ForwardCallCancel> for Connection<S, ConnInfo>
where
    S: Sink<GsbMessage, Error = ProtocolError> + Unpin + 'static,
    ConnInfo: Debug + Unpin + 'static,
{
    type Result = ();

    fn handle(&mut self, msg: ForwardCallCancel, _ctx: &mut Self::Context) -> Self::Result {
        // Only a handler under flow control can be told.
        let request_id = msg.request_id;
        if matches!(self.reply_map.get(&request_id), Some(pending) if pending.credit.is_some()) {
            let _ = self.reply_map.remove(&request_id);
            self.output
                .write(GsbMessage::CallCancel(CallCancel { request_id }));
        }
    }
}
