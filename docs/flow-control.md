# Flow control of streaming replies

A streaming call is a `CallRequest` answered by any number of `CallReply`
messages of type `PARTIAL` and one of type `FULL` (or an error), all with the
request's `request_id`. Without flow control the only thing that holds a
handler back is TCP, and TCP is shared by everything on a connection: either
a slow reader of one stream stops the whole connection, or somebody on the
way queues the stream without limit. Both happened (see "What it replaces").

With flow control the caller of a stream tells its handler how much it may
send, per stream. A stream whose reader is slow or stopped then waits at its
handler with a bounded amount of data on the way, for as long as it takes,
and nothing else on the connections it uses waits for it.

## Messages

Added to `gsb_api.proto`; everything else is as before.

| where | field / message | meaning |
|---|---|---|
| `Hello` | `uint32 capabilities = 4` | bit set; bit 0 (`flow::CAPABILITY`): the peer knows this document |
| `CallRequest` | `uint32 credit = 6` | the caller wants flow control and takes this many bytes of replies to start with; `0`: no flow control |
| `CallReply` | `bool flow_control = 5` | set by the router, never by a handler: the reply belongs to a stream under flow control and was counted against its credit |
| `Packet` | `CallCredit { request_id, credit } = 16` | caller to handler: `credit` more bytes may be sent |
| `Packet` | `CallCancel { request_id } = 17` | caller to handler: nobody reads this stream any more, stop it |

`CallCredit` and `CallCancel` travel from the caller's client to the router
and from the router to the handler's client. Nothing new travels the other
way except the `flow_control` flag. The router adds no credit of its own:
it passes the caller's on, and checks that the handler keeps to it.

## Credit

The unit is bytes: a reply costs `len(data) + 128` (`flow::cost`). Replies
of one stream range from 64 B events to megabytes, so a window counted in
messages would either allow a lot of memory (16 messages of 4 MiB) or make
small events pay a credit message for every few of them. The constant stands
for what a queued reply takes besides its data; it also makes sure that
empty replies are not free, so a window bounds the number of messages too.

* The handler starts with the `credit` of the request. It sends a reply only
  while its credit is above zero and takes the reply's cost off afterwards,
  so the credit may go below zero by one reply. A reply larger than the
  window therefore still goes through, alone. The last reply of a stream is
  a reply like any other.
* The caller grants, with `CallCredit`, exactly what it has handed over to
  the reader of the stream, as soon as that amounts to half of the window.
  So `credit of the handler + replies on the way + replies waiting at the
  caller + not yet granted = window` at all times: at most the window plus
  one reply is in memory between the handler's stream and the caller's
  reader, on all hops together, and the handler never waits while the caller
  has nothing to read.
* The window is the caller's choice, at most `flow::MAX_WINDOW` (16 MiB);
  more counts as that. The client library asks for `flow::DEFAULT_WINDOW`
  (1 MiB) for every streaming call, or for `GSB_STREAM_WINDOW` bytes if that
  variable is set; `0` there means it does not ask for flow control.

"Handed over to the reader" means put into the channel the application gave
to the call (16 slots in `call_streaming`, which hold 17 replies). A reply
waits for room in that channel in a queue of its stream; the connection goes
on reading. What sits in the channel is the application's and comes on top
of the window.

There is no timeout. A stream that is not read costs its window and nothing
else, so the bus has no reason to end it; whoever owns the reader may. The
handler of such a stream is not polled, its connection carries everything
else as usual, pings included.

## Who does what

Handler's client:

* Announces the capability in its `Hello`.
* A request with `credit > 0` from a router that announced the capability is
  under flow control: the handler's reply stream is polled only while there
  is credit. `CallCredit` adds credit; `CallCancel` drops the handler's reply
  stream, which is how a handler learns that its caller is gone.
* Any other request is served as before.

Router, per stream under flow control:

* On the handler's connection: who to send the replies to (as before) and
  the handler's credit as the router sees it. It starts with the request's
  `credit` and is raised by every `CallCredit` passed on and lowered by every
  reply.
* On the caller's connection: which connection the call went to, to route
  `CallCredit` and `CallCancel`.
* A request is under flow control if it asks for it and both its caller and
  its handler announced the capability. Otherwise the router clears `credit`
  before it passes the request on and the stream runs as before.
* It sets `flow_control` on the replies of such a stream and clears it on
  all others, so the caller knows which case it is in.
* Both entries go with the last reply, with `CallCancel`, and when either
  connection is lost: the caller then gets an error reply, the handler a
  `CallCancel`.
* The router queues nothing per stream. What it holds of a stream is what
  waits for the caller's connection, and that is within the window.

Caller's client:

* Asks for flow control in every streaming call, unless the router said
  `Hello` without the capability. Calls with a single reply never ask.
* A stream whose first reply has `flow_control` set, from a router that
  announced the capability, is under flow control: its replies go through
  the stream's queue and are paid back with `CallCredit`.
* If the reader dropped the stream, the caller sends `CallCancel`: at once
  when replies wait for the reader, else with the next reply that comes.
* Any other stream is delivered as before.
* When the connection is lost, the reader gets the replies that wait for it
  and then an error.

## Limits

A peer that does not keep to the rules loses the stream, nothing more:

* A handler that sends a reply without credit: the router does not pass the
  reply on, ends the stream at the caller with an error (`SERVICE_FAILURE`)
  and sends the handler a `CallCancel`. The router so never holds more than
  a window and one reply of a stream.
* The caller's client checks the same on its side and ends the stream with
  an error and a `CallCancel` if the replies exceed what it granted; its
  queue is bounded the same way. Only an error that ends the stream is taken
  without credit: that is how the router ends the stream of a handler that
  is gone, whose credit may be used up.
* A caller that grants more than it should: the router never lets a handler's
  credit rise above `flow::MAX_WINDOW`. `CallCredit` for a stream the router
  does not know, or one that is not under flow control, is dropped.
* `CallCredit` messages to a handler whose connection is congested are
  merged, one pending per stream, so a caller cannot fill the router with
  them.
* A caller that never grants holds its own stream, which costs one window.

A single message is still as large as its sender makes it; the codec has no
limit of its own.

## Compatibility

Old peers skip the new fields (prost drops unknown fields, also when a
router re-encodes a message), but a `Packet` with an unknown kind is a
protocol error and costs the connection. So the fields may reach anybody,
the new messages only peers that announced the capability:

| handler | router | caller | stream |
|---|---|---|---|
| new | new | new | flow control |
| old | new | new | as before: the router clears `credit`, replies come without the flag, the caller sends no `CallCredit`/`CallCancel` |
| new | new | old | as before: no `credit` in the request |
| old | new | old | as before |
| new | old | new | as before: the old router drops `credit` and says `Hello` without the capability; the handler sees no `credit`, the caller no flag |
| new | old | old | as before |
| old | old | new | as before |
| old | old | old | as before |

The decision is per stream, so old and new peers share a router, and a new
peer has streams of both kinds at once.

"As before" is literal: the handler writes as fast as its stream yields, the
router queues without limit, nobody tells the handler when its reader is
gone, and the caller's connection stops reading while the reader's channel
is full (and is closed by the router after its ping timeout).

`tests/flow_control_compat.rs` runs every row, and old and new peers
together on one router of either kind, with the old side built from the last
revision without flow control (the `*-old` dev-dependencies), and reads what
a new router sends to an old handler and an old caller with the old codec.

Calls with a single reply are untouched in every row.

## What it replaces

For a stream under flow control only; a stream without it still has all
three:

* The handler side queued replies without limit when its socket was slow.
* The router queued replies for a caller without limit.
* The caller side delivered every reply with `ctx.wait`, which stops the
  whole connection, pings included, while the reader's channel is full.

Fixed along the way, flow control or not: a stream cut short by the loss of
the caller's bus connection ends with an error instead of just ending; calls
waiting for a handler whose connection is lost get an error reply; requests
held back for a congested connection are no longer dropped beyond the first
`high_buffer_mark` of them.
