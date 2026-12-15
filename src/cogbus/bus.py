"""The message bus: in-process publish and subscribe on asyncio.

    "Everything is a node. Nodes don't call each other.
     They publish and subscribe."

That sentence is the whole design, and it comes from robotics (ROS). A
publisher drops a message on the bus and walks away. It never learns who was
listening, whether anyone was, or how long they took. In exchange for that
ignorance you get components that can be added, removed, restarted and tested
one at a time.

What this bus does
    - exact and wildcard subscriptions (see topics.py for the grammar)
    - four priorities; strict order between them, first in first out within one
    - retained topics: the last message is kept and replayed to late
      subscribers, the way ROS latches a topic or MQTT retains a message
    - time to live: a message that waits too long in the queue is dropped
    - error isolation: a handler that raises, overruns its deadline or cancels
      itself is counted and logged; the other handlers and the dispatcher
      carry on
    - one ordering for live and replayed messages: a subscription receives
      what is published after it was made, plus (for retained topics) the
      values as they stood at that moment, delivered first and by the same
      dispatcher, so a replayed value never overtakes or overlaps a newer one
    - bounded queues: when one is full, publish() says no and returns False
    - aggregate counters for all of the above (counts, not per-message traces)

What it deliberately does not do
    - cross a process boundary. One bus lives in one event loop.
    - persist anything. A restart forgets every queued and retained message.
    - apply backpressure. A full queue sheds load; it does not slow publishers.
    - deliver concurrently. Messages are dispatched one at a time, in order,
      and a slow handler delays everything behind it. See docs/DESIGN-NOTES.md.
    - stop code that refuses to stop. A handler that swallows cancellation
      keeps running; the bus stops waiting for it, counts it and says so.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from dataclasses import dataclass
from typing import Awaitable, Callable, Deque, Dict, List, Optional, Tuple

from ._eager import refuse_eager_tasks
from ._ownership import cancel_once
from .errors import BusNotRunningError, UnknownTopicError
from .message import Message, Priority
from .topics import TopicRegistry, matches, validate_pattern, validate_topic

logger = logging.getLogger(__name__)

Handler = Callable[[Message], Awaitable[None]]

_NO_FLOORS: Dict[str, int] = {}

# Highest first: the order in which the dispatcher drains the queues.
_DRAIN_ORDER: Tuple[Priority, ...] = tuple(sorted(Priority, reverse=True))


async def _invoke(handler: Handler, message: Message) -> None:
    # Wrapped so that even a handler that is not a coroutine function fails
    # inside its own task, where it is counted, and never in the dispatcher.
    await handler(message)


@dataclass(frozen=True, slots=True, eq=False)
class Subscription:
    """A receipt for one subscribe call. Keep it if you plan to unsubscribe.

    ``since`` is the bus's publish count at the moment of subscribing. The
    subscription receives only messages accepted after that point; the past
    reaches it, if at all, as a retained replay.
    """

    pattern: str
    handler: Handler
    name: str = "anonymous"
    since: int = 0


@dataclass
class BusStats:
    """What happened to every message, and to every handler call.

    Messages
        published    accepted onto a queue
        rejected     refused at publish because the queue was full
        expired      dropped at dispatch because the TTL had passed
        undelivered  dispatched, but no subscription was entitled to it
        replayed     retained values queued for a new subscription

    Handler calls. Each one is counted once, under the first of these that
    becomes true, so the five add up to the calls the bus has finished with:
        delivered            returned normally
        handler_errors       raised
        handler_timeouts     cancelled for outliving handler_timeout
        handler_cancelled    ended cancelled although the bus did not cancel it
                             (the handler itself did, or its node stopping did)
        handler_interrupted  still running when the bus stopped, and cancelled
    """

    published: int = 0
    delivered: int = 0
    rejected: int = 0
    expired: int = 0
    undelivered: int = 0
    replayed: int = 0
    handler_errors: int = 0
    handler_timeouts: int = 0
    handler_cancelled: int = 0
    handler_interrupted: int = 0
    started_at: Optional[float] = None


class MessageBus:
    """An asyncio publish/subscribe bus for one process.

    topics           optional TopicRegistry: enables payload checks and
                     automatic retention for the topics it declares
    strict_topics    refuse to publish on any topic the registry lacks
    max_queue_size   capacity of EACH priority queue; a flood of low-priority
                     chatter can therefore never crowd out an urgent message
    handler_timeout  seconds a handler may run before it is cancelled; None
                     (the default) waits forever
    shutdown_grace   seconds ``stop()`` waits for cancelled handlers to finish
                     before it gives up on them and reports them in
                     ``stats()["late_handlers"]``
    clock            monotonic clock, injectable so tests can control time
    """

    def __init__(
        self,
        *,
        topics: Optional[TopicRegistry] = None,
        strict_topics: bool = False,
        max_queue_size: int = 1000,
        handler_timeout: Optional[float] = None,
        shutdown_grace: float = 1.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if strict_topics and topics is None:
            raise ValueError("strict_topics=True needs a TopicRegistry (topics=...)")
        if (
            isinstance(max_queue_size, bool)
            or not isinstance(max_queue_size, int)
            or max_queue_size < 1
        ):
            raise ValueError(
                f"max_queue_size must be a whole number, at least 1, got {max_queue_size!r}"
            )
        if handler_timeout is not None and not handler_timeout > 0:
            raise ValueError("handler_timeout must be positive, or None to disable")
        if not shutdown_grace >= 0:
            raise ValueError("shutdown_grace cannot be negative")

        self.topics = topics
        self._strict = strict_topics
        self._max_queue_size = max_queue_size
        self._handler_timeout = handler_timeout
        self._shutdown_grace = shutdown_grace
        self._clock = clock

        # Each queued entry is (message, enqueued_at, sequence number).
        self._queues: Dict[Priority, Deque[Tuple[Message, float, int]]] = {
            priority: deque() for priority in Priority
        }
        # Retained values owed to subscriptions, keyed (subscription, topic)
        # and drained before the priority queues, by the same dispatcher: one
        # ordering mechanism. Each holds the value (and its sequence number)
        # as it stood when the replay was asked for; asking again while one
        # is pending updates it rather than queueing a second.
        self._replays: Deque[Tuple[Subscription, str]] = deque()
        self._replays_pending: Dict[Tuple[Subscription, str], Tuple[Message, int]] = {}
        # Per subscription and topic, the sequence number of the retained
        # value it was last replayed: older queued messages on that topic
        # are not delivered to it afterwards.
        self._floors: Dict[Subscription, Dict[str, int]] = {}
        # Per topic, and per priority within it, the sequence numbers of its
        # queued messages, oldest first. A floor only ever filters messages on
        # its own topic, so this is what says when one can be let go: the
        # oldest queued message of the whole bus is the wrong question, since
        # one low-priority message starved by busier traffic would pin every
        # floor behind it (sixth review).
        self._queued_seqs: Dict[str, Dict[Priority, Deque[int]]] = {}
        self._retained_seq: Dict[str, int] = {}
        self._seq = 0
        self._subscriptions: List[Subscription] = []
        self._retained: Dict[str, Message] = {}
        self._stats = BusStats()
        self._latency: Dict[str, Dict[str, float]] = {}

        self._task: Optional[asyncio.Task] = None
        self._wakeup = asyncio.Event()
        self._idle = asyncio.Event()
        # Handlers cancelled by the bus (deadline or shutdown) are parked here
        # until they actually finish, so none becomes an unobserved task.
        self._late: set = set()
        # Dispatchers told to stop that have not ended yet (at most a step or
        # two of the event loop), so that a second stop() can wait for them.
        self._stopping: set = set()

    # ------------------------------------------------------------------
    # Subscribing
    # ------------------------------------------------------------------

    def subscribe(
        self, pattern: str, handler: Handler, name: str = "anonymous"
    ) -> Subscription:
        """Call ``handler`` with every message matching ``pattern`` that is
        published after this call.

        Messages accepted earlier are not delivered to it, even if they are
        still waiting in a queue. For state topics use
        ``subscribe_with_retained`` so the current value arrives first.
        """
        validate_pattern(pattern)
        if not callable(handler):
            raise TypeError("handler must be an async callable taking one Message")
        subscription = Subscription(
            pattern=pattern, handler=handler, name=name, since=self._seq
        )
        self._subscriptions.append(subscription)
        return subscription

    async def subscribe_with_retained(
        self, pattern: str, handler: Handler, name: str = "anonymous"
    ) -> Subscription:
        """Subscribe, and receive the retained message of every match first.

        This is the cure for the late-subscriber problem. A component that
        starts (or restarts) after the current state was announced should not
        have to wait for the next change to learn it, nor keep a second code
        path that goes and asks.

        The replay is handed to the dispatcher, not run here: it arrives
        before anything published after this call, and not at the same time
        as another delivery to this handler (unless an earlier call overran
        handler_timeout and ignored its cancellation). On a bus that is not yet
        running it waits, like every other message, for ``start()``. Nothing
        here awaits the handler, so this call cannot be cancelled half way.
        """
        subscription = self.subscribe(pattern, handler, name)
        self.replay_retained_nowait(subscription)
        return subscription

    async def replay_retained(self, subscription: Subscription) -> int:
        """Queue the matching retained messages for one subscription.

        Returns how many were newly queued (a replay already pending for the
        same topic is not queued twice). The dispatcher delivers each one
        ahead of every queued live message, as the retained value stood at
        the moment of this call (a second call while one is pending updates
        it to the newer value), and from then on this subscription does not
        receive any message on that topic older than the value it was shown.
        """
        return self.replay_retained_nowait(subscription)

    def replay_retained_nowait(self, subscription: Subscription) -> int:
        """Synchronous twin of ``replay_retained``."""
        queued = 0
        for topic in self._retained:
            if matches(subscription.pattern, topic):
                key = (subscription, topic)
                fresh = key not in self._replays_pending
                self._replays_pending[key] = (
                    self._retained[topic], self._retained_seq[topic]
                )
                if fresh:
                    self._replays.append(key)
                    queued += 1
        if queued:
            self._stats.replayed += queued
            self._idle.clear()
            self._wakeup.set()
        return queued

    def unsubscribe(self, subscription: Subscription) -> bool:
        """Remove a subscription. Returns False if it was not registered."""
        for index, candidate in enumerate(self._subscriptions):
            if candidate is subscription:
                del self._subscriptions[index]
                self._floors.pop(subscription, None)
                if any(s is subscription for s, _ in self._replays_pending):
                    self._replays = deque(
                        entry for entry in self._replays if entry[0] is not subscription
                    )
                    self._replays_pending = {
                        key: value for key, value in self._replays_pending.items()
                        if key[0] is not subscription
                    }
                return True
        return False

    # ------------------------------------------------------------------
    # Publishing
    # ------------------------------------------------------------------

    async def publish(self, message: Message, *, retain: Optional[bool] = None) -> bool:
        """Queue a message. Returns True if accepted, False if the queue was full.

        Raises TopicError for a malformed topic, UnknownTopicError on a strict
        bus for an undeclared one, and PayloadTypeError when the payload breaks
        the topic's declared schema. Those are the publisher's mistakes, so the
        publisher hears about them.

        ``retain`` defaults to whatever the TopicRegistry says about the topic
        (False without a registry). Pass True or False to override it.

        The coroutine never actually waits; it is async so that a future
        blocking mode can be added without changing every call site. Use
        ``publish_nowait`` from synchronous code.
        """
        return self.publish_nowait(message, retain=retain)

    def publish_nowait(self, message: Message, *, retain: Optional[bool] = None) -> bool:
        """Synchronous twin of ``publish``."""
        if not isinstance(message, Message):
            raise TypeError(f"publish() takes a Message, got {type(message).__name__}")
        validate_topic(message.topic)

        spec = self.topics.get(message.topic) if self.topics is not None else None
        if spec is None and self._strict:
            raise UnknownTopicError(
                f"topic {message.topic!r} is not declared, and this bus is strict. "
                "Declare it in the TopicRegistry or fix the spelling."
            )
        if spec is not None:
            spec.check(message.payload)
        if retain is None:
            retain = bool(spec and spec.retained)

        queue = self._queues[message.priority]
        if len(queue) >= self._max_queue_size:
            self._stats.rejected += 1
            logger.warning(
                "bus queue full: rejected %r at priority %s",
                message.topic,
                message.priority.name.lower(),
            )
            return False

        self._seq += 1
        queue.append((message, self._clock(), self._seq))
        self._queued_seqs.setdefault(message.topic, {}).setdefault(
            message.priority, deque()
        ).append(self._seq)
        # Retain only what the bus accepted: a message that was turned away at
        # the door must not become the remembered truth.
        if retain:
            self._retained[message.topic] = message
            self._retained_seq[message.topic] = self._seq
        self._stats.published += 1
        self._idle.clear()
        self._wakeup.set()
        return True

    # ------------------------------------------------------------------
    # Retained messages
    # ------------------------------------------------------------------

    def get_retained(self, topic: str) -> Optional[Message]:
        """The last retained message on an exact topic, or None."""
        return self._retained.get(topic)

    def clear_retained(self, topic: str) -> bool:
        """Forget a retained message, for state that is no longer true."""
        self._retained_seq.pop(topic, None)
        return self._retained.pop(topic, None) is not None

    def retained_topics(self) -> List[str]:
        return sorted(self._retained)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def start(self) -> None:
        """Start delivering. Messages published earlier are waiting in the queue.

        Raises FrameworkError on an event loop with an eager task factory,
        which 0.1.0 does not support (README, "Known limitations").
        """
        refuse_eager_tasks("MessageBus.start()")
        if self.running:
            return
        # Fresh events for this event loop, so a bus built outside the loop
        # (or reused across asyncio.run calls) binds to the right one.
        self._wakeup = asyncio.Event()
        self._idle = asyncio.Event()
        if self.pending():
            self._wakeup.set()
        else:
            self._idle.set()
        self._stats.started_at = time.time()
        self._task = asyncio.create_task(self._run(), name="bus-dispatch")

    async def stop(self, *, drain: bool = False) -> None:
        """Stop delivering. With ``drain=True``, deliver what is queued first.

        Without it, whatever is still queued stays queued, and is delivered if
        the bus is started again. Handlers that are running are cancelled, and
        ``stop`` waits up to ``shutdown_grace`` seconds for them to finish.
        One that ignores cancellation is left running, logged, and counted in
        ``stats()["late_handlers"]``: Python offers no way to force it.

        Called from a handler without ``drain``, it stops the bus and cancels
        that handler with the rest, so the call raises ``CancelledError`` in
        it. With ``drain=True`` it is worse: ``drain()`` waits for the bus to
        fall idle, and the bus is not idle while that very handler runs, so
        the call waits for itself until something outside stops the bus (or
        ``handler_timeout``, if set, cancels the handler). Either way, to shut
        down on a message, hand the stop to a task of your own and return.

        Raises FrameworkError on an event loop with an eager task factory,
        which 0.1.0 does not support (README, "Known limitations").
        """
        dispatcher = self._task
        if drain and self.running:
            try:
                await self.drain()
            except BusNotRunningError:
                if self._task is dispatcher:
                    raise           # it died while we drained; nobody stopped it
        # Only the dispatcher this call found running. Another stop() may have
        # finished while we drained, and somebody may have started the bus anew:
        # that one is not ours to stop.
        if dispatcher is not None and self._task is dispatcher:
            self._task = None
            if cancel_once(dispatcher):
                self._stopping.add(dispatcher)
                dispatcher.add_done_callback(self._stopping.discard)
        # From here we only wait, so a caller who gives up loses nothing but the
        # waiting, and a second stop() waits for the same things.
        if self._stopping:
            # wait(), not await: a CancelledError here can only be our own.
            await asyncio.wait(set(self._stopping))
        # Every task in _late has already been cancelled once (at its
        # deadline, or just now with the dispatcher). Cancelling again would
        # interrupt the cleanup it is running; give it the grace instead.
        late = [t for t in self._late if not t.done()]
        if late:
            _, survivors = await asyncio.wait(late, timeout=self._shutdown_grace)
            if survivors:
                logger.error(
                    "bus stopped with %d handler(s) still running after %.2fs: "
                    "they ignored cancellation",
                    len(survivors), self._shutdown_grace,
                )

    async def drain(self) -> None:
        """Wait until every queued message, and any it triggered, is dispatched.

        Handy in tests and at shutdown: it replaces "sleep a bit and hope".
        Never call it from inside a handler. A handler that waits for the bus
        to fall idle is waiting for itself. If the dispatcher stops while you
        wait, this raises BusNotRunningError instead of waiting for ever.
        """
        dispatcher = self._task
        if dispatcher is None or dispatcher.done():
            raise BusNotRunningError("drain() needs a running bus; call start() first")
        if self._idle.is_set():
            return
        idle = asyncio.ensure_future(self._idle.wait())
        try:
            await asyncio.wait({idle, dispatcher}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            if not idle.done():
                idle.cancel()
        if not idle.done() or idle.cancelled():
            raise BusNotRunningError("the bus stopped while drain() was waiting")

    def pending(self) -> int:
        """Messages waiting to be dispatched, retained replays included."""
        return sum(len(queue) for queue in self._queues.values()) + len(self._replays)

    def stats(self) -> dict:
        """A snapshot of the counters, queue depths and per-subscriber latency."""
        s = self._stats
        return {
            "running": self.running,
            "published": s.published,
            "delivered": s.delivered,
            "rejected": s.rejected,
            "expired": s.expired,
            "undelivered": s.undelivered,
            "replayed": s.replayed,
            "handler_errors": s.handler_errors,
            "handler_timeouts": s.handler_timeouts,
            "handler_cancelled": s.handler_cancelled,
            "handler_interrupted": s.handler_interrupted,
            "late_handlers": sum(1 for t in self._late if not t.done()),
            "started_at": s.started_at,
            "subscriptions": len(self._subscriptions),
            "queue_depth": {p.name.lower(): len(q) for p, q in self._queues.items()},
            "replays_pending": len(self._replays),
            "retained_topics": self.retained_topics(),
            "handler_latency_ms": {name: dict(v) for name, v in self._latency.items()},
        }

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _oldest_queued(self, topic: str) -> Optional[int]:
        """The sequence number of the oldest message queued on ``topic``, if any."""
        by_priority = self._queued_seqs.get(topic)
        if not by_priority:
            return None
        return min(seqs[0] for seqs in by_priority.values())

    def _prune_floors(self) -> None:
        """Forget floors no queued message can fall below.

        A floor filters only messages on its own topic, so it is needed only
        while a message on that topic, no newer than the floor, is still
        queued. Asked per topic, this keeps floors bounded under continuous
        traffic, not only when the bus falls idle, and however long some
        unrelated message waits.
        """
        for subscription in list(self._floors):
            floors = self._floors[subscription]
            for topic in [t for t, seq in floors.items() if not self._below(t, seq)]:
                del floors[topic]
            if not floors:
                del self._floors[subscription]

    def _below(self, topic: str, floor: int) -> bool:
        oldest = self._oldest_queued(topic)
        return oldest is not None and oldest <= floor

    def _pop_next(self) -> Optional[Tuple[Message, float, int]]:
        for priority in _DRAIN_ORDER:
            queue = self._queues[priority]
            if queue:
                item = queue.popleft()
                message, _, seq = item
                # A queue is first in, first out, so the message leaving it is
                # also the oldest of its topic at its priority.
                by_priority = self._queued_seqs[message.topic]
                seqs = by_priority[priority]
                if seqs.popleft() != seq:
                    raise RuntimeError(
                        f"bus bookkeeping out of step on {message.topic!r}: please report this"
                    )
                if not seqs:
                    del by_priority[priority]
                    if not by_priority:
                        del self._queued_seqs[message.topic]
                return item
        return None

    async def _run(self) -> None:
        """The dispatcher: one message at a time, replays first, then by priority.

        It sleeps on an event rather than polling, so an idle bus costs nothing.
        """
        try:
            while True:
                if self._replays:
                    entry = self._replays.popleft()
                    retained, retained_seq = self._replays_pending.pop(entry)
                    subscription, topic = entry
                    # Unsubscribed before its turn came: the replay is moot.
                    if subscription not in self._subscriptions:
                        continue
                    self._prune_floors()
                    floors = self._floors.setdefault(subscription, {})
                    floors[topic] = max(floors.get(topic, 0), retained_seq)
                    await self._deliver_all([subscription], retained)
                    continue
                item = self._pop_next()
                if item is None:
                    # Nothing is queued, so no message older than any floor
                    # remains; later ones are newer by construction.
                    self._floors.clear()
                    self._idle.set()
                    self._wakeup.clear()
                    await self._wakeup.wait()
                    continue
                await self._dispatch(*item)
        except asyncio.CancelledError:
            raise
        except BaseException:
            # A bug in the bus itself. Say so as loudly as we can: every
            # drain() waiting on this dispatcher is about to be told too.
            logger.critical("bus dispatcher died", exc_info=True)
            raise

    async def _dispatch(self, message: Message, enqueued_at: float, seq: int) -> None:
        if (
            message.ttl_seconds is not None
            and self._clock() - enqueued_at > message.ttl_seconds
        ):
            self._stats.expired += 1
            logger.debug("bus dropped expired message on %r", message.topic)
            return

        # Chosen at dispatch time, among the subscriptions that existed when
        # the message was accepted (since < seq) and still exist now.
        # ...and, after a replay of this topic, only to subscriptions whose
        # replayed value is older than this message.
        subscribers = [
            s for s in self._subscriptions
            if s.since < seq
            and matches(s.pattern, message.topic)
            and seq > self._floors.get(s, _NO_FLOORS).get(message.topic, 0)
        ]
        if not subscribers:
            self._stats.undelivered += 1
            return

        # Every subscriber gets the message together, and the next message
        # waits until all of them have finished or overrun handler_timeout.
        # That keeps delivery first in, first out within a priority for each
        # subscriber (a timed-out call that ignores cancellation can overlap).
        await self._deliver_all(subscribers, message)

    async def _deliver_all(self, subscribers: List[Subscription], message: Message) -> None:
        """Run each handler as its own task and wait for all of them.

        One helper for both modes (with and without handler_timeout), because
        the task boundary is what tells the two kinds of cancellation apart:

        - the wait itself is cancelled: the DISPATCHER is being stopped. Pass
          the cancellation on to the handlers and re-raise.
        - a handler task ends cancelled while the wait was not: the HANDLER
          (or the node it belongs to) cancelled it. Count it and carry on.
        """
        started = self._clock()
        tasks: Dict[asyncio.Task, Subscription] = {}
        for subscription in subscribers:
            task = asyncio.ensure_future(_invoke(subscription.handler, message))
            task.add_done_callback(
                lambda _t, name=subscription.name: self._record_latency(
                    name, (self._clock() - started) * 1000.0
                )
            )
            tasks[task] = subscription
        try:
            done, pending = await asyncio.wait(tasks, timeout=self._handler_timeout)
        except asyncio.CancelledError:
            for task, subscription in tasks.items():
                if task.done():
                    # Finished before the stop: its outcome still counts.
                    self._account(task, subscription.name, message.topic)
                else:
                    cancel_once(task)       # section 5b, rule 1
                    self._watch_late(task)
                    self._stats.handler_interrupted += 1
            raise

        for task in [t for t in tasks if t in pending]:    # in a repeatable order
            cancel_once(task)               # section 5b, rule 1
            self._watch_late(task)
            self._stats.handler_timeouts += 1
            logger.error(
                "bus handler %r exceeded %.3fs on topic %r and was cancelled",
                tasks[task].name,
                self._handler_timeout,
                message.topic,
            )
        for task in [t for t in tasks if t in done]:
            self._account(task, tasks[task].name, message.topic)

    def _account(self, task: asyncio.Task, name: str, topic: str) -> None:
        """Count and log the outcome of one finished handler task."""
        if task.cancelled():
            self._stats.handler_cancelled += 1
            logger.warning("bus handler %r ended cancelled on topic %r", name, topic)
            return
        error = task.exception()
        if error is not None:
            self._stats.handler_errors += 1
            logger.error(
                "bus handler %r failed on topic %r",
                name,
                topic,
                exc_info=(type(error), error, error.__traceback__),
            )
            return
        self._stats.delivered += 1

    def _watch_late(self, task: "asyncio.Future") -> None:
        self._late.add(task)
        task.add_done_callback(self._reap_late)

    def _reap_late(self, task: "asyncio.Future") -> None:
        self._late.discard(task)
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            logger.error(
                "bus handler raised after being cancelled: %s",
                type(error).__name__,
                exc_info=(type(error), error, error.__traceback__),
            )

    def _record_latency(self, name: str, elapsed_ms: float) -> None:
        entry = self._latency.setdefault(
            name, {"count": 0.0, "total_ms": 0.0, "max_ms": 0.0, "last_ms": 0.0}
        )
        entry["count"] += 1.0
        entry["total_ms"] += elapsed_ms
        entry["last_ms"] = elapsed_ms
        if elapsed_ms > entry["max_ms"]:
            entry["max_ms"] = elapsed_ms
