"""Nodes: the three kinds of thing that live on the bus.

    LoopNode    processes things   a message comes in, work happens, a message goes out
    StoreNode   holds things       write, read and delete requests, answered on the bus
    SensorNode  observes things    samples the world on a timer and reports what it sees

A node states its wiring up front, as class attributes::

    class Doubler(LoopNode):
        NAME = "doubler"
        SUBSCRIBES_TO = ["numbers/raw"]
        PUBLISHES_TO = ["numbers/doubled"]

        async def process(self, message):
            return message.reply("numbers/doubled", {"n": message.payload["n"] * 2})

Those two lists are a promise, and the framework holds the node to it. A node
that publishes on a topic it did not declare gets an UndeclaredPublishError.
The reason is practical: the registry draws its map of the system from these
declarations, and a map is only worth reading if nothing can step off it.

Nodes never hold references to each other. If you find yourself wanting one
node to call a method on another, the thing you want is a topic.

Lifetimes. Each start() begins a lifetime of the node and each stop() or
fail() ends one. Work belongs to the lifetime it began in: when a lifetime
ends, the node waits for that work (stop() gives it STOP_GRACE seconds; fail()
gives it none), cancels what is left, and only then runs on_stop(). Anything
the old lifetime still tries to publish afterwards is refused, so a restarted
node never hears its previous life talking over it.
"""

from __future__ import annotations

import asyncio
import contextvars
import logging
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import (
    Any, Callable, ClassVar, Dict, Mapping, Optional, Sequence, Set, Tuple, Union,
)

from ._ownership import cancel_once
from .bus import MessageBus, Subscription
from .errors import FrameworkError, NodeStateError, UndeclaredPublishError
from .message import Message
from .topics import matches, validate_pattern

logger = logging.getLogger(__name__)

# Which node lifetime the running code belongs to: (id(node), generation). Set
# inside every handler call and sampler, and inherited by any task they create,
# so publish() can recognise work left over from a lifetime that has ended.
_LIFETIME: "contextvars.ContextVar[Optional[Tuple[int, int]]]" = contextvars.ContextVar(
    "cogbus_node_lifetime", default=None
)


class NodeType(Enum):
    LOOP = "loop"
    STORE = "store"
    SENSOR = "sensor"


class NodeState(Enum):
    """Where a node is in its life.

    STOPPED and FAILED are different on purpose. A supervisor must be able to
    tell "someone turned this off" from "this broke", or it will helpfully
    resurrect everything you shut down. STARTING and STOPPING are the
    transitions in between; a second start() or stop() waits for them.
    """

    CREATED = "created"
    STARTING = "starting"
    RUNNING = "running"
    STOPPING = "stopping"
    STOPPED = "stopped"
    FAILED = "failed"


# States in which a node may publish: on_start may announce itself, and work
# finishing inside the stop grace may still deliver its result.
_MAY_PUBLISH = (NodeState.STARTING, NodeState.RUNNING, NodeState.STOPPING)


@dataclass
class NodeStats:
    """Counters every node keeps about itself. The supervisor reads these.

    in_flight  process() and sample() calls under way at this moment
    completed  process() and sample() calls that have ended, whatever the outcome
    errors     every error: failed messages, failed samples and fail() calls
    """

    name: str
    node_type: str
    started_at: Optional[float] = None
    received: int = 0
    processed: int = 0
    published: int = 0
    publish_rejected: int = 0
    samples: int = 0
    errors: int = 0
    in_flight: int = 0
    completed: int = 0
    total_process_ms: float = 0.0
    last_activity: Optional[float] = None
    last_error: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "node_type": self.node_type,
            "started_at": self.started_at,
            "received": self.received,
            "processed": self.processed,
            "published": self.published,
            "publish_rejected": self.publish_rejected,
            "samples": self.samples,
            "errors": self.errors,
            "in_flight": self.in_flight,
            "completed": self.completed,
            "avg_process_ms": (
                self.total_process_ms / self.processed if self.processed else 0.0
            ),
            "last_error": self.last_error,
        }


class BaseNode(ABC):
    """Common wiring and lifecycle. Subclass LoopNode, StoreNode or SensorNode.

    Class attributes to set
        NAME           default name for instances (or pass ``name=`` instead)
        SUBSCRIBES_TO  patterns this node listens to
        PUBLISHES_TO   topics or patterns this node may publish on
        STOP_GRACE     seconds stop() lets work in hand finish before cancelling it
        CANCEL_GRACE   seconds to wait for cancelled work before on_stop runs anyway

    Methods to override
        process(message)  the work; return a Message to publish it, or None
        on_start()        acquire resources; runs before the node subscribes
        on_stop()         release them; runs after the node has unsubscribed
                          and its work in hand has finished or been cancelled
    """

    NAME: ClassVar[str] = ""
    VERSION: ClassVar[str] = "0.1"
    NODE_TYPE: ClassVar[NodeType]
    SUBSCRIBES_TO: ClassVar[Sequence[str]] = ()
    PUBLISHES_TO: ClassVar[Sequence[str]] = ()
    # Hand the node the current value of any retained topic it subscribes to as
    # soon as it starts, so a restarted node wakes up knowing the present state.
    REPLAY_RETAINED: ClassVar[bool] = True
    STOP_GRACE: ClassVar[float] = 5.0
    CANCEL_GRACE: ClassVar[float] = 1.0

    def __init__(self, bus: MessageBus, *, name: Optional[str] = None) -> None:
        if not isinstance(getattr(type(self), "NODE_TYPE", None), NodeType):
            raise TypeError(
                f"{type(self).__name__} must derive from LoopNode, StoreNode or "
                "SensorNode; BaseNode alone has no kind"
            )
        self.bus = bus
        self.name = name or self.NAME
        if not self.name:
            raise ValueError(
                f"{type(self).__name__} needs a name: set the NAME class "
                "attribute or pass name=..."
            )
        # Check the wiring now. A typo in a pattern should stop you when you
        # build the node, not when the first message fails to arrive.
        for pattern in (*self.SUBSCRIBES_TO, *self.PUBLISHES_TO):
            validate_pattern(pattern)
        self._state = NodeState.CREATED
        self._subscriptions: list[Subscription] = []
        self.stats = NodeStats(name=self.name, node_type=self.NODE_TYPE.value)
        # Lifetime bookkeeping: the generation counts ended lifetimes, _active
        # holds the tasks inside process() or sample() right now, and
        # _cancelled_by_us remembers which of them we cancelled on purpose.
        self._generation = 0
        self._active: Set[asyncio.Task] = set()
        self._cancelled_by_us: Set[asyncio.Task] = set()
        self._lock: Optional[asyncio.Lock] = None
        self._lock_loop: Optional[asyncio.AbstractEventLoop] = None
        # The teardown under way, if any. It outlives a cancelled stop() or
        # fail() caller, and every later lifecycle call waits for it.
        self._teardown_task: Optional[asyncio.Task] = None

    # ------------------------------------------------------------------
    # State
    # ------------------------------------------------------------------

    @property
    def state(self) -> NodeState:
        return self._state

    @property
    def running(self) -> bool:
        return self._state is NodeState.RUNNING

    def _check_lifetime(self, action: str) -> None:
        """Section 5b, rule 2: code acts only within the lifetime it began in.

        Code running outside any lifetime of this node (its owner, a
        supervisor) passes. Code from an ended lifetime of this node, such
        as a task an earlier on_start created, is refused before it can
        touch the node's state.
        """
        lifetime = _LIFETIME.get()
        if lifetime is not None and lifetime[0] == id(self) and lifetime[1] != self._generation:
            raise NodeStateError(
                f"node {self.name!r}: work from a lifetime that has ended (the node "
                f"was stopped or failed) tried to {action}"
            )

    def _lifecycle_lock(self) -> asyncio.Lock:
        # One lock per event loop, so a node object reused across asyncio.run
        # calls (as tests do) never holds a lock bound to a dead loop.
        loop = asyncio.get_running_loop()
        if self._lock is None or self._lock_loop is not loop:
            self._lock = asyncio.Lock()
            self._lock_loop = loop
        return self._lock

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Run ``on_start``, subscribe, and begin receiving. Safe to call twice.

        Lifecycle calls are serialised: two simultaneous starts open resources
        once, and a start never runs on top of a teardown that is still under
        way. ``on_start`` finishes before the first subscription is made, so
        no message can reach ``process`` while the node is still getting
        ready. If anything fails, every subscription made so far is rolled
        back and the node is left FAILED: a half-started node is a lie on the map.
        """
        self._check_lifetime("start it")
        async with self._lifecycle_lock():
            self._check_lifetime("start it")      # again: the lock may have waited
            await self._start_locked()

    async def _supervised_restart(self, expected_generation: int) -> bool:
        """Restart on a supervisor's behalf, only if nothing has changed since.

        The supervisor saw the node FAILED in lifetime ``expected_generation``.
        If, by the time this call holds the lifecycle lock, the owner has
        stopped the node, or restarted it, or it has failed again, the owner's
        intent wins and nothing is started. Returns whether it started.
        """
        async with self._lifecycle_lock():
            await self._join_teardown()
            if self._state is not NodeState.FAILED or self._generation != expected_generation:
                return False
            await self._start_locked()
            return True

    async def _start_locked(self) -> None:
        await self._join_teardown()
        if self._state is NodeState.RUNNING:
            return
        self._state = NodeState.STARTING
        acquired: list[Subscription] = []
        ready = False
        try:
            # Tasks created by on_start belong to this lifetime, like the work
            # of process() and sample(): the publication fence covers them too.
            token = _LIFETIME.set((id(self), self._generation))
            try:
                await self.on_start()
            finally:
                _LIFETIME.reset(token)
            ready = True
            for pattern in self.SUBSCRIBES_TO:
                acquired.append(self.bus.subscribe(pattern, self._handle, name=self.name))
            self._subscriptions = acquired
            self._state = NodeState.RUNNING
            self.stats.started_at = time.time()
            if self.REPLAY_RETAINED:
                for subscription in acquired:
                    await self.bus.replay_retained(subscription)
            self._begin_work()
        except BaseException as exc:
            for subscription in acquired:
                self.bus.unsubscribe(subscription)
            self._subscriptions = []
            self._state = NodeState.FAILED
            # This attempt's lifetime is over: nothing it launched may publish
            # into the next one.
            closing = self._generation
            self._generation += 1
            self.stats.last_error = f"start failed: {type(exc).__name__}: {exc}"
            if ready:
                # on_start had finished, so whatever it opened must be closed,
                # by on_stop running as the lifetime it closes.
                token = _LIFETIME.set((id(self), closing))
                try:
                    await self.on_stop()
                except Exception:
                    logger.error(
                        "node %r: on_stop raised while undoing a failed start",
                        self.name, exc_info=True,
                    )
                finally:
                    _LIFETIME.reset(token)
            raise
        logger.info("node %r started (%s)", self.name, self.NODE_TYPE.value)

    async def stop(self) -> None:
        """End this lifetime on purpose. The node ends STOPPED, whatever it was.

        In order: unsubscribe, so nothing new arrives; give work in hand up to
        STOP_GRACE seconds to finish (it may still publish its result); end
        the lifetime, so nothing from it publishes after that; cancel what is
        left; then run ``on_stop``. Resources are never closed under a handler
        that is still using them, unless that handler ignores cancellation,
        which is logged.

        The teardown runs as a task of its own. If the caller of ``stop`` is
        cancelled, the teardown carries on, and the next ``start`` or ``stop``
        waits for it. Stopping a FAILED or never-started node records the
        intent, so a supervisor will not restart it. A stop that arrives while
        a start is in progress waits for the start to finish first.
        """
        self._check_lifetime("stop it")
        # A teardown already under way as this call arrives is the one this
        # caller is waiting on, even if it ends while we wait for the lock.
        arriving = self._teardown_task
        if arriving is not None and arriving.done():
            arriving = None
        async with self._lifecycle_lock():
            self._check_lifetime("stop it")
            joined = await self._join_teardown() or arriving
            state = self._state
            if state is NodeState.STOPPED:
                # A stop that waited for another stop's teardown reports how
                # that teardown ended, not just that it ended.
                if joined is not None and not joined.cancelled() and joined.exception():
                    raise joined.exception()  # type: ignore[misc]
                return
            if state in (NodeState.CREATED, NodeState.FAILED):
                # Nothing to take apart (a failure's teardown has just been
                # joined), but the intent is recorded, and the new generation
                # tells any queued automatic restart that it is out of date.
                self._state = NodeState.STOPPED
                self._generation += 1
                logger.info("node %r stopped (it was %s)", self.name, state.value)
                return
            self._state = NodeState.STOPPING
            self._release()
            teardown = self._begin_teardown(
                grace=self.STOP_GRACE,
                exclude=asyncio.current_task(),
                end_lifetime=True,
                final_state=NodeState.STOPPED,
                closing=self._generation,
            )
            # Shielded: a cancelled caller does not abandon the teardown.
            await asyncio.shield(teardown)
        logger.info("node %r stopped", self.name)

    async def fail(self, error: Union[BaseException, str]) -> None:
        """Declare this node broken. It unsubscribes and ends FAILED.

        Call this from inside a node that has discovered it cannot go on (a
        lost connection, a corrupt file). A supervisor treats FAILED as a
        crash and restarts the node with backoff; STOPPED it leaves alone.

        The lifetime ends at once: other work in hand is cancelled without
        grace and nothing more from this lifetime is published. ``on_stop``
        has run when ``fail`` returns (it runs as a task of its own, so a
        cancelled caller does not abandon it). Called from inside ``process``
        or ``sample``, return straight afterwards: the resources are closed.
        If a stop is already under way, the error is recorded and the stop
        wins; a node that is not running only records the error.
        """
        self._check_lifetime("fail it")
        teardown = self._fail_now(error, exclude=asyncio.current_task())
        if teardown is not None:
            await asyncio.shield(teardown)

    def _fail_now(
        self, error: Union[BaseException, str], *, exclude: Optional[asyncio.Task]
    ) -> Optional[asyncio.Task]:
        """The synchronous part of fail(): nothing can see a node half failed."""
        self.stats.errors += 1
        self.stats.last_error = (
            error if isinstance(error, str) else f"{type(error).__name__}: {error}"
        )
        if self._state is not NodeState.RUNNING:
            if self._state is NodeState.CREATED:
                self._state = NodeState.FAILED
            logger.error(
                "node %r failed while %s: %s",
                self.name, self._state.value, self.stats.last_error,
            )
            return None
        self._state = NodeState.FAILED
        self._release()
        closing = self._generation
        self._generation += 1
        logger.error("node %r failed: %s", self.name, self.stats.last_error)
        return self._begin_teardown(
            grace=0.0, exclude=exclude, end_lifetime=False, final_state=None,
            closing=closing,
        )

    def _release(self) -> None:
        for subscription in self._subscriptions:
            self.bus.unsubscribe(subscription)
        self._subscriptions = []
        self._end_work()

    def _begin_teardown(
        self,
        *,
        grace: float,
        exclude: Optional[asyncio.Task],
        end_lifetime: bool,
        final_state: Optional[NodeState],
        closing: int,
    ) -> asyncio.Task:
        task = asyncio.create_task(
            self._teardown(grace, exclude, end_lifetime, final_state, closing),
            name=f"{self.name}-teardown",
        )
        # Retrieved here so that an error nobody awaits is never "unretrieved";
        # it has already been logged by _teardown itself.
        task.add_done_callback(lambda t: t.cancelled() or t.exception())
        self._teardown_task = task
        return task

    async def _join_teardown(self) -> Optional[asyncio.Task]:
        """Wait for a teardown under way. Returns it if there was one to wait for."""
        task = self._teardown_task
        if task is not None and not task.done():
            await asyncio.wait({task})
            return task
        return None

    async def _teardown(
        self,
        grace: float,
        exclude: Optional[asyncio.Task],
        end_lifetime: bool,
        final_state: Optional[NodeState],
        closing: int,
    ) -> None:
        """Let work finish within ``grace``, end the lifetime, cancel the rest,
        then run ``on_stop`` as the lifetime ``closing`` (so neither it nor any
        task it creates can publish once that lifetime has ended).

        Never waits for, or cancels, ``exclude``: the task that asked for the
        teardown (stop() or fail() called from inside process() must not wait
        for itself).
        """
        try:
            work = {t for t in self._workers() if t is not exclude and not t.done()}
            if work and grace > 0:
                _, work = await asyncio.wait(work, timeout=grace)
            if end_lifetime:
                # The lifetime ends when the grace does. Work that ignores the
                # cancellation below can no longer publish.
                self._generation += 1
            if work:
                for task in work:
                    # Section 5b, rule 1: a task the bus has already
                    # cancelled (a deadline) is waited for, not cancelled again.
                    if cancel_once(task):
                        self._cancelled_by_us.add(task)
                _, stubborn = await asyncio.wait(work, timeout=self.CANCEL_GRACE)
                if stubborn:
                    logger.error(
                        "node %r: %d task(s) ignored cancellation for %.2fs; "
                        "on_stop runs anyway",
                        self.name, len(stubborn), self.CANCEL_GRACE,
                    )
            self._cancelled_by_us = {t for t in self._cancelled_by_us if not t.done()}
            _LIFETIME.set((id(self), closing))     # this task's own context
            try:
                await self.on_stop()
            except Exception:
                logger.error("node %r: on_stop raised", self.name, exc_info=True)
                if final_state is NodeState.STOPPED:
                    raise           # stop() reports it to its caller
        except asyncio.CancelledError:
            # Only a deliberate cancel reaches here (a supervisor's deadline):
            # callers wait through a shield. Say plainly what is left undone.
            self.stats.last_error = (
                "teardown cancelled before on_stop finished; what on_start "
                "opened may still be open"
            )
            logger.error("node %r: %s", self.name, self.stats.last_error)
            raise
        finally:
            if final_state is not None:
                self._state = final_state

    # Hooks for node kinds that run work of their own (SensorNode's sampler).
    def _begin_work(self) -> None:
        """Called once the node is RUNNING."""

    def _end_work(self) -> None:
        """Called when a lifetime starts to end, after unsubscribing."""

    def _workers(self) -> Set[asyncio.Task]:
        """Tasks belonging to the current lifetime, for a teardown to wait on."""
        return set(self._active)

    async def on_start(self) -> None:
        """Override to open files, connections and the like."""

    async def on_stop(self) -> None:
        """Override to close what ``on_start`` opened."""

    # ------------------------------------------------------------------
    # Work
    # ------------------------------------------------------------------

    @abstractmethod
    async def process(self, message: Message) -> Optional[Message]:
        """Handle one message. Return a Message to publish it, or None."""

    async def publish(self, message: Message, *, retain: Optional[bool] = None) -> bool:
        """Publish on one of this node's declared topics.

        Returns False if the bus queue was full and the message was shed.
        Raises UndeclaredPublishError for a topic outside PUBLISHES_TO, and
        NodeStateError when the node is not starting, running or stopping, or
        when the caller belongs to a lifetime of this node that has ended.
        """
        if not any(matches(pattern, message.topic) for pattern in self.PUBLISHES_TO):
            raise UndeclaredPublishError(
                f"node {self.name!r} published on {message.topic!r}, which is not in "
                f"its PUBLISHES_TO {list(self.PUBLISHES_TO)!r}. Declare the topic, "
                "or the system map will not show this connection."
            )
        self._check_lifetime(f"publish on {message.topic!r}")
        if self._state not in _MAY_PUBLISH:
            raise NodeStateError(
                f"node {self.name!r} is {self._state.value}; only a starting, running "
                f"or stopping node may publish (topic {message.topic!r})"
            )
        if message.source != self.name:
            message = message.with_source(self.name)
        accepted = await self.bus.publish(message, retain=retain)
        if accepted:
            self.stats.published += 1
            self.stats.last_activity = time.monotonic()
        else:
            self.stats.publish_rejected += 1
        return accepted

    async def _handle(self, message: Message) -> None:
        """Bus-facing handler: bookkeeping around ``process``."""
        if self._state is not NodeState.RUNNING:
            return
        generation = self._generation
        task = asyncio.current_task()
        token = _LIFETIME.set((id(self), generation))
        stats = self.stats
        stats.received += 1
        stats.in_flight += 1
        if task is not None:
            self._active.add(task)
        started = time.monotonic()
        try:
            response = await self.process(message)
            if response is not None:
                if generation == self._generation and self._state in _MAY_PUBLISH:
                    await self.publish(response)
                else:
                    logger.info(
                        "node %r: discarded the result of work whose lifetime had ended",
                        self.name,
                    )
            stats.processed += 1
        except asyncio.CancelledError:
            if task not in self._cancelled_by_us:
                # Not our own shutdown: a bus deadline, or the handler itself.
                stats.errors += 1
                stats.last_error = "cancelled while processing (handler timeout or cancellation)"
            raise
        except Exception as exc:
            stats.errors += 1
            stats.last_error = f"{type(exc).__name__}: {exc}"
            # Re-raise: the bus logs the traceback once and shields the other
            # subscribers. Swallowing it here would hide the failure from both.
            raise
        finally:
            self._active.discard(task)  # type: ignore[arg-type]
            stats.in_flight -= 1
            stats.completed += 1
            now = time.monotonic()
            stats.total_process_ms += (now - started) * 1000.0
            stats.last_activity = now
            _LIFETIME.reset(token)

    # ------------------------------------------------------------------
    # Description
    # ------------------------------------------------------------------

    def describe(self) -> Dict[str, Any]:
        """Metadata for the registry, a dashboard, or a diagram."""
        return {
            "name": self.name,
            "class": type(self).__name__,
            "version": self.VERSION,
            "type": self.NODE_TYPE.value,
            "state": self._state.value,
            "subscribes_to": list(self.SUBSCRIBES_TO),
            "publishes_to": list(self.PUBLISHES_TO),
            # How many channels meet at this node. A 2 is a pipe; a 7 is a hub
            # you should think twice about. Counted, never hand-typed.
            "connections": len(self.SUBSCRIBES_TO) + len(self.PUBLISHES_TO),
            "stats": self.stats.to_dict(),
        }

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.name!r} {self._state.value}>"


class LoopNode(BaseNode):
    """A node that processes things. Implement ``process``."""

    NODE_TYPE = NodeType.LOOP


class StoreNode(BaseNode):
    """A node that holds things.

    Declare which topics mean write, read and delete, and implement the
    matching methods. SUBSCRIBES_TO is derived from the three lists::

        class Notes(StoreNode):
            NAME = "notes"
            WRITE_TOPICS = ["notes/write"]
            READ_TOPICS = ["notes/query"]
            PUBLISHES_TO = ["notes/result"]

    Routing is by declaration, never by guessing from the topic's spelling.
    """

    NODE_TYPE = NodeType.STORE
    WRITE_TOPICS: ClassVar[Sequence[str]] = ()
    READ_TOPICS: ClassVar[Sequence[str]] = ()
    DELETE_TOPICS: ClassVar[Sequence[str]] = ()

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if "SUBSCRIBES_TO" not in cls.__dict__:
            cls.SUBSCRIBES_TO = tuple(
                dict.fromkeys((*cls.WRITE_TOPICS, *cls.READ_TOPICS, *cls.DELETE_TOPICS))
            )

    async def process(self, message: Message) -> Optional[Message]:
        routes = (
            (self.WRITE_TOPICS, self.write),
            (self.READ_TOPICS, self.read),
            (self.DELETE_TOPICS, self.delete),
        )
        for patterns, operation in routes:
            if any(matches(pattern, message.topic) for pattern in patterns):
                return await operation(message)
        raise FrameworkError(
            f"store {self.name!r} received {message.topic!r}, which is not listed in "
            "its WRITE_TOPICS, READ_TOPICS or DELETE_TOPICS"
        )

    async def write(self, message: Message) -> Optional[Message]:
        raise NotImplementedError(f"{type(self).__name__}.write() is not implemented")

    async def read(self, message: Message) -> Optional[Message]:
        raise NotImplementedError(f"{type(self).__name__}.read() is not implemented")

    async def delete(self, message: Message) -> Optional[Message]:
        raise NotImplementedError(f"{type(self).__name__}.delete() is not implemented")


class SensorNode(BaseNode):
    """A node that observes things.

    Implement ``sample`` to take a reading; the sensor waits SAMPLE_INTERVAL
    seconds after each reading before the next (a fixed delay, so the period
    is the time a reading takes plus the interval). Return a Message to
    publish it, or None when there is nothing to report. A sensor can also
    react to messages by overriding ``process``. Set SAMPLE_INTERVAL to None
    (or 0) for a purely event-driven sensor.

    One failed sample is logged and counted, and the sensor tries again on the
    next tick. A sensor that cannot recover should call ``fail``.
    """

    NODE_TYPE = NodeType.SENSOR
    SAMPLE_INTERVAL: ClassVar[Optional[float]] = 1.0

    def __init__(
        self,
        bus: MessageBus,
        *,
        name: Optional[str] = None,
        sample_interval: Optional[float] = None,
    ) -> None:
        super().__init__(bus, name=name)
        self.sample_interval = (
            self.SAMPLE_INTERVAL if sample_interval is None else sample_interval
        )
        if self.sample_interval is not None and not (
            0 <= self.sample_interval < float("inf")
        ):
            raise ValueError(
                f"sample_interval must be a finite number of seconds, at least 0, "
                f"got {self.sample_interval!r}"
            )
        self._sampler: Optional[asyncio.Task] = None

    def _begin_work(self) -> None:
        if self.sample_interval and self.sample_interval > 0:
            self._sampler = asyncio.create_task(
                self._sample_loop(self._generation), name=f"{self.name}-sampler"
            )

    def _end_work(self) -> None:
        # A sampler waiting between readings has no work in hand: stop it now
        # rather than let stop() spend its grace on a sleep. One that is inside
        # sample() is left to the teardown, like any handler.
        task = self._sampler
        if (
            task is not None
            and not task.done()
            and task not in self._active
            and task is not asyncio.current_task()
            and cancel_once(task)
        ):
            self._cancelled_by_us.add(task)

    def _workers(self) -> Set[asyncio.Task]:
        work = set(self._active)
        if self._sampler is not None and not self._sampler.done():
            work.add(self._sampler)
        return work

    async def _sample_loop(self, generation: int) -> None:
        task = asyncio.current_task()
        _LIFETIME.set((id(self), generation))
        stats = self.stats
        try:
            while self._state is NodeState.RUNNING and generation == self._generation:
                if task is not None:
                    self._active.add(task)
                stats.in_flight += 1
                try:
                    reading = await self.sample()
                    stats.samples += 1
                    if reading is not None and generation == self._generation:
                        await self.publish(reading)
                except Exception as exc:
                    stats.errors += 1
                    stats.last_error = f"{type(exc).__name__}: {exc}"
                    logger.error("sensor %r: sample failed", self.name, exc_info=True)
                finally:
                    self._active.discard(task)  # type: ignore[arg-type]
                    stats.in_flight -= 1
                    stats.completed += 1
                # The lifetime may have ended while we sampled (stop, or fail()
                # called from inside sample()). Bow out rather than sleep.
                if self._state is not NodeState.RUNNING or generation != self._generation:
                    return
                await asyncio.sleep(self.sample_interval or 0)
        except asyncio.CancelledError:
            # Anywhere in the loop, inside sample() or between samples: unless
            # it is the node's own shutdown, a sensor whose sampler has died is
            # not running, so it must not look it.
            if (
                task not in self._cancelled_by_us
                and generation == self._generation
                and self._state is NodeState.RUNNING
            ):
                self._fail_now(
                    "sampler cancelled unexpectedly (CancelledError from sample() "
                    "or an outside cancel)",
                    exclude=task,
                )
            raise

    async def sample(self) -> Optional[Message]:
        """Take one reading. Return a Message to publish, or None."""
        return None

    async def process(self, message: Message) -> Optional[Message]:
        """Event-driven sensors override this. The default ignores messages."""
        return None


class PendingRequests:
    """Correlation ids with a timeout, for request and reply over topics.

    Pub/sub has no return address. When a node asks a question on one topic and
    the answer comes back later on another, something has to remember what the
    question was, and also has to forget it if the answer never comes.
    Otherwise every crashed responder leaks a little memory for ever. This
    helper does both::

        request_id = self.pending.track(context={"asked_by": message.source})
        ...
        entry = self.pending.pop(reply.payload["request_id"])
        if entry is None:
            return None        # too late, or not ours

    ``pop`` returns ``(context, trace_id)`` or None. Expiry is lazy: entries
    older than the timeout are dropped (and counted in ``expired``) the next
    time ``track``, ``pop`` or ``len`` is called. Nothing runs on a timer.
    """

    def __init__(
        self,
        timeout_seconds: float = 30.0,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not timeout_seconds > 0:
            raise ValueError("timeout_seconds must be positive")
        self.timeout_seconds = timeout_seconds
        self._clock = clock
        self._pending: Dict[str, Tuple[float, Mapping[str, Any], str]] = {}
        self.expired = 0

    def track(self, context: Optional[Mapping[str, Any]] = None, trace_id: str = "") -> str:
        """Remember a request. Returns the id to send along with it."""
        self._prune()
        request_id = uuid.uuid4().hex
        self._pending[request_id] = (self._clock(), dict(context or {}), trace_id)
        return request_id

    def pop(self, request_id: Optional[str]) -> Optional[Tuple[Mapping[str, Any], str]]:
        """Claim a request by id. None if it is unknown or has timed out."""
        self._prune()
        if request_id is None:
            return None
        entry = self._pending.pop(request_id, None)
        if entry is None:
            return None
        _, context, trace_id = entry
        return context, trace_id

    def _prune(self) -> None:
        now = self._clock()
        stale = [
            request_id
            for request_id, (created, _, _) in self._pending.items()
            if now - created > self.timeout_seconds
        ]
        for request_id in stale:
            del self._pending[request_id]
            self.expired += 1
            logger.warning("pending request %s expired with no reply", request_id)

    def __len__(self) -> int:
        self._prune()
        return len(self._pending)
