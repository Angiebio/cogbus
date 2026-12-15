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

How the lifecycle code is written (docs/DESIGN-NOTES.md, section 5b). Between
two awaits nothing else runs, so a decision and the act that follows it are
safe together, and a decision carried across an await is a guess about a world
that has moved on. Three habits follow, and they are the whole method:

- a call that must wait does so in one place, ``_until``, which asks its
  question again after every change and returns in the same step as the answer;
- whatever changes a node's state is a plain function, which cannot await;
- a call is about one lifetime, an object it holds, and never about "whatever
  the node is doing by the time I get there".
"""

from __future__ import annotations

import asyncio
import contextvars
import functools
import logging
import time
import uuid
from abc import ABC, abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from typing import (
    Any, Callable, ClassVar, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple, Union,
)

from ._eager import refuse_eager_tasks
from ._ownership import cancel_once
from .bus import MessageBus, Subscription
from .errors import FrameworkError, NodeStateError, UndeclaredPublishError
from .message import Message
from .topics import matches, validate_pattern

logger = logging.getLogger(__name__)


class _Lifetime:
    """One life of one node: from a start() to the end of its cleanup.

    An object, and not a number on the node, so that everything belonging to a
    life hangs on that life. Code that outlives it still holds it, can see that
    it has ended, and has no way to reach the life that came after.
    """

    __slots__ = (
        "node", "ended", "over", "stop_asked", "asker", "in_hand", "helpers",
        "subscriptions", "error", "opener",
    )

    def __init__(self, node: "BaseNode") -> None:
        self.node = node
        self.ended = False          # its work may no longer publish or change the node
        self.over = False           # and its cleanup has finished too
        # A stop() is waiting for this life to end: it was called while
        # on_start ran, or it took over this life's cleanup while it ran.
        self.stop_asked = False
        # Tasks inside on_start, process() or sample() at this moment, and the
        # tasks the node itself runs for this life (a sensor's sampler). Dicts
        # used as ordered sets: the framework cancels in the order work began,
        # so a run on a deterministic event loop can be replayed exactly.
        self.in_hand: Dict["asyncio.Task[Any]", None] = {}
        self.helpers: Dict["asyncio.Task[Any]", None] = {}
        # The task whose stop() or fail() is ending this life. The cleanup does
        # not wait for it: it may be waiting for the cleanup.
        self.asker: Optional["asyncio.Task[Any]"] = None
        self.subscriptions: List[Subscription] = []
        self.error: Optional[BaseException] = None      # how the cleanup went wrong
        # The task whose start() began this life. A registry's start_all that
        # fails undoes only the lives its own task opened (registry.py).
        self.opener: Optional["asyncio.Task[Any]"] = None


# Which lives the running code belongs to, at most one per node. Set around
# every hook, handler and sampler, and inherited by any task they create, so
# the node can recognise work left over from a life that has ended.
_LIVES: "contextvars.ContextVar[Tuple[_Lifetime, ...]]" = contextvars.ContextVar(
    "cogbus_node_lifetimes", default=()
)


@contextmanager
def _living(life: _Lifetime) -> Iterator[None]:
    """Run the block as part of ``life``."""
    others = tuple(other for other in _LIVES.get() if other.node is not life.node)
    token = _LIVES.set((*others, life))
    try:
        yield
    finally:
        _LIVES.reset(token)


class NodeType(Enum):
    LOOP = "loop"
    STORE = "store"
    SENSOR = "sensor"


class NodeState(Enum):
    """Where a node is in its life.

    STOPPED and FAILED are different on purpose. A supervisor must be able to
    tell "someone turned this off" from "this broke", or it will helpfully
    resurrect everything you shut down. STARTING and STOPPING are the
    transitions in between.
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
        self.stats = NodeStats(name=self.name, node_type=self.NODE_TYPE.value)
        self._state = NodeState.CREATED
        # The current life, or the last one. A node that has never started has
        # an empty life behind it, so nobody has to ask whether there is one.
        self._life = _Lifetime(self)
        self._life.ended = self._life.over = True
        # The cleanup under way, if any. It is a task of its own, so it outlives
        # a cancelled caller, and every later start waits for it.
        self._cleanup: Optional["asyncio.Task[None]"] = None
        # How many times its owner has called stop() and start(). A registry's
        # bulk call compares them with what they were when it was made: a
        # word given to this node since is later than the bulk call's, and wins.
        self._stops = 0
        self._starts = 0
        self._changed: Optional["asyncio.Future[None]"] = None      # see _until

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
        if any(life.ended for life in _LIVES.get() if life.node is self):
            raise NodeStateError(
                f"node {self.name!r}: work from a lifetime that has ended (the node "
                f"was stopped or failed) tried to {action}"
            )

    def _called_from_inside(self) -> bool:
        """The running code is part of some life of this node, not its owner."""
        return any(life.node is self for life in _LIVES.get())

    def _running_in(self, life: _Lifetime) -> bool:
        return self._life is life and self._state is NodeState.RUNNING

    @property
    def _between_lives(self) -> bool:
        """No start and no cleanup is under way, so a new life could begin now."""
        return self._cleanup is None and self._state is not NodeState.STARTING

    def _become(self, state: NodeState) -> None:
        """Change state, and wake every call that is waiting for something to change."""
        self._state = state
        changed, self._changed = self._changed, None
        if changed is not None:
            changed.set_result(None)

    async def _until(self, settled: Callable[[], bool]) -> None:
        """The one place a lifecycle call waits.

        ``settled`` is asked again after every change of state, and once more
        at the end: when this returns, its answer was given in the same step,
        so the caller may act on it, up to the caller's own next await. It may
        raise, to refuse a call that has gone out of date while it waited.
        (This is a condition variable. It needs no lock, because between two
        awaits nothing else runs.)
        """
        while not settled():
            loop = asyncio.get_running_loop()
            if self._changed is None or self._changed.get_loop() is not loop:
                self._changed = loop.create_future()
            # wait(), because awaiting the future itself would let one cancelled
            # caller cancel it for all the others.
            await asyncio.wait({self._changed})

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Run ``on_start``, subscribe, and begin receiving. Safe to call twice.

        Two simultaneous starts open resources once, and a start never runs on
        top of a cleanup that is still under way: it waits. ``on_start``
        finishes before the first subscription is made, so no message can reach
        ``process`` while the node is still getting ready. If anything fails,
        every subscription made so far is rolled back and the node is left
        FAILED: a half-started node is a lie on the map.

        The owner's last word wins. A start still waiting when ``stop`` is
        called has been overtaken: it returns without having run ``on_start``.
        Called by the node's own work, it is a no-op while the node runs and
        raises otherwise: that work is part of the start or the stop it would
        be waiting for.

        Raises FrameworkError on an event loop with an eager task factory,
        which 0.1.0 does not support (README, "Known limitations").
        """
        refuse_eager_tasks(f"node {self.name!r}: start()")
        stops = self._stops
        self._check_lifetime("start it")
        inside = self._called_from_inside()
        if inside and not self.running:
            raise NodeStateError(
                f"node {self.name!r}: start() was called by the node's own work while it is "
                f"{self._state.value}; that work is part of what start() would wait for"
            )
        if not inside:
            self._starts += 1       # the owner's word, given now

        def settled() -> bool:
            self._check_lifetime("start it")
            return self._stops != stops or self._between_lives

        await self._until(settled)
        if self._stops != stops:
            logger.info("node %r: a start was overtaken by a stop", self.name)
        elif not self.running:
            await self._open(_Lifetime(self))

    async def _open(self, life: _Lifetime) -> None:
        """Begin ``life``. Call it in the step that found the node between lives."""
        task = asyncio.current_task()
        assert task is not None and self._between_lives
        self._life = life
        life.opener = task
        self._become(NodeState.STARTING)
        life.in_hand[task] = None
        opened = False
        try:
            with _living(life):
                await self.on_start()
            opened = True
            # Nothing below waits: from here to RUNNING is one step.
            if not life.stop_asked:
                for pattern in self.SUBSCRIBES_TO:
                    life.subscriptions.append(self.bus.subscribe(
                        pattern, functools.partial(self._handle, life), name=self.name
                    ))
                if self.REPLAY_RETAINED:
                    for subscription in life.subscriptions:
                        self.bus.replay_retained_nowait(subscription)
                self.stats.started_at = time.time()
                self._become(NodeState.RUNNING)
                self._begin_work(life)
        except BaseException as exc:
            life.in_hand.pop(task, None)
            self.stats.last_error = f"start failed: {type(exc).__name__}: {exc}"
            if opened:
                # on_start had finished, so whatever it opened must be closed.
                self._close(life, NodeState.FAILED)
                await self._until(lambda: life.over)
            else:
                # Nothing this attempt launched may act in the next one.
                life.ended = life.over = True
                self._become(NodeState.STOPPED if life.stop_asked else NodeState.FAILED)
            raise
        life.in_hand.pop(task, None)
        if life.stop_asked:
            self._close(life, NodeState.STOPPING)       # asked to stop before it had begun
        else:
            logger.info("node %r started (%s)", self.name, self.NODE_TYPE.value)

    async def stop(self) -> None:
        """End this lifetime on purpose. The node ends STOPPED, whatever it was.

        In order: unsubscribe, so nothing new arrives; give work in hand up to
        STOP_GRACE seconds to finish (it may still publish its result); end
        the lifetime, so nothing from it publishes after that; cancel what is
        left; then run ``on_stop``. Resources are never closed under a handler
        that is still using them, unless that handler ignores cancellation,
        which is logged.

        The stop is settled the moment it is called, and only the waiting can
        be given up: if the caller of ``stop`` is cancelled, or stops waiting,
        the cleanup carries on and the node still ends STOPPED. That holds for
        a node that is FAILED and still cleaning up (the cleanup becomes this
        stop's, and no supervisor may cut it short or restart the node) and for
        one still in ``on_start`` (which finishes, and is then closed).

        Raises what ``on_stop`` raised, to every stop that waited for it.

        One exception to "settled when called", where a supervisor's deadline
        got there first. If ``lifecycle_timeout`` has already cancelled a
        FAILED node's cleanup, a stop called while that cancelled cleanup is
        still finishing cannot save it, and raises ``NodeStateError`` to say
        so; a stop called after it has ended returns normally, and the
        unfinished cleanup is recorded in ``stats.last_error``. Either way the
        node ends STOPPED, and whatever ``on_stop`` did not close may be open.

        Called by the node's own work (``on_start``, a handler of a node that
        is already stopping, or a task such code is waiting for), it records
        the stop and returns at once: the node may be waiting for you.
        """
        self._check_lifetime("stop it")
        life, task, was = self._life, asyncio.current_task(), self._state
        inside = self._called_from_inside()
        if not inside:
            # The owner's word overtakes every start that is still waiting (and
            # wakes them, so they hear it now). The node's own work speaks for
            # its own life, and for no later one.
            self._stops += 1
            self._become(was)
        if was is NodeState.STOPPED:
            return
        if was is NodeState.RUNNING:
            self._close(life, NodeState.STOPPING, grace=self.STOP_GRACE, asker=task)
        elif was is NodeState.STARTING:
            life.stop_asked = True
        elif life.over:
            # CREATED, or FAILED with nothing left to take apart. The intent is
            # recorded, so a supervisor will not restart the node.
            self._become(NodeState.STOPPED)
            logger.info("node %r stopped (it was %s)", self.name, was.value)
            return
        elif was is NodeState.FAILED:
            # The cleanup under way is now this stop's. (If it has just ended,
            # in a step whose bookkeeping is still to come, there is nothing to
            # rely on: the node is simply stopped when it is done.)
            assert self._cleanup is not None
            life.stop_asked = not self._cleanup.done()
            self._become(NodeState.STOPPING)
        if inside and not (task is life.asker and task in life.in_hand):
            # Work of this life (on_start, a handler, a task either of them is
            # waiting for) that the cleanup may be waiting for in turn. It must
            # not wait back. Only the handler that asked is left out of the wait.
            return
        await self._until(lambda: life.over)
        if life.error is not None:
            raise life.error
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
        wins; a node that is not running only records the error. Called from a
        task that ``process`` or ``on_start`` is waiting for, it returns at
        once, as ``stop`` does. (If a supervisor's deadline cuts the cleanup
        short, ``fail`` returns when it ends, and ``on_stop`` has not finished.)
        """
        self._check_lifetime("fail it")
        life, task = self._life, asyncio.current_task()
        if self._fail_now(error, asker=task):
            if self._called_from_inside() and task not in life.in_hand:
                return
            await self._until(lambda: life.over)

    def _fail_now(
        self, error: Union[BaseException, str], *, asker: Optional["asyncio.Task[Any]"]
    ) -> bool:
        """The decision in fail(). Returns whether it ended a lifetime."""
        self.stats.errors += 1
        self.stats.last_error = (
            error if isinstance(error, str) else f"{type(error).__name__}: {error}"
        )
        if self._state is not NodeState.RUNNING:
            if self._state is NodeState.CREATED:
                self._become(NodeState.FAILED)
            logger.error(
                "node %r failed while %s: %s",
                self.name, self._state.value, self.stats.last_error,
            )
            return False
        logger.error("node %r failed: %s", self.name, self.stats.last_error)
        self._close(self._life, NodeState.FAILED, asker=asker)
        return True

    def _close(
        self,
        life: _Lifetime,
        state: NodeState,
        *,
        grace: float = 0.0,
        asker: Optional["asyncio.Task[Any]"] = None,
    ) -> None:
        """Shut the doors of ``life`` and launch its cleanup, in one step.

        ``state`` is STOPPING, which the cleanup turns into STOPPED, or FAILED,
        which it leaves alone (unless a stop() takes the cleanup over).
        """
        for subscription in life.subscriptions:
            self.bus.unsubscribe(subscription)
        life.subscriptions.clear()
        life.asker = asker
        life.ended = life.ended or state is NodeState.FAILED    # a stop ends it after the grace
        self._become(state)
        for helper in [h for h in life.helpers if h not in life.in_hand]:
            # A sampler asleep between readings has no work in hand: end it now,
            # rather than let stop() spend its grace on a sleep.
            if helper is not asker:
                cancel_once(helper)
        self._cleanup = asyncio.create_task(
            self._clean_up(life, grace), name=f"{self.name}-cleanup"
        )
        self._cleanup.add_done_callback(functools.partial(self._cleaned_up, life))

    async def _clean_up(self, life: _Lifetime, grace: float) -> None:
        """Let work finish within ``grace``, end the life, cancel the rest, and
        run ``on_stop`` as part of the life it closes (so neither it nor any
        task it creates can publish once that life has ended).
        """
        work = [t for t in {**life.in_hand, **life.helpers} if t is not life.asker and not t.done()]
        if work and grace > 0:
            await asyncio.wait(work, timeout=grace)
            work = [t for t in work if not t.done()]
        # The life ends when the grace does. Work that ignores the cancellation
        # below can no longer publish.
        life.ended = True
        if work:
            for task in work:
                cancel_once(task)           # section 5b, rule 1
            _, stubborn = await asyncio.wait(work, timeout=self.CANCEL_GRACE)
            if stubborn:
                logger.error(
                    "node %r: %d task(s) ignored cancellation for %.2fs; on_stop runs anyway",
                    self.name, len(stubborn), self.CANCEL_GRACE,
                )
        with _living(life):
            try:
                await self.on_stop()
            except asyncio.CancelledError as exc:
                current = asyncio.current_task()
                if current is not None and current.cancelling():
                    raise                   # somebody really did cancel this cleanup
                # on_stop awaited a task it had itself cancelled, most likely.
                # Passed on, it would look to our caller like its own cancellation.
                raise NodeStateError(
                    f"node {self.name!r}: on_stop ended with a CancelledError although nobody "
                    "cancelled it (did it await a task it had just cancelled?)"
                ) from exc

    def _cleaned_up(self, life: _Lifetime, cleanup: "asyncio.Task[None]") -> None:
        """Every cleanup ends here, however it ended, even if it never got to run."""
        if cleanup.cancelled():
            # Only a supervisor's deadline does this, or the event loop closing.
            # Say plainly what is left undone.
            self.stats.last_error = (
                "cleanup cancelled before on_stop finished; what on_start opened may still be open"
            )
            logger.error("node %r: %s", self.name, self.stats.last_error)
            if life.stop_asked:
                # A stop() took the cleanup over in the step after a deadline
                # had cancelled it: too late to save, so the stop is told.
                life.error = NodeStateError(f"node {self.name!r}: {self.stats.last_error}")
        else:
            life.error = cleanup.exception()
            if life.error is not None:
                logger.error(
                    "node %r: on_stop raised", self.name,
                    exc_info=(type(life.error), life.error, life.error.__traceback__),
                )
        life.ended = life.over = True      # (ended already, unless cancelled in its grace)
        self._cleanup = None
        stopping = self._state is NodeState.STOPPING
        self._become(NodeState.STOPPED if stopping else self._state)

    # ------------------------------------------------------------------
    # For a supervisor, which is neither the owner nor part of the node. It
    # names the life it is acting on, and reaches no other.
    # ------------------------------------------------------------------

    def _failed_in(self, *lives: _Lifetime) -> bool:
        """FAILED in one of these lives, and no owner has said or done anything since."""
        return self._state is NodeState.FAILED and self._life in lives

    async def _supervised_restart(self, failed: _Lifetime, fresh: _Lifetime) -> bool:
        """Replace a life that failed with a fresh one. Returns whether it did.

        Once the owner has stopped or restarted the node, there is nothing left
        to repair: the errand ends at once, without waiting for anything.
        """
        await self._until(lambda: self._between_lives or not self._failed_in(failed))
        if not self._failed_in(failed):
            return False
        await self._open(fresh)
        return True

    async def _supervised_take_down(self, life: _Lifetime, reason: str) -> bool:
        """Fail the node, if it is still running the life the supervisor judged."""
        if not self._running_in(life):
            return False
        self._fail_now(reason, asker=None)
        await self._until(lambda: life.over or not self._failed_in(life))
        return True

    def _supervised_cleanup(self, *lives: _Lifetime) -> Optional["asyncio.Task[None]"]:
        """The cleanup a supervisor answers for: of one of these lives, and not
        taken over by a stop()."""
        return self._cleanup if self._failed_in(*lives) else None

    # A hook for node kinds that run tasks of their own (SensorNode's sampler).
    def _begin_work(self, life: _Lifetime) -> None:
        """Called once the node is RUNNING. Add any task created to ``life.helpers``."""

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
        # The synchronous twin, so that nothing can end this lifetime between the
        # check above and the bus accepting the message.
        accepted = self.bus.publish_nowait(message, retain=retain)
        if accepted:
            self.stats.published += 1
            self.stats.last_activity = time.monotonic()
        else:
            self.stats.publish_rejected += 1
        return accepted

    async def _handle(self, life: _Lifetime, message: Message) -> None:
        """Bus-facing handler: bookkeeping around ``process``."""
        if not self._running_in(life):
            return          # dispatched, but that life closed its doors first
        task = asyncio.current_task()
        assert task is not None
        stats = self.stats
        stats.received += 1
        stats.in_flight += 1
        life.in_hand[task] = None
        started = time.monotonic()
        try:
            with _living(life):
                response = await self.process(message)
                if response is not None:
                    if not life.ended:
                        await self.publish(response)
                    else:
                        logger.info(
                            "node %r: discarded the result of work whose lifetime had ended",
                            self.name,
                        )
            stats.processed += 1
        except asyncio.CancelledError:
            if self._running_in(life):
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
            life.in_hand.pop(task, None)
            stats.in_flight -= 1
            stats.completed += 1
            now = time.monotonic()
            stats.total_process_ms += (now - started) * 1000.0
            stats.last_activity = now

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
        self._sampler: Optional["asyncio.Task[None]"] = None

    def _begin_work(self, life: _Lifetime) -> None:
        if self.sample_interval and self.sample_interval > 0:
            self._sampler = asyncio.create_task(
                self._sample_loop(life), name=f"{self.name}-sampler"
            )
            life.helpers[self._sampler] = None

    async def _sample_loop(self, life: _Lifetime) -> None:
        task = asyncio.current_task()
        assert task is not None
        stats = self.stats
        try:
            with _living(life):
                while self._running_in(life):
                    life.in_hand[task] = None
                    stats.in_flight += 1
                    try:
                        reading = await self.sample()
                        stats.samples += 1
                        if reading is not None and not life.ended:
                            await self.publish(reading)
                    except Exception as exc:
                        stats.errors += 1
                        stats.last_error = f"{type(exc).__name__}: {exc}"
                        logger.error("sensor %r: sample failed", self.name, exc_info=True)
                    finally:
                        life.in_hand.pop(task, None)
                        stats.in_flight -= 1
                        stats.completed += 1
                    # The life may have ended while we sampled (stop, or fail()
                    # called from inside sample()). Bow out rather than sleep.
                    if self._running_in(life):
                        await asyncio.sleep(self.sample_interval or 0)
        except asyncio.CancelledError:
            # Anywhere in the loop, inside sample() or between samples: unless
            # it is the node's own shutdown, a sensor whose sampler has died is
            # not running, so it must not look it.
            if self._running_in(life):
                self._fail_now(
                    "sampler cancelled unexpectedly (CancelledError from sample() "
                    "or an outside cancel)",
                    asker=task,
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
